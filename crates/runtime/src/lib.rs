//! Process and thread lifecycle manager for long-lived, latency-sensitive
//! services.
//!
//! [`Runtime`] coordinates process-wide startup, logging, signal handling,
//! synchronized thread release, and OS-watched exit detection:
//!
//! - Blocks `SIGINT` and `SIGTERM` before any thread spawns so every thread
//!   inherits the mask.
//! - Initializes [`oc_log`] and installs a panic hook that logs panics.
//! - Runs each thread's `init` closure in parallel (after optional core pinning
//!   and [`oc_log::init_thread`]), logs `"Thread ready"` with init latency, and
//!   parks at a barrier until [`Runtime::start`] releases all returned run
//!   closures together.
//! - Exposes a process-global shutdown flag via [`is_shutting_down`] and
//!   [`request_shutdown`].
//! - Watches `SIGINT`, `SIGTERM`, and kernel thread exits (thread pidfd on
//!   Linux, Mach dead-name notifications on macOS), then joins all threads and
//!   flushes logs.
//!
//! ```no_run
//! use std::process::ExitCode;
//! use std::time::Duration;
//!
//! use oc_alloc::Page;
//! use oc_runtime::Runtime;
//!
//! fn main() -> ExitCode {
//!     let mut rt = Runtime::new(1024 * 1024, Page::Base);
//!     // Pass `Some(core)` to pin the thread on Linux.
//!     rt.spawn("Worker", None, || {
//!         let state = 42u64;
//!         move || {
//!             let _ = state;
//!             while !oc_runtime::is_shutting_down() {
//!                 std::hint::spin_loop();
//!             }
//!         }
//!     });
//!
//!     rt.start(Duration::from_secs(5))
//!         .on_ready(|| {
//!             // Notify readiness supervisor here if needed.
//!         })
//!         .wait()
//! }
//! ```

use std::marker::PhantomData;
use std::os::unix::thread::JoinHandleExt;
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use core_affinity::CoreId;
use nix::sys::signal::{SigSet, Signal};
use oc_alloc::Page;
use oc_log::{error, info};

#[cfg_attr(target_os = "linux", path = "linux.rs")]
#[cfg_attr(target_os = "macos", path = "macos.rs")]
mod os;

/// Process-global shutdown flag polled by thread run loops.
static SHUTDOWN: AtomicBool = AtomicBool::new(false);

const EXIT_RAW: u8 = 0;
const EXIT_CLEAN: u8 = 1;
const EXIT_UNEXPECTED: u8 = 2;
const EXIT_PANICKED: u8 = 3;

/// Returns whether process shutdown has been triggered.
#[inline(always)]
#[must_use]
pub fn is_shutting_down() -> bool {
    SHUTDOWN.load(Ordering::Relaxed)
}

/// Triggers a clean process shutdown.
///
/// Threads polling [`is_shutting_down`] observe the flag and unwind cleanly; a
/// thread that exits after calling this is treated as an expected shutdown by
/// [`Running::wait`] rather than an unexpected exit.
pub fn request_shutdown() {
    SHUTDOWN.store(true, Ordering::Release);
}

/// Manages process startup, logging, signals, and long-lived threads.
///
/// Create it before spawning any threads, register threads with
/// [`Runtime::spawn`], then call [`Runtime::start`] followed by
/// [`Running::wait`] on the same thread (`!Send`).
pub struct Runtime {
    /// Returns the first `SIGINT` or `SIGTERM` that arrives.
    signal: Option<JoinHandle<Signal>>,
    /// Managed application threads in spawn order.
    threads: Vec<ManagedThread>,
    /// Synchronizes parallel thread initialization and simultaneous release.
    gate: Arc<Gate>,
    /// Pins `Runtime` to the creating thread so log flush closes its ring.
    _not_send: PhantomData<*const ()>,
}

impl Runtime {
    /// Blocks `SIGINT` and `SIGTERM` on the calling thread, spawns the signal
    /// listener, initializes [`oc_log`], and installs a panic hook.
    ///
    /// # Panics
    ///
    /// If the process already has more than one thread; an unmasked thread
    /// would take a signal with the default action and kill the process.
    #[must_use]
    pub fn new(log_capacity: usize, log_page: Page) -> Self {
        assert_eq!(os::thread_count(), 1, "Runtime created after a thread spawn");

        let mut signals = SigSet::empty();
        signals.add(Signal::SIGINT);
        signals.add(Signal::SIGTERM);
        signals.thread_block().unwrap();

        let gate = Arc::new(Gate::new());
        let signal_gate = Arc::clone(&gate);
        let signal = std::thread::Builder::new()
            .name("Signal".to_string())
            // TODO: `wait` reads an unwritten value if macOS `sigwait` returns 0
            // after an interrupt (nix-rust/nix#2797).
            .spawn(move || {
                let sig = signals.wait().unwrap();
                signal_gate.abort(AbortReason::Signal);

                sig
            })
            .unwrap();

        let log_gate = Arc::clone(&gate);
        oc_log::init_on_panic(log_capacity, log_page, move || {
            log_gate.abort(AbortReason::LogPanic);
            request_shutdown();
        });
        oc_log::init_thread();

        let default_panic = std::panic::take_hook();
        std::panic::set_hook(Box::new(move |panic_info| {
            default_panic(panic_info);
            error!(panic = panic_info.to_string(), "Application panic");
        }));

        Self { signal: Some(signal), threads: Vec::new(), gate, _not_send: PhantomData }
    }

    /// Spawns a managed thread named `name`, optionally pinned to `affinity`,
    /// whose `init` runs immediately in parallel with sibling threads, then
    /// parks until [`Runtime::start`] releases every returned run closure
    /// together.
    ///
    /// `Run` does not need to be `Send`: it is created by `init` and invoked on
    /// the same thread, so it may capture `!Send` state initialized on that
    /// thread.
    ///
    /// # Panics
    ///
    /// If `name` is empty, or on the spawned thread if `affinity` is `Some` and
    /// core pinning fails (pinning is supported on Linux and fails on targets
    /// without CPU affinity support, such as Apple Silicon macOS).
    pub fn spawn<Init, Run>(&mut self, name: impl Into<String>, affinity: Option<usize>, init: Init)
    where
        Init: FnOnce() -> Run + Send + 'static,
        Run: FnOnce(),
    {
        let name = name.into();
        assert!(!name.is_empty(), "thread name must not be empty");
        let index = self.gate.register(name.clone());
        let gate = Arc::clone(&self.gate);
        let thread_name = name.clone();
        let exit_state = Arc::new(AtomicU8::new(EXIT_RAW));
        let thread_exit = Arc::clone(&exit_state);

        let handle = std::thread::Builder::new()
            .name(name.clone())
            .spawn(move || {
                let guard = ExitGuard { index, gate: Arc::clone(&gate), exit_state: thread_exit };

                if let Some(core) = affinity {
                    assert!(
                        core_affinity::set_for_current(CoreId { id: core }),
                        "failed to set affinity; thread={thread_name}; core={core}"
                    );
                }

                // Allocate this thread's log ring on its target core before
                // running init.
                oc_log::init_thread();

                let started = Instant::now();
                let run = init();
                let elapsed = started.elapsed();
                info!(name = thread_name.as_str(), init = ?elapsed, "Thread ready");

                let state = match gate.ready_and_wait(index) {
                    true => {
                        run();
                        match SHUTDOWN.load(Ordering::Acquire) {
                            true => EXIT_CLEAN,
                            false => EXIT_UNEXPECTED,
                        }
                    }
                    false => {
                        drop(run);
                        EXIT_CLEAN
                    }
                };
                guard.exit_state.store(state, Ordering::Release);
            })
            .unwrap();

        info!(name = name.as_str(), "Thread spawned");
        self.threads.push(ManagedThread { handle, exit_state });
    }

    /// Waits up to `timeout` for every spawned thread to finish `init`, then
    /// releases all returned run closures together.
    ///
    /// If a thread panicked during `init` or a signal arrived during startup,
    /// joins all threads, flushes logs, and returns a stopped [`Running`] whose
    /// [`Running::on_ready`] is a no-op and whose [`Running::wait`] returns the
    /// exit code immediately.
    ///
    /// # Panics
    ///
    /// If no threads were spawned, or if `timeout` elapses while one or more
    /// threads have not finished `init`; on timeout, logs are flushed
    /// best-effort before panicking with the pending thread names.
    pub fn start(mut self, timeout: Duration) -> Running {
        assert!(!self.threads.is_empty(), "Runtime::start called with no threads");

        let signal = self.signal.take().unwrap();
        let threads = std::mem::take(&mut self.threads);

        match self.gate.start(timeout) {
            StartOutcome::Running => {
                Running(RunningState::Live { signal: Some(signal), threads }, PhantomData)
            }
            StartOutcome::InitPanic(index) => {
                let name = threads[index].handle.thread().name().unwrap();
                error!(name, "Thread panicked during startup");
                shutdown_and_flush(threads);

                Running(RunningState::Stopped(ExitCode::FAILURE), PhantomData)
            }
            StartOutcome::LogPanic => {
                shutdown_and_flush(threads);

                Running(RunningState::Stopped(ExitCode::FAILURE), PhantomData)
            }
            StartOutcome::Signal => {
                let sig = signal.join().unwrap();
                info!(%sig, "Signal caught during startup, stopping");

                request_shutdown();
                let (failed, raw_exits) = join_threads(threads);
                let log_failed = flush_logs(raw_exits);

                let code = match failed || log_failed {
                    true => ExitCode::FAILURE,
                    false => ExitCode::SUCCESS,
                };

                Running(RunningState::Stopped(code), PhantomData)
            }
            StartOutcome::Timeout(pending) => {
                error!(pending = pending.join(", "), "Startup timed out");
                let _ = oc_log::flush();
                panic!("startup timed out; pending={pending:?}");
            }
        }
    }
}

impl Drop for Runtime {
    fn drop(&mut self) {
        if self.signal.is_some() {
            self.gate.abort(AbortReason::Dropped);
            shutdown_and_flush(std::mem::take(&mut self.threads));
        }
    }
}

/// Handle returned by [`Runtime::start`].
///
/// Optionally chain [`Running::on_ready`] to notify a readiness supervisor
/// when startup succeeded, then call [`Running::wait`] to block until shutdown
/// completes.
#[must_use]
pub struct Running(RunningState, PhantomData<*const ()>);

impl Running {
    /// Runs `ready` synchronously on the calling thread if startup succeeded.
    ///
    /// Skipped if startup was already aborted by an init panic or signal.
    pub fn on_ready(self, ready: impl FnOnce()) -> Self {
        if matches!(self.0, RunningState::Live { .. }) {
            ready();
        }

        self
    }

    /// Blocks until `SIGINT`, `SIGTERM`, or the first managed thread exits,
    /// triggers [`request_shutdown`], joins all managed threads, and flushes
    /// [`oc_log`].
    ///
    /// Returns [`ExitCode::SUCCESS`] on a signal or a clean exit after
    /// [`request_shutdown`], and [`ExitCode::FAILURE`] on an unexpected thread
    /// exit or any thread panic.
    pub fn wait(mut self) -> ExitCode {
        let mut code = ExitCode::SUCCESS;
        let threads = match &mut self.0 {
            RunningState::Live { signal, threads } => {
                match wait_exit(signal, threads) {
                    ExitCause::Signal(signal) => {
                        info!(%signal, "Signal caught, stopping");
                    }
                    ExitCause::Thread(index) => {
                        let thread = &threads[index];
                        let name = thread.handle.thread().name().unwrap();
                        match thread.exit_state.load(Ordering::Acquire) {
                            EXIT_CLEAN => info!(name, "Thread exited, stopping"),
                            state => {
                                let raw = state == EXIT_RAW;
                                error!(name, %raw, "Thread exited unexpectedly");
                                code = ExitCode::FAILURE;
                            }
                        }
                    }
                }

                std::mem::take(threads)
            }
            RunningState::Stopped(code) => return *code,
        };
        self.0 = RunningState::Stopped(ExitCode::SUCCESS);

        request_shutdown();
        let (failed, raw_exits) = join_threads(threads);
        let log_failed = flush_logs(raw_exits);
        if failed || log_failed {
            code = ExitCode::FAILURE;
        }

        code
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        if let RunningState::Live { threads, .. } =
            std::mem::replace(&mut self.0, RunningState::Stopped(ExitCode::FAILURE))
        {
            shutdown_and_flush(threads);
        }
    }
}

enum RunningState {
    Live { signal: Option<JoinHandle<Signal>>, threads: Vec<ManagedThread> },
    Stopped(ExitCode),
}

struct ManagedThread {
    handle: JoinHandle<()>,
    /// Final exit classification; remains `EXIT_RAW` if the thread bypassed
    /// Rust.
    exit_state: Arc<AtomicU8>,
}

/// Waits for `signal` or the first thread in `threads` to exit.
fn wait_exit(signal: &mut Option<JoinHandle<Signal>>, threads: &[ManagedThread]) -> ExitCause {
    let signal_ref = signal.as_ref().unwrap();
    let finished = || {
        std::iter::once(signal_ref.is_finished())
            .chain(threads.iter().map(|thread| thread.handle.is_finished()))
            .position(|finished| finished)
    };

    // A thread that finished earlier must not reach the watch; a later thread
    // can have its ID.
    let first = finished().unwrap_or_else(|| {
        let ids: Vec<_> = std::iter::once(signal_ref.as_pthread_t())
            .chain(threads.iter().map(|thread| thread.handle.as_pthread_t()))
            .collect();
        let watch = os::Watch::new(&ids);

        // A thread that finished during the setup has no valid entry.
        finished().unwrap_or_else(|| watch.wait())
    });

    // `JoinHandle::is_finished` uses a relaxed strong-count load; pair it with
    // an acquire fence so the thread's `exit_state` store is visible on weak
    // memory models.
    std::sync::atomic::fence(Ordering::Acquire);

    match first {
        0 => ExitCause::Signal(signal.take().unwrap().join().unwrap()),
        index => ExitCause::Thread(index - 1),
    }
}

enum ExitCause {
    Signal(Signal),
    Thread(usize),
}

struct Gate {
    state: Mutex<GateState>,
    ready: Condvar,
}

impl Gate {
    const fn new() -> Self {
        Self {
            state: Mutex::new(GateState { phase: Phase::Starting, slots: Vec::new() }),
            ready: Condvar::new(),
        }
    }

    fn register(&self, name: String) -> usize {
        let mut state = self.state.lock().unwrap();
        let index = state.slots.len();
        state.slots.push(Slot::Pending(name));

        index
    }

    fn ready_and_wait(&self, index: usize) -> bool {
        let mut state = self.state.lock().unwrap();
        state.slots[index] = Slot::Ready;
        self.ready.notify_all();

        while matches!(state.phase, Phase::Starting) {
            state = self.ready.wait(state).unwrap();
        }

        matches!(state.phase, Phase::Running)
    }

    fn start(&self, timeout: Duration) -> StartOutcome {
        let deadline = Instant::now().checked_add(timeout);
        let mut state = self.state.lock().unwrap();
        loop {
            match state.phase {
                Phase::Starting => {}
                Phase::Aborted(AbortReason::InitPanic(index)) => {
                    return StartOutcome::InitPanic(index);
                }
                Phase::Aborted(AbortReason::LogPanic) => return StartOutcome::LogPanic,
                Phase::Aborted(AbortReason::Signal) => return StartOutcome::Signal,
                Phase::Running | Phase::Aborted(AbortReason::Timeout | AbortReason::Dropped) => {
                    unreachable!("unexpected gate phase in start");
                }
            }

            if state.slots.iter().all(|slot| matches!(slot, Slot::Ready)) {
                state.phase = Phase::Running;
                self.ready.notify_all();

                return StartOutcome::Running;
            }

            state = match deadline {
                Some(deadline) => {
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        state.phase = Phase::Aborted(AbortReason::Timeout);
                        let pending = state
                            .slots
                            .iter()
                            .filter_map(|slot| match slot {
                                Slot::Pending(name) => Some(name.clone()),
                                Slot::Ready => None,
                            })
                            .collect();
                        self.ready.notify_all();

                        return StartOutcome::Timeout(pending);
                    }

                    let (next, _) = self.ready.wait_timeout(state, remaining).unwrap();
                    next
                }
                None => self.ready.wait(state).unwrap(),
            };
        }
    }

    fn abort(&self, reason: AbortReason) {
        let mut state = self.state.lock().unwrap();
        if matches!(state.phase, Phase::Starting) {
            state.phase = Phase::Aborted(reason);
            self.ready.notify_all();
        }
    }
}

struct GateState {
    phase: Phase,
    slots: Vec<Slot>,
}

enum Phase {
    Starting,
    Running,
    Aborted(AbortReason),
}

enum AbortReason {
    InitPanic(usize),
    LogPanic,
    Signal,
    Timeout,
    Dropped,
}

enum Slot {
    Pending(String),
    Ready,
}

enum StartOutcome {
    Running,
    InitPanic(usize),
    LogPanic,
    Signal,
    Timeout(Vec<String>),
}

/// Records panics and aborts startup if a thread unwinds during `init`.
struct ExitGuard {
    index: usize,
    gate: Arc<Gate>,
    exit_state: Arc<AtomicU8>,
}

impl Drop for ExitGuard {
    fn drop(&mut self) {
        if std::thread::panicking() {
            self.exit_state.store(EXIT_PANICKED, Ordering::Release);
            self.gate.abort(AbortReason::InitPanic(self.index));
        }
    }
}

/// Joins all threads via `pthread_join`, avoiding `JoinHandle::join` panics on
/// raw OS exits; returns whether any failed and how many exited raw.
fn join_threads(threads: Vec<ManagedThread>) -> (bool, usize) {
    let mut failed = false;
    let mut raw_exits = 0;
    for thread in threads {
        let name = thread.handle.thread().name().unwrap().to_string();
        let tid = thread.handle.into_pthread_t();
        // SAFETY: `into_pthread_t` transfers ownership of the joinable thread
        // handle, so it is joined once here and never detached.
        assert_eq!(unsafe { libc::pthread_join(tid, std::ptr::null_mut()) }, 0);
        match thread.exit_state.load(Ordering::Acquire) {
            EXIT_CLEAN => info!(name, panicked = %false, "Thread exited"),
            EXIT_PANICKED => {
                error!(name, panicked = %true, "Thread exited");
                failed = true;
            }
            EXIT_UNEXPECTED => {
                error!(name, "Thread exited unexpectedly");
                failed = true;
            }
            _ => {
                error!(name, "Thread exited without unwinding");
                failed = true;
                raw_exits += 1;
            }
        }
    }

    (failed, raw_exits)
}

/// Flushes all [`oc_log`] rings, allowing rings left open by threads that
/// exited without running thread-local destructors; returns whether the
/// consumer thread panicked.
fn flush_logs(raw_exits: usize) -> bool {
    match oc_log::flush() {
        Ok(live) => {
            assert!(live <= raw_exits, "oc_log::flush with {live} threads still logging");
            false
        }
        Err(_) => true,
    }
}

/// Triggers shutdown, joins all managed threads, and flushes logs without
/// double-panicking when already unwinding.
fn shutdown_and_flush(threads: Vec<ManagedThread>) {
    request_shutdown();
    let (_, raw_exits) = join_threads(threads);
    match std::thread::panicking() {
        true => {
            let _ = oc_log::flush();
        }
        false => {
            let _ = flush_logs(raw_exits);
        }
    }
}
