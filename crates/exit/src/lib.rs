//! Waits for the events that stop a process of long-lived threads: SIGINT,
//! SIGTERM, or the exit of any thread.
//!
//! The kernel reports each thread exit, so a thread holds no guard and cannot
//! skip the report: a thread pidfd on Linux, a Mach port notification on
//! macOS.

use std::os::unix::thread::JoinHandleExt;
use std::thread::JoinHandle;

use nix::sys::signal::SigSet;
pub use nix::sys::signal::Signal;

#[cfg_attr(target_os = "linux", path = "linux.rs")]
#[cfg_attr(target_os = "macos", path = "macos.rs")]
mod os;

/// Waits for SIGINT, SIGTERM, or the exit of a thread.
///
/// Create it first in `main`, spawn the threads, then block in
/// [`ExitMonitor::wait`]:
///
/// ```no_run
/// use oc_exit::{ExitCause, ExitMonitor};
///
/// let exit = ExitMonitor::new();
/// let threads = [std::thread::spawn(|| {
///     // Run until told to stop.
/// })];
///
/// match exit.wait(&threads) {
///     ExitCause::Signal(_signal) => {}
///     ExitCause::Thread(_index) => {}
/// }
/// // Tell the threads to stop, then join them.
/// ```
pub struct ExitMonitor {
    /// Returns the first signal that arrives.
    signal: JoinHandle<Signal>,
}

impl ExitMonitor {
    /// Blocks `SIGINT` and `SIGTERM` on the calling thread, then spawns the
    /// thread that waits for them; threads spawned later inherit the mask.
    ///
    /// # Panics
    ///
    /// If the process has other threads; an unmasked thread takes the signal
    /// with the default action, which kills the process.
    #[must_use]
    pub fn new() -> Self {
        assert_eq!(os::thread_count(), 1, "ExitMonitor created after a thread spawn");

        let mut signals = SigSet::empty();
        signals.add(Signal::SIGINT);
        signals.add(Signal::SIGTERM);
        signals.thread_block().unwrap();

        let signal = std::thread::Builder::new()
            .name("Signal".to_string())
            // TODO: `wait` reads an unwritten value if macOS `sigwait` returns 0
            // after an interrupt (nix-rust/nix#2797).
            .spawn(move || signals.wait().unwrap())
            .unwrap();

        Self { signal }
    }

    /// Blocks until a signal arrives or the first of `threads` exits.
    #[must_use]
    pub fn wait(self, threads: &[JoinHandle<()>]) -> ExitCause {
        let finished = || {
            std::iter::once(self.signal.is_finished())
                .chain(threads.iter().map(JoinHandle::is_finished))
                .position(|finished| finished)
        };

        // A thread that finished earlier must not reach the watch; a later
        // thread can have its ID.
        let first = finished().unwrap_or_else(|| {
            let ids: Vec<_> = std::iter::once(self.signal.as_pthread_t())
                .chain(threads.iter().map(JoinHandleExt::as_pthread_t))
                .collect();
            let watch = os::Watch::new(&ids);

            // A thread that finished during the setup has no valid entry.
            finished().unwrap_or_else(|| watch.wait())
        });

        match first {
            0 => ExitCause::Signal(self.signal.join().unwrap()),
            index => ExitCause::Thread(index - 1),
        }
    }
}

/// The signal or thread that caused the exit.
#[derive(Debug, PartialEq, Eq)]
pub enum ExitCause {
    Signal(Signal),
    /// Index in `threads` of a thread that exited; any one of them if several
    /// have.
    Thread(usize),
}
