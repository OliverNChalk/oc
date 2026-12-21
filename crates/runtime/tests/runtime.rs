//! No test harness, and one subprocess per case: `Runtime::new` requires a
//! single-threaded process and initializes process-global signals, logging, and
//! shutdown state.

use std::process::{Command, ExitCode};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use nix::sys::signal::{SaFlags, SigAction, SigHandler, SigSet, Signal, kill, sigaction};
use nix::unistd::Pid;
use oc_alloc::Page;
use oc_log::info;
use oc_runtime::{Runtime, is_shutting_down, request_shutdown};

const CASE: &str = "OC_RUNTIME_CASE";
const LOG_CAP: usize = 64 * 1024;
const STARTUP_TIMEOUT: Duration = Duration::from_secs(5);

/// The thread that last ran the `SIGUSR1` handler; zero if none did.
static HANDLER_THREAD: AtomicUsize = AtomicUsize::new(0);

fn main() -> ExitCode {
    let Ok(case) = std::env::var(CASE) else {
        run_all_cases();

        return ExitCode::SUCCESS;
    };

    match case.as_str() {
        "sigint" => sigint(),
        "sigterm" => sigterm(),
        "request_shutdown" => clean_request_shutdown(),
        "request_shutdown_with_panic" => request_shutdown_with_panic(),
        "unexpected_exit_before_request_shutdown" => unexpected_exit_before_request_shutdown(),
        "thread_return" => thread_return(),
        "thread_panic" => thread_panic(),
        "thread_finished" => thread_finished(),
        "thread_raw_exit" => thread_raw_exit(),
        "sibling_raw_exit" => sibling_raw_exit(),
        "handler_on_main" => handler_on_main(),
        "after_spawn" => after_spawn(),
        "synchronized_start" => synchronized_start(),
        "init_panic" => init_panic(),
        "startup_signal" => startup_signal(),
        "startup_timeout" => startup_timeout(),
        "startup_timeout_logging" => startup_timeout_logging(),
        "log_thread_panic" => log_thread_panic(),
        "log_panic_on_ready" => log_panic_on_ready(),
        "log_panic_during_init" => log_panic_during_init(),
        "on_ready_panic" => on_ready_panic(),
        "no_threads" => no_threads(),
        _ => panic!("unknown case; case={case}"),
    }
}

fn run_all_cases() {
    let exe = std::env::current_exe().unwrap();

    for (case, expected_code, expected_stdout, forbidden_stdout, expected_stderr) in [
        ("sigint", 0, &["\"Signal caught, stopping\""][..], &["\"level\":\"error\""][..], &[][..]),
        (
            "sigterm",
            0,
            &["\"Signal caught, stopping\"", "\"Idle stopped\""],
            &["\"level\":\"error\""],
            &[],
        ),
        (
            "request_shutdown",
            0,
            &["\"Thread exited, stopping\"", "\"Idle stopped\""],
            &["\"level\":\"error\""],
            &[],
        ),
        (
            "request_shutdown_with_panic",
            1,
            &["\"Application panic\"", "\"panicked\":\"true\""],
            &[],
            &[],
        ),
        (
            "unexpected_exit_before_request_shutdown",
            1,
            &["\"Thread exited unexpectedly\""],
            &[],
            &[],
        ),
        ("thread_return", 1, &["\"Thread exited unexpectedly\"", "\"Idle stopped\""], &[], &[]),
        (
            "thread_panic",
            1,
            &["\"Application panic\"", "\"Thread exited unexpectedly\"", "\"Idle stopped\""],
            &[],
            &[],
        ),
        ("thread_finished", 1, &["\"Thread exited unexpectedly\""], &[], &[]),
        ("thread_raw_exit", 1, &["\"Thread exited unexpectedly\"", "\"Idle stopped\""], &[], &[]),
        (
            "sibling_raw_exit",
            1,
            &[
                "\"Thread exited, stopping\"",
                "\"Thread exited without unwinding\"",
                "\"Idle stopped\"",
            ],
            &[],
            &[],
        ),
        ("handler_on_main", 1, &["\"Thread exited unexpectedly\""], &[], &[]),
        ("after_spawn", 0, &[], &[], &[]),
        (
            "synchronized_start",
            0,
            &["\"Thread ready\"", "\"Fast\"", "\"Slow\""],
            &["\"level\":\"error\""],
            &[],
        ),
        (
            "init_panic",
            1,
            &["\"Application panic\"", "\"Thread panicked during startup\""],
            &[],
            &[],
        ),
        (
            "startup_signal",
            0,
            &["\"Signal caught during startup, stopping\""],
            &["\"level\":\"error\""],
            &[],
        ),
        (
            "startup_timeout",
            101,
            &["\"Startup timed out\"", "Stuck"],
            &[],
            &["startup timed out", "Stuck"],
        ),
        ("startup_timeout_logging", 101, &["\"Startup timed out\"", "Noisy"], &[], &["Noisy"]),
        ("log_thread_panic", 1, &[], &[], &["log thread panic"]),
        ("log_panic_on_ready", 101, &[], &[], &["log thread panic", "ready failed"]),
        ("log_panic_during_init", 1, &[], &[], &["log thread panic"]),
        (
            "on_ready_panic",
            101,
            &["\"Application panic\"", "\"Idle stopped\""],
            &[],
            &["ready failed"],
        ),
        (
            "no_threads",
            101,
            &["\"Application panic\""],
            &[],
            &["Runtime::start called with no threads"],
        ),
    ] {
        let output = Command::new(&exe).env(CASE, case).output().unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        let stderr = String::from_utf8_lossy(&output.stderr);

        assert_eq!(
            output.status.code(),
            Some(expected_code),
            "unexpected exit status; case={case}; status={}; stdout={stdout}; stderr={stderr}",
            output.status
        );
        for needle in expected_stdout {
            assert!(
                stdout.contains(needle),
                "missing stdout needle; case={case}; needle={needle}; stdout={stdout}; \
                 stderr={stderr}"
            );
        }
        for needle in forbidden_stdout {
            assert!(
                !stdout.contains(needle),
                "unexpected stdout needle; case={case}; needle={needle}; stdout={stdout}; \
                 stderr={stderr}"
            );
        }
        for needle in expected_stderr {
            assert!(
                stderr.contains(needle),
                "missing stderr needle; case={case}; needle={needle}; stdout={stdout}; \
                 stderr={stderr}"
            );
        }
    }
}

/// A `SIGINT` arriving before `wait` starts.
fn sigint() -> ExitCode {
    let mut rt = Runtime::new(LOG_CAP, Page::Base);
    spawn_idle(&mut rt, "Idle");

    rt.start(STARTUP_TIMEOUT)
        .on_ready(|| {
            kill(Pid::this(), Signal::SIGINT).unwrap();
            std::thread::sleep(Duration::from_millis(50));
        })
        .wait()
}

/// A `SIGTERM` arriving while `wait` blocks; spawned threads inherit the mask.
fn sigterm() -> ExitCode {
    let mut rt = Runtime::new(LOG_CAP, Page::Base);
    spawn_idle(&mut rt, "Idle");
    rt.spawn("Trigger", None, || {
        || {
            std::thread::sleep(Duration::from_millis(50));
            kill(Pid::this(), Signal::SIGTERM).unwrap();
            wait_shutdown();
        }
    });

    rt.start(STARTUP_TIMEOUT).wait()
}

/// A thread requesting clean shutdown before returning.
fn clean_request_shutdown() -> ExitCode {
    let mut rt = Runtime::new(LOG_CAP, Page::Base);
    spawn_idle(&mut rt, "Idle");
    rt.spawn("Stopper", None, || {
        || {
            std::thread::sleep(Duration::from_millis(50));
            request_shutdown();
        }
    });

    rt.start(STARTUP_TIMEOUT).wait()
}

/// Clean shutdown requested, but a sibling panics during teardown.
fn request_shutdown_with_panic() -> ExitCode {
    let mut rt = Runtime::new(LOG_CAP, Page::Base);
    rt.spawn("Panicker", None, || {
        || {
            wait_shutdown();
            panic!("teardown panic");
        }
    });
    rt.spawn("Stopper", None, || {
        || {
            std::thread::sleep(Duration::from_millis(50));
            request_shutdown();
        }
    });

    rt.start(STARTUP_TIMEOUT).wait()
}

/// An unexpected early return must stay `FAILURE` even if another thread calls
/// `request_shutdown()` before `wait()` observes the exit.
fn unexpected_exit_before_request_shutdown() -> ExitCode {
    let mut rt = Runtime::new(LOG_CAP, Page::Base);
    let early_done = Arc::new(AtomicBool::new(false));
    let early_done_a = Arc::clone(&early_done);
    let early_done_b = Arc::clone(&early_done);

    rt.spawn("Early", None, move || {
        move || {
            early_done_a.store(true, Ordering::Release);
        }
    });
    rt.spawn("LateStopper", None, move || {
        move || {
            while !early_done_b.load(Ordering::Acquire) {
                std::thread::yield_now();
            }
            std::thread::sleep(Duration::from_millis(20));
            request_shutdown();
        }
    });

    rt.start(STARTUP_TIMEOUT)
        .on_ready(|| {
            while !is_shutting_down() {
                std::thread::sleep(Duration::from_millis(5));
            }
            std::thread::sleep(Duration::from_millis(20));
        })
        .wait()
}

/// A thread returning unexpectedly while `wait` blocks.
fn thread_return() -> ExitCode {
    let mut rt = Runtime::new(LOG_CAP, Page::Base);
    spawn_idle(&mut rt, "Idle");
    rt.spawn("Short", None, || || std::thread::sleep(Duration::from_millis(50)));

    rt.start(STARTUP_TIMEOUT).wait()
}

/// A thread panicking while `wait` blocks.
fn thread_panic() -> ExitCode {
    let mut rt = Runtime::new(LOG_CAP, Page::Base);
    spawn_idle(&mut rt, "Idle");
    rt.spawn("Boom", None, || {
        || {
            std::thread::sleep(Duration::from_millis(50));
            panic!("expected panic");
        }
    });

    rt.start(STARTUP_TIMEOUT).wait()
}

/// A thread that exits before `Running::wait` begins.
fn thread_finished() -> ExitCode {
    let mut rt = Runtime::new(LOG_CAP, Page::Base);
    let done = Arc::new(AtomicBool::new(false));
    let done_clone = Arc::clone(&done);
    spawn_idle(&mut rt, "Idle");
    rt.spawn("Early", None, move || move || done_clone.store(true, Ordering::Release));

    rt.start(STARTUP_TIMEOUT)
        .on_ready(|| {
            while !done.load(Ordering::Acquire) {
                std::thread::yield_now();
            }
            std::thread::sleep(Duration::from_millis(50));
        })
        .wait()
}

/// A thread that ends without returning to Rust, so `is_finished` stays false.
fn thread_raw_exit() -> ExitCode {
    let mut rt = Runtime::new(LOG_CAP, Page::Base);
    rt.spawn("Raw", None, || {
        || {
            std::thread::sleep(Duration::from_millis(50));
            raw_exit();
        }
    });
    spawn_idle(&mut rt, "Idle");

    rt.start(STARTUP_TIMEOUT).wait()
}

/// A sibling that raw-exits during shutdown does not panic in
/// `JoinHandle::join`.
fn sibling_raw_exit() -> ExitCode {
    let mut rt = Runtime::new(LOG_CAP, Page::Base);
    rt.spawn("Stop", None, || request_shutdown);
    rt.spawn("Raw", None, || {
        || {
            wait_shutdown();
            raw_exit();
        }
    });
    rt.spawn("Idle", None, || {
        || {
            wait_shutdown();
            std::thread::sleep(Duration::from_millis(40));
            info!("Idle stopped");
        }
    });

    rt.start(STARTUP_TIMEOUT)
        .on_ready(|| std::thread::sleep(Duration::from_millis(20)))
        .wait()
}

/// A handler for another signal runs on the main thread while `wait` blocks.
fn handler_on_main() -> ExitCode {
    let mut rt = Runtime::new(LOG_CAP, Page::Base);
    handle_sigusr1();
    // SAFETY: The call has no preconditions.
    let main_thread = unsafe { libc::pthread_self() };

    spawn_idle(&mut rt, "Idle");
    rt.spawn("Signaler", None, move || {
        move || {
            std::thread::sleep(Duration::from_millis(50));
            // SAFETY: The main thread lives until the process exits.
            assert_eq!(unsafe { libc::pthread_kill(main_thread, libc::SIGUSR1) }, 0);
            std::thread::sleep(Duration::from_millis(50));
        }
    });

    let code = rt.start(STARTUP_TIMEOUT).wait();
    assert_eq!(HANDLER_THREAD.load(Ordering::Relaxed), main_thread as usize);

    code
}

/// Creating a `Runtime` after spawning a thread panics.
fn after_spawn() -> ExitCode {
    let _other = std::thread::spawn(|| {
        loop {
            std::thread::park();
        }
    });
    std::panic::set_hook(Box::new(|_| {}));
    let res = std::panic::catch_unwind(|| Runtime::new(LOG_CAP, Page::Base));
    drop(std::panic::take_hook());
    assert!(res.is_err());

    ExitCode::SUCCESS
}

/// Threads initialize in parallel (supporting `!Send` state and core affinity),
/// release into `run` only after the slowest sibling finishes `init`, and run
/// `on_ready`.
fn synchronized_start() -> ExitCode {
    let mut rt = Runtime::new(LOG_CAP, Page::Base);
    let slow_ready = Arc::new(AtomicBool::new(false));
    let slow_ready_fast = Arc::clone(&slow_ready);
    let slow_ready_slow = Arc::clone(&slow_ready);
    let affinity = cfg!(target_os = "linux").then(|| core_affinity::get_core_ids().unwrap()[0].id);
    let on_ready_ran = AtomicBool::new(false);

    rt.spawn("Fast", affinity, move || {
        // `!Send` state proves `init` and `run` execute on the same thread.
        let state = Rc::new(7u64);
        move || {
            assert_eq!(*state, 7);
            assert!(
                slow_ready_fast.load(Ordering::Acquire),
                "Fast entered run before Slow finished init"
            );
            request_shutdown();
        }
    });
    rt.spawn("Slow", None, move || {
        std::thread::sleep(Duration::from_millis(60));
        slow_ready_slow.store(true, Ordering::Release);

        wait_shutdown
    });

    let code = rt
        .start(STARTUP_TIMEOUT)
        .on_ready(|| on_ready_ran.store(true, Ordering::Relaxed))
        .wait();
    assert!(on_ready_ran.load(Ordering::Relaxed), "on_ready did not run");

    code
}

/// An `init` panic aborts startup immediately without waiting for `timeout`,
/// without running ready siblings, and without calling `on_ready`.
fn init_panic() -> ExitCode {
    let mut rt = Runtime::new(LOG_CAP, Page::Base);
    let ran = Arc::new(AtomicBool::new(false));
    let ran_clone = Arc::clone(&ran);

    rt.spawn("Ready", None, move || {
        move || {
            ran_clone.store(true, Ordering::Release);
        }
    });
    rt.spawn("Broken", None, || {
        std::thread::sleep(Duration::from_millis(20));
        panic!("init failed");
        #[allow(unreachable_code)]
        || {}
    });

    let started = Instant::now();
    let code = rt
        .start(STARTUP_TIMEOUT)
        .on_ready(|| panic!("on_ready must not run after init panic"))
        .wait();
    assert!(started.elapsed() < Duration::from_secs(2), "start waited for full timeout");
    assert!(!ran.load(Ordering::Acquire), "Ready sibling ran despite init panic");

    code
}

/// A signal arriving during `init` aborts startup cleanly without entering
/// `run` or calling `on_ready`.
fn startup_signal() -> ExitCode {
    let mut rt = Runtime::new(LOG_CAP, Page::Base);
    let ran = Arc::new(AtomicBool::new(false));
    let ran_clone = Arc::clone(&ran);

    rt.spawn("Slow", None, move || {
        std::thread::sleep(Duration::from_millis(20));
        kill(Pid::this(), Signal::SIGTERM).unwrap();
        std::thread::sleep(Duration::from_millis(20));

        move || {
            ran_clone.store(true, Ordering::Release);
        }
    });

    let code = rt
        .start(STARTUP_TIMEOUT)
        .on_ready(|| panic!("on_ready must not run after startup signal"))
        .wait();
    assert!(!ran.load(Ordering::Acquire), "thread ran despite startup signal");

    code
}

/// Startup timeout flushes `"Startup timed out"` to stdout, panics naming only
/// the pending threads, and never runs ready siblings.
fn startup_timeout() -> ExitCode {
    let mut rt = Runtime::new(LOG_CAP, Page::Base);
    rt.spawn("Ready", None, || || panic!("Ready must not enter run after timeout"));
    rt.spawn("Stuck", None, || {
        loop {
            std::thread::park();
        }
        #[allow(unreachable_code)]
        || {}
    });

    rt.start(Duration::from_millis(50)).wait()
}

/// Startup timeout finishes flushing even while a stuck init keeps logging.
fn startup_timeout_logging() -> ExitCode {
    let mut rt = Runtime::new(LOG_CAP, Page::Base);
    rt.spawn("Noisy", None, || {
        loop {
            info!("retrying");
            std::thread::sleep(Duration::from_micros(200));
        }
        #[allow(unreachable_code)]
        || {}
    });

    rt.start(Duration::from_millis(20)).wait()
}

#[derive(Clone, Copy)]
struct LogBoom;

impl std::fmt::Display for LogBoom {
    fn fmt(&self, _: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        panic!("log thread panic");
    }
}

/// A `Log` thread panic triggers clean shutdown and returns `FAILURE`.
fn log_thread_panic() -> ExitCode {
    let mut rt = Runtime::new(LOG_CAP, Page::Base);
    rt.spawn("Worker", None, || {
        || {
            info!(boom = %LogBoom, "Trigger");
            wait_shutdown();
        }
    });

    rt.start(STARTUP_TIMEOUT).wait()
}

/// A dead `Log` thread does not double-panic abort when `on_ready` panics.
fn log_panic_on_ready() -> ExitCode {
    let mut rt = Runtime::new(LOG_CAP, Page::Base);
    spawn_idle(&mut rt, "Idle");

    rt.start(STARTUP_TIMEOUT)
        .on_ready(|| {
            info!(boom = %LogBoom, "Trigger");
            wait_shutdown();
            panic!("ready failed");
        })
        .wait()
}

/// A `Log` thread panic during `init` aborts startup without running
/// `on_ready`.
fn log_panic_during_init() -> ExitCode {
    let mut rt = Runtime::new(LOG_CAP, Page::Base);
    rt.spawn("Slow", None, || {
        info!(boom = %LogBoom, "Trigger");
        wait_shutdown();
        || panic!("Slow must not enter run after Log panic")
    });

    rt.start(STARTUP_TIMEOUT)
        .on_ready(|| panic!("on_ready must not run after Log panic"))
        .wait()
}

/// A panic in `on_ready` still shuts down threads and flushes logs.
fn on_ready_panic() -> ExitCode {
    let mut rt = Runtime::new(LOG_CAP, Page::Base);
    spawn_idle(&mut rt, "Idle");

    rt.start(STARTUP_TIMEOUT)
        .on_ready(|| panic!("ready failed"))
        .wait()
}

/// Starting a `Runtime` with no spawned threads panics and flushes logs.
fn no_threads() -> ExitCode {
    let rt = Runtime::new(LOG_CAP, Page::Base);

    rt.start(STARTUP_TIMEOUT).wait()
}

fn spawn_idle(rt: &mut Runtime, name: &str) {
    rt.spawn(name, None, || {
        || {
            wait_shutdown();
            info!("Idle stopped");
        }
    });
}

fn wait_shutdown() {
    while !is_shutting_down() {
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// Installs a `SIGUSR1` handler that records the thread it runs on.
fn handle_sigusr1() {
    extern "C" fn on_signal(_: libc::c_int) {
        // SAFETY: The call has no preconditions.
        HANDLER_THREAD.store(unsafe { libc::pthread_self() } as usize, Ordering::Relaxed);
    }

    let action =
        SigAction::new(SigHandler::Handler(on_signal), SaFlags::SA_RESTART, SigSet::empty());
    // SAFETY: The handler only stores to an atomic.
    unsafe { sigaction(Signal::SIGUSR1, &action) }.unwrap();
}

/// Ends the calling thread with no return to Rust.
fn raw_exit() {
    // SAFETY: The thread owns no state that another thread uses.
    unsafe {
        #[cfg(target_os = "linux")]
        libc::syscall(libc::SYS_exit, 0);
        #[cfg(target_os = "macos")]
        libc::pthread_exit(std::ptr::null_mut());
    }
}
