//! No test harness, and one process for each case: `ExitMonitor::new` needs a
//! process with one thread, and the monitor is used one time.

use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread::JoinHandle;
use std::time::Duration;

use nix::sys::signal::{SaFlags, SigAction, SigHandler, SigSet, kill, sigaction};
use nix::unistd::Pid;
use oc_exit::{ExitCause, ExitMonitor, Signal};

const CASE: &str = "OC_EXIT_CASE";

/// The thread that last ran the `SIGUSR1` handler; zero if none did.
static HANDLER_THREAD: AtomicUsize = AtomicUsize::new(0);

fn main() {
    let Ok(case) = std::env::var(CASE) else {
        for case in [
            "thread_return",
            "thread_panic",
            "thread_finished",
            "thread_raw_exit",
            "sigint",
            "sigterm",
            "handler_on_main",
            "after_spawn",
        ] {
            let status = Command::new(std::env::current_exe().unwrap())
                .env(CASE, case)
                .status()
                .unwrap();
            assert!(status.success(), "case failed; case={case}; status={status}");
        }

        return;
    };

    match case.as_str() {
        "thread_return" => thread_return(),
        "thread_panic" => thread_panic(),
        "thread_finished" => thread_finished(),
        "thread_raw_exit" => thread_raw_exit(),
        "sigint" => sigint(),
        "sigterm" => sigterm(),
        "handler_on_main" => handler_on_main(),
        "after_spawn" => after_spawn(),
        _ => panic!("unknown case; case={case}"),
    }
}

/// A thread that returns while `wait` blocks.
fn thread_return() {
    let exit = ExitMonitor::new();
    let threads =
        [idle(), std::thread::spawn(|| std::thread::sleep(Duration::from_millis(50))), idle()];

    assert_eq!(exit.wait(&threads), ExitCause::Thread(1));
}

/// A thread that panics while `wait` blocks.
fn thread_panic() {
    let exit = ExitMonitor::new();
    std::panic::set_hook(Box::new(|_| {}));
    let threads = [
        idle(),
        idle(),
        std::thread::spawn(|| {
            std::thread::sleep(Duration::from_millis(50));
            panic!("expected");
        }),
    ];
    let cause = exit.wait(&threads);
    drop(std::panic::take_hook());

    assert_eq!(cause, ExitCause::Thread(2));
}

/// A thread that the kernel removed before `wait` starts.
fn thread_finished() {
    let exit = ExitMonitor::new();
    let threads = [idle(), std::thread::spawn(|| {})];
    while !threads[1].is_finished() {
        std::thread::yield_now();
    }
    std::thread::sleep(Duration::from_millis(50));

    assert_eq!(exit.wait(&threads), ExitCause::Thread(1));
}

/// A thread that ended with no return to Rust before `wait` starts, so
/// `is_finished` stays false.
fn thread_raw_exit() {
    let exit = ExitMonitor::new();
    let threads = [idle(), std::thread::spawn(raw_exit)];
    std::thread::sleep(Duration::from_millis(100));
    assert!(!threads[1].is_finished());

    assert_eq!(exit.wait(&threads), ExitCause::Thread(1));
}

/// A signal that arrives before `wait` starts.
fn sigint() {
    let exit = ExitMonitor::new();
    let threads = [idle()];
    kill(Pid::this(), Signal::SIGINT).unwrap();
    std::thread::sleep(Duration::from_millis(50));

    assert_eq!(exit.wait(&threads), ExitCause::Signal(Signal::SIGINT));
}

/// A signal that arrives while `wait` blocks; the idle thread inherits the
/// mask, or the signal kills the process.
fn sigterm() {
    let exit = ExitMonitor::new();
    let threads = [idle()];
    std::thread::spawn(|| {
        std::thread::sleep(Duration::from_millis(50));
        kill(Pid::this(), Signal::SIGTERM).unwrap();
    });

    assert_eq!(exit.wait(&threads), ExitCause::Signal(Signal::SIGTERM));
}

/// A handler for another signal that runs on the main thread while `wait`
/// blocks.
fn handler_on_main() {
    let exit = ExitMonitor::new();
    handle_sigusr1();
    // SAFETY: The call has no preconditions.
    let main = unsafe { libc::pthread_self() };
    let threads = [
        idle(),
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(50));
            // SAFETY: The main thread lives until the process exits.
            assert_eq!(unsafe { libc::pthread_kill(main, libc::SIGUSR1) }, 0);
            std::thread::sleep(Duration::from_millis(50));
        }),
    ];

    assert_eq!(exit.wait(&threads), ExitCause::Thread(1));
    assert_eq!(HANDLER_THREAD.load(Ordering::Relaxed), main as usize);
}

/// A monitor created after a thread spawn.
fn after_spawn() {
    let _thread = idle();
    std::panic::set_hook(Box::new(|_| {}));
    let res = std::panic::catch_unwind(ExitMonitor::new);
    drop(std::panic::take_hook());

    assert!(res.is_err());
}

/// A thread that runs until the process exits.
fn idle() -> JoinHandle<()> {
    std::thread::spawn(|| {
        loop {
            std::thread::park();
        }
    })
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
