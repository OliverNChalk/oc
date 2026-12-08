//! Thread exit through a thread pidfd. Needs Linux 6.18 and glibc 2.42.

use std::os::fd::{AsFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::thread::RawPthread;

use nix::errno::Errno;
use nix::poll::{PollFd, PollFlags, PollTimeout, poll};

/// Makes `pidfd_open` take a thread ID; same value as `O_EXCL`.
const PIDFD_THREAD: libc::c_uint = libc::O_EXCL as libc::c_uint;

/// One pidfd for each thread; `None` for a thread that exited before the open.
pub(crate) struct Watch(Vec<Option<OwnedFd>>);

impl Watch {
    /// Opens a pidfd for each thread.
    ///
    /// The entry of a thread that already exited is `None`, which
    /// [`Watch::wait`] reports, or the pidfd of a thread that reused its ID,
    /// which the caller finds with `is_finished` after this call.
    pub(crate) fn new(threads: &[RawPthread]) -> Self {
        Self(
            threads
                .iter()
                .map(|&thread| {
                    // SAFETY: The caller holds the `JoinHandle`, so the thread
                    // is not joined and `thread` is valid.
                    let tid = unsafe { pthread_gettid_np(thread) };
                    if tid <= 0 {
                        return None;
                    }

                    // SAFETY: The call takes no pointers.
                    let fd = unsafe { libc::syscall(libc::SYS_pidfd_open, tid, PIDFD_THREAD) };
                    if fd == -1 {
                        let err = std::io::Error::last_os_error();
                        assert_eq!(
                            err.raw_os_error(),
                            Some(libc::ESRCH),
                            "pidfd_open failed; Linux 6.18 is the minimum; err={err}"
                        );

                        return None;
                    }

                    // SAFETY: The kernel returned a new descriptor that
                    // nothing else owns.
                    Some(unsafe { OwnedFd::from_raw_fd(fd as RawFd) })
                })
                .collect(),
        )
    }

    /// Blocks until a thread exits, then returns its index; returns at once
    /// for a thread that had exited before [`Watch::new`].
    pub(crate) fn wait(&self) -> usize {
        let mut fds = Vec::with_capacity(self.0.len());
        for (index, fd) in self.0.iter().enumerate() {
            // If we didn't get the FD, it means the thread has already exited.
            let Some(fd) = fd else {
                return index;
            };

            fds.push(PollFd::new(fd.as_fd(), PollFlags::POLLIN));
        }

        // Retry when a signal handler interrupts the call.
        while let Err(err) = poll(&mut fds, PollTimeout::NONE) {
            assert_eq!(err, Errno::EINTR, "poll failed");
        }

        fds.iter().position(|fd| fd.any().unwrap()).unwrap()
    }
}

pub(crate) fn thread_count() -> usize {
    std::fs::read_dir("/proc/self/task").unwrap().count()
}

unsafe extern "C" {
    fn pthread_gettid_np(thread: libc::pthread_t) -> libc::pid_t;
}
