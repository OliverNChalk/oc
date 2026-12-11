//! Readiness through kqueue. For development.

use std::io;
use std::os::fd::{AsFd, AsRawFd};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::time::Duration;

use nix::errno::Errno;
use nix::libc;
use nix::sys::event::{EvFlags, EventFilter, FilterFlag, KEvent, Kqueue};

/// No flag sets close-on-exec here; the client closes the fd after the map.
pub(crate) const RECV_FLAGS: libc::c_int = 0;

/// Connects to the socket at `path`. The kernel refuses a full accept queue.
pub(crate) fn connect(path: &Path) -> io::Result<UnixStream> {
    UnixStream::connect(path)
}

/// Tells when an fd of a set is readable.
pub(crate) struct Poller(Kqueue);

impl Poller {
    pub(crate) fn new() -> Self {
        Self(Kqueue::new().unwrap())
    }

    /// Adds `fd` to the set. It leaves the set when it closes.
    pub(crate) fn add(&self, fd: impl AsFd) {
        let change = KEvent::new(
            fd.as_fd().as_raw_fd() as usize,
            EventFilter::EVFILT_READ,
            EvFlags::EV_ADD,
            FilterFlag::empty(),
            0,
            0,
        );
        self.0.kevent(&[change], &mut [], None).unwrap();
    }

    /// Returns true if an fd is readable. Blocks for up to `timeout`.
    pub(crate) fn wait(&self, timeout: Duration) -> bool {
        let timeout = libc::timespec {
            tv_sec: timeout.as_secs() as libc::time_t,
            tv_nsec: timeout.subsec_nanos().into(),
        };
        let mut event =
            [KEvent::new(0, EventFilter::EVFILT_READ, EvFlags::empty(), FilterFlag::empty(), 0, 0)];
        match self.0.kevent(&[], &mut event, Some(timeout)) {
            Ok(count) => count > 0,
            Err(Errno::EINTR) => false,
            Err(err) => panic!("kevent failed; err={err}"),
        }
    }
}
