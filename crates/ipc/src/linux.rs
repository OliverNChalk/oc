//! Readiness through epoll.

use std::os::fd::AsFd;
use std::time::Duration;

use nix::errno::Errno;
use nix::sys::epoll::{Epoll, EpollCreateFlags, EpollEvent, EpollFlags, EpollTimeout};
use nix::sys::socket::MsgFlags;

/// Sets close-on-exec on an fd that arrives in a message.
pub(crate) const RECV_FLAGS: MsgFlags = MsgFlags::MSG_CMSG_CLOEXEC;

/// Tells when an fd of a set is readable.
pub(crate) struct Poller(Epoll);

impl Poller {
    pub(crate) fn new() -> Self {
        Self(Epoll::new(EpollCreateFlags::EPOLL_CLOEXEC).unwrap())
    }

    /// Adds `fd` to the set. It leaves the set when it closes.
    pub(crate) fn add(&self, fd: impl AsFd) {
        self.0
            .add(fd, EpollEvent::new(EpollFlags::EPOLLIN, 0))
            .unwrap();
    }

    /// Returns true if an fd is readable. Blocks for up to `timeout`.
    pub(crate) fn wait(&self, timeout: Duration) -> bool {
        // Round up: the timeout of epoll is in milliseconds.
        let timeout = EpollTimeout::try_from(timeout + Duration::from_nanos(999_999)).unwrap();
        match self.0.wait(&mut [EpollEvent::empty()], timeout) {
            Ok(count) => count > 0,
            Err(Errno::EINTR) => false,
            Err(err) => panic!("epoll_wait failed; err={err}"),
        }
    }
}
