//! Readiness through epoll.

use std::io;
use std::os::fd::{AsFd, AsRawFd};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::time::Duration;

use nix::errno::Errno;
use nix::libc;
use nix::sys::epoll::{Epoll, EpollCreateFlags, EpollEvent, EpollFlags, EpollTimeout};
use nix::sys::socket::{self, AddressFamily, SockFlag, SockType, UnixAddr};

/// Sets close-on-exec on an fd that arrives in a message.
pub(crate) const RECV_FLAGS: libc::c_int = libc::MSG_CMSG_CLOEXEC;

/// Connects to the socket at `path`. Never blocks: a full accept queue is
/// `EAGAIN`. The stream is non-blocking.
pub(crate) fn connect(path: &Path) -> io::Result<UnixStream> {
    let stream = socket::socket(
        AddressFamily::Unix,
        SockType::Stream,
        SockFlag::SOCK_CLOEXEC | SockFlag::SOCK_NONBLOCK,
        None,
    )?;
    socket::connect(stream.as_raw_fd(), &UnixAddr::new(path)?)?;

    Ok(stream.into())
}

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
