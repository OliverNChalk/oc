//! Shared-memory endpoints between processes over a Unix socket. Linux, and
//! macOS for development.
//!
//! A client calls [`connect`] with a [`Join`] descriptor and its name, sending
//! the descriptor's [`Join::HASH`] and name. The [`Server`] replies with one
//! byte: 0 with an fd supplied by [`Logon::accept`] via an [`Offer`], or the
//! reason it rejects the client. A closed connection ends the session.
//!
//! The server holds its clients in a table of fixed size and reports each
//! change as an [`Event`]. On Linux, it does not allocate after
//! [`Server::bind`].

use std::fmt::{Debug, Display, Formatter};
use std::io::{self, ErrorKind, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::Path;
use std::time::{Duration, Instant};

use nix::errno::Errno;
use nix::libc;
use nix::sys::socket::{MsgFlags, recv};
use oc_fixed_str::FixedStr;
use oc_shmem::Mapping;
pub use oc_shmem::{Join, Offer};
use zerocopy::TryFromBytes;

#[cfg_attr(target_os = "linux", path = "linux.rs")]
#[cfg_attr(target_os = "macos", path = "macos.rs")]
mod os;

/// Longest client name in bytes.
pub const NAME_LEN: usize = 32;
/// The endpoint hash, then the name padded with zeros.
const LOGON_LEN: usize = size_of::<u64>() + NAME_LEN;
/// Longest wait of a client for the server during the logon.
const TIMEOUT: Duration = Duration::from_millis(50);

/// Reply bytes of the server to a logon.
const REPLY_ACCEPT: u8 = 0;
const REPLY_FULL: u8 = 1;
const REPLY_LOGON_TIMEOUT: u8 = 2;
const REPLY_BAD_LOGON: u8 = 3;
const REPLY_UNKNOWN_QUEUE: u8 = 4;
const REPLY_NAME_IN_USE: u8 = 5;

/// Connects to the server at `path` as `name` and joins the endpoint described
/// by `join`.
///
/// # Errors
///
/// - [`ConnectError::Io`] if there is no server at `path`, or if the accept
///   queue of the server is full (`EAGAIN` on Linux).
/// - [`ConnectError::ReplyTimeout`] if the reply does not come within 50 ms.
///   This time includes the wait for the server's next poll and its
///   [`Logon::accept`].
/// - The reason if the server rejects the client, or [`ConnectError::Closed`]
///   if it gives none.
/// - [`ConnectError::BadReply`], [`ConnectError::BadFds`],
///   [`ConnectError::BadMap`] or [`ConnectError::BadQueue`] if the server
///   breaks the protocol.
///
/// # Safety
///
/// - The server must be a [`Server`] of this crate offering a matching
///   [`Offer`].
/// - Any safety preconditions of `J::join` (such as no cross-process pointers
///   or references in transferred items) must hold.
pub unsafe fn connect<J>(
    path: &Path,
    name: FixedStr<NAME_LEN>,
    join: J,
) -> Result<(Conn, J::Endpoint), ConnectError<J::Error>>
where
    J: Join,
{
    let (conn, fd) = logon_fd(os::connect(path)?, J::HASH, name)?;
    let shmem = J::Shmem::join(fd).map_err(ConnectError::BadMap)?;
    let endpoint = unsafe { join.join(shmem) }.map_err(ConnectError::BadQueue)?;

    Ok((conn, endpoint))
}

/// Sends a logon for `hash` and `name` on `stream` and returns the session and
/// shared-memory fd from the server's reply.
fn logon_fd<E>(
    mut stream: UnixStream,
    hash: u64,
    name: FixedStr<NAME_LEN>,
) -> Result<(Conn, OwnedFd), ConnectError<E>> {
    // Send the logon.
    let mut logon = [0; LOGON_LEN];
    logon[..size_of::<u64>()].copy_from_slice(&hash.to_le_bytes());
    logon[size_of::<u64>()..][..name.len()].copy_from_slice(name.as_str().as_bytes());
    match stream.write_all(&logon) {
        // The server can reject the client before it reads the logon; the
        // reply still comes.
        Err(err) if matches!(err.kind(), ErrorKind::BrokenPipe | ErrorKind::ConnectionReset) => {}
        res => res?,
    }

    // Receive the reply. The control buffer is on the stack; 2 KiB fits the
    // largest rights message: 253 fds on Linux, 2 KiB of control on macOS.
    let mut byte = [0u8];
    let mut iov = libc::iovec { iov_base: byte.as_mut_ptr().cast(), iov_len: 1 };
    let mut control = [0u64; 256];
    let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
    msg.msg_iov = &raw mut iov;
    msg.msg_iovlen = 1;
    msg.msg_control = control.as_mut_ptr().cast();
    msg.msg_controllen = size_of_val(&control) as _;
    let end = Instant::now() + TIMEOUT;
    let received = loop {
        let res = unsafe {
            libc::recvmsg(stream.as_raw_fd(), &raw mut msg, os::RECV_FLAGS | libc::MSG_DONTWAIT)
        };
        match Errno::result(res) {
            Ok(received) => break received,
            // Wait for the time that is left. A signal ends the wait early: the
            // kernel does not restart `poll`.
            Err(Errno::EAGAIN) => {
                let left = end.saturating_duration_since(Instant::now());
                if left.is_zero() {
                    return Err(ConnectError::ReplyTimeout);
                }
                let mut fd =
                    libc::pollfd { fd: stream.as_raw_fd(), events: libc::POLLIN, revents: 0 };
                let timeout = left.as_micros().div_ceil(1000) as libc::c_int;
                match Errno::result(unsafe { libc::poll(&raw mut fd, 1, timeout) }) {
                    Ok(_) | Err(Errno::EINTR) => {}
                    Err(err) => return Err(ConnectError::Io(err.into())),
                }
            }
            Err(Errno::EINTR) => {}
            // The server closed with the logon unread and sent no reply.
            Err(Errno::ECONNRESET) => return Err(ConnectError::Closed),
            Err(err) => return Err(ConnectError::Io(err.into())),
        }
    };
    // Own each fd that came, so that none leaks.
    let mut fds = Vec::new();
    let mut cmsg = unsafe { libc::CMSG_FIRSTHDR(&raw const msg) };
    while let Some(header) = unsafe { cmsg.as_ref() } {
        if header.cmsg_level == libc::SOL_SOCKET && header.cmsg_type == libc::SCM_RIGHTS {
            let data = unsafe { libc::CMSG_DATA(cmsg) }.cast::<RawFd>();
            // A truncated message keeps its full `cmsg_len` on macOS; read only
            // the bytes that the kernel returned.
            #[allow(
                clippy::unnecessary_cast,
                reason = "`cmsg_len` and `msg_controllen` are `u32` on macOS"
            )]
            let count = std::cmp::min(
                header.cmsg_len as usize - unsafe { libc::CMSG_LEN(0) } as usize,
                (msg.msg_controllen as usize).saturating_sub(data.addr() - control.as_ptr().addr()),
            ) / size_of::<RawFd>();
            fds.extend(
                (0..count)
                    .map(|idx| unsafe { OwnedFd::from_raw_fd(data.add(idx).read_unaligned()) }),
            );
        }
        cmsg = unsafe { libc::CMSG_NXTHDR(&raw const msg, cmsg) };
    }
    if received == 0 {
        return Err(ConnectError::Closed);
    }
    // The buffer fits the largest rights message, so a truncation means that
    // this process had no free fd for one.
    if msg.msg_flags & libc::MSG_CTRUNC != 0 {
        return Err(ConnectError::Io(Errno::EMFILE.into()));
    }
    // An accept comes with one fd, a reject with none.
    let want = usize::from(byte[0] == REPLY_ACCEPT);
    if fds.len() != want {
        return Err(ConnectError::BadFds);
    }
    match byte[0] {
        REPLY_ACCEPT => {}
        REPLY_FULL => return Err(ConnectError::Full),
        REPLY_LOGON_TIMEOUT => return Err(ConnectError::LogonTimeout),
        REPLY_BAD_LOGON => return Err(ConnectError::BadLogon),
        REPLY_UNKNOWN_QUEUE => return Err(ConnectError::UnknownQueue),
        REPLY_NAME_IN_USE => return Err(ConnectError::NameInUse),
        code => return Err(ConnectError::BadReply(code)),
    }

    Ok((Conn(stream), fds.pop().unwrap()))
}

/// An error from [`connect`].
#[derive(Debug)]
pub enum ConnectError<E> {
    /// I/O failed. It can be transient.
    Io(io::Error),
    /// The server had no free entry. It can be transient.
    Full,
    /// The logon did not reach the server in time. It can be transient.
    LogonTimeout,
    /// The reply of the server did not come in time. It can be transient.
    ReplyTimeout,
    /// The server could not read the logon.
    BadLogon,
    /// The server does not serve this endpoint: the client and server versions
    /// or roles differ.
    UnknownQueue,
    /// Another client has this name. It can be transient: the server may not
    /// have seen the end of an earlier session yet.
    NameInUse,
    /// The server closed the connection with no reply: it exited, or dropped
    /// the logon.
    Closed,
    /// The server sent a reply byte that is not known.
    BadReply(u8),
    /// The server sent the wrong number of fds for its reply.
    BadFds,
    /// The fd from the server cannot be mapped.
    BadMap(io::Error),
    /// The fd from the server does not hold a valid endpoint.
    BadQueue(E),
}

impl<E> From<io::Error> for ConnectError<E> {
    fn from(err: io::Error) -> Self {
        Self::Io(err)
    }
}

impl<E: Display> Display for ConnectError<E> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(err) => write!(f, "I/O failed; err={err}"),
            Self::Full => write!(f, "Server full"),
            Self::LogonTimeout => write!(f, "Logon timed out"),
            Self::ReplyTimeout => write!(f, "Reply timed out"),
            Self::BadLogon => write!(f, "Server could not read the logon"),
            Self::UnknownQueue => write!(f, "Server does not serve this queue"),
            Self::NameInUse => write!(f, "Name in use"),
            Self::Closed => write!(f, "Server closed with no reply"),
            Self::BadReply(code) => write!(f, "Unknown reply; code={code}"),
            Self::BadFds => write!(f, "Wrong fd count for reply"),
            Self::BadMap(err) => write!(f, "Map of queue failed; err={err}"),
            Self::BadQueue(err) => write!(f, "Bad queue; err={err}"),
        }
    }
}

impl<E: Display + Debug> std::error::Error for ConnectError<E> {}

/// An error from [`Conn::is_closed`].
#[derive(Debug)]
pub enum ConnError {
    /// I/O failed.
    Io(io::Error),
    /// The server sent data after the logon.
    UnexpectedData,
}

impl Display for ConnError {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(err) => write!(f, "I/O failed; err={err}"),
            Self::UnexpectedData => write!(f, "Server sent data after the logon"),
        }
    }
}

impl std::error::Error for ConnError {}

/// Sends the reply `code` to a client that the server then drops. Never
/// blocks.
fn send_reject(stream: &UnixStream, code: u8) {
    let sent = unsafe {
        libc::send(
            stream.as_raw_fd(),
            (&raw const code).cast(),
            1,
            libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL,
        )
    };
    match Errno::result(sent) {
        // The client left.
        Ok(1) | Err(Errno::EPIPE | Errno::ECONNRESET) => {}
        res => panic!("send reject failed; res={res:?}"),
    }
}

/// The client's side of a session. Drop it to end the session.
pub struct Conn(UnixStream);

impl Conn {
    /// Returns true if the server ended the session. Never blocks.
    ///
    /// # Errors
    ///
    /// - [`ConnError::UnexpectedData`] if the server sent data after the logon.
    /// - [`ConnError::Io`] if `recv` fails.
    pub fn is_closed(&self) -> Result<bool, ConnError> {
        match recv(self.0.as_raw_fd(), &mut [0], MsgFlags::MSG_PEEK | MsgFlags::MSG_DONTWAIT) {
            Ok(0) | Err(Errno::ECONNRESET) => Ok(true),
            Err(Errno::EAGAIN) => Ok(false),
            Ok(_) => Err(ConnError::UnexpectedData),
            Err(err) => Err(ConnError::Io(err.into())),
        }
    }
}

/// Resource limits of a [`Server`].
#[derive(Debug, Clone, Copy)]
pub struct Limits {
    /// Most clients connected at one time, with or without a logon.
    pub clients: usize,
    /// Longest time from connect to a complete logon.
    pub logon_timeout: Duration,
}

/// Serves clients on a Unix socket.
pub struct Server {
    listener: UnixListener,
    poller: os::Poller,
    clients: Box<[Option<Client>]>,
    logon_timeout: Duration,
}

struct Client {
    stream: UnixStream,
    state: State,
}

enum State {
    /// The logon is not whole yet; the server drops the client at the
    /// deadline.
    Pending {
        deadline: Instant,
        logon: [u8; LOGON_LEN],
        read: usize,
    },
    Session {
        hash: u64,
        name: FixedStr<NAME_LEN>,
    },
}

impl Server {
    /// Binds a server to `path`.
    ///
    /// # Panics
    ///
    /// If `path` exists. The caller removes the socket file of an earlier
    /// server.
    #[must_use]
    pub fn bind(path: &Path, limits: Limits) -> Self {
        let listener = match UnixListener::bind(path) {
            Ok(listener) => listener,
            Err(err) => panic!("bind failed; path={}; err={err}", path.display()),
        };
        listener.set_nonblocking(true).unwrap();
        let poller = os::Poller::new();
        poller.add(&listener);

        Self {
            listener,
            poller,
            clients: (0..limits.clients).map(|_| None).collect(),
            logon_timeout: limits.logon_timeout,
        }
    }

    /// Returns the next event. Blocks for up to `timeout` if there is none.
    ///
    /// `None` means that no event is ready and no client waits to come in.
    ///
    /// # Panics
    ///
    /// If `timeout` is more than `i32::MAX` ms.
    pub fn poll(&mut self, timeout: Duration) -> Option<Event<'_>> {
        let end = Instant::now() + timeout;
        loop {
            // Wait for a socket, or for the earliest logon deadline.
            let deadline = self
                .clients
                .iter()
                .flatten()
                .filter_map(|client| match client.state {
                    State::Pending { deadline, .. } => Some(deadline),
                    State::Session { .. } => None,
                })
                .min();
            let wake = deadline.map_or(end, |deadline| std::cmp::min(end, deadline));
            let ready = self
                .poller
                .wait(wake.saturating_duration_since(Instant::now()));
            let now = Instant::now();

            if ready || deadline.is_some_and(|deadline| deadline <= now) {
                // Take in one client that waits.
                let accepted = match self.listener.accept() {
                    Ok((stream, _)) => Some(stream),
                    Err(err) if err.kind() == ErrorKind::WouldBlock => None,
                    Err(err) => panic!("accept failed; err={err}"),
                };

                // Find a session that ended; a close comes before a later
                // logon.
                let ended = self.clients.iter_mut().find_map(|entry| {
                    let Some(Client { stream, state: State::Session { hash, name } }) = entry
                    else {
                        return None;
                    };
                    let reason = match recv(
                        stream.as_raw_fd(),
                        &mut [0],
                        MsgFlags::MSG_PEEK | MsgFlags::MSG_DONTWAIT,
                    ) {
                        Err(Errno::EAGAIN) => return None,
                        Ok(0) | Err(Errno::ECONNRESET) => Close::Eof,
                        Ok(_) => Close::UnexpectedData,
                        Err(err) => panic!("recv failed; err={err}"),
                    };
                    let event = Event::Closed { hash: *hash, name: *name, reason };
                    *entry = None;

                    Some(event)
                });

                // Store the new client; an ended session has freed its entry.
                let stored = accepted.is_some();
                if let Some(stream) = accepted {
                    let Some(entry) = self.clients.iter_mut().find(|entry| entry.is_none()) else {
                        send_reject(&stream, REPLY_FULL);

                        return Some(Event::Rejected(Reject::Full));
                    };
                    self.poller.add(&stream);
                    let state = State::Pending {
                        deadline: now + self.logon_timeout,
                        logon: [0; LOGON_LEN],
                        read: 0,
                    };
                    *entry = Some(Client { stream, state });
                }
                if ended.is_some() {
                    return ended;
                }

                // Read the logons that have arrived; return the first whole
                // one.
                'slots: for slot in 0..self.clients.len() {
                    let Some(Client { stream, state: State::Pending { deadline, logon, read } }) =
                        &mut self.clients[slot]
                    else {
                        continue;
                    };
                    let reject = if now >= *deadline {
                        Reject::LogonTimeout
                    } else {
                        // Read until the logon is whole, no byte waits, or the
                        // client left.
                        loop {
                            match recv(
                                stream.as_raw_fd(),
                                &mut logon[*read..],
                                MsgFlags::MSG_DONTWAIT,
                            ) {
                                Err(Errno::EAGAIN) => continue 'slots,
                                // The client left before its logon was whole.
                                Ok(0) | Err(Errno::ECONNRESET) => break Reject::BadLogon,
                                Ok(len) if *read + len < LOGON_LEN => *read += len,
                                Ok(_) => {
                                    let (hash, name) = logon.split_at(size_of::<u64>());
                                    match FixedStr::try_read_from_bytes(name) {
                                        Ok(name) => {
                                            let hash = u64::from_le_bytes(hash.try_into().unwrap());

                                            return Some(Event::Logon(Logon {
                                                hash,
                                                name,
                                                slot,
                                                server: self,
                                            }));
                                        }
                                        Err(_) => break Reject::BadLogon,
                                    }
                                }
                                Err(err) => panic!("recv failed; err={err}"),
                            }
                        }
                    };
                    send_reject(
                        stream,
                        match reject {
                            Reject::Full => unreachable!(),
                            Reject::LogonTimeout => REPLY_LOGON_TIMEOUT,
                            Reject::BadLogon => REPLY_BAD_LOGON,
                        },
                    );
                    self.clients[slot] = None;

                    return Some(Event::Rejected(reject));
                }

                // Another client can wait behind the one that came in.
                if stored {
                    continue;
                }
            }

            if now >= end {
                return None;
            }
        }
    }
}

/// A change that [`Server::poll`] reports.
pub enum Event<'a> {
    /// A client sent its logon. Accept it or reject it.
    Logon(Logon<'a>),
    /// A session ended.
    Closed {
        /// The [`Join::HASH`] of the session's endpoint.
        hash: u64,
        /// The name the client gave at logon.
        name: FixedStr<NAME_LEN>,
        /// Why the session ended.
        reason: Close,
    },
    /// The server dropped a client that had no session.
    Rejected(Reject),
}

/// Why a session ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Close {
    /// The client closed its socket.
    Eof,
    /// The client sent data after its logon, and the server dropped it.
    UnexpectedData,
}

/// Why a [`Server`] dropped a client that had no session.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reject {
    /// [`Limits::clients`] clients were connected.
    Full,
    /// No complete logon within [`Limits::logon_timeout`].
    LogonTimeout,
    /// The logon was short or its name was not ASCII padded with zeros, or the
    /// client left before its logon.
    BadLogon,
}

/// A client that waits for its endpoint. Accept it or reject it. A drop closes
/// it with no reply.
pub struct Logon<'a> {
    server: &'a mut Server,
    slot: usize,
    hash: u64,
    name: FixedStr<NAME_LEN>,
}

impl Logon<'_> {
    /// The [`Join::HASH`] of the endpoint the client wants.
    #[must_use]
    pub const fn hash(&self) -> u64 {
        self.hash
    }

    /// The name the client gave. The server does not check that it is unique;
    /// a caller that needs this must [`reject`](Self::reject) a logon whose
    /// name is in use with [`Refusal::NameInUse`].
    #[must_use]
    pub const fn name(&self) -> FixedStr<NAME_LEN> {
        self.name
    }

    /// Sends the fd of `offer` to the client and starts the session. Never
    /// blocks.
    ///
    /// Exclusive handles implement [`Offer`] by value so they are consumed on
    /// accept; shareable handles implement it by shared reference.
    ///
    /// # Errors
    ///
    /// If the client left.
    ///
    /// # Panics
    ///
    /// If `self.hash() != O::HASH`.
    #[expect(clippy::needless_pass_by_value, reason = "consumes exclusive offers by value")]
    pub fn accept<O: Offer>(self, offer: O) -> io::Result<()> {
        const FD_LEN: u32 = RawFd::BITS / 8;

        assert_eq!(self.hash, O::HASH, "queue hash mismatch; name={}", self.name);

        // Send one byte with the fd attached; the control buffer is on the
        // stack.
        let client = self.server.clients[self.slot].as_mut().unwrap();
        let byte = [REPLY_ACCEPT];
        let mut iov = libc::iovec { iov_base: byte.as_ptr().cast_mut().cast(), iov_len: 1 };
        let mut control = [0u64; 4];
        let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
        msg.msg_iov = &raw mut iov;
        msg.msg_iovlen = 1;
        msg.msg_control = control.as_mut_ptr().cast();
        msg.msg_controllen = unsafe { libc::CMSG_SPACE(FD_LEN) } as _;
        assert!(msg.msg_controllen as usize <= size_of_val(&control));
        let sent = unsafe {
            let cmsg = libc::CMSG_FIRSTHDR(&raw const msg);
            (*cmsg).cmsg_level = libc::SOL_SOCKET;
            (*cmsg).cmsg_type = libc::SCM_RIGHTS;
            (*cmsg).cmsg_len = libc::CMSG_LEN(FD_LEN) as _;
            libc::CMSG_DATA(cmsg)
                .cast::<RawFd>()
                .write_unaligned(offer.as_fd().as_raw_fd());

            libc::sendmsg(
                client.stream.as_raw_fd(),
                &raw const msg,
                libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL,
            )
        };
        if sent < 0 {
            return Err(io::Error::last_os_error());
        }
        client.state = State::Session { hash: self.hash, name: self.name };

        Ok(())
    }

    /// Rejects the client and sends it the reason. Never blocks.
    pub fn reject(self, refusal: Refusal) {
        let client = self.server.clients[self.slot].as_ref().unwrap();
        send_reject(
            &client.stream,
            match refusal {
                Refusal::UnknownQueue => REPLY_UNKNOWN_QUEUE,
                Refusal::NameInUse => REPLY_NAME_IN_USE,
            },
        );
    }
}

/// Why a caller rejects a [`Logon`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Refusal {
    /// The caller does not serve the endpoint of [`Logon::hash`].
    UnknownQueue,
    /// A session of [`Logon::name`] exists.
    NameInUse,
}

impl Drop for Logon<'_> {
    fn drop(&mut self) {
        // A client that got no session is rejected.
        let entry = &mut self.server.clients[self.slot];
        if matches!(entry, Some(Client { state: State::Pending { .. }, .. })) {
            *entry = None;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;
    use std::io::{IoSlice, Read, Write};
    use std::net::Shutdown;
    use std::os::unix::thread::JoinHandleExt;
    use std::path::PathBuf;

    use nix::sys::socket::{ControlMessage, sendmsg};
    use oc_alloc::Page;
    use oc_queue::{broadcast_fixed, broadcast_var};
    use oc_shmem::ShmemRw;
    use oc_type_hash::TypeHash;
    use tempfile::TempDir;

    use super::*;

    const NAME: FixedStr<NAME_LEN> = FixedStr::new("fills");
    const LIMITS: Limits = Limits { clients: 2, logon_timeout: Duration::from_millis(50) };
    /// Longest wait for an event that must come.
    const WAIT: Duration = Duration::from_secs(5);

    #[derive(Debug, Clone, Copy, PartialEq, TypeHash)]
    #[repr(C)]
    struct Msg {
        seq: u64,
        price: f64,
    }

    #[derive(
        Debug,
        Clone,
        Copy,
        PartialEq,
        Eq,
        TypeHash,
        zerocopy::FromBytes,
        zerocopy::Immutable,
        zerocopy::IntoBytes,
    )]
    #[repr(C)]
    struct Meta {
        tag: u32,
        key: u32,
    }

    /// Returns a socket path in a new directory that the drop removes.
    fn socket() -> (TempDir, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("s");

        (dir, path)
    }

    /// Returns the logon bytes of a client named `NAME` that wants a fixed
    /// producer of `Msg`.
    fn logon() -> [u8; LOGON_LEN] {
        let mut logon = [0; LOGON_LEN];
        logon[..size_of::<u64>()]
            .copy_from_slice(&broadcast_fixed::ProducerFd::<Msg>::HASH.to_le_bytes());
        logon[size_of::<u64>()..][..NAME.len()].copy_from_slice(NAME.as_str().as_bytes());

        logon
    }

    /// Returns the next event, which must be a logon.
    fn accept(server: &mut Server) -> Logon<'_> {
        let Some(Event::Logon(logon)) = server.poll(WAIT) else {
            panic!("no logon");
        };

        logon
    }

    /// Helper for offering a 16-slot `broadcast_fixed` queue of `Msg`.
    fn serve_msg(logon: Logon<'_>) -> io::Result<broadcast_fixed::Consumer<Msg, ShmemRw>> {
        let (consumer, offer) = unsafe { broadcast_fixed::offer_producer::<Msg>(16, Page::Base) };
        logon.accept(offer)?;

        Ok(consumer)
    }

    #[test]
    fn session() {
        let (_dir, path) = socket();
        let mut server = Server::bind(&path, LIMITS);

        std::thread::scope(|scope| {
            let client = scope.spawn(|| {
                unsafe { connect(&path, NAME, broadcast_fixed::producer::<Msg>()) }.unwrap()
            });
            let logon = accept(&mut server);
            assert_eq!(
                (logon.hash(), logon.name()),
                (broadcast_fixed::ProducerFd::<Msg>::HASH, NAME)
            );
            let mut consumer = serve_msg(logon).unwrap();
            let (conn, mut producer) = client.join().unwrap();

            // The client's messages arrive.
            let msg = Msg { seq: 7, price: 1.5 };
            producer.write(&msg);
            assert_eq!(consumer.try_read().unwrap(), msg);
            assert!(consumer.try_read().unwrap_err().is_empty());

            // The server sees the client leave.
            assert!(!conn.is_closed().unwrap());
            assert!(server.poll(Duration::ZERO).is_none());
            drop((conn, producer));
            assert!(matches!(
                server.poll(WAIT),
                Some(Event::Closed { hash, name: NAME, reason: Close::Eof })
                    if hash == broadcast_fixed::ProducerFd::<Msg>::HASH
            ));
            assert!(matches!(consumer.try_read(), Err(broadcast_fixed::ReadError::Closed)));
        });
    }

    #[test]
    fn server_exit() {
        let (_dir, path) = socket();
        let mut server = Server::bind(&path, LIMITS);

        std::thread::scope(|scope| {
            let client = scope.spawn(|| {
                unsafe { connect(&path, NAME, broadcast_fixed::producer::<Msg>()) }.unwrap()
            });
            serve_msg(accept(&mut server)).unwrap();
            let (conn, _producer) = client.join().unwrap();

            drop(server);

            assert!(conn.is_closed().unwrap());
        });
    }

    #[test]
    fn dropped() {
        let (_dir, path) = socket();
        let mut server = Server::bind(&path, LIMITS);

        std::thread::scope(|scope| {
            let client = scope.spawn(|| {
                unsafe { connect(&path, NAME, broadcast_fixed::producer::<Msg>()) }.map(drop)
            });
            drop(accept(&mut server));

            assert!(matches!(client.join().unwrap(), Err(ConnectError::Closed)));
        });

        // The client's entry is free again.
        assert!(server.clients.iter().all(Option::is_none));
    }

    #[test]
    fn refused() {
        let (_dir, path) = socket();
        let mut server = Server::bind(&path, LIMITS);

        for refusal in [Refusal::UnknownQueue, Refusal::NameInUse] {
            std::thread::scope(|scope| {
                let client = scope.spawn(|| {
                    unsafe { connect(&path, NAME, broadcast_fixed::producer::<Msg>()) }.map(drop)
                });
                accept(&mut server).reject(refusal);

                match (refusal, client.join().unwrap()) {
                    (Refusal::UnknownQueue, Err(ConnectError::UnknownQueue))
                    | (Refusal::NameInUse, Err(ConnectError::NameInUse)) => {}
                    (_, res) => panic!("wrong result; refusal={refusal:?}; res={res:?}"),
                }
            });
        }

        // The client's entry is free again.
        assert!(server.clients.iter().all(Option::is_none));
    }

    #[test]
    #[should_panic(expected = "queue hash mismatch")]
    fn hash_mismatch() {
        let (_dir, path) = socket();
        let mut server = Server::bind(&path, LIMITS);

        std::thread::scope(|scope| {
            scope.spawn(|| {
                unsafe { connect(&path, NAME, broadcast_fixed::producer::<Msg>()) }.map(drop)
            });
            let logon = accept(&mut server);
            let (_consumer, offer) =
                unsafe { broadcast_fixed::offer_producer::<u64>(16, Page::Base) };

            let _ = logon.accept(offer);
        });
    }

    #[test]
    fn slow_logon() {
        let (_dir, path) = socket();
        let mut server = Server::bind(&path, LIMITS);

        // A client that has not sent its logon does not block the server.
        let mut client = UnixStream::connect(&path).unwrap();
        assert!(server.poll(Duration::ZERO).is_none());

        // The server takes the logon when it arrives.
        client.write_all(&logon()).unwrap();
        let logon = accept(&mut server);
        assert_eq!((logon.hash(), logon.name()), (broadcast_fixed::ProducerFd::<Msg>::HASH, NAME));
    }

    #[test]
    fn logon_timeout() {
        let (_dir, path) = socket();
        let mut server = Server::bind(&path, LIMITS);

        let mut client = UnixStream::connect(&path).unwrap();
        let start = Instant::now();
        assert!(matches!(server.poll(WAIT), Some(Event::Rejected(Reject::LogonTimeout))));
        assert!(start.elapsed() >= LIMITS.logon_timeout);

        // The server sent the reason and dropped the client.
        let mut reply = Vec::new();
        client.read_to_end(&mut reply).unwrap();
        assert_eq!(reply, [REPLY_LOGON_TIMEOUT]);
    }

    #[test]
    fn bad_logon() {
        let (_dir, path) = socket();
        let mut server = Server::bind(&path, LIMITS);

        // The client sends part of a logon and no more.
        let mut client = UnixStream::connect(&path).unwrap();
        client.write_all(&logon()[1..]).unwrap();
        client.shutdown(Shutdown::Write).unwrap();
        assert!(matches!(server.poll(WAIT), Some(Event::Rejected(Reject::BadLogon))));

        // The server sent the reason and dropped the client.
        let mut reply = Vec::new();
        client.read_to_end(&mut reply).unwrap();
        assert_eq!(reply, [REPLY_BAD_LOGON]);
    }

    #[test]
    fn bad_logon_name_not_padded() {
        let (_dir, path) = socket();
        let mut server = Server::bind(&path, LIMITS);

        // A byte follows the first null byte of the name.
        let mut logon = logon();
        logon[LOGON_LEN - 1] = b'a';
        let mut client = UnixStream::connect(&path).unwrap();
        client.write_all(&logon).unwrap();
        assert!(matches!(server.poll(WAIT), Some(Event::Rejected(Reject::BadLogon))));

        // The server sent the reason and dropped the client.
        let mut reply = Vec::new();
        client.read_to_end(&mut reply).unwrap();
        assert_eq!(reply, [REPLY_BAD_LOGON]);
    }

    #[test]
    fn bad_logon_name_not_ascii() {
        let (_dir, path) = socket();
        let mut server = Server::bind(&path, LIMITS);

        // The name is UTF-8 but not ASCII.
        let mut logon = logon();
        logon[size_of::<u64>()..][..2].copy_from_slice("\u{e9}".as_bytes());
        let mut client = UnixStream::connect(&path).unwrap();
        client.write_all(&logon).unwrap();
        assert!(matches!(server.poll(WAIT), Some(Event::Rejected(Reject::BadLogon))));

        // The server sent the reason and dropped the client.
        let mut reply = Vec::new();
        client.read_to_end(&mut reply).unwrap();
        assert_eq!(reply, [REPLY_BAD_LOGON]);
    }

    #[test]
    fn split_logon() {
        let (_dir, path) = socket();
        let mut server = Server::bind(&path, LIMITS);

        // The server reads the first part of the logon and waits for the rest.
        let mut client = UnixStream::connect(&path).unwrap();
        client.write_all(&logon()[..20]).unwrap();
        assert!(server.poll(Duration::from_millis(5)).is_none());

        client.write_all(&logon()[20..]).unwrap();
        let logon = accept(&mut server);
        assert_eq!((logon.hash(), logon.name()), (broadcast_fixed::ProducerFd::<Msg>::HASH, NAME));
    }

    #[test]
    fn partial_logon_then_eof() {
        let (_dir, path) = socket();
        let mut server = Server::bind(&path, LIMITS);

        // The server takes in the client before the logon comes.
        let mut client = UnixStream::connect(&path).unwrap();
        assert!(server.poll(Duration::ZERO).is_none());

        // One poll reads the part and the EOF behind it.
        client.write_all(&logon()[..20]).unwrap();
        client.shutdown(Shutdown::Write).unwrap();
        assert!(matches!(server.poll(Duration::ZERO), Some(Event::Rejected(Reject::BadLogon))));
    }

    #[test]
    fn split_logon_past_deadline() {
        let (_dir, path) = socket();
        let mut server = Server::bind(&path, LIMITS);

        // The server reads the first part of the logon.
        let mut client = UnixStream::connect(&path).unwrap();
        client.write_all(&logon()[..20]).unwrap();
        assert!(server.poll(Duration::from_millis(5)).is_none());

        // The rest comes after the deadline.
        std::thread::sleep(LIMITS.logon_timeout);
        client.write_all(&logon()[20..]).unwrap();
        assert!(matches!(server.poll(WAIT), Some(Event::Rejected(Reject::LogonTimeout))));
    }

    #[test]
    fn leaves_before_accept() {
        let (_dir, path) = socket();
        let mut server = Server::bind(&path, LIMITS);

        // The client leaves while it waits in the backlog.
        drop(UnixStream::connect(&path).unwrap());

        assert!(matches!(server.poll(WAIT), Some(Event::Rejected(Reject::BadLogon))));
    }

    #[test]
    fn full() {
        let (_dir, path) = socket();
        let mut server = Server::bind(&path, LIMITS);

        let _clients = [(); LIMITS.clients].map(|()| UnixStream::connect(&path).unwrap());
        let mut extra = UnixStream::connect(&path).unwrap();
        assert!(matches!(server.poll(WAIT), Some(Event::Rejected(Reject::Full))));

        // The server sent the reason and dropped the extra client.
        let mut reply = Vec::new();
        extra.read_to_end(&mut reply).unwrap();
        assert_eq!(reply, [REPLY_FULL]);
    }

    #[test]
    fn full_is_a_reject() {
        let (_dir, path) = socket();
        let mut server = Server::bind(&path, Limits { clients: 1, ..LIMITS });

        // One client fills the table.
        let _first = UnixStream::connect(&path).unwrap();
        assert!(server.poll(Duration::ZERO).is_none());

        std::thread::scope(|scope| {
            let client = scope.spawn(|| {
                unsafe { connect(&path, NAME, broadcast_fixed::producer::<Msg>()) }.map(drop)
            });

            // The server drops the extra client with its logon unread.
            std::thread::sleep(Duration::from_millis(5));
            assert!(matches!(server.poll(WAIT), Some(Event::Rejected(Reject::Full))));

            assert!(matches!(client.join().unwrap(), Err(ConnectError::Full)));
        });
    }

    #[test]
    fn reject_before_logon() {
        // The server sends its reject and closes before the client sends the
        // logon, so the send fails.
        let (client, mut server) = UnixStream::pair().unwrap();
        server.write_all(&[REPLY_FULL]).unwrap();
        drop(server);

        assert!(matches!(
            super::logon_fd::<Infallible>(client, broadcast_fixed::ProducerFd::<Msg>::HASH, NAME)
                .map(drop),
            Err(ConnectError::Full)
        ));
    }

    #[test]
    fn drains_the_backlog() {
        let (_dir, path) = socket();
        let mut server = Server::bind(&path, LIMITS);

        // A silent client connects first, then one with its logon.
        let _silent = UnixStream::connect(&path).unwrap();
        let mut client = UnixStream::connect(&path).unwrap();
        client.write_all(&logon()).unwrap();

        // One poll takes in both clients; `None` would leave the logon behind.
        assert!(matches!(server.poll(Duration::ZERO), Some(Event::Logon(_))));
    }

    #[test]
    fn signal_during_logon() {
        extern "C" fn handler(_signal: libc::c_int) {}

        let (_dir, path) = socket();
        let mut server = Server::bind(&path, LIMITS);
        let handler = handler as extern "C" fn(libc::c_int) as libc::sighandler_t;
        unsafe { libc::signal(libc::SIGUSR1, handler) };

        let client = std::thread::spawn({
            let path = path.clone();
            move || unsafe { connect(&path, NAME, broadcast_fixed::producer::<Msg>()) }.map(drop)
        });

        // Interrupt the client while it waits for its queue.
        std::thread::sleep(Duration::from_millis(10));
        unsafe { libc::pthread_kill(client.as_pthread_t(), libc::SIGUSR1) };
        std::thread::sleep(Duration::from_millis(10));

        let _ = serve_msg(accept(&mut server));
        client.join().unwrap().unwrap();
    }

    #[test]
    fn signals_keep_the_deadline() {
        extern "C" fn handler(_signal: libc::c_int) {}

        let (_dir, path) = socket();
        // The server never polls, so no reply comes.
        let _server = Server::bind(&path, LIMITS);
        let handler = handler as extern "C" fn(libc::c_int) as libc::sighandler_t;
        unsafe { libc::signal(libc::SIGUSR1, handler) };

        let client = std::thread::spawn(move || {
            let start = Instant::now();
            let res = unsafe { connect(&path, NAME, broadcast_fixed::producer::<Msg>()) }.map(drop);

            (res, start.elapsed())
        });

        // Interrupt the client more often than its timeout, for up to 1 s.
        for _ in 0..100 {
            if client.is_finished() {
                break;
            }
            unsafe { libc::pthread_kill(client.as_pthread_t(), libc::SIGUSR1) };
            std::thread::sleep(Duration::from_millis(10));
        }

        let (res, elapsed) = client.join().unwrap();
        assert!(matches!(res, Err(ConnectError::ReplyTimeout)));
        assert!(
            elapsed < Duration::from_millis(500),
            "connect waited too long; elapsed={elapsed:?}"
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn full_accept_queue() {
        let (_dir, path) = socket();
        let listener = UnixListener::bind(&path).unwrap();
        // One connection in the queue fills a backlog of 0.
        assert_eq!(unsafe { libc::listen(listener.as_raw_fd(), 0) }, 0);
        let _queued = UnixStream::connect(&path).unwrap();

        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            tx.send(unsafe { connect(&path, NAME, broadcast_fixed::producer::<Msg>()) }.map(drop))
        });

        let res = match rx.recv_timeout(WAIT) {
            Ok(res) => res,
            // `Timeout` if `connect` blocks, `Disconnected` if it panics.
            Err(err) => panic!("no result from connect; err={err:?}"),
        };
        assert!(
            matches!(res, Err(ConnectError::Io(err)) if err.raw_os_error() == Some(libc::EAGAIN))
        );
    }

    #[test]
    fn unexpected_data() {
        let (_dir, path) = socket();
        let mut server = Server::bind(&path, LIMITS);

        let mut client = UnixStream::connect(&path).unwrap();
        client.write_all(&logon()).unwrap();
        serve_msg(accept(&mut server)).unwrap();

        client.write_all(&[0]).unwrap();
        assert!(matches!(
            server.poll(WAIT),
            Some(Event::Closed { hash, name: NAME, reason: Close::UnexpectedData })
                if hash == broadcast_fixed::ProducerFd::<Msg>::HASH
        ));
    }

    #[test]
    fn close_before_logon() {
        let (_dir, path) = socket();
        let mut server = Server::bind(&path, Limits { clients: 1, ..LIMITS });

        let mut first = UnixStream::connect(&path).unwrap();
        first.write_all(&logon()).unwrap();
        serve_msg(accept(&mut server)).unwrap();

        // The first client leaves, then a second one connects.
        drop(first);
        let mut second = UnixStream::connect(&path).unwrap();
        second.write_all(&logon()).unwrap();

        // The close comes first, and the second client gets the free entry.
        assert!(matches!(
            server.poll(WAIT),
            Some(Event::Closed { hash, name: NAME, reason: Close::Eof })
                if hash == broadcast_fixed::ProducerFd::<Msg>::HASH
        ));
        assert!(matches!(server.poll(WAIT), Some(Event::Logon(_))));
    }

    /// Takes in a client on `listener`, reads its logon and sends the reply
    /// `code` with `fds`.
    fn reply(listener: &UnixListener, code: u8, fds: &[RawFd]) -> UnixStream {
        let (mut stream, _) = listener.accept().unwrap();
        stream.read_exact(&mut [0; LOGON_LEN]).unwrap();
        let cmsgs = [ControlMessage::ScmRights(fds)];
        let cmsgs = if fds.is_empty() { &[][..] } else { &cmsgs[..] };
        sendmsg::<()>(stream.as_raw_fd(), &[IoSlice::new(&[code])], cmsgs, MsgFlags::empty(), None)
            .unwrap();

        stream
    }

    #[test]
    fn bad_fds() {
        let (_dir, path) = socket();
        let listener = UnixListener::bind(&path).unwrap();
        let owned: Vec<OwnedFd> = (0..8).map(|_| ShmemRw::create(1, Page::Base).1).collect();
        let raw: Vec<RawFd> = owned.iter().map(AsRawFd::as_raw_fd).collect();

        for fds in [&[][..], &raw[..2], &raw[..]] {
            std::thread::scope(|scope| {
                let client = scope.spawn(|| {
                    unsafe { connect(&path, NAME, broadcast_fixed::producer::<Msg>()) }.map(drop)
                });
                let _server = reply(&listener, REPLY_ACCEPT, fds);

                assert!(matches!(client.join().unwrap(), Err(ConnectError::BadFds)));
            });
        }
    }

    #[test]
    fn reject_with_fd() {
        let (_dir, path) = socket();
        let listener = UnixListener::bind(&path).unwrap();
        let (_, fd) = ShmemRw::create(1, Page::Base);

        std::thread::scope(|scope| {
            let client = scope.spawn(|| {
                unsafe { connect(&path, NAME, broadcast_fixed::producer::<Msg>()) }.map(drop)
            });
            let _server = reply(&listener, REPLY_FULL, &[fd.as_raw_fd()]);

            assert!(matches!(client.join().unwrap(), Err(ConnectError::BadFds)));
        });
    }

    #[test]
    fn empty_queue_fd() {
        let (_dir, path) = socket();
        let listener = UnixListener::bind(&path).unwrap();
        let file = tempfile::tempfile().unwrap();

        std::thread::scope(|scope| {
            let client = scope.spawn(|| {
                unsafe { connect(&path, NAME, broadcast_fixed::producer::<Msg>()) }.map(drop)
            });
            let _server = reply(&listener, REPLY_ACCEPT, &[file.as_raw_fd()]);

            assert!(matches!(client.join().unwrap(), Err(ConnectError::BadMap(_))));
        });
    }

    #[test]
    fn bad_reply() {
        let (_dir, path) = socket();
        let listener = UnixListener::bind(&path).unwrap();

        std::thread::scope(|scope| {
            let client = scope.spawn(|| {
                unsafe { connect(&path, NAME, broadcast_fixed::producer::<Msg>()) }.map(drop)
            });
            let _server = reply(&listener, 200, &[]);

            assert!(matches!(client.join().unwrap(), Err(ConnectError::BadReply(200))));
        });
    }

    #[test]
    fn bad_queue() {
        let (_dir, path) = socket();
        let listener = UnixListener::bind(&path).unwrap();
        // A zeroed region has capacity 0.
        let (_, fd) = ShmemRw::create(1, Page::Base);

        std::thread::scope(|scope| {
            let client = scope.spawn(|| {
                unsafe { connect(&path, NAME, broadcast_fixed::producer::<Msg>()) }.map(drop)
            });
            let _server = reply(&listener, REPLY_ACCEPT, &[fd.as_raw_fd()]);

            assert!(matches!(
                client.join().unwrap(),
                Err(ConnectError::BadQueue(broadcast_fixed::JoinError::Capacity(0)))
            ));
        });
    }

    #[test]
    fn server_sends_data() {
        let (_dir, path) = socket();
        let listener = UnixListener::bind(&path).unwrap();
        let (_shmem, fd) = broadcast_fixed::create::<Msg>(16, Page::Base);

        std::thread::scope(|scope| {
            let client = scope.spawn(|| {
                unsafe { connect(&path, NAME, broadcast_fixed::producer::<Msg>()) }.unwrap()
            });
            let mut server = reply(&listener, REPLY_ACCEPT, &[fd.as_raw_fd()]);
            let (conn, _producer) = client.join().unwrap();

            server.write_all(&[0]).unwrap();

            assert!(matches!(conn.is_closed(), Err(ConnError::UnexpectedData)));
        });
    }

    #[test]
    fn bind_keeps_a_file() {
        let (_dir, path) = socket();
        std::fs::write(&path, "key").unwrap();

        // A path that exists is an error, and the file is not touched.
        assert!(std::panic::catch_unwind(|| Server::bind(&path, LIMITS)).is_err());
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "key");
    }

    #[test]
    fn var_session_start_and_live() {
        const START_NAME: FixedStr<NAME_LEN> = FixedStr::new("reader-start");
        const LIVE_NAME: FixedStr<NAME_LEN> = FixedStr::new("reader-live");

        let (_dir, path) = socket();
        let mut server = Server::bind(&path, LIMITS);
        let (mut producer, consumer_fd) =
            broadcast_var::offer_consumer::<Meta>(16, 4096, Page::Base);

        let first_meta = Meta { tag: 1, key: 10 };
        producer.write(&first_meta, b"before");

        std::thread::scope(|scope| {
            let start_client = scope.spawn(|| {
                unsafe { connect(&path, START_NAME, broadcast_var::start::<Meta>()) }.unwrap()
            });
            let logon = accept(&mut server);
            assert_eq!(
                (logon.hash(), logon.name()),
                (broadcast_var::ConsumerFd::<Meta>::HASH, START_NAME)
            );
            logon.accept(&consumer_fd).unwrap();
            let (start_conn, mut start_rx) = start_client.join().unwrap();

            let live_client = scope.spawn(|| {
                unsafe { connect(&path, LIVE_NAME, broadcast_var::live::<Meta>()) }.unwrap()
            });
            let logon = accept(&mut server);
            assert_eq!(
                (logon.hash(), logon.name()),
                (broadcast_var::ConsumerFd::<Meta>::HASH, LIVE_NAME)
            );
            logon.accept(&consumer_fd).unwrap();
            let (live_conn, mut live_rx) = live_client.join().unwrap();

            let second_meta = Meta { tag: 2, key: 20 };
            let third_meta = Meta { tag: 1, key: 30 };
            producer.write(&second_meta, b"skipped-by-filter");
            producer.write(&third_meta, b"after");

            // The start consumer sees every record from seq 1.
            let mut buf = [0u8; 64];
            let item = start_rx.try_read(&mut buf).unwrap();
            assert_eq!(
                (item.seq, item.meta, &buf[..item.len]),
                (1, first_meta, b"before".as_slice())
            );

            // Filter skips record 2 and delivers record 3.
            assert_eq!(
                start_rx
                    .try_read_if(|meta| meta.tag == 1, &mut buf)
                    .unwrap(),
                broadcast_var::Read::Skipped
            );
            let broadcast_var::Read::Item(item) = start_rx
                .try_read_if(|meta| meta.tag == 1, &mut buf)
                .unwrap()
            else {
                panic!("expected record 3");
            };
            assert_eq!(
                (item.seq, item.meta, &buf[..item.len]),
                (3, third_meta, b"after".as_slice())
            );
            assert!(matches!(start_rx.try_read(&mut buf), Err(broadcast_var::ReadError::Empty)));

            // The live consumer starts after record 1 and sees records 2 and 3.
            let item = live_rx.try_read(&mut buf).unwrap();
            assert_eq!(
                (item.seq, item.meta, &buf[..item.len]),
                (2, second_meta, b"skipped-by-filter".as_slice())
            );
            let item = live_rx.try_read(&mut buf).unwrap();
            assert_eq!(
                (item.seq, item.meta, &buf[..item.len]),
                (3, third_meta, b"after".as_slice())
            );

            // Both sessions report close independently.
            assert!(!start_conn.is_closed().unwrap());
            assert!(!live_conn.is_closed().unwrap());
            drop(start_conn);
            assert!(matches!(
                server.poll(WAIT),
                Some(Event::Closed { hash, name: START_NAME, reason: Close::Eof })
                    if hash == broadcast_var::ConsumerFd::<Meta>::HASH
            ));
            drop(live_conn);
            assert!(matches!(
                server.poll(WAIT),
                Some(Event::Closed { hash, name: LIVE_NAME, reason: Close::Eof })
                    if hash == broadcast_var::ConsumerFd::<Meta>::HASH
            ));

            // Dropping the producer closes the shared queue for readers.
            drop(producer);
            assert!(matches!(start_rx.try_read(&mut buf), Err(broadcast_var::ReadError::Closed)));
            assert!(matches!(live_rx.try_read(&mut buf), Err(broadcast_var::ReadError::Closed)));
        });
    }

    #[test]
    fn var_server_exit() {
        let (_dir, path) = socket();
        let mut server = Server::bind(&path, LIMITS);
        let (_producer, consumer_fd) = broadcast_var::offer_consumer::<Meta>(16, 4096, Page::Base);

        std::thread::scope(|scope| {
            let client = scope
                .spawn(|| unsafe { connect(&path, NAME, broadcast_var::live::<Meta>()) }.unwrap());
            accept(&mut server).accept(&consumer_fd).unwrap();
            let (conn, _consumer) = client.join().unwrap();

            drop(server);

            assert!(conn.is_closed().unwrap());
        });
    }

    #[test]
    #[should_panic(expected = "queue hash mismatch")]
    fn var_hash_mismatch() {
        let (_dir, path) = socket();
        let mut server = Server::bind(&path, LIMITS);
        let (_producer, other_fd) = broadcast_var::offer_consumer::<u64>(16, 4096, Page::Base);

        std::thread::scope(|scope| {
            scope
                .spawn(|| unsafe { connect(&path, NAME, broadcast_var::live::<Meta>()) }.map(drop));
            let logon = accept(&mut server);

            let _ = logon.accept(&other_fd);
        });
    }

    #[test]
    fn var_bad_queue() {
        let (_dir, path) = socket();
        let listener = UnixListener::bind(&path).unwrap();
        // A zeroed region has slot capacity 0.
        let (_, fd) = ShmemRw::create(1, Page::Base);

        std::thread::scope(|scope| {
            let client = scope
                .spawn(|| unsafe { connect(&path, NAME, broadcast_var::live::<Meta>()) }.map(drop));
            let _server = reply(&listener, REPLY_ACCEPT, &[fd.as_raw_fd()]);

            assert!(matches!(
                client.join().unwrap(),
                Err(ConnectError::BadQueue(broadcast_var::JoinError::SlotCapacity(0)))
            ));
        });
    }

    #[test]
    fn mixed_server_routes_fixed_and_var() {
        const CLIENT_NAME: FixedStr<NAME_LEN> = FixedStr::new("worker");

        let (_dir, path) = socket();
        let mut server = Server::bind(&path, LIMITS);
        let (mut var_tx, var_fd) = broadcast_var::offer_consumer::<Meta>(16, 4096, Page::Base);
        let mut local_rx = var_fd.join_start().unwrap();

        std::thread::scope(|scope| {
            let var_client = scope.spawn(|| {
                unsafe { connect(&path, CLIENT_NAME, broadcast_var::live::<Meta>()) }.unwrap()
            });
            let logon = accept(&mut server);
            assert_eq!(
                (logon.hash(), logon.name()),
                (broadcast_var::ConsumerFd::<Meta>::HASH, CLIENT_NAME)
            );
            logon.accept(&var_fd).unwrap();
            let (var_conn, mut var_rx) = var_client.join().unwrap();

            let fixed_client = scope.spawn(|| {
                unsafe { connect(&path, CLIENT_NAME, broadcast_fixed::producer::<Msg>()) }.unwrap()
            });
            let logon = accept(&mut server);
            assert_eq!(
                (logon.hash(), logon.name()),
                (broadcast_fixed::ProducerFd::<Msg>::HASH, CLIENT_NAME)
            );
            let mut fixed_rx = serve_msg(logon).unwrap();
            let (fixed_conn, mut fixed_tx) = fixed_client.join().unwrap();

            let meta = Meta { tag: 7, key: 9 };
            var_tx.write(&meta, b"tick");
            let mut buf = [0u8; 16];
            let item = var_rx.try_read(&mut buf).unwrap();
            assert_eq!((item.meta, &buf[..item.len]), (meta, b"tick".as_slice()));
            let local_item = local_rx.try_read(&mut buf).unwrap();
            assert_eq!((local_item.meta, &buf[..local_item.len]), (meta, b"tick".as_slice()));

            let msg = Msg { seq: 1, price: 42.0 };
            fixed_tx.write(&msg);
            assert_eq!(fixed_rx.try_read().unwrap(), msg);

            // Both sessions share `CLIENT_NAME` and are distinguished by `hash`
            // on close.
            drop(var_conn);
            assert!(matches!(
                server.poll(WAIT),
                Some(Event::Closed { hash, name: CLIENT_NAME, reason: Close::Eof })
                    if hash == broadcast_var::ConsumerFd::<Meta>::HASH
            ));
            drop(fixed_conn);
            assert!(matches!(
                server.poll(WAIT),
                Some(Event::Closed { hash, name: CLIENT_NAME, reason: Close::Eof })
                    if hash == broadcast_fixed::ProducerFd::<Msg>::HASH
            ));
        });
    }
}
