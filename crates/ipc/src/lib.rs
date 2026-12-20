//! Queues between processes over a Unix socket. Linux, and macOS for
//! development.
//!
//! A client [`connect`]s and sends the hash of the queue it wants and its
//! name. The [`Server`] replies with one byte: 0 with the fd of a queue it
//! makes in shared memory, or the reason it rejects the client. A closed
//! connection ends the session.
//!
//! The server holds its clients in a table of fixed size and reports each
//! change as an [`Event`]. On Linux, it does not allocate after
//! [`Server::bind`].

use std::fmt::{Display, Formatter};
use std::io::{self, ErrorKind, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::Path;
use std::time::{Duration, Instant};

use nix::errno::Errno;
use nix::libc;
use nix::sys::socket::{MsgFlags, recv};
use oc_alloc::Page;
use oc_fixed_str::FixedStr;
use oc_queue::broadcast_fixed::{self, Consumer, JoinError, Producer};
use oc_shmem::ShmemRw;
use oc_type_hash::TypeHash;
use zerocopy::TryFromBytes;

#[cfg_attr(target_os = "linux", path = "linux.rs")]
#[cfg_attr(target_os = "macos", path = "macos.rs")]
mod os;

/// Longest client name in bytes.
pub const NAME_LEN: usize = 32;
/// The queue hash, then the name padded with zeros.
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

/// Connects to the server at `path` as `name` and joins the queue it makes.
///
/// # Errors
///
/// - [`Error::Io`] if there is no server at `path`, or if the accept queue of
///   the server is full (`EAGAIN` on Linux).
/// - [`Error::ReplyTimeout`] if the reply does not come within 50 ms. This time
///   includes the wait for the server's next poll and its `serve`.
/// - The reason if the server rejects the client, or [`Error::Closed`] if it
///   gives none.
/// - [`Error::BadReply`], [`Error::BadFds`], [`Error::BadMap`] or
///   [`Error::BadQueue`] if the server breaks the protocol.
///
/// # Safety
///
/// - The server must be a [`Server`] of this crate.
/// - `T` must hold no pointer or reference: it is not valid in the server.
pub unsafe fn connect<T>(
    path: &Path,
    name: FixedStr<NAME_LEN>,
) -> Result<(Conn, Producer<T, ShmemRw>), Error>
where
    T: Copy + TypeHash,
{
    unsafe { logon(os::connect(path)?, name) }
}

/// Sends the logon on `stream` and joins the queue of the reply.
///
/// # Safety
///
/// See [`connect`].
unsafe fn logon<T>(
    mut stream: UnixStream,
    name: FixedStr<NAME_LEN>,
) -> Result<(Conn, Producer<T, ShmemRw>), Error>
where
    T: Copy + TypeHash,
{
    // Send the logon.
    let mut logon = [0; LOGON_LEN];
    logon[..size_of::<u64>()].copy_from_slice(&broadcast_fixed::hash::<T>().to_le_bytes());
    logon[size_of::<u64>()..][..name.len()].copy_from_slice(name.as_bytes());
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
                    return Err(Error::ReplyTimeout);
                }
                let mut fd =
                    libc::pollfd { fd: stream.as_raw_fd(), events: libc::POLLIN, revents: 0 };
                let timeout = left.as_micros().div_ceil(1000) as libc::c_int;
                match Errno::result(unsafe { libc::poll(&raw mut fd, 1, timeout) }) {
                    Ok(_) | Err(Errno::EINTR) => {}
                    Err(err) => return Err(Error::Io(err.into())),
                }
            }
            Err(Errno::EINTR) => {}
            // The server closed with the logon unread and sent no reply.
            Err(Errno::ECONNRESET) => return Err(Error::Closed),
            Err(err) => return Err(Error::Io(err.into())),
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
        return Err(Error::Closed);
    }
    // The buffer fits the largest rights message, so a truncation means that
    // this process had no free fd for one.
    if msg.msg_flags & libc::MSG_CTRUNC != 0 {
        return Err(Error::Io(Errno::EMFILE.into()));
    }
    // An accept comes with one fd, a reject with none.
    let want = usize::from(byte[0] == REPLY_ACCEPT);
    if fds.len() != want {
        return Err(Error::BadFds);
    }
    match byte[0] {
        REPLY_ACCEPT => {}
        REPLY_FULL => return Err(Error::Full),
        REPLY_LOGON_TIMEOUT => return Err(Error::LogonTimeout),
        REPLY_BAD_LOGON => return Err(Error::BadLogon),
        REPLY_UNKNOWN_QUEUE => return Err(Error::UnknownQueue),
        REPLY_NAME_IN_USE => return Err(Error::NameInUse),
        code => return Err(Error::BadReply(code)),
    }
    let shmem = ShmemRw::join(fds.pop().unwrap()).map_err(Error::BadMap)?;
    let producer = unsafe { Producer::join(shmem) }.map_err(Error::BadQueue)?;

    Ok((Conn(stream), producer))
}

/// An error of a client.
#[derive(Debug)]
pub enum Error {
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
    /// The server does not serve this queue: the client and server versions
    /// differ.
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
    /// The fd from the server does not hold a valid queue.
    BadQueue(JoinError),
    /// The server sent data after the logon.
    UnexpectedData,
}

impl From<io::Error> for Error {
    fn from(err: io::Error) -> Self {
        Self::Io(err)
    }
}

impl Display for Error {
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
            Self::UnexpectedData => write!(f, "Server sent data after the logon"),
        }
    }
}

impl std::error::Error for Error {}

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
    /// - [`Error::UnexpectedData`] if the server sent data after the logon.
    /// - [`Error::Io`] if `recv` fails.
    pub fn is_closed(&self) -> Result<bool, Error> {
        match recv(self.0.as_raw_fd(), &mut [0], MsgFlags::MSG_PEEK | MsgFlags::MSG_DONTWAIT) {
            Ok(0) | Err(Errno::ECONNRESET) => Ok(true),
            Err(Errno::EAGAIN) => Ok(false),
            Ok(_) => Err(Error::UnexpectedData),
            Err(err) => Err(Error::Io(err.into())),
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
    Session(FixedStr<NAME_LEN>),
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
                    State::Session(_) => None,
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
                    let Some(Client { stream, state: State::Session(name) }) = entry else {
                        return None;
                    };
                    let close = match recv(
                        stream.as_raw_fd(),
                        &mut [0],
                        MsgFlags::MSG_PEEK | MsgFlags::MSG_DONTWAIT,
                    ) {
                        Err(Errno::EAGAIN) => return None,
                        Ok(0) | Err(Errno::ECONNRESET) => Close::Eof,
                        Ok(_) => Close::UnexpectedData,
                        Err(err) => panic!("recv failed; err={err}"),
                    };
                    let event = Event::Closed(*name, close);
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
    /// A client sent its logon. Serve it or reject it.
    Logon(Logon<'a>),
    /// The session of this name ended.
    Closed(FixedStr<NAME_LEN>, Close),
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

/// A client that waits for its queue. Serve it or reject it. A drop closes
/// it with no reply.
pub struct Logon<'a> {
    server: &'a mut Server,
    slot: usize,
    hash: u64,
    name: FixedStr<NAME_LEN>,
}

impl Logon<'_> {
    /// The [`broadcast_fixed::hash`] of the queue the client wants.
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

    /// Makes the client's queue of `T`, sends it and starts the session. Never
    /// blocks.
    ///
    /// # Errors
    ///
    /// If the client left.
    ///
    /// # Panics
    ///
    /// If the client wants a different queue.
    ///
    /// # Safety
    ///
    /// - The client must be a [`connect`] of this crate.
    /// - `T` must hold no pointer or reference: one from the client is not
    ///   valid here.
    pub unsafe fn serve<T>(self, capacity: usize, page: Page) -> io::Result<Consumer<T, ShmemRw>>
    where
        T: Copy + TypeHash,
    {
        const FD_LEN: u32 = RawFd::BITS / 8;

        assert_eq!(
            self.hash,
            broadcast_fixed::hash::<T>(),
            "queue hash mismatch; name={}",
            self.name
        );

        // Join the queue before the client can write to it.
        let (shmem, fd) = broadcast_fixed::create::<T>(capacity, page);
        let consumer = unsafe { Consumer::join(shmem) }.unwrap();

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
                .write_unaligned(fd.as_raw_fd());

            libc::sendmsg(
                client.stream.as_raw_fd(),
                &raw const msg,
                libc::MSG_DONTWAIT | libc::MSG_NOSIGNAL,
            )
        };
        if sent < 0 {
            return Err(io::Error::last_os_error());
        }
        client.state = State::Session(self.name);

        Ok(consumer)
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
    /// The caller does not serve the queue of [`Logon::hash`].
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
    use std::io::{IoSlice, Read, Write};
    use std::net::Shutdown;
    use std::os::unix::thread::JoinHandleExt;
    use std::path::PathBuf;

    use nix::sys::socket::{ControlMessage, sendmsg};
    use oc_queue::broadcast_fixed::ReadError;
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

    /// Returns a socket path in a new directory that the drop removes.
    fn socket() -> (TempDir, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("s");

        (dir, path)
    }

    /// Returns the logon bytes of a client named `NAME` that wants `Msg`.
    fn logon() -> [u8; LOGON_LEN] {
        let mut logon = [0; LOGON_LEN];
        logon[..size_of::<u64>()].copy_from_slice(&broadcast_fixed::hash::<Msg>().to_le_bytes());
        logon[size_of::<u64>()..][..NAME.len()].copy_from_slice(NAME.as_bytes());

        logon
    }

    /// Returns the next event, which must be a logon.
    fn accept(server: &mut Server) -> Logon<'_> {
        let Some(Event::Logon(logon)) = server.poll(WAIT) else {
            panic!("no logon");
        };

        logon
    }

    #[test]
    fn session() {
        let (_dir, path) = socket();
        let mut server = Server::bind(&path, LIMITS);

        std::thread::scope(|scope| {
            let client = scope.spawn(|| unsafe { connect::<Msg>(&path, NAME) }.unwrap());
            let logon = accept(&mut server);
            assert_eq!((logon.hash(), logon.name()), (broadcast_fixed::hash::<Msg>(), NAME));
            let mut consumer = unsafe { logon.serve::<Msg>(16, Page::Base) }.unwrap();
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
            assert!(matches!(server.poll(WAIT), Some(Event::Closed(NAME, Close::Eof))));
            assert!(matches!(consumer.try_read(), Err(ReadError::Closed)));
        });
    }

    #[test]
    fn server_exit() {
        let (_dir, path) = socket();
        let mut server = Server::bind(&path, LIMITS);

        std::thread::scope(|scope| {
            let client = scope.spawn(|| unsafe { connect::<Msg>(&path, NAME) }.unwrap());
            unsafe { accept(&mut server).serve::<Msg>(16, Page::Base) }.unwrap();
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
            let client = scope.spawn(|| unsafe { connect::<Msg>(&path, NAME) }.map(drop));
            drop(accept(&mut server));

            assert!(matches!(client.join().unwrap(), Err(Error::Closed)));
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
                let client = scope.spawn(|| unsafe { connect::<Msg>(&path, NAME) }.map(drop));
                accept(&mut server).reject(refusal);

                match (refusal, client.join().unwrap()) {
                    (Refusal::UnknownQueue, Err(Error::UnknownQueue))
                    | (Refusal::NameInUse, Err(Error::NameInUse)) => {}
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
            scope.spawn(|| unsafe { connect::<Msg>(&path, NAME) }.map(drop));
            let logon = accept(&mut server);

            let _ = unsafe { logon.serve::<u64>(16, Page::Base) };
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
        assert_eq!((logon.hash(), logon.name()), (broadcast_fixed::hash::<Msg>(), NAME));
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
        assert_eq!((logon.hash(), logon.name()), (broadcast_fixed::hash::<Msg>(), NAME));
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
            let client = scope.spawn(|| unsafe { connect::<Msg>(&path, NAME) }.map(drop));

            // The server drops the extra client with its logon unread.
            std::thread::sleep(Duration::from_millis(5));
            assert!(matches!(server.poll(WAIT), Some(Event::Rejected(Reject::Full))));

            assert!(matches!(client.join().unwrap(), Err(Error::Full)));
        });
    }

    #[test]
    fn reject_before_logon() {
        // The server sends its reject and closes before the client sends the
        // logon, so the send fails.
        let (client, mut server) = UnixStream::pair().unwrap();
        server.write_all(&[REPLY_FULL]).unwrap();
        drop(server);

        assert!(matches!(unsafe { super::logon::<Msg>(client, NAME) }.map(drop), Err(Error::Full)));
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
            move || unsafe { connect::<Msg>(&path, NAME) }.map(drop)
        });

        // Interrupt the client while it waits for its queue.
        std::thread::sleep(Duration::from_millis(10));
        unsafe { libc::pthread_kill(client.as_pthread_t(), libc::SIGUSR1) };
        std::thread::sleep(Duration::from_millis(10));

        let _ = unsafe { accept(&mut server).serve::<Msg>(16, Page::Base) };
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
            let res = unsafe { connect::<Msg>(&path, NAME) }.map(drop);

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
        assert!(matches!(res, Err(Error::ReplyTimeout)));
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
        std::thread::spawn(move || tx.send(unsafe { connect::<Msg>(&path, NAME) }.map(drop)));

        let res = match rx.recv_timeout(WAIT) {
            Ok(res) => res,
            // `Timeout` if `connect` blocks, `Disconnected` if it panics.
            Err(err) => panic!("no result from connect; err={err:?}"),
        };
        assert!(matches!(res, Err(Error::Io(err)) if err.raw_os_error() == Some(libc::EAGAIN)));
    }

    #[test]
    fn unexpected_data() {
        let (_dir, path) = socket();
        let mut server = Server::bind(&path, LIMITS);

        let mut client = UnixStream::connect(&path).unwrap();
        client.write_all(&logon()).unwrap();
        unsafe { accept(&mut server).serve::<Msg>(16, Page::Base) }.unwrap();

        client.write_all(&[0]).unwrap();
        assert!(matches!(server.poll(WAIT), Some(Event::Closed(NAME, Close::UnexpectedData))));
    }

    #[test]
    fn close_before_logon() {
        let (_dir, path) = socket();
        let mut server = Server::bind(&path, Limits { clients: 1, ..LIMITS });

        let mut first = UnixStream::connect(&path).unwrap();
        first.write_all(&logon()).unwrap();
        unsafe { accept(&mut server).serve::<Msg>(16, Page::Base) }.unwrap();

        // The first client leaves, then a second one connects.
        drop(first);
        let mut second = UnixStream::connect(&path).unwrap();
        second.write_all(&logon()).unwrap();

        // The close comes first, and the second client gets the free entry.
        assert!(matches!(server.poll(WAIT), Some(Event::Closed(NAME, Close::Eof))));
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
                let client = scope.spawn(|| unsafe { connect::<Msg>(&path, NAME) }.map(drop));
                let _server = reply(&listener, REPLY_ACCEPT, fds);

                assert!(matches!(client.join().unwrap(), Err(Error::BadFds)));
            });
        }
    }

    #[test]
    fn reject_with_fd() {
        let (_dir, path) = socket();
        let listener = UnixListener::bind(&path).unwrap();
        let (_, fd) = ShmemRw::create(1, Page::Base);

        std::thread::scope(|scope| {
            let client = scope.spawn(|| unsafe { connect::<Msg>(&path, NAME) }.map(drop));
            let _server = reply(&listener, REPLY_FULL, &[fd.as_raw_fd()]);

            assert!(matches!(client.join().unwrap(), Err(Error::BadFds)));
        });
    }

    #[test]
    fn empty_queue_fd() {
        let (_dir, path) = socket();
        let listener = UnixListener::bind(&path).unwrap();
        let file = tempfile::tempfile().unwrap();

        std::thread::scope(|scope| {
            let client = scope.spawn(|| unsafe { connect::<Msg>(&path, NAME) }.map(drop));
            let _server = reply(&listener, REPLY_ACCEPT, &[file.as_raw_fd()]);

            assert!(matches!(client.join().unwrap(), Err(Error::BadMap(_))));
        });
    }

    #[test]
    fn bad_reply() {
        let (_dir, path) = socket();
        let listener = UnixListener::bind(&path).unwrap();

        std::thread::scope(|scope| {
            let client = scope.spawn(|| unsafe { connect::<Msg>(&path, NAME) }.map(drop));
            let _server = reply(&listener, 200, &[]);

            assert!(matches!(client.join().unwrap(), Err(Error::BadReply(200))));
        });
    }

    #[test]
    fn bad_queue() {
        let (_dir, path) = socket();
        let listener = UnixListener::bind(&path).unwrap();
        // A zeroed region has capacity 0.
        let (_, fd) = ShmemRw::create(1, Page::Base);

        std::thread::scope(|scope| {
            let client = scope.spawn(|| unsafe { connect::<Msg>(&path, NAME) }.map(drop));
            let _server = reply(&listener, REPLY_ACCEPT, &[fd.as_raw_fd()]);

            assert!(matches!(client.join().unwrap(), Err(Error::BadQueue(JoinError::Capacity(0)))));
        });
    }

    #[test]
    fn server_sends_data() {
        let (_dir, path) = socket();
        let listener = UnixListener::bind(&path).unwrap();
        let (_shmem, fd) = broadcast_fixed::create::<Msg>(16, Page::Base);

        std::thread::scope(|scope| {
            let client = scope.spawn(|| unsafe { connect::<Msg>(&path, NAME) }.unwrap());
            let mut server = reply(&listener, REPLY_ACCEPT, &[fd.as_raw_fd()]);
            let (conn, _producer) = client.join().unwrap();

            server.write_all(&[0]).unwrap();

            assert!(matches!(conn.is_closed(), Err(Error::UnexpectedData)));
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
}
