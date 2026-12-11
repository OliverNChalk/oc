//! Queues between processes over a Unix socket. Linux, and macOS for
//! development.
//!
//! A client [`connect`]s and sends the hash of the queue it wants and its
//! name. The [`Server`] makes the queue in shared memory and sends back the
//! fd. A closed connection ends the session.
//!
//! The server holds its clients in a table of fixed size and reports each
//! change as an [`Event`]. On Linux, it does not allocate after
//! [`Server::bind`].

use std::io::{Error, ErrorKind, IoSliceMut, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::Path;
use std::time::{Duration, Instant};

use nix::errno::Errno;
use nix::sys::socket::{ControlMessageOwned, MsgFlags, recv, recvmsg};
use nix::{cmsg_space, libc};
use oc_fixed_str::FixedStr;
use oc_queue::broadcast_fixed::{self, Consumer, Producer};
use oc_shmem::{Page, Shmem};
use oc_type_hash::TypeHash;

#[cfg_attr(target_os = "linux", path = "linux.rs")]
#[cfg_attr(target_os = "macos", path = "macos.rs")]
mod os;

/// Longest client name in bytes.
pub const NAME_LEN: usize = 32;
/// The queue hash, then the name padded with zeros.
const LOGON_LEN: usize = size_of::<u64>() + NAME_LEN;
/// Longest wait of a client for the server during the logon.
const TIMEOUT: Duration = Duration::from_millis(50);

/// Connects to the server at `path` as `name` and joins the queue it makes.
///
/// # Errors
///
/// - If there is no server at `path`.
/// - [`ErrorKind::ConnectionAborted`] if the server rejects the logon.
/// - [`ErrorKind::WouldBlock`] if the queue does not come within 50 ms. This
///   time includes the wait for the server's next poll and its `serve`.
///
/// # Safety
///
/// - The server must be a [`Server`] of this crate.
/// - `T` must hold no pointer or reference: it is not valid in the server.
pub unsafe fn connect<T>(
    path: &Path,
    name: FixedStr<NAME_LEN>,
) -> std::io::Result<(Conn, Producer<T, Shmem>)>
where
    T: Copy + TypeHash,
{
    // The server can drop the client before or after it reads the logon.
    let rejected = || Error::new(ErrorKind::ConnectionAborted, "logon rejected");

    let mut stream = UnixStream::connect(path)?;
    stream.set_read_timeout(Some(TIMEOUT)).unwrap();
    stream.set_write_timeout(Some(TIMEOUT)).unwrap();

    // Send the logon.
    let mut logon = [0; LOGON_LEN];
    logon[..size_of::<u64>()].copy_from_slice(&broadcast_fixed::hash::<T>().to_le_bytes());
    logon[size_of::<u64>()..][..name.len()].copy_from_slice(name.as_bytes());
    match stream.write_all(&logon) {
        Err(err) if err.kind() == ErrorKind::BrokenPipe => return Err(rejected()),
        res => res?,
    }

    // Receive the queue.
    let mut byte = [0];
    let mut iov = [IoSliceMut::new(&mut byte)];
    let mut cmsgs = cmsg_space!(RawFd);
    let msg = loop {
        match recvmsg::<()>(stream.as_raw_fd(), &mut iov, Some(&mut cmsgs), os::RECV_FLAGS) {
            // A signal came in; wait again.
            Err(Errno::EINTR) => {}
            Err(Errno::ECONNRESET) => return Err(rejected()),
            res => break res?,
        }
    };
    let Some(ControlMessageOwned::ScmRights(fds)) = msg.cmsgs()?.next() else {
        return Err(rejected());
    };
    let [fd] = fds[..] else {
        panic!("expected one fd; fds={fds:?}");
    };
    let producer = unsafe { Producer::join(Shmem::join(OwnedFd::from_raw_fd(fd))) }.unwrap();

    Ok((Conn(stream), producer))
}

/// The client's side of a session. Drop it to end the session.
pub struct Conn(UnixStream);

impl Conn {
    /// Returns true if the server ended the session. Never blocks.
    ///
    /// # Panics
    ///
    /// If the server sent data after the logon.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        match recv(self.0.as_raw_fd(), &mut [0], MsgFlags::MSG_PEEK | MsgFlags::MSG_DONTWAIT) {
            Ok(0) | Err(Errno::ECONNRESET) => true,
            Err(Errno::EAGAIN) => false,
            res => panic!("unexpected recv result; res={res:?}"),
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
    /// No logon yet; the server drops the client at this deadline.
    Pending(Instant),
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
                    State::Pending(deadline) => Some(deadline),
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
                        return Some(Event::Rejected(Reject::Full));
                    };
                    self.poller.add(&stream);
                    *entry =
                        Some(Client { stream, state: State::Pending(now + self.logon_timeout) });
                }
                if ended.is_some() {
                    return ended;
                }

                // Read the first logon that has arrived.
                for slot in 0..self.clients.len() {
                    let Some(Client { stream, state: State::Pending(deadline) }) =
                        &self.clients[slot]
                    else {
                        continue;
                    };
                    let mut logon = [0; LOGON_LEN];
                    let reject = match recv(stream.as_raw_fd(), &mut logon, MsgFlags::MSG_DONTWAIT)
                    {
                        Err(Errno::EAGAIN) if now < *deadline => continue,
                        Err(Errno::EAGAIN) => Reject::LogonTimeout,
                        Ok(LOGON_LEN) => {
                            let (hash, name) = logon.split_at(size_of::<u64>());
                            let name = name.split(|byte| *byte == 0).next().unwrap();
                            match str::from_utf8(name) {
                                Ok(name) => {
                                    return Some(Event::Logon(Logon {
                                        hash: u64::from_le_bytes(hash.try_into().unwrap()),
                                        name: FixedStr::new(name),
                                        slot,
                                        server: self,
                                    }));
                                }
                                Err(_) => Reject::BadLogon,
                            }
                        }
                        Ok(_) | Err(Errno::ECONNRESET) => Reject::BadLogon,
                        Err(err) => panic!("recv failed; err={err}"),
                    };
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
    /// A client sent its logon. Serve it, or drop it to reject the client.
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
    /// The logon was short or its name was not UTF-8, or the client left
    /// before its logon.
    BadLogon,
}

/// A client that waits for its queue. Drop it to reject the client.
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
    /// a caller that needs this must drop a logon whose name is in use.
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
    pub unsafe fn serve<T>(self, capacity: usize, page: Page) -> std::io::Result<Consumer<T, Shmem>>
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
        let byte = [0u8];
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
            return Err(Error::last_os_error());
        }
        client.state = State::Session(self.name);

        Ok(consumer)
    }
}

impl Drop for Logon<'_> {
    fn drop(&mut self) {
        // A client that got no session is rejected.
        let entry = &mut self.server.clients[self.slot];
        if matches!(entry, Some(Client { state: State::Pending(_), .. })) {
            *entry = None;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::Read;
    use std::os::unix::thread::JoinHandleExt;
    use std::path::PathBuf;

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
            assert!(!conn.is_closed());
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

            assert!(conn.is_closed());
        });
    }

    #[test]
    fn rejected() {
        let (_dir, path) = socket();
        let mut server = Server::bind(&path, LIMITS);

        std::thread::scope(|scope| {
            let client = scope.spawn(|| unsafe { connect::<Msg>(&path, NAME) }.map(drop));
            drop(accept(&mut server));

            assert_eq!(client.join().unwrap().unwrap_err().kind(), ErrorKind::ConnectionAborted);
        });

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

        // The server dropped the client.
        assert_eq!(client.read(&mut [0]).unwrap(), 0);
    }

    #[test]
    fn bad_logon() {
        let (_dir, path) = socket();
        let mut server = Server::bind(&path, LIMITS);

        let mut client = UnixStream::connect(&path).unwrap();
        client.write_all(&logon()[1..]).unwrap();
        assert!(matches!(server.poll(WAIT), Some(Event::Rejected(Reject::BadLogon))));

        // The server dropped the client.
        assert_eq!(client.read(&mut [0]).unwrap(), 0);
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

        // The server dropped the extra client.
        assert_eq!(extra.read(&mut [0]).unwrap(), 0);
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

            assert_eq!(client.join().unwrap().unwrap_err().kind(), ErrorKind::ConnectionAborted);
        });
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

    #[test]
    fn bind_keeps_a_file() {
        let (_dir, path) = socket();
        std::fs::write(&path, "key").unwrap();

        // A path that exists is an error, and the file is not touched.
        assert!(std::panic::catch_unwind(|| Server::bind(&path, LIMITS)).is_err());
        assert_eq!(std::fs::read_to_string(&path).unwrap(), "key");
    }
}
