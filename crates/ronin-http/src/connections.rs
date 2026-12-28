//! The connections of the HTTP API (request limits plan Q6).
//!
//! [`Listener`] takes at most [`Limits::per_client`] connections from one
//! address at once. The next one is answered with the reference's 429 as soon
//! as it is open and closed again (recorded: `docs/protocol/http-api.md`,
//! "Limits").
//!
//! A connection that has bytes to send and can send none for
//! [`Limits::write_timeout`] is closed, and with it goes what it holds: its
//! answer's memory, its place, an event stream's subscription. One that has
//! nothing to send, such as a blocking query, an idle event stream or a kept
//! connection, may stay for ever, as long as its client is there: TCP keepalive
//! ends the connection of one that vanished, which would keep its place.
//!
//! How slow may a client read? Tokio writes again only once the kernel says that
//! the socket is writable, and that waits until much of its send buffer is free:
//! over loopback a client had to read 1 MiB in each timeout to go on, 512 KiB
//! was too slow. So before a connection is closed, a write is tried without
//! asking. With that 128 KiB in each timeout are enough, 4.4 KB/s for 30 s, and
//! 64 KiB are not: the client's own kernel makes no room known for less. With a
//! small receive buffer (8 KiB) 16 KiB were enough.

use std::collections::HashMap;
use std::io::{self, IoSlice, Write as _};
use std::net::{IpAddr, SocketAddr};
use std::os::fd::AsFd as _;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll, ready};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::Sleep;

/// [`Limits::per_client`] when the configuration does not say (agent
/// configuration docs, `limits.http_max_conns_per_client`).
pub const MAX_CONNS_PER_CLIENT: usize = 100;

/// [`Limits::write_timeout`] of an agent (provisional, not in the reference).
pub const WRITE_TIMEOUT: Duration = Duration::from_secs(30);

/// How long a connection is idle before TCP asks whether its client is still
/// there (provisional; as on the RPC port).
const KEEPALIVE_IDLE: Duration = Duration::from_secs(30);

/// What a connection over the limit is sent (recorded).
const TOO_MANY: &[u8] = b"HTTP/1.1 429 Too Many Requests\r\n\
    Content-Type: text/plain\r\n\
    Content-Length: 81\r\n\
    Connection: close\r\n\
    \r\n\
    Your IP is issuing too many concurrent connections, please rate limit your calls\n";

/// The limits of the connections (module docs).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// The most connections from one address at once; 0 for no limit.
    pub per_client: usize,
    /// How long a connection may have bytes to send and send none.
    pub write_timeout: Duration,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            per_client: MAX_CONNS_PER_CLIENT,
            write_timeout: WRITE_TIMEOUT,
        }
    }
}

/// The open connections of each address.
type Counts = Arc<Mutex<HashMap<IpAddr, usize>>>;

/// A listener within [`Limits`] (module docs).
#[derive(Debug)]
pub(crate) struct Listener {
    inner: TcpListener,
    limits: Limits,
    counts: Counts,
}

impl Listener {
    pub(crate) fn new(listener: TcpListener, limits: Limits) -> Self {
        Self {
            inner: listener,
            limits,
            counts: Counts::default(),
        }
    }

    /// A place for one more connection from `addr`, if there is one.
    fn place(&self, addr: SocketAddr) -> Option<Place> {
        // An IPv4 client of a listener on `::` counts as itself.
        let ip = addr.ip().to_canonical();
        let mut counts = self.counts.lock().unwrap_or_else(PoisonError::into_inner);
        let count = counts.entry(ip).or_default();
        if self.limits.per_client > 0 && *count >= self.limits.per_client {
            return None;
        }
        *count += 1;
        let counts = Arc::clone(&self.counts);
        Some(Place { ip, counts })
    }
}

impl axum::serve::Listener for Listener {
    type Io = Connection;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            let (io, addr) = axum::serve::Listener::accept(&mut self.inner).await;
            let Some(place) = self.place(addr) else {
                refuse(io);
                continue;
            };
            // As Go's net/http has it: a small chunk of a stream leaves at
            // once. A socket that refuses an option still works.
            let _ = io.set_nodelay(true);
            let keepalive = socket2::TcpKeepalive::new().with_time(KEEPALIVE_IDLE);
            let _ = socket2::SockRef::from(&io).set_tcp_keepalive(&keepalive);
            let connection = Connection {
                io,
                write_timeout: self.limits.write_timeout,
                stalled: None,
                _place: place,
            };
            return (connection, addr);
        }
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        self.inner.local_addr()
    }
}

/// Answers [`TOO_MANY`] and closes `io`. The send buffer of a new connection
/// has room for it, so this does not wait; a client that is gone gets none.
fn refuse(io: TcpStream) {
    let _ = io.into_std().and_then(|mut io| io.write_all(TOO_MANY));
}

/// One of an address's connections, until it is dropped.
#[derive(Debug)]
struct Place {
    ip: IpAddr,
    counts: Counts,
}

impl Drop for Place {
    fn drop(&mut self) {
        let mut counts = self.counts.lock().unwrap_or_else(PoisonError::into_inner);
        let count = counts.entry(self.ip).or_insert(1);
        *count -= 1;
        if *count == 0 {
            counts.remove(&self.ip);
        }
    }
}

/// A client's connection (module docs).
#[derive(Debug)]
pub(crate) struct Connection {
    io: TcpStream,
    write_timeout: Duration,
    /// Since the client takes no bytes: when that has lasted too long.
    stalled: Option<Pin<Box<Sleep>>>,
    _place: Place,
}

impl Connection {
    /// `written`, or what comes of a stalled write of `bufs` once it has
    /// waited [`Limits::write_timeout`].
    fn unless_stalled(
        &mut self,
        cx: &mut Context<'_>,
        written: Poll<io::Result<usize>>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        if written.is_ready() {
            self.stalled = None;
            return written;
        }
        let timeout = self.write_timeout;
        let stalled = self
            .stalled
            .get_or_insert_with(|| Box::pin(tokio::time::sleep(timeout)));
        ready!(stalled.as_mut().poll(cx));
        self.stalled = None;
        // Past tokio, for a slow reader (module docs). Any error closes the
        // connection, `WouldBlock` too.
        let io = self.io.as_fd().try_clone_to_owned()?;
        Poll::Ready(std::net::TcpStream::from(io).write_vectored(bufs))
    }
}

impl AsyncRead for Connection {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_read(cx, buf)
    }
}

impl AsyncWrite for Connection {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.poll_write_vectored(cx, &[IoSlice::new(buf)])
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let written = Pin::new(&mut self.io).poll_write_vectored(cx, bufs);
        self.unless_stalled(cx, written, bufs)
    }

    /// So hyper hands on a body as it is, without a copy.
    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)] // test-only

    use axum::serve::Listener as _;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    use super::*;

    // req: API-001 (request limits Q6: an address without a connection is
    // forgotten, and a connection writes one buffer as well as several)
    #[tokio::test]
    async fn a_connection_has_its_place_until_it_ends() {
        let inner = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = inner.local_addr().unwrap();
        let mut listener = Listener::new(inner, Limits::default());
        assert_eq!(listener.local_addr().unwrap(), addr);
        let counts = Arc::clone(&listener.counts);
        let mut clients = Vec::new();
        let mut open = Vec::new();
        for _ in 0..2 {
            clients.push(TcpStream::connect(addr).await.unwrap());
            open.push(listener.accept().await.0);
        }
        let count = || counts.lock().unwrap().get(&addr.ip()).copied();
        assert_eq!(count(), Some(2));
        // A client that vanishes is noticed, so its place comes back.
        for connection in &open {
            let socket = socket2::SockRef::from(&connection.io);
            assert!(socket.keepalive().unwrap());
            assert_eq!(socket.tcp_keepalive_time().unwrap(), KEEPALIVE_IDLE);
        }
        assert!(open.iter().all(AsyncWrite::is_write_vectored));
        let mut last = open.pop().unwrap();
        last.write_all(b"one").await.unwrap();
        last.flush().await.unwrap();
        last.shutdown().await.unwrap();
        let mut got = Vec::new();
        clients.pop().unwrap().read_to_end(&mut got).await.unwrap();
        assert_eq!(got, b"one");
        drop(last);
        assert_eq!(count(), Some(1));
        drop(open);
        assert_eq!(count(), None);
    }
}
