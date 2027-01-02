//! RPC transport: the server RPC port's preamble bytes, on `kiyome-rpc`
//! (`docs/protocol/rpc.md` §1; spec 04 §4).
//!
//! ronin routes [`RAFT_BYTE`], its own, and [`SESSION_BYTE`], the observed
//! multiplexed session, whose streams each start with [`STREAM_BYTE`]. It
//! serves what a Go client calls ([`METHOD_PING`], [`METHOD_REGISTER`],
//! [`METHOD_UPDATE_STATUS`], [`METHOD_UPDATE_ALLOC`], [`METHOD_GET_CLIENT_ALLOCS`],
//! [`METHOD_GET_ALLOCS`], [`METHOD_GET_ALLOC`], [`METHOD_GET_NODE`],
//! [`METHOD_SIGN_IDENTITIES`]) and ronin-internal methods ([`METHOD_HTTP`],
//! [`METHOD_NODE`], [`METHOD_ELECT`], [`METHOD_ARCHIVE`], [`METHOD_STAGE`],
//! [`METHOD_RESTORE`], [`METHOD_INDEX`], [`METHOD_BOOTSTRAP`]; WIRE-004, ADR-0017);
//! every other byte is refused.

use std::collections::HashMap;
use std::io;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use kiyome_raft::network::Connector;
use kiyome_rpc::{
    Action, BoxIo, CallError, DispatchTable, ErrorReply, PoolConfig, Preamble, ReadError,
    SessionConfig, StreamByte, TokioNet, dial,
};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, ReadBuf};

/// The preamble byte of a Raft connection between ronin servers. It is
/// ronin-internal (WIRE-005, ADR-0017): Nomad servers do not speak it.
pub const RAFT_BYTE: u8 = 0x52;

/// The preamble byte of a multiplexed msgpack-RPC session (`rpc.md` §1).
pub const SESSION_BYTE: u8 = 0x06;

/// The first byte of every stream of a session, written once by whoever opens
/// the stream: msgpack-RPC (`rpc.md` §2).
pub const STREAM_BYTE: u8 = 0x01;

/// The largest msgpack value a session reads: a forwarded request or its
/// answer, whole.
pub const MAX_VALUE: usize = 16 << 20;

/// Asks a server whether it answers: any body → an empty map (`rpc.md` §4).
pub const METHOD_PING: &str = "Status.Ping";

/// Registers a client's node: `NodeRegisterRequest` → `NodeUpdateResponse`
/// (`rpc.md` §4).
pub const METHOD_REGISTER: &str = "Node.Register";

/// A client heartbeats, with the status of its node.
pub const METHOD_UPDATE_STATUS: &str = "Node.UpdateStatus";

/// Waits for a change to the allocations of a client's node:
/// `NodeSpecificRequest` → `NodeClientAllocsResponse`.
pub const METHOD_GET_CLIENT_ALLOCS: &str = "Node.GetClientAllocs";

/// Fetches allocations of a client's node, whole: `AllocsGetRequest` →
/// `AllocsGetResponse`.
pub const METHOD_GET_ALLOCS: &str = "Alloc.GetAllocs";

/// Waits for a change to one allocation, which one of the client's node may
/// replace: `AllocGetRequest` → `AllocGetResponse`.
pub const METHOD_GET_ALLOC: &str = "Alloc.GetAlloc";

/// Fetches the node of such an allocation: `NodeSpecificRequest` →
/// `NodeGetResponse`.
pub const METHOD_GET_NODE: &str = "Node.GetNode";

/// Signs identities of the tasks of a client's node:
/// `AllocSignIdentitiesRequest` → `AllocSignIdentitiesResponse`.
pub const METHOD_SIGN_IDENTITIES: &str = "Alloc.SignIdentities";

/// A client reports what became of its node's allocations:
/// `AllocUpdateRequest` → `GenericResponse`.
pub const METHOD_UPDATE_ALLOC: &str = "Node.UpdateAlloc";

/// Passes what a client called for its node on to the leader: [`NodeRequest`]
/// → the answer of its method (ronin-internal).
pub const METHOD_NODE: &str = "Ronin.Node";

/// Forwards an HTTP request to the leader: [`HttpRequest`] →
/// [`HttpResponse`] (ronin-internal).
pub const METHOD_HTTP: &str = "Ronin.Http";

/// Asks a server to start an election: [`ElectRequest`] → `()`
/// (ronin-internal).
pub const METHOD_ELECT: &str = "Ronin.Elect";

/// Reads a part of a restore's archive: [`ArchiveRequest`] → [`ArchivePart`]
/// (ronin-internal).
pub const METHOD_ARCHIVE: &str = "Ronin.Archive";

/// Has a server take a restore's archive from another one: [`StageRequest`]
/// → `()` once it holds it (ronin-internal).
pub const METHOD_STAGE: &str = "Ronin.Stage";

/// Has the leader restore an archive that the asking server took:
/// [`RestoreRequest`] → the restore's state index, `u64` (ronin-internal).
pub const METHOD_RESTORE: &str = "Ronin.Restore";

/// Asks the leader how far its state is: [`IndexRequest`] → the state's index,
/// `u64`, once a majority confirmed its lead (ronin-internal).
pub const METHOD_INDEX: &str = "Ronin.Index";

/// Asks a server whether the asking one may bootstrap a Raft group with it:
/// [`BootstrapRequest`] → `()` if it may (ronin-internal).
pub const METHOD_BOOTSTRAP: &str = "Ronin.Bootstrap";

/// A forwarded request or its answer over [`MAX_VALUE`] (provisional).
pub const ERR_TOO_LARGE: &str = "forwarded request exceeds 16 MiB";
/// No answer from the leader in time (provisional).
pub const ERR_TIMED_OUT: &str = "forwarding to the leader timed out";

/// Why a forwarded call failed, as its 500 says it.
#[must_use]
pub fn forward_error(e: CallError) -> String {
    match e {
        CallError::Timeout => ERR_TIMED_OUT.to_owned(),
        CallError::Read(ReadError::TooLarge { .. }) => ERR_TOO_LARGE.to_owned(),
        e => e.to_string(),
    }
}

/// What a connection on the RPC port is served as.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Route {
    /// One Raft request and its response (`kiyome_raft::network::serve`).
    Raft,
    /// A msgpack-RPC session (`kiyome_rpc::serve_session`).
    Session,
}

/// The RPC port's table: [`RAFT_BYTE`] is [`Route::Raft`],
/// [`SESSION_BYTE`] is [`Route::Session`], every other byte is unknown and
/// closed; so is [`RAFT_BYTE`] without `raft`.
#[must_use]
pub fn dispatch_table(raft: bool) -> DispatchTable<Route> {
    let table = DispatchTable::new().byte(SESSION_BYTE, Action::Serve(Route::Session));
    if raft {
        table.byte(RAFT_BYTE, Action::Serve(Route::Raft))
    } else {
        table
    }
}

/// The answer to a method a session does not serve.
#[must_use]
pub fn unknown_method(name: &str) -> ErrorReply {
    format!("unknown method {name}").into()
}

/// An HTTP request a server forwards to its leader ([`METHOD_HTTP`]). One
/// without `leader`, as a ronin from before 2026-12-24 sends it, does not
/// decode.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HttpRequest {
    /// `GET`, `PUT`, ….
    pub method: String,
    /// The path and the query, as the client sent them.
    pub path_and_query: String,
    /// The headers, in order; a repeated header repeats.
    pub headers: Vec<(String, String)>,
    /// The body.
    #[serde(with = "raw")]
    pub body: Vec<u8>,
    /// The Raft node ID of the leader it is for.
    pub leader: u64,
    /// The sender's Raft group ID; `None` while it knows none.
    pub group: Option<[u8; GROUP_LEN]>,
}

/// What a client called for its node, passed on to the leader
/// ([`METHOD_NODE`]). The body holds the node's secret, so there is no `Debug`.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NodeRequest {
    /// The Raft node ID of the leader it is for.
    pub leader: u64,
    /// The sender's Raft group ID; `None` while it knows none.
    pub group: Option<[u8; GROUP_LEN]>,
    /// What the client called.
    pub method: String,
    /// The request, as the client sent it.
    #[serde(with = "raw")]
    pub body: Vec<u8>,
}

/// The leader's answer to an [`HttpRequest`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HttpResponse {
    /// The status code.
    pub status: u16,
    /// The headers, in order.
    pub headers: Vec<(String, String)>,
    /// The body.
    #[serde(with = "raw")]
    pub body: Vec<u8>,
}

/// Asks a server to start an election ([`METHOD_ELECT`]). The empty body of a
/// ronin from before 2026-12-26 does not decode.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ElectRequest {
    /// The Raft node ID of the server it is for.
    pub node: u64,
    /// The sender's Raft group ID; `None` while it knows none.
    pub group: Option<[u8; GROUP_LEN]>,
}

/// A snapshot archive by its content: the bytes as they were sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ArchiveId {
    /// The SHA-256 of all its bytes.
    pub sha256: [u8; 32],
    /// How many bytes it has.
    pub size: u64,
}

/// Asks any server of a group for a part of an archive ([`METHOD_ARCHIVE`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ArchiveRequest {
    /// The sender's Raft group ID; `None` while it knows none.
    pub group: Option<[u8; GROUP_LEN]>,
    /// The archive's [`ArchiveId::sha256`].
    pub sha256: [u8; 32],
    /// Where the part starts.
    pub offset: u64,
}

/// The answer to an [`ArchiveRequest`]: the bytes from its offset, as many as
/// the server gives at once; none from the archive's end on.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ArchivePart(#[serde(with = "raw")] pub Vec<u8>);

/// Asks a server to take an archive ([`METHOD_STAGE`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StageRequest {
    /// The Raft node ID of the server it is for.
    pub node: u64,
    /// The sender's Raft group ID; `None` while it knows none.
    pub group: Option<[u8; GROUP_LEN]>,
    /// The archive to take.
    pub archive: ArchiveId,
    /// The RPC address of a server that holds it.
    pub from: String,
}

/// Asks the leader to restore an archive ([`METHOD_RESTORE`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RestoreRequest {
    /// The Raft node ID of the leader it is for.
    pub node: u64,
    /// The sender's Raft group ID; `None` while it knows none.
    pub group: Option<[u8; GROUP_LEN]>,
    /// The archive to restore.
    pub archive: ArchiveId,
    /// The RPC address of the sender, which holds it.
    pub from: String,
}

/// Asks the leader for its state's index ([`METHOD_INDEX`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexRequest {
    /// The Raft node ID of the leader it is for.
    pub node: u64,
    /// The sender's Raft group ID; `None` while it knows none.
    pub group: Option<[u8; GROUP_LEN]>,
}

/// Asks a server to be bootstrapped into a group ([`METHOD_BOOTSTRAP`]).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BootstrapRequest {
    /// The Raft node ID of the server it is for.
    pub node: u64,
    /// The Raft node ID of the server that asks.
    pub from: u64,
}

/// Bytes as one value of the format, not a list of integers. In msgpack a raw
/// value; in postcard the same bytes, but copied at once.
pub mod raw {
    use serde::{Deserializer, Serializer};

    /// Writes `bytes`.
    ///
    /// # Errors
    /// Those of the serializer.
    pub fn serialize<S: Serializer>(bytes: &[u8], s: S) -> Result<S::Ok, S::Error> {
        s.serialize_bytes(bytes)
    }

    /// Reads what [`serialize`] wrote.
    ///
    /// # Errors
    /// A value that is no bytes.
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
        struct Raw;
        impl serde::de::Visitor<'_> for Raw {
            type Value = Vec<u8>;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("bytes")
            }
            fn visit_bytes<E>(self, v: &[u8]) -> Result<Vec<u8>, E> {
                Ok(v.to_vec())
            }
        }
        d.deserialize_byte_buf(Raw)
    }
}

/// The most msgpack elements a session body decodes: far more than an HTTP
/// request's headers, far fewer than a 16 MiB value could announce.
const MAX_ELEMENTS: u64 = 1 << 16;

/// `value` as a session body (msgpack).
///
/// # Errors
/// Why it has no msgpack form.
pub fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>, String> {
    kiyome_codec::to_vec(value).map_err(|e| e.to_string())
}

/// A session body (msgpack) as `T`, within a bound on its elements.
///
/// # Errors
/// Why it is malformed, not a `T`, or has too many elements.
pub fn decode<T: DeserializeOwned>(body: &[u8]) -> Result<T, String> {
    let mut opts = kiyome_codec::Options::default();
    opts.max_elements = Some(MAX_ELEMENTS);
    kiyome_codec::from_slice_with(body, opts).map_err(|e| e.to_string())
}

/// When each peer last answered a Raft request, by its address (raft
/// operations plan Q10). Clones share one record.
#[derive(Clone, Debug, Default)]
pub struct Contacts(Arc<Mutex<HashMap<String, Instant>>>);

impl Contacts {
    /// Records that `addr` answered now.
    pub fn record(&self, addr: &str) {
        let mut seen = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        seen.insert(addr.to_owned(), Instant::now());
    }

    /// How long ago `addr` last answered; `None` if it never did.
    #[must_use]
    pub fn since(&self, addr: &str) -> Option<Duration> {
        let seen = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        seen.get(addr).map(Instant::elapsed)
    }
}

/// The length of a Raft group ID (raft safety plan Q1).
pub const GROUP_LEN: usize = 16;

/// A Raft group's ID as 32 lowercase hex digits.
#[must_use]
pub fn group_hex(id: &[u8; GROUP_LEN]) -> String {
    format!("{:032x}", u128::from_be_bytes(*id))
}

/// The ID that [`group_hex`] writes as `hex`; `None` for anything but 32
/// lowercase hex digits, and for all zeros, which mean no group.
#[must_use]
pub fn group_id(hex: &str) -> Option<[u8; GROUP_LEN]> {
    let id = u128::from_str_radix(hex, 16).ok()?.to_be_bytes();
    (id != [0; GROUP_LEN] && group_hex(&id) == hex).then_some(id)
}

/// This server's Raft group ID, once known: never overwritten, and forgotten
/// only if no such group was started (raft safety plan Q1, raft hardening plan
/// Q6, ronin-internal). Clones share it.
#[derive(Clone, Default, Debug)]
pub struct Group(Arc<Mutex<Option<[u8; GROUP_LEN]>>>);

impl Group {
    /// The ID; `None` while unknown.
    #[must_use]
    pub fn get(&self) -> Option<[u8; GROUP_LEN]> {
        *self.lock()
    }

    /// Sets the ID; true only if it was unknown.
    #[must_use]
    pub fn set(&self, id: [u8; GROUP_LEN]) -> bool {
        let mut known = self.lock();
        let unknown = known.is_none();
        known.get_or_insert(id);
        unknown
    }

    /// Forgets the ID: only for a founder that is certain that it started no
    /// group with it.
    pub fn clear(&self) {
        *self.lock() = None;
    }

    fn lock(&self) -> MutexGuard<'_, Option<[u8; GROUP_LEN]>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The ID as [`group_hex`]; `None` while unknown.
    #[must_use]
    pub fn hex(&self) -> Option<String> {
        self.get().as_ref().map(group_hex)
    }
}

/// What a session is served with: values up to [`MAX_VALUE`], and streams that
/// start with [`STREAM_BYTE`].
#[must_use]
pub fn session_config() -> SessionConfig {
    SessionConfig {
        max_value: MAX_VALUE,
        stream_byte: StreamByte::Required(STREAM_BYTE),
        ..SessionConfig::default()
    }
}

/// What a pool of sessions to other servers is made from: values up to
/// [`MAX_VALUE`], streams that start with [`STREAM_BYTE`], and calls of at most
/// `call_timeout`.
#[must_use]
pub fn pool_config(call_timeout: Duration) -> PoolConfig {
    PoolConfig {
        max_value: MAX_VALUE,
        call_timeout,
        stream_byte: Some(STREAM_BYTE),
        ..PoolConfig::new(Preamble {
            tls: None,
            byte: SESSION_BYTE,
        })
    }
}

/// Dials a peer's RPC port for one Raft request, behind [`RAFT_BYTE`] and
/// its [`Group`] (all zero while unknown), and records in its [`Contacts`]
/// when the response's first byte arrives.
#[derive(Clone, Debug)]
pub struct RpcConnector {
    /// For the connect and the preamble together.
    timeout: Duration,
    contacts: Contacts,
    group: Group,
}

impl Default for RpcConnector {
    /// A 5 s dial timeout, recording into a [`Contacts`] of its own, in a
    /// [`Group`] of its own.
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(5),
            contacts: Contacts::default(),
            group: Group::default(),
        }
    }
}

impl RpcConnector {
    /// This connector, recording into `contacts`.
    #[must_use]
    pub fn with_contacts(self, contacts: Contacts) -> Self {
        Self { contacts, ..self }
    }

    /// This connector, dialling as a member of `group`.
    #[must_use]
    pub fn with_group(self, group: Group) -> Self {
        Self { group, ..self }
    }
}

impl Connector for RpcConnector {
    type Stream = BoxIo;

    async fn connect(&self, addr: &str) -> io::Result<BoxIo> {
        let preamble = Preamble {
            tls: None,
            byte: RAFT_BYTE,
        };
        let mut io = dial(&TokioNet, addr, &preamble, self.timeout).await?;
        io.write_all(&self.group.get().unwrap_or_default()).await?;
        Ok(Box::new(Contacted {
            io,
            addr: Some((addr.to_owned(), self.contacts.clone())),
        }))
    }
}

/// A Raft stream that records its peer's contact on the first byte read.
struct Contacted {
    io: BoxIo,
    /// Taken by the first byte read.
    addr: Option<(String, Contacts)>,
}

impl AsyncRead for Contacted {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        let read = Pin::new(&mut self.io).poll_read(cx, buf);
        if buf.filled().len() > before
            && let Some((addr, contacts)) = self.addr.take()
        {
            contacts.record(&addr);
        }
        read
    }
}

impl AsyncWrite for Contacted {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write(cx, buf)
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

    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[test]
    fn the_dial_timeout_is_five_seconds() {
        assert_eq!(RpcConnector::default().timeout, Duration::from_secs(5));
    }

    /// What `connector` sends a peer for a Raft request `frame`.
    async fn dialled(connector: RpcConnector) -> Vec<u8> {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let mut stream = connector.connect(&addr).await.unwrap();
        stream.write_all(b"frame").await.unwrap();
        drop(stream);
        let (mut peer, _) = listener.accept().await.unwrap();
        let mut got = Vec::new();
        peer.read_to_end(&mut got).await.unwrap();
        got
    }

    // req: WIRE-005, RFT-002 (a Raft dial opens with ronin's own byte, then
    // the 16 bytes of its group, then the frame)
    #[tokio::test]
    async fn a_raft_dial_writes_the_group_after_the_raft_byte() {
        let group = Group::default();
        assert!(group.set([7; GROUP_LEN]));
        let got = dialled(RpcConnector::default().with_group(group)).await;
        assert_eq!(got, [&[RAFT_BYTE][..], &[7; GROUP_LEN], b"frame"].concat());
    }

    // req: WIRE-005, RFT-002 (a server that knows no group dials zeros)
    #[tokio::test]
    async fn an_unknown_group_dials_zeros() {
        let got = dialled(RpcConnector::default()).await;
        assert_eq!(got, [&[RAFT_BYTE][..], &[0; GROUP_LEN], b"frame"].concat());
    }

    // req: RFT-002 (a group is set once and never overwritten, until it is
    // forgotten; clones share it; its hex is 32 lowercase digits)
    #[test]
    fn a_group_is_set_once() {
        let group = Group::default();
        assert_eq!((group.get(), group.hex()), (None, None));
        let mut id = [0; GROUP_LEN];
        id[0] = 0xab;
        id[15] = 1;
        assert!(group.clone().set(id));
        assert!(!group.set([9; GROUP_LEN]));
        assert_eq!(group.get(), Some(id));
        let hex = group.hex().unwrap();
        assert_eq!(hex, "ab000000000000000000000000000001");
        assert_eq!(hex, group_hex(&id));
        assert_eq!(group_id(&hex), Some(id));
        for bad in ["", "x", &hex[1..], &hex.to_uppercase(), &"0".repeat(32)] {
            assert_eq!(group_id(bad), None, "{bad:?}");
        }
        group.clone().clear();
        assert_eq!(group.get(), None);
        assert!(group.set([9; GROUP_LEN]));
        assert_eq!(group.get(), Some([9; GROUP_LEN]));
    }

    /// What `io` gives within 5 s: a mutant that never writes fails, not
    /// hangs.
    async fn within<T>(io: impl Future<Output = io::Result<T>>) -> T {
        let done = tokio::time::timeout(Duration::from_secs(5), io).await;
        done.expect("within 5 s").unwrap()
    }

    // req: RFT-005 (the first byte of a Raft response records the peer's
    // contact; the request alone does not)
    #[tokio::test]
    async fn a_raft_response_records_contact() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let contacts = Contacts::default();
        let connector = RpcConnector::default().with_contacts(contacts.clone());
        let mut stream = connector.connect(&addr).await.unwrap();
        stream.write_all(b"request").await.unwrap();
        let (mut peer, _) = listener.accept().await.unwrap();
        let mut got = [0; 1 + GROUP_LEN + 7];
        within(peer.read_exact(&mut got)).await;
        // A read still waiting for the response records nothing.
        let mut answer = [0; 8];
        let waiting = tokio::time::timeout(Duration::from_millis(50), stream.read(&mut answer));
        assert!(waiting.await.is_err());
        assert_eq!(contacts.since(&addr), None);
        peer.write_all(b"response").await.unwrap();
        stream.read_exact(&mut answer).await.unwrap();
        let since = contacts.since(&addr).expect("in contact");
        assert!(since < Duration::from_secs(1), "{since:?}");
        assert_eq!(contacts.since("127.0.0.1:1"), None);
        // A later response moves the record forward.
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(contacts.since(&addr).unwrap() >= Duration::from_millis(20));
        contacts.record(&addr);
        assert!(contacts.since(&addr).unwrap() < Duration::from_millis(20));
        // The stream closes as the one it wraps.
        stream.shutdown().await.unwrap();
        assert_eq!(within(peer.read(&mut got)).await, 0);
    }

    // req: RFT-005 (the recording stream writes and flushes through the one
    // it wraps)
    #[tokio::test]
    async fn a_contacted_stream_flushes_through() {
        let (near, mut far) = tokio::io::duplex(64);
        let mut stream = Contacted {
            io: Box::new(tokio::io::BufWriter::new(near)),
            addr: None,
        };
        stream.write_all(b"frame").await.unwrap();
        stream.flush().await.unwrap();
        let mut got = [0; 5];
        within(far.read_exact(&mut got)).await;
        assert_eq!(&got, b"frame");
    }

    // req: WIRE-004 (a forwarded request and its answer cross a session as
    // msgpack, bodies as one raw value)
    #[test]
    fn forwarded_requests_and_answers_round_trip() {
        let req = HttpRequest {
            method: "PUT".into(),
            path_and_query: "/v1/jobs?pretty".into(),
            headers: vec![("a".into(), "1".into()), ("a".into(), "2".into())],
            body: b"{}".to_vec(),
            leader: u64::MAX,
            group: Some([0xab; GROUP_LEN]),
        };
        let bytes = encode(&req).unwrap();
        assert_eq!(&bytes[1..9], b"\xa4body\xa2{}", "{bytes:x?}");
        assert_eq!(decode::<HttpRequest>(&bytes).unwrap(), req);
        let resp = HttpResponse {
            status: 500,
            headers: vec![("b".into(), "c".into())],
            body: vec![0xff; 300],
        };
        assert_eq!(
            decode::<HttpResponse>(&encode(&resp).unwrap()).unwrap(),
            resp
        );
        assert!(decode::<HttpResponse>(&encode(&req).unwrap()).is_err());
        let not_bytes = encode(&std::collections::BTreeMap::from([("body", 1_u8)])).unwrap();
        let err = decode::<HttpResponse>(&not_bytes).unwrap_err();
        assert!(err.contains("expected bytes"), "{err}");
        assert_eq!(
            encode(&u128::MAX).unwrap_err(),
            "u128 does not fit in msgpack"
        );
    }

    // req: WIRE-004 (raft restore Q6: a part of an archive is larger than what
    // a pool takes by default, and handing one over takes longer)
    #[test]
    fn a_pool_takes_what_ronin_sends() {
        let cfg = pool_config(Duration::from_secs(7));
        assert_eq!(cfg.max_value, MAX_VALUE);
        assert_eq!(cfg.call_timeout, Duration::from_secs(7));
    }

    // req: WIRE-004 (raft restore Q6: a part of an archive crosses a session
    // as one raw value; the requests name the archive and the server)
    #[test]
    fn requests_round_trip() {
        let (sha256, group) = ([0xab; 32], Some([7; GROUP_LEN]));
        let archive = ArchiveRequest {
            group,
            sha256,
            offset: u64::MAX,
        };
        let bytes = encode(&archive).unwrap();
        assert_eq!(decode::<ArchiveRequest>(&bytes).unwrap(), archive);
        let stage = StageRequest {
            node: u64::MAX,
            group: None,
            archive: ArchiveId { sha256, size: 5 },
            from: "127.0.0.1:4647".into(),
        };
        let bytes = encode(&stage).unwrap();
        assert_eq!(decode::<StageRequest>(&bytes).unwrap(), stage);
        let elect = ElectRequest {
            node: u64::MAX,
            group,
        };
        let bytes = encode(&elect).unwrap();
        assert_eq!(decode::<ElectRequest>(&bytes).unwrap(), elect);
        let bootstrap = BootstrapRequest {
            node: u64::MAX,
            from: 1,
        };
        let bytes = encode(&bootstrap).unwrap();
        assert_eq!(decode::<BootstrapRequest>(&bytes).unwrap(), bootstrap);
        let node = NodeRequest {
            leader: u64::MAX,
            group,
            method: METHOD_REGISTER.into(),
            body: vec![0xff; 3],
        };
        let bytes = encode(&node).unwrap();
        assert_eq!(&bytes[1..10], b"\xa4body\xa3\xff\xff\xff");
        assert!(decode::<NodeRequest>(&bytes).unwrap() == node);
        let part = ArchivePart(vec![0xff; 3]);
        let bytes = encode(&part).unwrap();
        assert_eq!(bytes, b"\xa3\xff\xff\xff");
        assert_eq!(decode::<ArchivePart>(&bytes).unwrap(), part);
    }

    // req: WIRE-004 (raft liveness Q7: a request of a ronin that names no
    // leader is refused; such a ronin reads ours, and drops the new fields)
    #[test]
    fn a_request_without_its_leader_is_refused() {
        #[derive(Debug, PartialEq, Serialize, Deserialize)]
        struct Older {
            method: String,
            path_and_query: String,
            headers: Vec<(String, String)>,
            #[serde(with = "raw")]
            body: Vec<u8>,
        }
        let older = Older {
            method: "PUT".into(),
            path_and_query: "/v1/jobs".into(),
            headers: Vec::new(),
            body: b"{}".to_vec(),
        };
        let err = decode::<HttpRequest>(&encode(&older).unwrap()).unwrap_err();
        assert_eq!(err, "missing field `leader`");
        let ours = HttpRequest {
            method: "PUT".into(),
            path_and_query: "/v1/jobs".into(),
            body: b"{}".to_vec(),
            leader: 7,
            group: Some([0xab; GROUP_LEN]),
            ..HttpRequest::default()
        };
        assert_eq!(decode::<Older>(&encode(&ours).unwrap()).unwrap(), older);
    }

    // req: WIRE-004 (a session body decodes within a bound on its elements)
    #[test]
    fn a_body_with_too_many_elements_is_refused() {
        let pair = ("a".to_owned(), String::new());
        let at_most = |n: usize| HttpRequest {
            headers: vec![pair.clone(); n],
            ..HttpRequest::default()
        };
        // Each header is an element and an array of two: four units.
        assert!(decode::<HttpRequest>(&encode(&at_most(16_000)).unwrap()).is_ok());
        let err = decode::<HttpRequest>(&encode(&at_most(16_400)).unwrap()).unwrap_err();
        assert_eq!(err, "input exceeds the decode budget of 65536 units");
    }

    // req: WIRE-004 (a forward that times out or whose answer is too large
    // says so; any other failure as the call says it)
    #[test]
    fn failed_forwards_say_why() {
        assert_eq!(forward_error(CallError::Timeout), ERR_TIMED_OUT);
        let large = CallError::Read(ReadError::TooLarge { limit: MAX_VALUE });
        assert_eq!(forward_error(large), ERR_TOO_LARGE);
        assert_eq!(forward_error(CallError::Remote("no".into())), "no");
    }

    // req: WIRE-004 (a method a session does not serve is named)
    #[test]
    fn an_unknown_method_is_named() {
        assert_eq!(unknown_method("A.B").text, "unknown method A.B");
        assert!(!unknown_method("A.B").end_stream);
    }
}
