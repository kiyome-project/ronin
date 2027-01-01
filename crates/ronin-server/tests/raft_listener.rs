//! The RPC listener that serves Raft, and the group identity it checks
//! (RFT-002, WIRE-005).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::collections::BTreeMap;
use std::io;
use std::num::NonZeroUsize;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use kiyome_raft::network::{Envelope, MAX_FRAME, Request, frame_len};
use kiyome_raft::openraft::network::{RPCOption, RaftNetwork};
use kiyome_raft::openraft::raft::{AppendEntriesRequest, AppendEntriesResponse};
use kiyome_raft::openraft::{
    BasicNode, Entry as RaftEntry, EntryPayload, LogId, RaftMetrics, ServerState, Vote,
};
use kiyome_rpc::{CallError, Pool, Reply, Router, TokioNet};
use ronin_rpc::{
    ArchivePart, ArchiveRequest, GROUP_LEN, MAX_VALUE, METHOD_ARCHIVE, METHOD_HTTP, RAFT_BYTE,
    SESSION_BYTE, STREAM_BYTE, decode, encode, group_hex, pool_config,
};
use ronin_server::log::{Log, LogError};
use ronin_server::raft::log::{STAGE_TURN, STILL_TAKING};
use ronin_server::raft::{
    ArchiveId, Entry, GROUP_KIND, RpcLimits, StageError, TypeConfig, serve_raft, serve_raft_with,
    serve_rpc_with,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpSocket, TcpStream};
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

mod support;

use support::{
    Server, Serving, WAIT, ask, assert_identical, captured, default_policy, dialler, dirs,
    eval_write, first_entry, group, group_file, id_of, install_as, leader, log_id, name_of,
    put_archive, restore_entry, restores, settle, single, stored, vote_as, write_of,
};

/// Sends node 2 at `addr` the append of leader 9 in `term` as a member of
/// `group`: `entries` after `prev`.
async fn append_as(
    addr: &str,
    group: Option<[u8; GROUP_LEN]>,
    term: u64,
    (prev_log_id, entries): (Option<LogId<u64>>, Vec<RaftEntry<TypeConfig>>),
) -> Result<AppendEntriesResponse<u64>, String> {
    let request = AppendEntriesRequest {
        vote: Vote::new_committed(term, 9),
        prev_log_id,
        entries,
        leader_commit: None,
    };
    let mut client = dialler((addr, 2), group).await;
    let answered = client.append_entries(request, RPCOption::new(WAIT)).await;
    answered.map_err(|e| e.to_string())
}

/// Waits until `s` knows its group; the ID.
async fn grouped(s: &Server) -> [u8; GROUP_LEN] {
    tokio::time::timeout(WAIT, async {
        loop {
            if let Some(id) = s.log.group().get() {
                return id;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the server adopts a group")
}

/// Node 2 in `dir` leading alone without a group ID, as R2b left it.
async fn old_leader(dir: &Path) -> Server {
    let s = Server::start(2, dir, default_policy()).await;
    let members = BTreeMap::from([(2, BasicNode::new(&s.addr))]);
    s.raft().initialize(members).await.unwrap();
    s.raft()
        .wait(Some(WAIT))
        .state(ServerState::Leader, "it leads")
        .await
        .unwrap();
    s
}

/// Sends the preamble `byte` alone to `addr`; what comes back before the
/// listener closes.
async fn send_byte(addr: &str, byte: u8) -> io::Result<Vec<u8>> {
    let mut conn = TcpStream::connect(addr).await?;
    conn.write_all(&[byte]).await?;
    let mut reply = Vec::new();
    conn.read_to_end(&mut reply).await.map(|_| reply)
}

/// The listener closed the connection without a reply. Closing with the
/// frame unread may reset the connection instead of ending it.
fn assert_unanswered(asked: io::Result<Vec<u8>>) {
    match asked {
        Ok(reply) => assert!(reply.is_empty(), "{reply:?}"),
        Err(e) => assert!(
            matches!(
                e.kind(),
                io::ErrorKind::ConnectionReset | io::ErrorKind::BrokenPipe
            ),
            "{e}"
        ),
    }
}

// req: WIRE-005 (the RPC listener serves Raft only behind ronin's own
// preamble byte: a byte it does not route is closed unanswered)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unknown_preamble_byte_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    ask(&s.addr).await.expect("ronin's byte gets a vote reply");
    assert_unanswered(send_byte(&s.addr, 0x01).await);
}

// req: WIRE-004 (behind the session byte the listener serves msgpack-RPC;
// a Raft listener without a router refuses every method by name)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_raft_listener_session_refuses_every_method() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    let called = sessions()
        .call(&s.addr, METHOD_HTTP, &[0xc0])
        .await
        .unwrap_err();
    assert_eq!(called.to_string(), "unknown method Ronin.Http");
}

// req: WIRE-005 (one address holds at most 256 open RPC connections; a
// slot frees when its connection closes)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_address_holds_at_most_256_connections() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    let mut held = Vec::new();
    for _ in 0..256 {
        held.push(TcpStream::connect(&s.addr).await.unwrap());
    }
    assert!(ask(&s.addr).await.is_err(), "the 257th is closed");
    drop(held);
    tokio::time::timeout(WAIT, async {
        while ask(&s.addr).await.is_err() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

// req: WIRE-004 (a session without streams is closed after its idle
// timeout)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_idle_session_is_closed() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    let (addr, _lines, _serving) = reporting(&s, Duration::from_millis(200)).await;
    let mut session = TcpStream::connect(&addr).await.unwrap();
    session.write_all(&[SESSION_BYTE]).await.unwrap();
    let mut rest = Vec::new();
    tokio::time::timeout(WAIT, session.read_to_end(&mut rest))
        .await
        .expect("closed when idle")
        .unwrap();
}

// req: WIRE-004, RFT-002 (a listener ends when it is told to, also while Raft
// has not answered its first question: Raft can lose that when it ends, and the
// agent waits for the listener)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_listener_that_raft_does_not_answer_ends() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    let (go_on, wait) = std::sync::mpsc::channel::<()>();
    s.raft().external_request(move |_| {
        let _ = wait.recv();
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let stop = CancellationToken::new();
    let task = serve_raft(listener, &s.log, stop.clone());
    stop.cancel();
    let ended = tokio::time::timeout(WAIT, task).await;
    drop(go_on);
    ended.expect("the listener ends").unwrap();
}

/// Serves `s`'s Raft and sessions with `router` within `limits` on a
/// second listener: its address, the token that stops it and its task.
async fn limited(
    s: &Server,
    router: impl Router,
    limits: RpcLimits,
) -> (String, CancellationToken, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let stop = CancellationToken::new();
    let task = serve_rpc_with(
        listener,
        (&s.log, router),
        stop.clone(),
        limits,
        Arc::new(|_| {}),
    );
    (addr, stop, task)
}

/// The session byte, then a yamux data frame (SYN, stream 1) holding the
/// stream's byte, the header `{Seq: 0, ServiceMethod: "A.B"}` and `body`.
fn opening(body: &[u8]) -> Vec<u8> {
    let request = [
        &[STREAM_BYTE, 0x82, 0xa3][..],
        b"Seq",
        &[0x00, 0xad],
        b"ServiceMethod",
        &[0xa3],
        b"A.B",
        body,
    ]
    .concat();
    [vec![SESSION_BYTE], data_frame(1, &request)].concat()
}

/// A yamux data frame with `flags` (1 SYN) holding `data` for stream 1.
fn data_frame(flags: u8, data: &[u8]) -> Vec<u8> {
    let mut frame = vec![0, 0, 0, flags, 0, 0, 0, 1];
    frame.extend(u32::try_from(data.len()).unwrap().to_be_bytes());
    frame.extend(data);
    frame
}

/// The stream data a raw session client gets until a yamux frame carries
/// `flag` (4 FIN, 8 RST).
async fn until_flag(client: &mut TcpStream, flag: u16) -> Vec<u8> {
    let read = async {
        let mut got = Vec::new();
        loop {
            let mut head = [0u8; 12];
            client.read_exact(&mut head).await.unwrap();
            let length = u32::from_be_bytes(head[8..].try_into().unwrap()) as usize;
            if head[1] == 0 {
                let mut data = vec![0; length];
                client.read_exact(&mut data).await.unwrap();
                got.extend(data);
            }
            if u16::from_be_bytes([head[2], head[3]]) & flag != 0 {
                return got;
            }
        }
    };
    tokio::time::timeout(WAIT, read)
        .await
        .expect("a frame with the flag")
}

/// A pool of sessions as ronin dials them.
fn sessions() -> Pool<TokioNet> {
    Pool::new(TokioNet, pool_config(WAIT))
}

/// A msgpack bin 32 value of `len` bytes in all.
fn bin32(len: usize) -> Vec<u8> {
    let mut v = vec![0xc6];
    v.extend(u32::try_from(len - 5).unwrap().to_be_bytes());
    v.resize(len, 0);
    v
}

/// A session router whose `Hold` keeps its request until `open`; every
/// other call is answered `nil` at once.
#[derive(Clone, Default)]
struct Holding {
    held: Arc<Notify>,
    open: Arc<Notify>,
}

impl Router for Holding {
    async fn call(&self, method: String, _: Vec<u8>, _: std::net::SocketAddr) -> Reply {
        if method == "Hold" {
            self.held.notify_one();
            self.open.notified().await;
        }
        Ok(vec![0xc0])
    }
}

// req: WIRE-004 (raft safety Q9: the sessions of a listener share one read
// budget: while one session's request holds most of it, a large request of
// another fails, and small ones and the first session go on)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sessions_share_one_read_budget() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    let router = Holding::default();
    // A read needs up to twice its value, a request being served once.
    let limits = RpcLimits {
        read_budget: 2 << 20,
        ..RpcLimits::default()
    };
    let (addr, stop, task) = limited(&s, router.clone(), limits).await;
    let (first, second) = (Arc::new(sessions()), sessions());
    let large = bin32(900 << 10);
    second.call(&addr, "Any", &large).await.expect("it fits");
    let hold = {
        let (first, addr, large) = (Arc::clone(&first), addr.clone(), large.clone());
        tokio::spawn(async move { first.call(&addr, "Hold", &large).await })
    };
    tokio::time::timeout(WAIT, router.held.notified())
        .await
        .expect("the first session's request is served");
    let over = second.call(&addr, "Any", &large).await;
    assert!(matches!(over, Err(CallError::Io(_))), "{over:?}");
    first.call(&addr, "Any", &[0xc0]).await.unwrap();
    second.call(&addr, "Any", &[0xc0]).await.unwrap();
    router.open.notify_one();
    assert_eq!(hold.await.unwrap().unwrap(), [0xc0]);
    second.call(&addr, "Any", &large).await.expect("it is free");
    stop.cancel();
    task.await.unwrap();
}

// req: WIRE-004 (a request whose body stalls is refused at the deadline
// instead of holding the shared read budget for ever)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_body_that_stalls_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    let limits = RpcLimits {
        deadline: Duration::from_millis(200),
        ..RpcLimits::default()
    };
    let (addr, stop, task) = limited(&s, Holding::default(), limits).await;
    let mut client = TcpStream::connect(addr).await.unwrap();
    // The body announces 100 bytes and ends after one.
    client.write_all(&opening(&[0xc4, 100, 0])).await.unwrap();
    let got = until_flag(&mut client, 4).await;
    let text: &[u8] = b"no request body within 200ms";
    assert!(got.windows(text.len()).any(|w| w == text), "{got:?}");
    stop.cancel();
    task.await.unwrap();
}

// req: WIRE-004 (raft liveness Q2: a request header that stalls ends its
// stream at the deadline, without a reply; a stream idle for longer than that
// is not ended)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stalled_header_ends_its_stream() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    let deadline = Duration::from_millis(200);
    let limits = RpcLimits {
        deadline,
        ..RpcLimits::default()
    };
    let (addr, stop, task) = limited(&s, Holding::default(), limits).await;
    let mut client = TcpStream::connect(addr).await.unwrap();
    client.write_all(&opening(&[0xc0])).await.unwrap();
    // Answered, the stream is idle.
    tokio::time::sleep(3 * deadline).await;
    let stalled = std::time::Instant::now();
    let half = data_frame(0, &[0x82, 0xa3, b'S']);
    client.write_all(&half).await.unwrap();
    let got = until_flag(&mut client, 4).await;
    assert!(stalled.elapsed() >= deadline, "the idle stream was ended");
    let replies = got.windows(13).filter(|w| w == b"ServiceMethod").count();
    assert_eq!(replies, 1, "{got:?}");
    stop.cancel();
    task.await.unwrap();
}

// req: WIRE-004 (a session reads values up to 16 MiB and none above)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_value_over_16_mib_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    let pool = sessions();
    let most = pool.call(&s.addr, "A.B", &bin32(MAX_VALUE)).await;
    assert_eq!(most.unwrap_err().to_string(), "unknown method A.B");
    // Ended unanswered as soon as the body announces its size.
    let mut client = TcpStream::connect(&s.addr).await.unwrap();
    let head = &bin32(MAX_VALUE + 1)[..5];
    client.write_all(&opening(head)).await.unwrap();
    assert_eq!(until_flag(&mut client, 4).await, b"");
}

/// A connection to `addr` from an address that is no server's.
async fn stranger(addr: &str) -> TcpStream {
    let socket = TcpSocket::new_v4().unwrap();
    socket.bind(([127, 0, 0, 2], 0).into()).unwrap();
    socket.connect(addr.parse().unwrap()).await.unwrap()
}

/// Whether the listener closed `conn`, a [`stranger`]'s, at once.
async fn is_closed(mut conn: TcpStream) -> bool {
    let read = tokio::time::timeout(Duration::from_millis(500), conn.read_u8());
    read.await.is_ok()
}

const TWO_CONNECTIONS: NonZeroUsize = NonZeroUsize::new(2).unwrap();

// req: WIRE-005 (a connection over the listener's limit is closed; a slot
// frees when one closes)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn connections_over_the_limit_are_refused() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    let limits = RpcLimits {
        max_conns: TWO_CONNECTIONS,
        ..RpcLimits::default()
    };
    let (addr, stop, task) = limited(&s, Big, limits).await;
    let held = [stranger(&addr).await, stranger(&addr).await];
    assert!(is_closed(stranger(&addr).await).await, "the third");
    drop(held);
    tokio::time::timeout(WAIT, async {
        while is_closed(stranger(&addr).await).await {}
    })
    .await
    .expect("a slot is free again");
    stop.cancel();
    task.await.unwrap();
}

// req: WIRE-005 (a listener without Raft has no peers: the limit holds for the
// address of the only member too)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_listener_without_raft_counts_every_connection() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    let limits = RpcLimits {
        max_conns: TWO_CONNECTIONS,
        raft: false,
        ..RpcLimits::default()
    };
    let (addr, stop, task) = limited(&s, Big, limits).await;
    let dial = async || TcpStream::connect(&addr).await.unwrap();
    let _held = [dial().await, dial().await];
    assert!(is_closed(dial().await).await, "the third");
    stop.cancel();
    task.await.unwrap();
}

// req: RFT-002, WIRE-005 (request limits, Task 5: strangers that hold every
// connection keep no server of the group out: one that joins gets in while
// there is room, and always once it is in the membership, also right after a
// restart)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn strangers_do_not_shut_out_the_group() {
    let dir = tempfile::tempdir().unwrap();
    let limits = RpcLimits {
        max_conns: TWO_CONNECTIONS,
        ..RpcLimits::default()
    };
    let ours = Some([0x11; GROUP_LEN]);
    let mut s = Server::start(2, dir.path(), default_policy()).await;
    let (addr, ..) = limited(&s, Big, limits).await;
    let mut held = vec![stranger(&addr).await, stranger(&addr).await];
    let first = async || append_as(&addr, ours, 1, (None, vec![first_entry()])).await;
    assert!(first().await.is_err(), "it knows no leader yet");
    held.pop();
    tokio::time::timeout(WAIT, async {
        while first().await.is_err() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the leader gets in while there is room");
    held.push(stranger(&addr).await);
    assert!(is_closed(stranger(&addr).await).await, "it is full");
    // The membership has the leader at 127.0.0.1, where this comes from.
    let last = Some(first_entry().log_id);
    let beat = append_as(&addr, ours, 1, (last, vec![])).await;
    beat.expect("the leader gets in");

    s.log.shutdown().await;
    drop(s);
    s = Server::start(2, dir.path(), default_policy()).await;
    let (addr, ..) = limited(&s, Big, limits).await;
    let _held = [stranger(&addr).await, stranger(&addr).await];
    let beat = append_as(&addr, ours, 1, (last, vec![])).await;
    beat.expect("the leader gets in after a restart");
}

// req: WIRE-004 (a stopping listener lets a call in progress finish for up
// to 1 s, then cuts it)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stopping_listener_drains_calls_for_a_second() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    for finishes in [true, false] {
        let router = Holding::default();
        let (addr, stop, task) = limited(&s, router.clone(), RpcLimits::default()).await;
        let call = tokio::spawn(async move { sessions().call(&addr, "Hold", &[0xc0]).await });
        tokio::time::timeout(WAIT, router.held.notified())
            .await
            .expect("the call is served");
        let stopped = std::time::Instant::now();
        stop.cancel();
        if finishes {
            tokio::time::sleep(Duration::from_millis(100)).await;
            router.open.notify_one();
        }
        task.await.unwrap();
        assert_eq!(call.await.unwrap().is_ok(), finishes);
        let took = stopped.elapsed().as_secs_f32();
        assert!(finishes || (1.0..3.0).contains(&took), "{took}");
    }
}

/// A session router that answers every call with a reply far over a yamux
/// stream window (256 KiB).
#[derive(Clone)]
struct Big;

impl Router for Big {
    fn call(
        &self,
        _: String,
        _: Vec<u8>,
        _: std::net::SocketAddr,
    ) -> impl Future<Output = Reply> + Send {
        std::future::ready(Ok(vec![0; 1 << 20]))
    }
}

// req: WIRE-004 (a session reply a peer does not read is cut at the write
// deadline instead of being held for ever)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_reply_the_peer_does_not_read_is_cut_at_the_write_deadline() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    let limits = RpcLimits {
        write: Duration::from_millis(300),
        ..RpcLimits::default()
    };
    let (addr, stop, task) = limited(&s, Big, limits).await;
    let mut client = TcpStream::connect(addr).await.unwrap();
    client.write_all(&opening(&[0xc0])).await.unwrap();
    // The client reads only now, after the reply stalled on the window:
    // the stream must end in a reset (flag 8) rather than hang.
    tokio::time::sleep(Duration::from_millis(600)).await;
    until_flag(&mut client, 8).await;
    stop.cancel();
    task.await.unwrap();
}

// req: WIRE-004 (a stopping listener closes an idle session at once
// instead of cutting it after its drain time of 1 s)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stopping_listener_closes_idle_sessions_at_once() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = CancellationToken::new();
    let task = serve_raft(listener, &s.log, stop.clone());
    let mut session = TcpStream::connect(addr).await.unwrap();
    session.write_all(&[SESSION_BYTE]).await.unwrap();
    // Routed before the stop.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let stopped = std::time::Instant::now();
    stop.cancel();
    let mut rest = Vec::new();
    let _ = session.read_to_end(&mut rest).await;
    task.await.unwrap();
    assert!(
        stopped.elapsed() < Duration::from_millis(500),
        "{:?}",
        stopped.elapsed()
    );
}

/// A second RPC listener on `s`'s Raft, cutting a routed connection after
/// `deadline`; its address and the lines it reports.
async fn reporting(s: &Server, deadline: Duration) -> (String, Arc<Mutex<Vec<String>>>, Serving) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let lines = Arc::new(Mutex::new(Vec::new()));
    let stop = CancellationToken::new();
    let sink = Arc::clone(&lines);
    let task = serve_raft_with(
        listener,
        &s.log,
        stop.clone(),
        deadline,
        Arc::new(move |line| sink.lock().unwrap().push(line)),
    );
    (addr, lines, Mutex::new(Some((stop, task))))
}

/// Waits until one of `lines` ends with `reason`; returns it.
async fn reported(lines: &Mutex<Vec<String>>, reason: &str) -> String {
    tokio::time::timeout(WAIT, async {
        loop {
            let found = lines
                .lock()
                .unwrap()
                .iter()
                .find(|l| l.ends_with(reason))
                .cloned();
            if let Some(line) = found {
                return line;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("no line ending {reason:?}: {lines:?}"))
}

// req: WIRE-005 (a refused or failed RPC connection prints one line naming
// the peer and why; a served one and one closed before its byte print
// nothing)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refused_connections_are_reported() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    let (addr, lines, _serving) = reporting(&s, Duration::from_millis(200)).await;
    ask(&addr).await.expect("a served request");
    drop(TcpStream::connect(&addr).await.unwrap());
    assert_unanswered(send_byte(&addr, 0x01).await);
    let line = reported(&lines, ": unrecognized RPC byte 0x01").await;
    assert!(line.starts_with("rpc: refused 127.0.0.1:"), "{line}");
    // A peer that sends the Raft byte and then nothing is cut at the
    // deadline.
    let mut silent = TcpStream::connect(&addr).await.unwrap();
    silent.write_all(&[RAFT_BYTE]).await.unwrap();
    let mut rest = Vec::new();
    tokio::time::timeout(WAIT, silent.read_to_end(&mut rest))
        .await
        .expect("cut at the deadline")
        .unwrap();
    reported(&lines, ": no Raft request within 200ms").await;
    // One that ends its request early, after its group.
    let mut early = TcpStream::connect(&addr).await.unwrap();
    let cut = [&[RAFT_BYTE][..], &[0; GROUP_LEN], &[0]].concat();
    early.write_all(&cut).await.unwrap();
    early.shutdown().await.unwrap();
    let _ = early.read_to_end(&mut rest).await;
    let line = reported(&lines, "unexpected end of file").await;
    assert!(line.contains(": raft request failed: "), "{line}");
    // A session that is no yamux.
    let mut garbled = TcpStream::connect(&addr).await.unwrap();
    garbled.write_all(&[SESSION_BYTE; 13]).await.unwrap();
    let _ = garbled.read_to_end(&mut rest).await;
    tokio::time::timeout(WAIT, async {
        while lines.lock().unwrap().len() < 4 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let line = lines.lock().unwrap()[3].clone();
    assert!(line.contains(": session failed: yamux: "), "{line}");
    assert_eq!(lines.lock().unwrap().len(), 4, "{lines:?}");
}

// req: WIRE-004 (every stream starts with 0x01: one without it, as an older
// ronin server opens it, is closed without an answer, which is reported once
// for its IP)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stream_without_its_byte_is_closed_unanswered() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    let (addr, lines, _serving) = reporting(&s, WAIT).await;
    let mut call = opening(&[0xc0]);
    // The session byte, the frame's header with its length, the stream's byte.
    assert_eq!(call.remove(13), STREAM_BYTE);
    call[12] -= 1;
    let mut held = Vec::new();
    for from in [1, 1, 2] {
        let socket = TcpSocket::new_v4().unwrap();
        socket.bind(([127, 0, 0, from], 0).into()).unwrap();
        let mut client = socket.connect(addr.parse().unwrap()).await.unwrap();
        client.write_all(&call).await.unwrap();
        assert_eq!(until_flag(&mut client, 4).await, b"");
        held.push(client);
        // The FIN comes before the report.
        tokio::time::timeout(WAIT, async {
            while lines.lock().unwrap().len() < from.into() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("each IP is reported");
    }
    let lines = lines.lock().unwrap();
    assert_eq!(lines.len(), 2, "{lines:?}");
    for (line, client) in lines.iter().zip([&held[0], &held[2]]) {
        let peer = client.local_addr().unwrap();
        let why = "a stream starts with 0x82, not 0x01: it comes from an older ronin server, or \
                   is of a kind that is not served";
        assert_eq!(*line, format!("rpc: refused {peer}: {why}"));
    }
}

// --- Requests that wait for Raft (M3b plan, Task 2) ---

/// A second RPC listener on `s`'s Raft within `limits`; its address and the
/// lines it reports.
async fn bounded(s: &Server, limits: RpcLimits) -> (String, Arc<Mutex<Vec<String>>>, Serving) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let lines = Arc::new(Mutex::new(Vec::new()));
    let stop = CancellationToken::new();
    let sink = Arc::clone(&lines);
    let task = serve_rpc_with(
        listener,
        (&s.log, Holding::default()),
        stop.clone(),
        limits,
        Arc::new(move |line| sink.lock().unwrap().push(line)),
    );
    (addr, lines, Mutex::new(Some((stop, task))))
}

/// Keeps `s`'s Raft from taking requests until the answer is dropped.
fn hold_raft(s: &Server) -> std::sync::mpsc::Sender<()> {
    let (go_on, wait) = std::sync::mpsc::channel();
    s.raft().external_request(move |_| {
        // Fails once `go_on` is dropped.
        let _ = wait.recv();
    });
    go_on
}

/// How many of `lines` end with `reason`.
fn count(lines: &Mutex<Vec<String>>, reason: &str) -> usize {
    let lines = lines.lock().unwrap();
    lines.iter().filter(|l| l.ends_with(reason)).count()
}

/// Waits until `n` of `lines` end with `reason`.
async fn counted(lines: &Mutex<Vec<String>>, reason: &str, n: usize) {
    tokio::time::timeout(WAIT, async {
        while count(lines, reason) < n {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("not {n} lines ending {reason:?}: {lines:?}"));
}

/// Leader 9's first two entries, the second with 32 KiB.
fn large_entries() -> Vec<RaftEntry<TypeConfig>> {
    let large = Entry {
        kind: 250,
        ignore_unknown: true,
        now: 0,
        proposer: None,
        payload: vec![0; 32 << 10],
    };
    let large = RaftEntry {
        log_id: log_id(1),
        payload: EntryPayload::Normal(large),
    };
    vec![first_entry(), large]
}

/// Waits until `s` has leader 9, at 127.0.0.1, in its membership.
async fn knows_leader(s: &Server) {
    let knows = |m: &RaftMetrics<_, _>| {
        let members = m.membership_config.membership();
        members.get_node(&9).is_some()
    };
    let wait = s.raft().wait(Some(WAIT));
    wait.metrics(knows, "it knows the leader").await.unwrap();
}

/// How a request ends that [`requests_waiting_for_raft_share_one_budget`]'s
/// listener cuts.
const CUT: &str = ": no Raft request within 300ms";

/// How one ends that has no room.
const NO_ROOM: &str = ": no room for a Raft request: others wait for Raft here";

// req: RFT-002 (requests that Raft did not take yet hold their room also when
// their connection was cut and their sender has left; one without room is
// closed unanswered, with one line for its IP; a heartbeat needs none)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn requests_waiting_for_raft_share_one_budget() {
    let dir = tempfile::tempdir().unwrap();
    let s = Server::start(2, dir.path(), default_policy()).await;
    let request = Request::<TypeConfig>::Append(AppendEntriesRequest {
        vote: Vote::new_committed(1, 9),
        prev_log_id: None,
        entries: large_entries(),
        leader_commit: None,
    });
    let limits = RpcLimits {
        deadline: Duration::from_millis(300),
        // Two of the large requests below, and not a byte for a heartbeat.
        raft_budget: 2 * frame_len(&Envelope { target: 2, request }).unwrap(),
        ..RpcLimits::default()
    };
    let (addr, lines, _serving) = bounded(&s, limits).await;
    let large = || append_as(&addr, None, 1, (None, large_entries()));
    let beat = || append_as(&addr, None, 1, (None, vec![]));
    // All below are a member's.
    large().await.expect("there is room");
    knows_leader(&s).await;
    let held = hold_raft(&s);
    let (one, two) = tokio::join!(large(), large());
    assert!(one.is_err() && two.is_err(), "{one:?}, {two:?}");
    counted(&lines, CUT, 2).await;
    for _ in 0..2 {
        assert!(large().await.is_err());
    }
    assert_eq!(count(&lines, NO_ROOM), 1, "{lines:?}");
    // The heartbeat waits for Raft until it is cut.
    assert!(beat().await.is_err());
    counted(&lines, CUT, 3).await;
    assert_eq!(lines.lock().unwrap().len(), 4, "{lines:?}");

    drop(held);
    // Raft takes what waits, then there is room again.
    tokio::time::timeout(WAIT, async {
        while large().await.is_err() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("there is room again");
}

// req: RFT-002, WIRE-005 (strangers that announce the largest requests and send
// no more take no room from a server of the group)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stalled_strangers_take_no_room_from_a_member() {
    let dir = tempfile::tempdir().unwrap();
    let s = Server::start(2, dir.path(), default_policy()).await;
    let (addr, lines, _serving) = bounded(&s, RpcLimits::default()).await;
    let first = append_as(&addr, None, 1, (None, vec![first_entry()])).await;
    first.expect("a leader it does not know yet is served");
    knows_leader(&s).await;
    let announced = [&[RAFT_BYTE][..], &[0; GROUP_LEN], &MAX_FRAME.to_be_bytes()].concat();
    let mut held = [stranger(&addr).await, stranger(&addr).await];
    for conn in &mut held {
        conn.write_all(&announced).await.unwrap();
    }
    // One has the room of all strangers, so the other is refused.
    let line = reported(&lines, NO_ROOM).await;
    assert!(line.starts_with("rpc: refused 127.0.0.2:"), "{line}");
    let large = append_as(&addr, None, 1, (None, large_entries())).await;
    large.expect("a member has room");
}

// req: RFT-002 (a leader whose request had no room sends it again: the
// follower catches up once its Raft takes requests)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_without_room_catches_up() {
    let dirs = dirs();
    let one = single(dirs[0].path()).await;
    let two = Server::start(2, dirs[1].path(), default_policy()).await;
    let limits = RpcLimits {
        // One of the entry below, not two.
        raft_budget: 300 << 10,
        ..RpcLimits::default()
    };
    let (addr, lines, _serving) = bounded(&two, limits).await;
    let raft = one.raft();
    raft.add_learner(2, BasicNode::new(&addr), true)
        .await
        .unwrap();
    let caught_up = async || {
        let last = raft.metrics().borrow().last_log_index;
        let applied = two.raft().wait(Some(WAIT));
        applied
            .applied_index_at_least(last, "the follower catches up")
            .await
            .unwrap();
    };
    // Else the leader sends the small entries before the large one again.
    caught_up().await;
    let held = hold_raft(&two);
    one.log.write(write_of(200 << 10, one.now())).await.unwrap();
    reported(&lines, NO_ROOM).await;
    drop(held);
    caught_up().await;
    assert!(two.log.reader().snapshot().eval("large").is_some());
}

// --- Group identity (raft safety plan Q1, Q2) ---

/// What `s`'s Raft shows of its log and vote, once it applied its log.
async fn log_state(s: &Server) -> impl PartialEq + std::fmt::Debug {
    let m = s
        .raft()
        .wait(Some(WAIT))
        .metrics(
            |m| m.last_applied.map(|id| id.index) == m.last_log_index,
            "the log is applied",
        )
        .await
        .unwrap();
    (
        m.vote,
        m.last_log_index,
        m.last_applied,
        m.membership_config,
    )
}

// req: RFT-002, WIRE-005 (a Raft request of another group is closed
// unanswered and changes nothing; the refusal prints one line per peer IP;
// our own group and an unknown one are served)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_foreign_group_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    let ours = s
        .log
        .group()
        .get()
        .expect("the bootstrapper founds the group");
    let (addr, lines, _serving) = reporting(&s, WAIT).await;
    let before = log_state(&s).await;
    let theirs = [0x5a; GROUP_LEN];
    for _ in 0..3 {
        // Served, the higher term would take the vote.
        let refused = vote_as((&addr, 1), Some(theirs), Vote::new(99, 9)).await;
        assert!(refused.is_err(), "{refused:?}");
    }
    let reason = format!(": Raft group {} is not ours", group_hex(&theirs));
    let line = reported(&lines, &reason).await;
    assert!(line.starts_with("rpc: refused 127.0.0.1:"), "{line}");
    let answered = vote_as((&addr, 1), Some(ours), Vote::new(0, 9)).await;
    answered.expect("our group is served");
    ask(&addr).await.expect("no group is served");
    assert_eq!(log_state(&s).await, before);
    assert_eq!(s.log.group().get(), Some(ours));
    assert_eq!(*lines.lock().unwrap(), [line]);
}

// req: RFT-002 (a Raft request names the server it is for: one for another
// ID, as a leader sends to a server replaced at its address, is closed
// unanswered and changes nothing; it prints one line per peer IP)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_request_for_another_node_id_is_not_answered() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    let ours = s.log.group().get();
    let (addr, lines, _serving) = reporting(&s, WAIT).await;
    let before = log_state(&s).await;
    for _ in 0..3 {
        // Served, the higher term would take the vote.
        let refused = vote_as((&addr, 2), ours, Vote::new(99, 9)).await;
        assert!(refused.is_err(), "{refused:?}");
    }
    let line = reported(&lines, ": raft request failed: frame for another node").await;
    vote_as((&addr, 1), ours, Vote::new(0, 9)).await.unwrap();
    assert_eq!(log_state(&s).await, before);
    assert_eq!(*lines.lock().unwrap(), [line]);
}

// req: RFT-002 (Q2: only a leader in this server's own membership binds it
// to a group: a bare prefix, a vote and the heartbeat of a foreign leader
// are served as before, but adopt nothing, on a fresh server and on a
// leader without an ID)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stranger_binds_no_server_to_its_group() {
    let (df, dl) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let fresh = Server::start(2, df.path(), default_policy()).await;
    let leads = old_leader(dl.path()).await;
    let foreign = [0x11; GROUP_LEN];
    for (s, dir) in [(&fresh, &df), (&leads, &dl)] {
        let mut bare = TcpStream::connect(&s.addr).await.unwrap();
        let prefix = [&[RAFT_BYTE][..], &foreign].concat();
        bare.write_all(&prefix).await.unwrap();
        bare.shutdown().await.unwrap();
        let _ = bare.read_to_end(&mut Vec::new()).await;
        let voted = vote_as((&s.addr, 2), Some(foreign), Vote::new(0, 9)).await;
        voted.expect("a vote is served");
        // A new leader's first heartbeat always succeeds.
        let beat = append_as(&s.addr, Some(foreign), 99, (None, vec![])).await;
        assert!(
            matches!(beat, Ok(AppendEntriesResponse::Success)),
            "{beat:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(s.log.group().get(), None);
        assert!(!group_file(dir.path()).exists());
    }
}

// req: RFT-002 (Q2: a fresh server adopts and stores the ID once the log
// its leader sent holds the membership; not from a conflicting append)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_server_adopts_the_group_of_its_leader() {
    let dir = tempfile::tempdir().unwrap();
    let s = Server::start(2, dir.path(), default_policy()).await;
    let (addr, lines, _serving) = reporting(&s, WAIT).await;
    let ours = [0x11; GROUP_LEN];
    let sent = append_as(&addr, None, 1, (None, vec![first_entry()])).await;
    assert!(
        matches!(sent, Ok(AppendEntriesResponse::Success)),
        "{sent:?}"
    );
    let ahead = Some(log_id(7));
    let conflict = append_as(&addr, Some(ours), 1, (ahead, vec![])).await;
    assert!(
        matches!(conflict, Ok(AppendEntriesResponse::Conflict)),
        "{conflict:?}"
    );
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(s.log.group().get(), None);
    let last = Some(first_entry().log_id);
    append_as(&addr, Some(ours), 1, (last, vec![]))
        .await
        .unwrap();
    assert_eq!(grouped(&s).await, ours);
    let hex = group_hex(&ours);
    reported(&lines, &format!("raft: joined group {hex}")).await;
    stored(dir.path(), &ours).await;
    let other = Some([0x22; GROUP_LEN]);
    let refused = vote_as((&addr, 2), other, Vote::new(0, 9)).await;
    assert!(refused.is_err(), "{refused:?}");
    reported(&lines, " is not ours").await;

    // Added by a real leader.
    let (dx, dy) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let x = single(dx.path()).await;
    let y = Server::start(2, dy.path(), default_policy()).await;
    x.raft()
        .add_learner(2, BasicNode::new(&y.addr), true)
        .await
        .unwrap();
    let group = grouped(&y).await;
    assert_eq!(Some(group), x.log.group().get());
    stored(dy.path(), &group).await;
}

/// Has `s` take the `first` heartbeat, then the `other`, each of the term
/// before it, before it goes on with either. `None` when a slow machine did not
/// have them wait in that order.
async fn in_one_go<A: Send + 'static, B: Send + 'static>(
    s: &Server,
    (first_term, first): (u64, impl Future<Output = A> + Send + 'static),
    (other_term, other): (u64, impl Future<Output = B> + Send + 'static),
) -> Option<(A, B)> {
    // openraft's core takes what waits for it in order. After each heartbeat a
    // look at whose vote it has by then.
    let (tell, terms) = std::sync::mpsc::channel();
    let look = || {
        let tell = tell.clone();
        s.raft().external_request(move |st| {
            let _ = tell.send(st.vote_ref().leader_id().term);
        });
    };
    let (go, held) = std::sync::mpsc::channel::<()>();
    s.raft().external_request(move |_| {
        let _ = held.recv_timeout(WAIT);
    });
    let first = tokio::spawn(first);
    tokio::time::sleep(Duration::from_millis(300)).await;
    look();
    let other = tokio::spawn(other);
    tokio::time::sleep(Duration::from_millis(300)).await;
    look();
    go.send(()).unwrap();
    let answers = (first.await.unwrap(), other.await.unwrap());
    let terms = [terms.recv().unwrap(), terms.recv().unwrap()];
    (terms == [first_term, other_term]).then_some(answers)
}

// req: RFT-002, RFT-004 (request limits, Task 5: a server whose leader changed
// while it answered joins the group of neither by the other one's lead, and
// does not tell the first one that it holds what it sent: that one would make
// it a voter before it is of its group)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_that_was_overtaken_gets_no_member() {
    let (ours, foreign) = (Some([0x11; GROUP_LEN]), Some([0x22; GROUP_LEN]));
    let beat = |addr: &str, group, term, last| {
        let addr = addr.to_owned();
        async move { append_as(&addr, group, term, (last, vec![])).await }
    };
    let last = Some(first_entry().log_id);

    // A server with the membership, and the answers of both heartbeats, one of
    // each group and term.
    let overtaken = async |dir: &Path, first: (_, _, _), other: (_, _, _)| {
        let s = Server::start(2, dir, default_policy()).await;
        let sent = append_as(&s.addr, None, 1, (None, vec![first_entry()])).await;
        sent.unwrap();
        let of = |(group, term, last)| (term, beat(&s.addr, group, term, last));
        let answers = in_one_go(&s, of(first), of(other)).await;
        answers.map(|answers| (s, answers))
    };
    let mut done = [false; 2];
    for _ in 0..5 {
        let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
        // A stranger, then the leader of its membership, in a group without an ID.
        let stranger = (foreign, 2, None);
        if let Some((s, (_, led))) = overtaken(dirs[0].path(), stranger, (None, 3, last)).await {
            assert!(matches!(led, Ok(AppendEntriesResponse::Success)), "{led:?}");
            tokio::time::sleep(Duration::from_millis(200)).await;
            assert_eq!(s.log.group().get(), None);
            done[0] = true;
        }
        // The other way round.
        let stranger = (foreign, 3, None);
        if let Some((_, (led, _))) = overtaken(dirs[1].path(), (ours, 2, last), stranger).await {
            assert!(
                !matches!(led, Ok(AppendEntriesResponse::Success)),
                "{led:?}"
            );
            done[1] = true;
        }
        if done == [true; 2] {
            return;
        }
    }
    panic!("too slow: the heartbeats never waited in their order, {done:?}");
}

// req: RFT-002, RFT-004 (request limits, Task 5: a server is of its leader's
// group before it answers that it holds a snapshot)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_snapshot_brings_its_group() {
    let dir = tempfile::tempdir().unwrap();
    let s = Server::start(2, dir.path(), default_policy()).await;
    let ours = Some([0x11; GROUP_LEN]);
    install_as(&s.addr, ours, captured()).await.unwrap();
    assert_eq!(s.log.group().get(), ours);
}

// req: RFT-002 (Q2: connections with different IDs at once leave one ID,
// the same in memory and in the file)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_groups_leave_one() {
    let dir = tempfile::tempdir().unwrap();
    let s = Server::start(2, dir.path(), default_policy()).await;
    let sent = append_as(&s.addr, None, 1, (None, vec![first_entry()])).await;
    sent.unwrap();
    let last = Some(first_entry().log_id);
    let beat = |n: u8| append_as(&s.addr, Some([n; GROUP_LEN]), 1, (last, vec![]));
    // The one that comes second may be refused.
    let _ = tokio::join!(beat(1), beat(2), beat(3), beat(4));
    let id = grouped(&s).await;
    assert!((1..=4).any(|n| id == [n; GROUP_LEN]), "{id:?}");
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(s.log.group().get(), Some(id));
    stored(dir.path(), &id).await;
}

// req: RFT-002 (every server of a group stores its ID, and a restarted
// server keeps it and still serves its group)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_group_survives_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = single(dir.path()).await;
    let ours = s.log.group().get().unwrap();
    s.reopen().await;
    assert_eq!(s.log.group().get(), Some(ours));
    s.stop().await;

    let dirs = dirs();
    let mut servers = group(&dirs, default_policy()).await;
    let ours = servers[0].log.group().hex().unwrap();
    for d in &dirs {
        stored(d.path(), &servers[0].log.group().get().unwrap()).await;
    }
    let l = leader(&servers, &[0, 1, 2]).await;
    let f = (l + 1) % 3;
    servers[f].reopen().await;
    assert_eq!(servers[f].log.group().hex(), Some(ours));
    let l = leader(&servers, &[0, 1, 2]).await;
    servers[l].log.write(eval_write("after")).await.unwrap();
    settle(&servers, &[0, 1, 2]).await;
    assert_identical(&servers, &[0, 1, 2]);
}

// req: RFT-002, WIRE-005 (a leader dialling an address now served by
// another group's server leaves that server's log untouched)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_foreign_leader_is_refused() {
    let (dx, dy) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let x = single(dx.path()).await;
    let y = single(dy.path()).await;
    assert_ne!(x.log.group().get(), y.log.group().get());
    let before = log_state(&y).await;
    x.raft()
        .add_learner(2, BasicNode::new(&y.addr), false)
        .await
        .unwrap();
    // Many heartbeats.
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(log_state(&y).await, before);
    assert!(y.raft().metrics().borrow().state.is_leader());
    let reached = x.raft().metrics().borrow().replication.clone().unwrap();
    assert_eq!(reached.get(&2), Some(&None), "{reached:?}");
}

// req: RFT-002 (Q1: an initialized group without an ID gets one through
// the log: its leader proposes it, every server takes the first applied
// one, a later one is ignored, and a log nobody initialized proposes
// nothing)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_takes_its_group_from_the_log() {
    let fresh = tempfile::tempdir().unwrap();
    let alone = Server::start(2, fresh.path(), default_policy()).await;
    alone.log.propose_group().await.unwrap();
    assert_eq!(alone.log.group().get(), None);
    // A server that knows none joins the first group it is given.
    assert!(alone.log.join_group([5; GROUP_LEN]));
    assert!(!alone.log.join_group([6; GROUP_LEN]));
    assert_eq!(alone.log.group().get(), Some([5; GROUP_LEN]));
    // Nor does a bootstrap replace it.
    let members = BTreeMap::from([(2, BasicNode::new(&alone.addr))]);
    let founding = alone.log.found().unwrap();
    founding.initialize(members).await.unwrap();
    assert_eq!(alone.log.group().get(), Some([5; GROUP_LEN]));
    stored(fresh.path(), &[5; GROUP_LEN]).await;

    let dirs = dirs();
    let mut servers = group(&dirs, default_policy()).await;
    // As R2b left them: no group file anywhere.
    for s in &servers {
        s.stop().await;
    }
    for (s, d) in servers.iter_mut().zip(&dirs) {
        std::fs::remove_file(group_file(d.path())).unwrap();
        s.reopen().await;
        assert_eq!(s.log.group().get(), None);
    }
    let l = leader(&servers, &[0, 1, 2]).await;
    let refused = servers[(l + 1) % 3].log.propose_group().await;
    assert!(
        matches!(refused, Err(LogError::NotLeader(_))),
        "{refused:?}"
    );
    servers[l].log.propose_group().await.unwrap();
    settle(&servers, &[0, 1, 2]).await;
    let ours = servers[l].log.group().get().expect("the leader applied it");
    let last = servers[l].raft().metrics().borrow().last_log_index;
    // Known now: no second proposal.
    servers[l].log.propose_group().await.unwrap();
    assert_eq!(servers[l].raft().metrics().borrow().last_log_index, last);
    let later = Entry {
        kind: GROUP_KIND,
        ignore_unknown: true,
        now: 0,
        proposer: None,
        payload: vec![0x77; GROUP_LEN],
    };
    servers[l].raft().client_write(later).await.unwrap();
    settle(&servers, &[0, 1, 2]).await;
    for (s, d) in servers.iter().zip(&dirs) {
        assert_eq!(s.log.group().get(), Some(ours), "node {}", s.node);
        let stored = std::fs::read_to_string(group_file(d.path())).unwrap();
        assert_eq!(stored, format!("{}\n", group_hex(&ours)));
    }
}

// req: RFT-002 (Q1: a group entry whose ID cannot be stored still sets
// it, so the leader proposes no other; one that holds no ID is passed by)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_applied_group_that_cannot_be_stored_still_counts() {
    let dir = tempfile::tempdir().unwrap();
    let s = old_leader(dir.path()).await;
    let group = |payload| Entry {
        kind: GROUP_KIND,
        ignore_unknown: true,
        now: 0,
        proposer: None,
        payload,
    };
    s.raft().client_write(group(vec![1, 2, 3])).await.unwrap();
    assert_eq!(s.log.group().get(), None);
    std::fs::create_dir(group_file(dir.path())).unwrap();
    s.log.propose_group().await.unwrap();
    let id = s.log.group().get().expect("set though not stored");
    assert!(group_file(dir.path()).is_dir());
    let last = s.raft().metrics().borrow().last_log_index;
    s.log.propose_group().await.unwrap();
    assert_eq!(s.raft().metrics().borrow().last_log_index, last);
    // Stored as soon as it can be, and then left alone.
    s.log.keep_group();
    assert!(group_file(dir.path()).is_dir());
    std::fs::remove_dir(group_file(dir.path())).unwrap();
    s.log.keep_group();
    stored(dir.path(), &id).await;
    std::fs::remove_file(group_file(dir.path())).unwrap();
    s.log.keep_group();
    assert!(!group_file(dir.path()).exists());
    assert_eq!(s.log.group().get(), Some(id));
    s.stop().await;
}

// req: RFT-002 (Q1: a bootstrapper that cannot store its ID founds no
// group)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_group_that_cannot_be_stored_is_not_founded() {
    let dir = tempfile::tempdir().unwrap();
    let s = Server::start(2, dir.path(), default_policy()).await;
    std::fs::create_dir(group_file(dir.path())).unwrap();
    let alone = || BTreeMap::from([(2, BasicNode::new(&s.addr))]);
    let founding = s.log.found().unwrap();
    founding.initialize(alone()).await.unwrap_err();
    assert!(!s.raft().is_initialized().await.unwrap());
    assert_eq!(s.log.group().get(), None);
    std::fs::remove_dir(group_file(dir.path())).unwrap();
    let founding = s.log.found().unwrap();
    founding.initialize(alone()).await.unwrap();
    let id = s.log.group().get().unwrap();
    stored(dir.path(), &id).await;
}

// req: RFT-004 (a server that founds a group agrees to no other one, for
// however long that takes; once the others' agreement can end it starts none
// and keeps no ID, and a later try founds the group)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_founder_starts_no_group() {
    let dir = tempfile::tempdir().unwrap();
    let s = Server::start(2, dir.path(), default_policy()).await;
    let alone = || BTreeMap::from([(2, BasicNode::new(&s.addr))]);
    let slow = s.log.found().unwrap();
    // As long as the others stay with it.
    tokio::time::sleep(Duration::from_secs(5)).await;
    let taken = "another server is about to bootstrap a group with it";
    assert_eq!(s.log.allow_bootstrap(9), Err(taken.into()));
    let late = slow.initialize(alone()).await.unwrap_err();
    let want = "creating the Raft group: the other servers' agreement is about to end";
    assert_eq!(late, want);
    assert!(!s.raft().is_initialized().await.unwrap());
    assert_eq!(s.log.group().get(), None);
    assert!(!group_file(dir.path()).exists());

    let again = s.log.found().unwrap();
    again.initialize(alone()).await.unwrap();
    assert!(s.raft().is_initialized().await.unwrap());
    stored(dir.path(), &s.log.group().get().unwrap()).await;
}

// req: RFT-004 (a founder that gives up, or that another group takes in while
// it asks, leaves nothing behind)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_founder_that_gives_up_is_free_again() {
    let dir = tempfile::tempdir().unwrap();
    let s = Server::start(2, dir.path(), default_policy()).await;
    drop(s.log.found().unwrap());
    let founding = s.log.found().unwrap();
    let voted = vote_as((&s.addr, 2), None, Vote::new(1, 9)).await.unwrap();
    assert!(voted.vote_granted, "{voted:?}");
    let alone = BTreeMap::from([(2, BasicNode::new(&s.addr))]);
    let late = founding.initialize(alone).await.unwrap_err();
    assert_eq!(late, "it is in a Raft group already");
    assert_eq!(s.log.group().get(), None);
    assert!(!group_file(dir.path()).exists());
    s.log.allow_bootstrap(9).unwrap();
}

// req: RFT-004 (a bootstrap that fails, but not since another server's vote is
// here, is tried again with the same ID; until then the server agrees to no
// other. One that stops starts none)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_bootstrap_is_tried_again() {
    let dirs = dirs();
    let s = Server::start(2, dirs[0].path(), default_policy()).await;
    let of = |node| BTreeMap::from([(node, BasicNode::new(&s.addr))]);
    let without_it = s.log.found().unwrap().initialize(of(9)).await;
    without_it.unwrap_err();
    assert!(!s.raft().is_initialized().await.unwrap());
    let id = s.log.group().get().expect("its ID stays");
    s.log.allow_bootstrap(9).unwrap_err();
    s.log.found().unwrap().initialize(of(2)).await.unwrap();
    assert_eq!(s.log.group().get(), Some(id));

    let stopped = Server::start(2, dirs[1].path(), default_policy()).await;
    stopped.stop().await;
    let founding = stopped.log.found().unwrap();
    founding.initialize(of(2)).await.unwrap_err();
    assert_eq!(stopped.log.group().get(), None);
}

// --- Archives of restores (raft restore plan Q5, Q6) ---

/// The position of each server's Raft: its term, the leader it knows and its
/// last log index.
fn positions(servers: &[Server]) -> Vec<(u64, Option<u64>, Option<u64>)> {
    let of = |s: &Server| {
        let m = s.raft().metrics().borrow().clone();
        (m.current_term, m.current_leader, m.last_log_index)
    };
    servers.iter().map(of).collect()
}

// req: SNAP-001, RFT-002 (raft restore Q5: no server takes the entry of a
// restore into its log without the archive, so it does not commit before a
// majority has that; holding it back costs no election, and the entries before
// it arrive)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_entry_is_taken_only_with_its_archive() {
    let dirs = dirs();
    // Their listeners serve no archives: neither follower can pull it.
    let servers = group(&dirs, default_policy()).await;
    settle(&servers, &[0, 1, 2]).await;
    let l = leader(&servers, &[0, 1, 2]).await;
    let [a, b] = [(l + 1) % 3, (l + 2) % 3];
    servers[l].log.write(eval_write("before")).await.unwrap();
    settle(&servers, &[0, 1, 2]).await;
    let before = positions(&servers);

    let archive = captured();
    put_archive(dirs[l].path(), &archive);
    let raft = servers[l].raft().clone();
    let entry = restore_entry(&archive);
    let restore = tokio::spawn(async move { raft.client_write(entry).await.unwrap().log_id });
    tokio::time::sleep(Duration::from_millis(100)).await;
    let later = {
        let log = Arc::clone(&servers[l].log);
        tokio::spawn(async move { log.write(eval_write("later")).await.unwrap().0 })
    };
    // Longer than the leader's lease and the longest election timeout.
    for _ in 0..50 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        let confirmed = servers[l].log.confirmed().unwrap();
        assert!(confirmed < Duration::from_secs(1), "{confirmed:?}");
    }
    assert!(!restore.is_finished() && !later.is_finished());
    let mut held = positions(&servers);
    held[l].2 = before[l].2;
    assert_eq!(held, before);

    put_archive(dirs[a].path(), &archive);
    let committed = tokio::time::timeout(Duration::from_secs(1), restore).await;
    let id = committed.expect("committed with a majority").unwrap();
    later.await.unwrap();
    settle(&servers, &[l, a]).await;
    assert_identical(&servers, &[l, a]);
    assert!(servers[a].log.reader().snapshot().eval("before").is_none());
    let applied = servers[b].raft().metrics().borrow().last_applied;
    assert!(applied.unwrap() < id, "{applied:?}");

    put_archive(dirs[b].path(), &archive);
    settle(&servers, &[0, 1, 2]).await;
    assert_identical(&servers, &[0, 1, 2]);
    assert_eq!(positions(&servers)[l].0, before[l].0, "the same term");
}

// req: SNAP-001, RFT-002 (raft restore Q5: a leader that the membership does
// not show is told, too, that a restore is not taken; every tenth request gets
// no answer)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restore_of_an_unknown_leader_is_held_back() {
    let dir = tempfile::tempdir().unwrap();
    let s = Server::start(2, dir.path(), default_policy()).await;
    let entry = RaftEntry {
        log_id: log_id(0),
        payload: EntryPayload::Normal(restore_entry(&captured())),
    };
    for n in 1..=10 {
        let sent = append_as(&s.addr, None, 1, (None, vec![entry.clone()])).await;
        let held = matches!(sent, Ok(AppendEntriesResponse::PartialSuccess(None)));
        assert!(if n < 10 { held } else { sent.is_err() }, "{n}: {sent:?}");
    }
    assert_eq!(s.raft().metrics().borrow().last_log_index, None);
    assert_eq!(restores(dir.path()), [""; 0]);
}

// req: SNAP-001, RFT-002 (raft restore Q5: a server that joins gets the
// archives the log names; a request of an old leader, which the log refuses,
// names none)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_restore_names_no_archive() {
    let dir = tempfile::tempdir().unwrap();
    let s = Server::start(2, dir.path(), default_policy()).await;
    let ours = captured();
    let theirs = [captured(), vec![7]].concat();
    for archive in [&ours, &theirs] {
        put_archive(dir.path(), archive);
    }
    let send = |term, archive: &[u8]| {
        let restore = RaftEntry {
            log_id: log_id(1),
            payload: EntryPayload::Normal(restore_entry(archive)),
        };
        append_as(&s.addr, None, term, (None, vec![first_entry(), restore]))
    };
    let taken = send(2, &ours).await;
    assert!(
        matches!(taken, Ok(AppendEntriesResponse::Success)),
        "{taken:?}"
    );
    assert_eq!(s.log.named_archives(), [id_of(&ours)]);
    let refused = send(1, &theirs).await;
    let higher = matches!(refused, Ok(AppendEntriesResponse::HigherVote(_)));
    assert!(higher, "{refused:?}");
    assert_eq!(s.log.named_archives(), [id_of(&ours)]);
}

/// Serves `archive` in parts of `part` bytes. From the offset `ends` on it
/// says that it was asked, and never answers.
#[derive(Clone)]
struct Parts {
    archive: Arc<Vec<u8>>,
    part: usize,
    ends: usize,
    asked: Arc<Notify>,
    /// The offsets it was asked for.
    offsets: Arc<Mutex<Vec<usize>>>,
}

impl Parts {
    fn new(archive: &[u8], part: usize, ends: usize) -> Self {
        Self {
            archive: Arc::new(archive.to_vec()),
            part,
            ends,
            asked: Arc::default(),
            offsets: Arc::default(),
        }
    }
}

impl Router for Parts {
    async fn call(&self, method: String, body: Vec<u8>, _: std::net::SocketAddr) -> Reply {
        assert_eq!(method, METHOD_ARCHIVE);
        let req: ArchiveRequest = decode(&body)?;
        assert_eq!(req.group, None);
        let offset = usize::try_from(req.offset).unwrap();
        self.offsets.lock().unwrap().push(offset);
        if offset >= self.ends {
            self.asked.notify_one();
            std::future::pending::<()>().await;
        }
        let end = self.archive.len().min(offset + self.part);
        Ok(encode(&ArchivePart(self.archive[offset..end].to_vec()))?)
    }
}

// req: SNAP-001 (raft restore Q3, Q5: a pull whose source goes away leaves no
// file; a later one starts from the beginning, and one more has nothing to do)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pull_that_breaks_off_starts_again() {
    let dir = tempfile::tempdir().unwrap();
    let s = Server::start(2, dir.path(), default_policy()).await;
    let archive = captured();
    let id = id_of(&archive);
    let broken = Parts::new(&archive, 5000, 5000);
    let (addr, stop, task) = limited(&s, broken.clone(), RpcLimits::default()).await;
    let pull = tokio::spawn({
        let (log, addr) = (Arc::clone(&s.log), addr.clone());
        async move { log.pull_turn(id, &addr).await }
    });
    tokio::time::timeout(WAIT, broken.asked.notified())
        .await
        .expect("it asks for the second part");
    let arriving = restores(dir.path());
    assert_eq!(arriving.len(), 1);
    assert_ne!(arriving, [name_of(&archive)]);
    stop.cancel();
    task.await.unwrap();
    let failed = tokio::time::timeout(WAIT, pull).await.expect("it ends");
    failed.unwrap().unwrap_err();
    assert_eq!(*broken.offsets.lock().unwrap(), [0, 5000]);
    assert_eq!(restores(dir.path()), [""; 0]);

    let whole = Parts::new(&archive, 5000, usize::MAX);
    let (from, stop, task) = limited(&s, whole.clone(), RpcLimits::default()).await;
    // Only a repeat from the same address waits, for 5 s.
    let pulled = tokio::time::timeout(Duration::from_secs(3), s.log.pull_turn(id, &from)).await;
    pulled.expect("at once").unwrap();
    assert_eq!(whole.offsets.lock().unwrap()[..3], [0, 5000, 10_000]);
    assert_eq!(restores(dir.path()), [name_of(&archive)]);
    let file = dir.path().join("server/restores").join(name_of(&archive));
    assert_eq!(id_of(&std::fs::read(file).unwrap()), id);
    stop.cancel();
    task.await.unwrap();
    s.log.pull_turn(id, &from).await.expect("it is here");
}

// req: SNAP-001, WIRE-004 (raft restore Q5: a second request for an archive
// joins the pull under way, which goes on when its caller goes away)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pull_outlives_its_caller_and_is_joined() {
    let dir = tempfile::tempdir().unwrap();
    let s = Server::start(2, dir.path(), default_policy()).await;
    // Its first part is as large as one gets.
    let archive = [captured(), vec![7; 4 << 20]].concat();
    let id = id_of(&archive);
    // It answers the first part once it is told to.
    let source = Holds {
        parts: Parts::new(&archive, 4 << 20, usize::MAX),
        open: Arc::default(),
    };
    let (addr, _stop, _task) = limited(&s, source.clone(), RpcLimits::default()).await;
    let pull = || {
        let (log, addr) = (Arc::clone(&s.log), addr.clone());
        tokio::spawn(async move { log.pull_turn(id, &addr).await })
    };
    let gone = pull();
    tokio::time::timeout(WAIT, source.parts.asked.notified())
        .await
        .expect("it asks");
    gone.abort();
    assert!(gone.await.unwrap_err().is_cancelled());
    let joined = pull();
    // One of another archive waits for its turn, too; it is given up.
    let other = s.log.pull_turn(id_of(b"other"), &addr);
    let other = tokio::time::timeout(Duration::from_millis(200), other).await;
    assert!(other.is_err() && !joined.is_finished());
    source.open.notify_one();
    let joined = tokio::time::timeout(WAIT, joined).await.expect("it ends");
    joined.unwrap().unwrap();
    let offsets = source.parts.offsets.lock().unwrap().clone();
    assert_eq!(
        offsets.iter().filter(|o| **o == 0).count(),
        1,
        "{offsets:?}"
    );
}

// req: SNAP-001, RFT-002 (raft hardening Q4: a server that takes longer than its
// turn says so, and goes on: asked again it joins that pull, and what it has
// decoded by then is not decoded, or taken, again)
#[tokio::test]
async fn a_stage_answers_within_its_turn() {
    let dir = tempfile::tempdir().unwrap();
    let s = Server::start(2, dir.path(), default_policy()).await;
    let archive = [captured(), vec![7; 100]].concat();
    let id = id_of(&archive);
    let source = Holds {
        parts: Parts::new(&archive, 5000, usize::MAX),
        open: Arc::default(),
    };
    let (addr, _stop, _task) = limited(&s, source.clone(), RpcLimits::default()).await;
    let turn = || {
        let (log, addr) = (Arc::clone(&s.log), addr.clone());
        tokio::spawn(async move { log.pull_turn(id, &addr).await })
    };
    let mut asked = turn();
    tokio::time::timeout(WAIT, source.parts.asked.notified())
        .await
        .expect("it asks");
    for _ in 0..2 {
        tokio::task::yield_now().await;
        tokio::time::pause();
        tokio::time::advance(STAGE_TURN / 2).await;
        assert!(!asked.is_finished());
        tokio::time::advance(STAGE_TURN / 2).await;
        tokio::time::resume();
        let answer = tokio::time::timeout(Duration::from_secs(2), asked).await;
        let answer = answer.expect("its turn is over").unwrap();
        assert_eq!(answer, Err(STILL_TAKING.to_owned()));
        asked = turn();
    }
    source.open.notify_one();
    let taken = tokio::time::timeout(WAIT, asked).await.expect("it ends");
    taken.unwrap().unwrap();
    // It is staged: it need not read its file for the next one.
    let file = dir.path().join("server/restores").join(name_of(&archive));
    std::fs::write(file, vec![0; archive.len()]).unwrap();
    turn().await.unwrap().unwrap();
    let offsets = source.parts.offsets.lock().unwrap().clone();
    let once: Vec<_> = (0..=archive.len()).step_by(5000).collect();
    assert_eq!(offsets[..once.len()], once);
    assert_eq!(offsets[once.len()..], [archive.len()], "the end");
}

/// [`Parts`] whose first answer waits until `open`.
#[derive(Clone)]
struct Holds {
    parts: Parts,
    open: Arc<Notify>,
}

impl Router for Holds {
    async fn call(&self, method: String, body: Vec<u8>, peer: std::net::SocketAddr) -> Reply {
        let part = self.parts.call(method, body, peer).await;
        if self.parts.offsets.lock().unwrap().len() == 1 {
            self.parts.asked.notify_one();
            self.open.notified().await;
        }
        part
    }
}

// req: SNAP-001 (raft restore Q5: a server that sends another archive, or more
// than it was asked for, leaves none here; it is not asked again for 5 s)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_wrong_archive_is_not_kept() {
    let dir = tempfile::tempdir().unwrap();
    let s = Server::start(2, dir.path(), default_policy()).await;
    let archive = captured();
    let longer = [archive.clone(), vec![0; 6000]].concat();
    let source = Parts::new(&longer, 5000, usize::MAX);
    let (addr, _stop, _task) = limited(&s, source.clone(), RpcLimits::default()).await;
    let sha256 = [7; 32];
    let id = id_of(&archive);
    let other = ArchiveId {
        sha256,
        ..id_of(&longer)
    };
    let why = s.log.pull_turn(other, &addr).await.unwrap_err();
    assert_eq!(why, "snapshot archive does not match its SHA-256 checksum");
    let why = s.log.pull_turn(id, &addr).await.unwrap_err();
    let limit = format!(
        "snapshot archive is larger than the limit of {} bytes",
        id.size
    );
    assert_eq!(why, limit);
    assert_eq!(restores(dir.path()), [""; 0]);

    let start = tokio::time::Instant::now();
    assert_eq!(s.log.pull_turn(id, &addr).await.unwrap_err(), limit);
    assert!(start.elapsed() > Duration::from_secs(4), "{start:?}");
}

// req: SNAP-001, WIRE-004 (raft restore Q6: an archive goes in parts of 4
// MiB; a server without it says which it lacks)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_archive_is_served_in_parts() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    let bytes = [vec![1; 4 << 20], vec![2; 3]].concat();
    put_archive(dir.path(), &bytes);
    let part = |sha256, offset| {
        s.log.archive_part(&ArchiveRequest {
            group: None,
            sha256,
            offset,
        })
    };
    let sha256 = id_of(&bytes).sha256;
    assert_eq!(id_of(&part(sha256, 0).unwrap()), id_of(&bytes[..4 << 20]));
    assert_eq!(part(sha256, 4 << 20).unwrap(), [2; 3]);
    assert_eq!(part(sha256, (4 << 20) + 3).unwrap(), [0; 0]);
    let why = part([0xab; 32], 0).unwrap_err();
    assert!(
        why.starts_with(&format!("archive {}: ", "ab".repeat(32))),
        "{why}"
    );
}

// req: SNAP-001, WIRE-004 (raft restore Q6, Q7: a server is asked to take an
// archive from the one that asks; one that does not know the method is told
// apart from one that fails)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_server_is_asked_to_take_an_archive() {
    let dirs = dirs();
    let one = single(dirs[0].path()).await;
    let two = Server::start(2, dirs[1].path(), default_policy()).await;
    // Before the first call: one on a session whose listener is being replaced
    // may fail with it, and `stage` does not ask again.
    one.serve_archives().await;
    two.serve_archives().await;
    let older = Server::start(3, dirs[2].path(), default_policy()).await;
    let archive = captured();
    let id = id_of(&archive);
    put_archive(dirs[0].path(), &archive);
    let old = one.log.stage(id, 3, &older.addr).await.unwrap_err();
    assert!(matches!(old, StageError::UnknownMethod(_)), "{old:?}");
    let want = format!("server {} cannot take part in a restore", older.addr);
    assert_eq!(old.to_string(), want);

    let failed = older.log.stage(id, 2, &two.addr).await.unwrap_err();
    assert!(matches!(failed, StageError::Failed { .. }), "{failed:?}");
    let name = name_of(&archive);
    let want = format!(
        "server {} does not hold the archive {}: ",
        two.addr,
        name.trim_end_matches(".snap")
    );
    let failed = failed.to_string();
    assert!(failed.starts_with(&want), "{failed}");
    assert!(failed.contains("unknown method Ronin.Archive"), "{failed}");

    one.log.stage(id, 2, &two.addr).await.unwrap();
    assert_eq!(restores(dirs[1].path()), [name]);
}
