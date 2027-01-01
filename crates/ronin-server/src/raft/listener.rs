//! The RPC listener (spec 05 §2; WIRE-004, WIRE-005, ADR-0017).
//!
//! A peer opens a connection with [`RAFT_BYTE`](ronin_rpc::RAFT_BYTE) and
//! sends one Raft request; [`serve_rpc`] answers it on the same
//! connection. One that opens with
//! [`SESSION_BYTE`](ronin_rpc::SESSION_BYTE) gets a msgpack-RPC session
//! served by a [`Router`]. Every other preamble byte is closed unanswered, and
//! so is the Raft byte by a dev agent, which has no peers
//! ([`serve_sessions`]). Each
//! connection refused, cut or failed is reported on one line,
//! `rpc: refused <peer>: <reason>`; one served, or closed before its byte,
//! is not, nor is an accept error.
//!
//! **Streams.** Each stream of a session starts with
//! [`STREAM_BYTE`](ronin_rpc::STREAM_BYTE). One that starts with another byte
//! is closed unanswered (provisional), and reported once per peer IP: an older
//! ronin server sends none, and what it forwards would fail without a word here.
//!
//! **Group (raft safety plan Q2).** After the Raft byte a peer sends the 16
//! bytes of its Raft group ID, all zero while it knows none. A server that
//! knows one closes a request of another unanswered, and reports
//! `Raft group <hex> is not ours` once per peer IP; every other request is
//! served. A server that knows none adopts the sender's
//! (`raft: joined group <hex>`) only after it accepted an `AppendEntries` or a
//! whole snapshot, and only while it still follows that leader and has it in
//! its own membership ([`follows_member`]): the first heartbeat of any leader
//! succeeds. It does so before it answers, and does not answer a leader that
//! another one overtook meanwhile: a leader makes a server a voter once that
//! said it holds the latest membership, and one that is of no group yet could
//! still join another (request limits plan, Task 5).
//!
//! **Target.** A request names the server it is for. One for another ID, as
//! a leader sends that dials a server replaced at its address, is closed
//! unanswered, and `frame for another node` is reported once per peer IP: a
//! leader repeats it with every heartbeat. "Once" holds for 1024
//! refusals.
//!
//! **Connections (request limits plan, Task 5).** The listener has 1024
//! connections at once, 256 for each address. Those of an address that is a
//! server's in the present membership are not among the 1024 and are never
//! refused for them: strangers cannot keep a leader's heartbeat out. The 256
//! hold for them too. A dev agent has no peers, so it counts every address.
//!
//! **Room for Raft requests (M3b plan, Task 2).** A leader gives an append
//! 300 ms, closes, and sends it again; Raft keeps each one in its queue until it
//! gets to it, however long a slow disk holds it up. So a request of more than
//! [`SMALL`] bytes takes room in [`RAFT_BUDGET`] before it is read, and holds it
//! until Raft is done with it, also once its connection is cut. Without room it
//! is closed unanswered, and the leader tries again; that is reported once per
//! peer IP. A heartbeat and a vote are small, and need no room. But a leader
//! sends no heartbeats while it has entries to send, so a follower that refuses
//! them for long calls an election. The room is taken by the announced length,
//! so the addresses of the present membership have a budget of their own, which
//! strangers that stall cannot take: 128 MiB at the worst. A leader that is not
//! in it yet uses the strangers'. **Limit:** a large entry that an old leader
//! left half sent holds its room until the deadline, up to 30 s.
//!
//! **Gate (raft restore plan Q5).** No server takes a restore's entry into its
//! log before it holds the archive the entry names: then a majority holds the
//! archive before the entry commits, and so does every server that can be
//! elected. A request with such an entry whose archive is lacking is cut
//! before it, and answered as a partial success up to there, [`HOLD`] late,
//! since openraft sends the rest again at once. Meanwhile the archive is
//! pulled from the leader, at its address in this server's membership. Every
//! [`HELD_UNANSWERED`]th such request gets no answer: a leader purges nothing
//! while an exchange is under way, so a server that can never take the archive
//! would stop the purge that has it caught up by snapshot.
//!
//! Each `AppendEntries` and each snapshot chunk whose vote this server accepts
//! is noted in the log's [`Heard`]: the leader's last contact (raft safety
//! plan Q8, raft liveness plan Q3). openraft's own vote time does not serve,
//! since a candidate's elections touch it.

use std::collections::HashSet;
use std::fmt::Display;
use std::io::Write as _;
use std::net::{IpAddr, SocketAddr};
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use kiyome_raft::network::{self, Envelope, Request, Response};
use kiyome_raft::openraft::raft::{AppendEntriesRequest, AppendEntriesResponse};
use kiyome_raft::openraft::{BasicNode, LogId, Membership, Raft, Vote};
use kiyome_rpc::{
    BodyDeadline, Closed, Conn, Handler, ListenerConfig, Reply, Report, Router, SessionConfig,
    StreamClosed, StreamReport, TokioNet, serve_session,
};
use ronin_rpc::{
    GROUP_LEN, Route, STREAM_BYTE, dispatch_table, group_hex, session_config, unknown_method,
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite};
use tokio::net::TcpListener;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use super::entry::{ArchiveId, named};
use super::log::{GroupFile, MAX_FRAME, RaftLog};
use super::machine::TypeConfig;
use super::restores::Pulls;

/// How long a routed peer gets for its request and the answer:
/// kiyome-rpc's `call_timeout` default.
pub const REQUEST_DEADLINE: Duration = Duration::from_secs(30);

/// How long a session may sit without a stream before it is closed.
pub const SESSION_IDLE: Duration = Duration::from_secs(90);

/// How long a session reply may take to be written, flush and FIN
/// included (provisional): a peer that stops reading must not pin reply
/// buffers for ever.
pub const REPLY_WRITE_DEADLINE: Duration = Duration::from_secs(30);

/// The bytes all sessions of a listener may buffer of the requests they
/// read and serve (provisional). A read it cannot cover ends its stream at
/// once.
pub const RPC_READ_BUDGET: usize = 256 << 20;

/// The bytes of the Raft requests that were read and that Raft is not done
/// with (provisional), for the group's servers and as many for all others: four
/// of the largest a leader sends, so a healthy group, whose leader has one on
/// its way to a server, never meets it. One of [`network::MAX_FRAME`] bytes,
/// with an entry of an older log, fits alone.
pub const RAFT_BUDGET: usize = 4 * MAX_FRAME as usize;

const _: () = assert!(RAFT_BUDGET >= network::MAX_FRAME as usize);

/// The longest Raft request that needs no room in [`RAFT_BUDGET`]: a vote or an
/// append without entries has less than 100 bytes.
const SMALL: u32 = 1 << 10;

/// What a listener allows its peers; the default is what [`serve_rpc`]
/// uses, tests shorten it.
#[derive(Debug, Clone, Copy)]
pub struct RpcLimits {
    /// After the Raft byte, for the request and its answer; in a session,
    /// for a request's header from its first byte, and for its body after
    /// the header: a peer that stalls must not hold the read budget for ever.
    pub deadline: Duration,
    /// A session without a stream.
    pub idle: Duration,
    /// Each session reply.
    pub write: Duration,
    /// Shared by every session.
    pub read_budget: usize,
    /// Shared by the Raft requests of the group's servers; as much again by
    /// those of all others.
    pub raft_budget: usize,
    /// Open connections in all, but for those of the group's own servers.
    pub max_conns: NonZeroUsize,
    /// Whether it takes Raft connections.
    pub raft: bool,
}

impl Default for RpcLimits {
    fn default() -> Self {
        Self {
            deadline: REQUEST_DEADLINE,
            idle: SESSION_IDLE,
            write: REPLY_WRITE_DEADLINE,
            read_budget: RPC_READ_BUDGET,
            raft_budget: RAFT_BUDGET,
            max_conns: const { NonZeroUsize::new(1024).unwrap() },
            raft: true,
        }
    }
}

/// How late the answer to a request the gate cut is (module docs).
const HOLD: Duration = Duration::from_millis(100);

/// Of the requests the gate cut, every how manieth gets no answer (module
/// docs).
const HELD_UNANSWERED: u64 = 10;

/// How kiyome-raft refuses a request for another server.
const OTHER_NODE: &str = "frame for another node";

/// A peer IP refused, and why.
type Refusal = (IpAddr, &'static str);

/// How many refusals a listener remembers; one more, and it forgets them all
/// and reports each again (provisional).
const REFUSALS: usize = 1024;

/// Where the listener's lines go.
pub type Lines = Arc<dyn Fn(String) + Send + Sync>;

/// Serves `log`'s Raft to its peers on `listener` until `stop`, one Raft
/// request per connection, as `kiyome_raft::network` sends them, within
/// [`REQUEST_DEADLINE`], and sessions with `router`; reports on stderr.
pub fn serve_rpc(
    listener: TcpListener,
    log: &RaftLog,
    router: impl Router,
    stop: CancellationToken,
) -> JoinHandle<()> {
    serve_rpc_with(
        listener,
        (log, router),
        stop,
        RpcLimits::default(),
        stderr(),
    )
}

/// [`serve_rpc`] without Raft: its byte is refused like an unknown one.
pub fn serve_sessions(
    listener: TcpListener,
    log: &RaftLog,
    router: impl Router,
    stop: CancellationToken,
) -> JoinHandle<()> {
    let limits = RpcLimits {
        raft: false,
        ..RpcLimits::default()
    };
    serve_rpc_with(listener, (log, router), stop, limits, stderr())
}

/// The agent's stderr.
fn stderr() -> Lines {
    Arc::new(|line| {
        let _ = writeln!(std::io::stderr().lock(), "{line}");
    })
}

/// [`serve_rpc`] with sessions that serve no method.
pub fn serve_raft(listener: TcpListener, log: &RaftLog, stop: CancellationToken) -> JoinHandle<()> {
    serve_rpc(listener, log, Unrouted, stop)
}

/// [`serve_raft`] with `deadline` as every time limit of [`RpcLimits`]: after
/// the Raft byte, for a session request's header and body, as a session's
/// idle timeout and as the write deadline of its replies; reporting to
/// `lines` (tests shorten the one and collect the other).
pub fn serve_raft_with(
    listener: TcpListener,
    log: &RaftLog,
    stop: CancellationToken,
    deadline: Duration,
    lines: Lines,
) -> JoinHandle<()> {
    let limits = RpcLimits {
        deadline,
        idle: deadline,
        write: deadline,
        ..RpcLimits::default()
    };
    serve_rpc_with(listener, (log, Unrouted), stop, limits, lines)
}

/// A session [`Router`] that serves no method.
#[derive(Debug, Clone, Copy)]
struct Unrouted;

impl Router for Unrouted {
    fn call(
        &self,
        method: String,
        _: Vec<u8>,
        _: SocketAddr,
    ) -> impl Future<Output = Reply> + Send {
        std::future::ready(Err(unknown_method(&method)))
    }
}

/// [`serve_rpc`] within `limits`, reporting to `lines`.
pub fn serve_rpc_with(
    listener: TcpListener,
    (log, router): (&RaftLog, impl Router),
    stop: CancellationToken,
    limits: RpcLimits,
    lines: Lines,
) -> JoinHandle<()> {
    let cfg = ListenerConfig {
        max_conns: Some(limits.max_conns),
        max_conns_per_ip: NonZeroUsize::new(256),
        uncounted: limits.raft.then(|| Arc::new(own_servers(log.raft())) as _),
        drain: Duration::from_secs(1),
        ..ListenerConfig::default()
    };
    let report = Arc::clone(&lines);
    let raft = log.raft().clone();
    let refused = Arc::default();
    let rooms = Rooms {
        budgets: [(); 2].map(|()| Arc::new(Semaphore::new(limits.raft_budget))),
        raft: raft.clone(),
        refused: Arc::clone(&refused),
        lines: Arc::clone(&lines),
    };
    let serving = kiyome_rpc::serve(
        TokioNet,
        listener,
        Arc::new(dispatch_table(limits.raft)),
        cfg,
        Serve {
            raft: log.raft().clone(),
            heard: log.heard().clone(),
            groups: log.groups().clone(),
            pulls: log.pulls().clone(),
            held: Arc::default(),
            node: log.node(),
            refused,
            router,
            limits,
            reads: Arc::new(Semaphore::new(limits.read_budget)),
            rooms,
            lines,
        },
        move |r| {
            if let Some(line) = refusal(&r) {
                report(line);
            }
        },
        stop.clone(),
    );
    tokio::spawn(async move {
        // Raft answers once its metrics show the membership it started with. If it
        // loses the question, it never does: the end must not wait for it.
        tokio::select! {
            _ = raft.with_raft_state(|_| ()) => {}
            () = stop.cancelled() => {}
        }
        serving.await;
    })
}

/// Whether an IP address is that of a server in the membership that `raft` has
/// now: what the listener does not count (module docs). Asked for each
/// connection.
fn own_servers(raft: &Raft<TypeConfig>) -> impl Fn(IpAddr) -> bool + Send + Sync + use<> {
    let metrics = raft.metrics();
    move |ip| {
        let metrics = metrics.borrow();
        let mut nodes = metrics.membership_config.membership().nodes();
        nodes.any(|(_, node)| {
            let addr = node.addr.parse::<SocketAddr>();
            addr.is_ok_and(|addr| addr.ip().to_canonical() == ip)
        })
    }
}

/// The line for a connection the listener closed: `None` when it was
/// served or closed before its byte, and for an accept error, which has no
/// peer and which the listener backs off from.
#[must_use]
pub fn refusal(r: &Report<Route>) -> Option<String> {
    match r.closed.as_ref()? {
        Closed::Eof => None,
        closed => Some(line(r.peer?, closed)),
    }
}

/// `rpc: refused <peer>: <reason>`.
fn line(peer: SocketAddr, reason: impl Display) -> String {
    format!("rpc: refused {peer}: {reason}")
}

/// The room for Raft requests (module docs).
#[derive(Clone)]
struct Rooms {
    /// Of strangers, and of the group's servers.
    budgets: [Arc<Semaphore>; 2],
    raft: Raft<TypeConfig>,
    /// [`Serve::refused`].
    refused: Arc<Mutex<HashSet<Refusal>>>,
    lines: Lines,
}

impl Rooms {
    /// Takes the room that a request of `peer` with `len` bytes needs, `None`
    /// for a small one; without room reports it and fails.
    fn take(&self, peer: SocketAddr, len: u32) -> Result<Option<OwnedSemaphorePermit>, NoRoom> {
        // A longer one is refused by its length, in `read_frame`.
        if !(SMALL + 1..=network::MAX_FRAME).contains(&len) {
            return Ok(None);
        }
        let [strangers, servers] = &self.budgets;
        let known = own_servers(&self.raft)(peer.ip().to_canonical());
        let budget = if known { servers } else { strangers };
        if let Ok(room) = Arc::clone(budget).try_acquire_many_owned(len) {
            return Ok(Some(room));
        }
        if first(&self.refused, peer, "room") {
            let reason = "no room for a Raft request: others wait for Raft here";
            (self.lines)(line(peer, reason));
        }
        Err(NoRoom)
    }
}

/// A Raft request was refused for want of room.
struct NoRoom;

/// Hands each routed connection to its Raft or its session router.
#[derive(Clone)]
struct Serve<R> {
    raft: Raft<TypeConfig>,
    heard: Heard,
    groups: GroupFile,
    pulls: Pulls,
    /// How many requests the gate cut.
    held: Arc<AtomicU64>,
    /// This server's Raft node ID.
    node: u64,
    /// The peer IPs refused for another group, [`OTHER_NODE`], a stream's
    /// first byte or want of room: reported once each.
    refused: Arc<Mutex<HashSet<Refusal>>>,
    router: R,
    limits: RpcLimits,
    /// The read budget every session shares.
    reads: Arc<Semaphore>,
    rooms: Rooms,
    lines: Lines,
}

impl<R: Router> Handler<Route> for Serve<R> {
    async fn handle(&self, conn: Conn<Route>) {
        match conn.route {
            Route::Session => {
                let serve = self.clone();
                let cfg = SessionConfig {
                    budget: Some(Arc::clone(&self.reads)),
                    header_deadline: Some(self.limits.deadline),
                    body_deadline: Some(BodyDeadline {
                        after: self.limits.deadline,
                        text: format!("no request body within {:?}", self.limits.deadline),
                    }),
                    draining: Some(conn.draining),
                    idle_timeout: Some(self.limits.idle),
                    write_deadline: Some(self.limits.write),
                    report: Some(Arc::new(move |r| serve.stream_ended(&r))),
                    ..session_config()
                };
                let served = serve_session(conn.io, conn.peer, self.router.clone(), cfg).await;
                if let Err(e) = served {
                    (self.lines)(line(conn.peer, format!("session failed: {e}")));
                }
            }
            Route::Raft => {
                let deadline = self.limits.deadline;
                let served =
                    tokio::time::timeout(deadline, self.in_group(conn.peer, conn.io)).await;
                let reason = match served {
                    Ok(Ok(())) => return,
                    Ok(Err(e)) => {
                        let e = e.to_string();
                        if e == OTHER_NODE && !self.first(conn.peer, OTHER_NODE) {
                            return;
                        }
                        format!("raft request failed: {e}")
                    }
                    Err(_) => format!("no Raft request within {deadline:?}"),
                };
                (self.lines)(line(conn.peer, reason));
            }
        }
    }
}

impl<R> Serve<R> {
    /// Whether `peer`'s IP is refused for `why` for the first time.
    fn first(&self, peer: SocketAddr, why: &'static str) -> bool {
        first(&self.refused, peer, why)
    }

    /// Reports a stream that did not start with [`STREAM_BYTE`] (module docs).
    fn stream_ended(&self, r: &StreamReport) {
        if let Some(StreamClosed::StreamByte(byte)) = r.closed
            && self.first(r.peer, "stream")
        {
            let reason = format!(
                "a stream starts with {byte:#04x}, not {STREAM_BYTE:#04x}: it comes from an older \
                 ronin server, or is of a kind that is not served"
            );
            (self.lines)(line(r.peer, reason));
        }
    }

    /// Reads `peer`'s group, then answers its Raft request on `io` unless
    /// the group is another (module docs); a refusal reports itself.
    async fn in_group(
        &self,
        peer: SocketAddr,
        mut io: impl AsyncRead + AsyncWrite + Unpin,
    ) -> std::io::Result<()> {
        let mut theirs = [0; GROUP_LEN];
        io.read_exact(&mut theirs).await?;
        let theirs = Some(theirs).filter(|id| *id != [0; GROUP_LEN]);
        let ours = self.groups.group().get();
        if let (Some(ours), Some(theirs)) = (ours, theirs)
            && ours != theirs
        {
            if self.first(peer, "group") {
                let reason = format!("Raft group {} is not ours", group_hex(&theirs));
                (self.lines)(line(peer, reason));
            }
            return Ok(());
        }
        let head = io.read_u32().await?;
        let Ok(room) = self.rooms.take(peer, head) else {
            return Ok(());
        };
        let head = head.to_be_bytes();
        let mut frame = head.as_slice().chain(&mut io);
        let mut envelope: Envelope<TypeConfig> = network::read_frame(&mut frame).await?;
        network::check_target(&envelope, &self.node)?;
        let (vote, done) = match &envelope.request {
            Request::Append(rpc) => (Some(rpc.vote), false),
            Request::Snapshot(chunk) => (Some(chunk.vote), chunk.done),
            Request::Vote(_) => (None, false),
        };
        let (names, lacking) = match &mut envelope.request {
            Request::Append(rpc) => self.gate(rpc),
            _ => Default::default(),
        };
        let raft = self.raft.clone();
        // A task of its own: Raft keeps the request when this future is dropped.
        let answer = tokio::spawn(async move {
            let _room = room;
            network::respond(&raft, envelope.request).await
        });
        let mut response = answer.await.map_err(std::io::Error::other)?;
        let accepted = match &response {
            Response::Append(Ok(a)) => !matches!(a, AppendEntriesResponse::HigherVote(_)),
            // The answer to a refused chunk carries the higher vote.
            Response::Snapshot(Ok(a)) => Some(a.vote) <= vote,
            _ => false,
        };
        if accepted {
            self.heard.touch();
        }
        let matched = matches!(
            response,
            Response::Append(Ok(
                AppendEntriesResponse::Success | AppendEntriesResponse::PartialSuccess(_)
            ))
        );
        if matched {
            // Only now: a request of an old leader does not name what the log
            // holds.
            for (index, id) in names {
                self.pulls.archives.name(index, id);
            }
        }
        if let (None, Some(theirs), true) = (ours, theirs, matched || (accepted && done))
            && !self.join(theirs, vote).await
        {
            return Ok(());
        }
        if let (Some(lacking), Response::Append(Ok(success @ AppendEntriesResponse::Success))) =
            (lacking, &mut response)
        {
            *success = AppendEntriesResponse::PartialSuccess(lacking.kept);
            if !self.hold(&lacking).await {
                return Ok(());
            }
        }
        network::write_frame(&mut io, &response).await
    }

    /// Joins group `theirs` of the leader with `vote`, whose request this
    /// server without a group just took, if it follows it as a member (module
    /// docs). `false` once it follows another one: then the request gets no
    /// answer.
    async fn join(&self, theirs: [u8; GROUP_LEN], vote: Option<Vote<u64>>) -> bool {
        let me = self.node;
        let member = self.raft.with_raft_state(move |st| {
            let members = st.membership_state.effective().membership();
            let ours = st.vote_ref();
            (vote == Some(*ours)).then(|| follows_member(ours, members, me))
        });
        match member.await {
            Ok(None) => return false,
            Ok(Some(true)) => {
                self.groups
                    .join(theirs, |line| (self.lines)(line.to_owned()));
            }
            // A Raft that stopped follows nobody.
            Ok(Some(false)) | Err(_) => {}
        }
        true
    }

    /// Cuts `rpc` before the first restore entry whose archive this server
    /// lacks (module docs); also the archives the entries it keeps name, by
    /// index.
    fn gate(
        &self,
        rpc: &mut AppendEntriesRequest<TypeConfig>,
    ) -> (Vec<(u64, ArchiveId)>, Option<Lacking>) {
        let lacking = cut(rpc, |id| self.pulls.archives.has(id));
        let names = rpc.entries.iter();
        let names = names.filter_map(|e| Some((e.log_id.index, named(e)?)));
        (names.collect(), lacking)
    }

    /// Has what is `lacking` pulled from its leader, then waits [`HOLD`];
    /// whether the request is answered at all.
    async fn hold(&self, lacking: &Lacking) -> bool {
        let leader = {
            let metrics = self.raft.metrics();
            let m = metrics.borrow();
            let node = m.membership_config.membership().get_node(&lacking.leader);
            node.map(|n| n.addr.clone())
        };
        if let Some(leader) = leader {
            self.pulls.start(lacking.archive, lacking.entry, &leader);
        }
        if (self.held.fetch_add(1, Ordering::Relaxed) + 1).is_multiple_of(HELD_UNANSWERED) {
            return false;
        }
        tokio::time::sleep(HOLD).await;
        true
    }
}

/// Why the gate cut a request.
#[derive(Debug, PartialEq, Eq)]
struct Lacking {
    archive: ArchiveId,
    /// The index of the entry that names it.
    entry: u64,
    /// The Raft node ID of the leader that sent it.
    leader: u64,
    /// The last entry that is left, or the one before the request.
    kept: Option<LogId<u64>>,
}

/// Cuts `rpc` before its first restore entry whose archive this server does
/// not `hold`, what the leader committed included; `None` if there is none.
fn cut(
    rpc: &mut AppendEntriesRequest<TypeConfig>,
    hold: impl Fn(&ArchiveId) -> bool,
) -> Option<Lacking> {
    let mut entries = rpc.entries.iter().enumerate();
    let (at, entry, archive) = entries.find_map(|(at, e)| {
        let lacking = named(e).filter(|id| !hold(id))?;
        Some((at, e.log_id.index, lacking))
    })?;
    rpc.entries.truncate(at);
    let kept = rpc.entries.last().map(|e| e.log_id).or(rpc.prev_log_id);
    rpc.leader_commit = rpc.leader_commit.min(kept);
    Some(Lacking {
        archive,
        entry,
        leader: rpc.vote.leader_id.node_id,
        kept,
    })
}

/// Whether `peer`'s IP is refused for `why` for the first time.
fn first(refused: &Mutex<HashSet<Refusal>>, peer: SocketAddr, why: &'static str) -> bool {
    let mut refused = refused.lock().unwrap_or_else(PoisonError::into_inner);
    note(&mut refused, (peer.ip(), why))
}

/// Notes `refusal` in `refused`, forgetting all others when that is full;
/// whether it is new there.
fn note(refused: &mut HashSet<Refusal>, refusal: Refusal) -> bool {
    if refused.len() >= REFUSALS && !refused.contains(&refusal) {
        refused.clear();
    }
    refused.insert(refusal)
}

/// Whether server `me` with `vote` follows a leader other than itself that
/// `members` holds. Node IDs come from agent UUIDs, so another group's
/// leader is no member unless its log replaced ours.
fn follows_member(vote: &Vote<u64>, members: &Membership<u64, BasicNode>, me: u64) -> bool {
    let leader = vote.leader_id.node_id;
    vote.is_committed() && leader != me && members.get_node(&leader).is_some()
}

/// When a leader last contacted this server (raft safety plan Q8).
#[derive(Debug, Clone, Default)]
pub struct Heard(Arc<Mutex<Option<Instant>>>);

impl Heard {
    /// How long ago a leader last contacted this server; `None` if none
    /// did since it started.
    #[must_use]
    pub fn since(&self) -> Option<Duration> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .map(|at| at.elapsed())
    }

    fn touch(&self) {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner) = Some(Instant::now());
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use kiyome_raft::openraft::{CommittedLeaderId, Entry as RaftEntry, EntryPayload};

    use super::*;
    use crate::raft::{Entry, GROUP_KIND, RESTORE_KIND};

    // req: SNAP-001, RFT-002 (raft restore Q5: a request is cut before the
    // first restore whose archive is lacking, with what the leader committed;
    // one that names none goes on, and halts the machine)
    #[test]
    #[allow(clippy::unwrap_used)] // test-only
    fn a_request_is_cut_before_a_lacking_archive() {
        let at = |index| LogId::new(CommittedLeaderId::new(3, 8), index);
        let id = |n| ArchiveId {
            sha256: [n; 32],
            size: n.into(),
        };
        let restore = |n| (RESTORE_KIND, kiyome_codec::to_vec(&id(n)).unwrap());
        // The entries 5 to 9.
        let payloads = [
            (GROUP_KIND, kiyome_codec::to_vec(&id(9)).unwrap()),
            restore(1),
            (RESTORE_KIND, b"none".to_vec()),
            restore(2),
            restore(3),
        ];
        let request = |committed: u64| AppendEntriesRequest::<TypeConfig> {
            vote: Vote::new_committed(4, 8),
            prev_log_id: Some(at(4)),
            leader_commit: Some(at(committed)),
            entries: (5..)
                .zip(&payloads)
                .map(|(index, (kind, payload))| RaftEntry {
                    log_id: at(index),
                    payload: EntryPayload::Normal(Entry {
                        kind: *kind,
                        ignore_unknown: false,
                        now: 0,
                        proposer: None,
                        payload: payload.clone(),
                    }),
                })
                .collect(),
        };
        let lacking = |archive, kept| {
            Some(Lacking {
                archive,
                entry: kept + 1,
                leader: 8,
                kept: Some(at(kept)),
            })
        };
        for (held, committed, want, left, commit) in [
            (&[1, 2, 3][..], 9, None, 5, 9),
            (&[1, 3], 9, lacking(id(2), 7), 3, 7),
            (&[1, 3], 6, lacking(id(2), 7), 3, 6),
            (&[], 9, lacking(id(1), 5), 1, 5),
        ] {
            let mut rpc = request(committed);
            let got = cut(&mut rpc, |a| held.iter().any(|n| *a == id(*n)));
            assert_eq!(got, want, "{held:?}");
            assert_eq!(rpc.entries.len(), left, "{held:?}");
            assert_eq!(rpc.leader_commit, Some(at(commit)), "{held:?}");
        }
        // Nothing is left of it: up to the entry before.
        let mut rpc = request(9);
        rpc.entries.drain(..3);
        rpc.prev_log_id = Some(at(7));
        assert_eq!(cut(&mut rpc, |_| false), lacking(id(2), 7));
        assert_eq!((rpc.entries.len(), rpc.leader_commit), (0, Some(at(7))));
    }

    // req: WIRE-005 (a listener remembers the refusals of 1024 peers: one
    // more forgets them all, so peers with ever new addresses cost no memory)
    #[test]
    fn refusals_are_remembered_for_1024_peers() {
        let mut refused = HashSet::new();
        let peer = |n: u32| (IpAddr::from((n + 1).to_be_bytes()), "group");
        for n in 0..1024 {
            assert!(note(&mut refused, peer(n)), "{n}");
        }
        // The set is full: a peer in it is still known.
        assert!(!note(&mut refused, peer(0)));
        assert_eq!(refused.len(), 1024);
        assert!(note(&mut refused, peer(1024)));
        assert_eq!(refused, HashSet::from([peer(1024)]));
        assert!(note(&mut refused, peer(0)), "reported again");
    }

    // req: RFT-002 (raft safety Q2: a group is adopted only from an
    // elected leader in this server's membership, a learner too, and never
    // from this server itself)
    #[test]
    fn only_a_leader_in_the_membership_is_followed() {
        let nodes = BTreeMap::from([1, 2, 3].map(|n| (n, BasicNode::default())));
        let members = Membership::new(vec![BTreeSet::from([1, 2])], nodes);
        for (vote, follows) in [
            (Vote::new_committed(5, 1), true),
            (Vote::new_committed(5, 3), true),
            (Vote::new(5, 1), false),
            (Vote::new_committed(5, 2), false),
            (Vote::new_committed(5, 9), false),
        ] {
            assert_eq!(follows_member(&vote, &members, 2), follows, "{vote}");
        }
    }
}
