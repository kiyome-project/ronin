//! The RPC session's methods and the pools a server forwards and asks for
//! elections through (WIRE-004; raft operations plan Q2–Q4, Q7).
//!
//! A restore through a follower (raft restore plan Q8) is sent once. Whatever
//! ends the call after that, but the leader's own answer, leaves open whether
//! the leader restores the archive: the caller is told `leadership lost while
//! committing log`, as a writer is. `No cluster leader` means that nothing was
//! restored.

use std::io::ErrorKind;
use std::net::SocketAddr;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use kiyome_raft::openraft::RaftMetrics;
use kiyome_rpc::{Body, CallError, ChargedReply, ErrorReply, Pool, Reply, Router, TokioNet};
use ronin_http::Forwarder;
use ronin_http::blocking::has_index;
use ronin_http::bounded::ERR_LEADERSHIP_LOST;
use ronin_http::forward::Local;
use ronin_http::job_routes::ERR_NO_LEADER;
use ronin_http::response::TEXT_PLAIN;
use ronin_http::snapshot::restore_error;
use ronin_rpc::{
    ArchiveId, ArchivePart, ArchiveRequest, BootstrapRequest, ERR_TOO_LARGE, ElectRequest,
    GROUP_LEN, HttpRequest, HttpResponse, IndexRequest, MAX_VALUE, METHOD_ARCHIVE,
    METHOD_BOOTSTRAP, METHOD_ELECT, METHOD_GET_ALLOC, METHOD_GET_ALLOCS, METHOD_GET_CLIENT_ALLOCS,
    METHOD_GET_NODE, METHOD_HTTP, METHOD_INDEX, METHOD_NODE, METHOD_PING, METHOD_REGISTER,
    METHOD_RESTORE, METHOD_SIGN_IDENTITIES, METHOD_STAGE, METHOD_UPDATE_ALLOC,
    METHOD_UPDATE_STATUS, NodeRequest, RestoreRequest, StageRequest, decode, encode, forward_error,
    pool_config, unknown_method,
};
use ronin_server::log::LogError;
use ronin_server::raft::{RaftLog, StageError};
use ronin_server::snapshot::RestoreError;
use ronin_server::worker::BoxFuture;
use ronin_structs::{
    AllocGetRequest, AllocSignIdentitiesRequest, AllocsGetRequest, NodeSpecificRequest,
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::node_rpc::{AGAIN, NodeGetRequest, NodeRpc, Patience};

/// No forwarded request is answered before the routes are built.
const ERR_NOT_SERVING: &str = "the HTTP API is not serving yet";
/// Unread answers left no room for this read's (provisional).
pub(crate) const ERR_NO_ROOM: &str = "the server is short of room for answers; repeat the read";

/// A [`METHOD_NODE`] that is none: its text would quote a node's secret.
const ERR_BAD_NODE_REQUEST: &str = "malformed Ronin.Node request";
/// A node method that panicked.
const ERR_NODE_PANICKED: &str = "the node method panicked";

/// The request names another server, or its sender is in another Raft group.
const ERR_NOT_OURS: &str = "the request is for another server or Raft group";

/// The answer to [`METHOD_PING`], as recorded (`rpc.md` §4).
const EMPTY_MAP: &[u8] = &[0x80];

/// The bytes that answers may hold until their peers have read them
/// (provisional): those of [`METHOD_HTTP`], [`METHOD_ARCHIVE`], [`METHOD_NODE`]
/// and of what a client calls for its node. One to a server is at most
/// [`MAX_VALUE`] and its headers, so it fits when nothing else is held. One of
/// [`METHOD_GET_ALLOCS`] to a client may be larger than all of it, and is refused.
pub(crate) const RPC_REPLY_BUDGET: usize = 256 << 20;

/// How long a forwarded request that is no long-poll may take
/// (provisional): 30 s for its body, the commit, 30 s for its answer.
const FORWARD_TIMEOUT: Duration = Duration::from_secs(90);

/// How long a restore through the leader may take (provisional): it waits for
/// the one before it, then [`SPREAD_WAIT`](ronin_server::raft::log::SPREAD_WAIT)
/// for a majority to hold the archive. A leader that is gone is noticed long
/// before ([`PoolForwarder::given_up`]).
const RESTORE_TIMEOUT: Duration = Duration::from_hours(1);

/// The RPC session's methods (WIRE-004): [`METHOD_PING`], which a client calls
/// before anything else, so without a leader too; [`METHOD_HTTP`], answered by this
/// server's routes once they are built, [`METHOD_ELECT`], which starts an
/// election on this server's Raft `log`, [`METHOD_REGISTER`],
/// [`METHOD_UPDATE_STATUS`], [`METHOD_UPDATE_ALLOC`], [`METHOD_GET_CLIENT_ALLOCS`],
/// [`METHOD_GET_ALLOCS`], [`METHOD_GET_ALLOC`], [`METHOD_GET_NODE`] and
/// [`METHOD_SIGN_IDENTITIES`], which a client calls for its node, and [`METHOD_NODE`],
/// with which a follower passes it on,
/// [`METHOD_ARCHIVE`] and [`METHOD_STAGE`], with which servers hand each other
/// the archives of restores, [`METHOD_RESTORE`] and [`METHOD_INDEX`], what a
/// follower needs of its leader for a restore and a save (raft restore plan Q6,
/// Q8), and [`METHOD_BOOTSTRAP`], which a server asks before it starts a group.
#[derive(Debug, Clone)]
pub(crate) struct Methods {
    pub(crate) http: Arc<OnceLock<Local>>,
    pub(crate) log: Option<Arc<RaftLog>>,
    /// Set with the routes.
    pub(crate) nodes: Arc<OnceLock<NodeRpc>>,
    /// [`RPC_REPLY_BUDGET`], one permit per byte.
    pub(crate) replies: Arc<Semaphore>,
}

impl Default for Methods {
    fn default() -> Self {
        Self {
            http: Arc::default(),
            log: None,
            nodes: Arc::default(),
            replies: Arc::new(Semaphore::new(RPC_REPLY_BUDGET)),
        }
    }
}

/// Room for `bytes` in the budget `replies`; `None` when there is none now.
pub(crate) fn room(replies: &Arc<Semaphore>, bytes: usize) -> Option<OwnedSemaphorePermit> {
    let bytes = u32::try_from(bytes).unwrap_or(u32::MAX);
    Arc::clone(replies).try_acquire_many_owned(bytes).ok()
}

impl Methods {
    /// `reply`, holding its size of the reply budget until the session has
    /// written it. It never waits: without room, a `read` is refused and
    /// any other answer goes uncharged, since its write is committed and an
    /// error would invite a second one.
    fn charged(&self, reply: Vec<u8>, read: bool) -> ChargedReply {
        let room = room(&self.replies, reply.len());
        let mut body = Body::new(reply);
        match room {
            Some(room) => body.hold(room),
            None if read => return Err(ERR_NO_ROOM.into()),
            None => {}
        }
        Ok(body)
    }
}

impl Methods {
    /// Answers `method`, which a client called for its node; `held` is the
    /// request that a follower passed it on in. A write runs to its end when
    /// its caller goes away, and keeps the charge of its request until then, but
    /// nothing is signed any more for a caller that left. As
    /// with a write over HTTP, the answer does not wait for a majority that is
    /// lost. The read ends with this future, and so does a write that waits for a
    /// leader ([`NodeRpc::led`]): it counts as nothing heard of its node until then.
    async fn node(&self, method: String, body: Body, held: Option<Body>) -> ChargedReply {
        let nodes = self.nodes.get().cloned().ok_or(ERR_NOT_SERVING)?;
        match &*method {
            METHOD_GET_CLIENT_ALLOCS => {
                return nodes.asked::<NodeSpecificRequest>(body, held).await;
            }
            METHOD_GET_ALLOCS => return nodes.asked::<AllocsGetRequest>(body, held).await,
            METHOD_GET_ALLOC => return nodes.asked::<AllocGetRequest>(body, held).await,
            METHOD_GET_NODE => return nodes.asked::<NodeGetRequest>(body, held).await,
            METHOD_SIGN_IDENTITIES => {
                return nodes.asked::<AllocSignIdentitiesRequest>(body, held).await;
            }
            _ => {}
        }
        let passed_on = held.is_some();
        let patience = Arc::new(nodes.patience(passed_on.then_some(Duration::ZERO)));
        let request = Arc::new((method, body, held));
        let answer = nodes.led(&patience, || async {
            let left = CancellationToken::new();
            let _here = left.clone().drop_guard();
            let (nodes, request) = (nodes.clone(), Arc::clone(&request));
            let patience = Arc::clone(&patience);
            let cluster = Arc::clone(&nodes.api.cluster);
            let call = tokio::spawn(async move {
                let (method, body, _) = &*request;
                nodes.call(method, body, passed_on, &patience, &left).await
            });
            let panicked = Err(ERR_NODE_PANICKED.into());
            tokio::select! {
                biased;
                answer = call => answer.unwrap_or(panicked),
                () = cluster.majority_lost() => Err(ERR_LEADERSHIP_LOST.into()),
            }
        });
        let answer = answer.await;
        drop(request);
        self.charged(answer?, false)
    }
}

impl Router for Methods {
    async fn call(&self, method: String, body: Vec<u8>, peer: SocketAddr) -> Reply {
        let reply = self.call_charged(method, Body::new(body), peer).await;
        reply.map(Body::into_vec)
    }

    #[allow(clippy::too_many_lines)] // an arm for each method
    async fn call_charged(&self, method: String, body: Body, _: SocketAddr) -> ChargedReply {
        match method.as_str() {
            METHOD_PING => Ok(Body::new(EMPTY_MAP.to_vec())),
            METHOD_HTTP => {
                let req: HttpRequest = decode(&body).map_err(ErrorReply::from)?;
                let local = self.http.get().cloned().ok_or(ERR_NOT_SERVING)?;
                let log = self.log.as_ref().ok_or(ERR_NOT_SERVING)?;
                if !is_for(req.leader, req.group, log) {
                    return Err(ERR_NO_LEADER.into());
                }
                // The future is dropped when the caller goes away: a read may
                // stop with it, anything else runs to its end. A spawned
                // answer that panicked has status 0, which the forwarding
                // server answers as a 500.
                let read = req.method == "GET";
                let answer = async move {
                    let answer = encode(&local.answer(req).await);
                    // Its charge covers the decoded request too, also in a
                    // write whose caller has gone.
                    drop(body);
                    answer
                };
                let answer = if read {
                    answer.await
                } else {
                    let panicked = encode(&HttpResponse::default());
                    tokio::spawn(answer).await.unwrap_or(panicked)
                };
                self.charged(answer?, read)
            }
            METHOD_REGISTER
            | METHOD_UPDATE_STATUS
            | METHOD_UPDATE_ALLOC
            | METHOD_GET_CLIENT_ALLOCS
            | METHOD_GET_ALLOCS
            | METHOD_GET_ALLOC
            | METHOD_GET_NODE
            | METHOD_SIGN_IDENTITIES => self.node(method, body, None).await,
            METHOD_NODE => {
                let req: Result<NodeRequest, _> = decode(&body);
                let req = req.map_err(|_| ERR_BAD_NODE_REQUEST)?;
                let log = self.log.as_ref().ok_or(ERR_NOT_SERVING)?;
                if !is_for(req.leader, req.group, log) {
                    return Err(ERR_NO_LEADER.into());
                }
                self.node(req.method, Body::new(req.body), Some(body)).await
            }
            METHOD_ELECT => {
                let req: ElectRequest = decode(&body).map_err(ErrorReply::from)?;
                let log = self.log.as_ref().ok_or(ERR_NOT_SERVING)?;
                if !is_for(req.node, req.group, log) {
                    return Err(ERR_NOT_OURS.into());
                }
                // A leader or a learner ignores it (openraft's trigger).
                let elected = log.raft().trigger().elect().await;
                elected.map_err(|e| ErrorReply::from(e.to_string()))?;
                Ok(Body::new(encode(&())?))
            }
            METHOD_ARCHIVE => {
                let req: ArchiveRequest = decode(&body).map_err(ErrorReply::from)?;
                let log = Arc::clone(self.log.as_ref().ok_or(ERR_NOT_SERVING)?);
                // Any member may be asked: the hash says what it answers.
                if !same_group(req.group, &log) {
                    return Err(ERR_NOT_OURS.into());
                }
                let panicked = Err("reading the archive panicked".into());
                let part = tokio::task::spawn_blocking(move || log.archive_part(&req)).await;
                self.charged(encode(&ArchivePart(part.unwrap_or(panicked)?))?, true)
            }
            METHOD_STAGE => {
                let req: StageRequest = decode(&body).map_err(ErrorReply::from)?;
                let log = self.log.as_ref().ok_or(ERR_NOT_SERVING)?;
                if !is_for(req.node, req.group, log) {
                    return Err(ERR_NOT_OURS.into());
                }
                log.pull_turn(req.archive, &req.from).await?;
                Ok(Body::new(encode(&())?))
            }
            METHOD_RESTORE => {
                let req: RestoreRequest = decode(&body).map_err(ErrorReply::from)?;
                let log = Arc::clone(self.log.as_ref().ok_or(ERR_NOT_SERVING)?);
                if !is_for(req.node, req.group, &log) {
                    return Err(ERR_NO_LEADER.into());
                }
                // It goes on when its caller goes away, as after an upload.
                let restore = async move { log.commit_restore(req.archive, &req.from).await };
                let panicked = Err(RestoreError::MajorityLost);
                let restored = tokio::spawn(restore).await.unwrap_or(panicked);
                let index = restored.map_err(|e| restore_error(&e, false))?;
                Ok(Body::new(encode(&index)?))
            }
            METHOD_INDEX => {
                let req: IndexRequest = decode(&body).map_err(ErrorReply::from)?;
                let log = self.log.as_ref().ok_or(ERR_NOT_SERVING)?;
                if !is_for(req.node, req.group, log) {
                    return Err(ERR_NO_LEADER.into());
                }
                Ok(Body::new(encode(&confirmed_index(log).await?)?))
            }
            METHOD_BOOTSTRAP => {
                let req: BootstrapRequest = decode(&body).map_err(ErrorReply::from)?;
                let log = self.log.as_ref().ok_or(ERR_NOT_SERVING)?;
                if !is_for(req.node, None, log) {
                    return Err(ERR_NOT_OURS.into());
                }
                log.allow_bootstrap(req.from)?;
                Ok(Body::new(encode(&())?))
            }
            _ => Err(unknown_method(&method)),
        }
    }
}

/// The pool a server forwards and asks for elections through: one session
/// to the leader. Long-polls have their own, [`blocking_pool`].
pub(crate) fn forward_pool() -> Pool<TokioNet> {
    Pool::new(TokioNet, pool_config(FORWARD_TIMEOUT))
}

/// The pool a server forwards long-polls through, so that they never take
/// a stream from the requests of [`forward_pool`]. Its calls outlast the
/// longest blocking query (its wait and jitter) by 30 s.
pub(crate) fn blocking_pool() -> Pool<TokioNet> {
    let longest = ronin_http::blocking::MAX_WAIT + ronin_http::blocking::MAX_WAIT / 16;
    Pool::new(TokioNet, pool_config(longest + Duration::from_secs(30)))
}

/// The pool of one restore. A session of its own is dialled for it, so none
/// that ended meanwhile leaves open whether the leader got the request.
fn restore_pool() -> Pool<TokioNet> {
    Pool::new(TokioNet, pool_config(RESTORE_TIMEOUT))
}

/// Whether the server that answered `e` runs a ronin without `method`.
fn older(e: &CallError, method: &str) -> bool {
    matches!(e, CallError::Remote(why) if *why == unknown_method(method).text)
}

/// Whether a request for server `node` of a sender in `group` is for the
/// server of `log`: another server may serve at the address of one that lost
/// its data (raft liveness plan Q7).
fn is_for(node: u64, group: Option<[u8; GROUP_LEN]>, log: &RaftLog) -> bool {
    node == log.node() && same_group(group, log)
}

/// Whether `group` is the Raft group of `log`. One that either side does not
/// know yet is no reason against it.
fn same_group(group: Option<[u8; GROUP_LEN]>, log: &RaftLog) -> bool {
    let groups = group.zip(log.group().get());
    groups.is_none_or(|(theirs, ours)| theirs == ours)
}

/// [`RaftLog::confirmed_index`] of `log`, its error as the client is told.
async fn confirmed_index(log: &RaftLog) -> Result<u64, String> {
    log.confirmed_index().await.map_err(|e| match e {
        LogError::NotLeader(_) => ERR_NO_LEADER.to_owned(),
        e => e.to_string(),
    })
}

/// Whether `req` may wait for a change: a `GET` carrying `index`.
fn long_poll(req: &HttpRequest) -> bool {
    req.method == "GET" && has_index(&req.path_and_query)
}

/// Whether nobody listened: only a dial ends so, and nothing was sent.
fn refused_dial(e: &CallError) -> bool {
    matches!(e, CallError::Io(e) if e.kind() == ErrorKind::ConnectionRefused)
}

/// How the error starts of a call for a node whose connection to the leader broke,
/// maybe after the leader had it.
pub(crate) const ERR_BROKEN: &str = "the connection to the leader broke";

/// How much of the time `took` for `answer` a node's call waited for a leader: all of
/// it if nobody took the connection, else up to `confirms`, and nothing of an answer
/// that came so soon that the leader had nothing to confirm.
fn waited(took: Duration, answer: &Result<Vec<u8>, CallError>, confirms: Duration) -> Duration {
    match answer {
        Err(CallError::Io(e)) if e.kind() == ErrorKind::TimedOut => took,
        Ok(_) if took <= AGAIN => Duration::ZERO,
        _ => took.min(confirms),
    }
}

/// What a client is told when its node's call to the leader ends with `e`.
fn node_error(e: CallError) -> String {
    if refused_dial(&e) {
        return ERR_NO_LEADER.to_owned();
    }
    if let CallError::Io(e) = e {
        return format!("{ERR_BROKEN}: {e}");
    }
    forward_error(e)
}

/// Forwards requests to the leader of this server's Raft over the RPC
/// session (WIRE-004).
#[derive(Debug)]
pub(crate) struct PoolForwarder {
    pub(crate) log: Arc<RaftLog>,
    pub(crate) pool: Arc<Pool<TokioNet>>,
    /// For long-polls.
    pub(crate) blocking_pool: Pool<TokioNet>,
    /// [`LEADER_WAIT`](ronin_http::forward::LEADER_WAIT), shorter in a test.
    pub(crate) leader_wait: Duration,
}

impl PoolForwarder {
    /// The leader's Raft node ID and RPC address, both from one reading of
    /// the metrics; `None` when this server leads or no leader is known.
    fn target(&self) -> Option<(u64, String)> {
        let metrics = self.log.raft().metrics();
        let m = metrics.borrow();
        let leader = m.current_leader.filter(|l| *l != m.id)?;
        let node = m.membership_config.membership().get_node(&leader)?;
        Some((leader, node.addr.clone()))
    }

    /// What the leader answers to `method`, which a client called for its node;
    /// `None` when this server leads or no leader is known. The error is
    /// [`ERR_NO_LEADER`] once there is another leader, and starts with [`ERR_BROKEN`]
    /// if the connection broke: the call may be made again then, and so be done
    /// twice. What it uses of the `patience`, [`waited`] says.
    pub(crate) async fn node(
        &self,
        method: &str,
        body: &[u8],
        patience: &Patience,
        confirms: Duration,
    ) -> Result<Option<Vec<u8>>, String> {
        let Some((leader, addr)) = self.target() else {
            return Ok(None);
        };
        let request = encode(&NodeRequest {
            leader,
            group: self.log.group().get(),
            method: method.to_owned(),
            body: body.to_vec(),
        })?;
        let from = Instant::now();
        tokio::select! {
            biased;
            answer = self.pool.call(&addr, METHOD_NODE, &request) => {
                patience.used(waited(from.elapsed(), &answer, confirms));
                answer.map(Some).map_err(node_error)
            }
            error = self.lost(leader, patience) => Err(error.to_owned()),
        }
    }

    /// Ends once another server than `leader` leads, which may be this one, or nobody
    /// for as long as `patience` lasts; with the error for the call that is with
    /// `leader`.
    async fn lost(&self, leader: u64, patience: &Patience) -> &'static str {
        let mut metrics = self.log.raft().metrics();
        // One that is no member cannot be asked.
        let leads = |m: &RaftMetrics<_, _>| {
            let members = m.membership_config.membership();
            m.current_leader
                .filter(|leader| members.get_node(leader).is_some())
        };
        while metrics
            .wait_for(|m| m.current_leader != Some(leader))
            .await
            .is_ok()
        {
            let next = metrics.wait_for(|m| leads(m).is_some());
            let next = patience.for_leader(async { next.await.ok().and_then(|m| leads(&m)) });
            match next.await.flatten() {
                Some(back) if back == leader => {}
                Some(_) => return ERR_NO_LEADER,
                None => break,
            }
        }
        ERR_LEADERSHIP_LOST
    }

    /// Ends once this server has not followed `leader` for `leader_wait`:
    /// nobody may answer any more what was asked of it.
    async fn given_up(&self, leader: u64) {
        let mut metrics = self.log.raft().metrics();
        let follows = |m: &RaftMetrics<_, _>| m.current_leader == Some(leader);
        while metrics.wait_for(|m| !follows(m)).await.is_ok() {
            let back = metrics.wait_for(follows);
            if !matches!(
                tokio::time::timeout(self.leader_wait, back).await,
                Ok(Ok(_))
            ) {
                return;
            }
        }
    }
}

impl Forwarder for PoolForwarder {
    fn leader(&self) -> Option<String> {
        self.target().map(|(_, addr)| addr)
    }

    fn forward(&self, mut req: HttpRequest) -> BoxFuture<'_, Result<HttpResponse, String>> {
        Box::pin(async move {
            let (leader, addr) = self.target().ok_or(ERR_NO_LEADER)?;
            req.leader = leader;
            req.group = self.log.group().get();
            // Only a value too large has no msgpack form.
            let body = encode(&req).ok().filter(|b| b.len() <= MAX_VALUE);
            let body = body.ok_or(ERR_TOO_LARGE)?;
            let pool = if long_poll(&req) {
                &self.blocking_pool
            } else {
                &*self.pool
            };
            let reply = pool.call(&addr, METHOD_HTTP, &body).await;
            match reply {
                Ok(answer) => decode(&answer),
                // Told by its text: an RPC error has nothing else.
                Err(CallError::Remote(why)) if why == ERR_NO_ROOM => Ok(HttpResponse {
                    status: 503,
                    headers: vec![("content-type".into(), TEXT_PLAIN.into())],
                    body: why.into_bytes(),
                }),
                Err(e) => Err(forward_error(e)),
            }
        })
    }

    fn restore(&self, archive: ArchiveId) -> BoxFuture<'_, Result<u64, String>> {
        Box::pin(async move {
            let from = self.log.addr();
            let Some((node, addr)) = self.target() else {
                // It leads by now, or nobody does.
                let restored = Arc::clone(&self.log).commit_restore(archive, from).await;
                return restored.map_err(|e| restore_error(&e, false));
            };
            let request = encode(&RestoreRequest {
                node,
                group: self.log.group().get(),
                archive,
                from: from.to_owned(),
            })?;
            let pool = restore_pool();
            let answer = tokio::select! {
                biased;
                answer = pool.call(&addr, METHOD_RESTORE, &request) => answer,
                () = self.given_up(node) => return Err(ERR_LEADERSHIP_LOST.into()),
            };
            // See the module docs.
            match answer {
                Ok(index) => decode(&index),
                Err(e) if older(&e, METHOD_RESTORE) => Err(restore_error(
                    &StageError::UnknownMethod(addr).into(),
                    false,
                )),
                Err(CallError::Remote(why)) => Err(why),
                Err(e) if refused_dial(&e) => Err(ERR_NO_LEADER.into()),
                Err(_) => Err(ERR_LEADERSHIP_LOST.into()),
            }
        })
    }

    fn index(&self) -> BoxFuture<'_, Result<u64, String>> {
        Box::pin(async move {
            let Some((node, addr)) = self.target() else {
                return confirmed_index(&self.log).await;
            };
            let group = self.log.group().get();
            let request = encode(&IndexRequest { node, group })?;
            match self.pool.call(&addr, METHOD_INDEX, &request).await {
                Ok(index) => decode(&index),
                Err(e) if older(&e, METHOD_INDEX) => Err(format!(
                    "the leader {addr} runs an older ronin, which cannot say how far its state \
                     is; save through that server, or this server's own state with ?stale"
                )),
                Err(e) => Err(forward_error(e)),
            }
        })
    }
}

#[cfg(test)]
pub(crate) mod tests {
    #![allow(clippy::unwrap_used)] // test-only

    use super::*;
    use crate::agent::{NODE, held_log, lone_log, test_log};
    use crate::cluster::tests::lone_cluster as raft_cluster;
    use crate::identities::tests as identities;
    use crate::node_rpc::tests::{self as node_rpc, has, nil, no, whole};
    use kiyome_core::{RandomIdGen, SystemClock};
    use kiyome_raft::openraft::raft::AppendEntriesRequest;
    use kiyome_raft::openraft::{BasicNode, Vote};
    use kiyome_rpc::{PoolConfig, serve_session};
    use kiyome_testkit::FakeClock;
    use ronin_http::forward::LEADER_WAIT;
    use ronin_http::{AgentInfo, Api, ClusterStatus};
    use ronin_rpc::{SESSION_BYTE, STREAM_BYTE, session_config};
    use ronin_server::commit::Write;
    use ronin_server::log::Log;
    use ronin_server::nodes::{ERR_UPDATES_BODY, MAX_UPDATES_BODY};
    use ronin_server::raft::{RpcLimits, serve_rpc, serve_rpc_with};
    use ronin_server::{Leader, LeaderHandle};
    use ronin_structs::{Allocation, NodeClientAllocsResponse};
    use std::pin::{Pin, pin};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::Instant;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};

    const PEER: SocketAddr =
        SocketAddr::new(std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST), 1);

    /// How long a test waits for something to happen.
    const WAIT: Duration = Duration::from_secs(20);

    /// Waits until `cond` holds, for [`WAIT`] at most. All tests that wait share
    /// these lines: a loop of its own is run or not by timing, and so is its
    /// coverage.
    async fn until(what: &str, cond: &dyn Fn() -> bool) {
        let held = tokio::time::timeout(WAIT, async {
            while !cond() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        });
        held.await.expect(what);
    }

    // req: WIRE-004 (a forwarded request before the routes are built is
    // refused, not lost)
    #[tokio::test]
    async fn a_session_before_the_routes_refuses_requests() {
        let body = encode(&HttpRequest::default()).unwrap();
        let peer = SocketAddr::from(([127, 0, 0, 1], 1));
        let refused = Methods::default()
            .call(METHOD_HTTP.into(), body, peer)
            .await
            .unwrap_err();
        assert_eq!(refused.text, ERR_NOT_SERVING);
    }

    // req: WIRE-001 (a client pings before anything else: it is answered
    // without a leader, a log or the routes)
    #[tokio::test]
    async fn a_ping_needs_nothing() {
        let methods = Methods::default();
        let pong = methods.call(METHOD_PING.into(), vec![0xc0], PEER).await;
        assert_eq!(pong.unwrap(), EMPTY_MAP);
    }

    // req: RFT-004 (`Ronin.Elect` needs this server's Raft: before it, with
    // another body or once it stopped, it is refused)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_election_needs_a_running_raft() {
        let elect = |methods: Methods, body: Vec<u8>| async move {
            methods.call(METHOD_ELECT.into(), body, PEER).await
        };
        let request = encode(&ElectRequest {
            node: NODE,
            group: None,
        });
        let request = request.unwrap();
        let refused = elect(Methods::default(), request.clone()).await;
        assert_eq!(refused.unwrap_err().text, ERR_NOT_SERVING);
        let dir = tempfile::tempdir().unwrap();
        let methods = Methods {
            log: Some(lone_log(dir.path()).await),
            ..Methods::default()
        };
        // A leader ignores it.
        let elected = elect(methods.clone(), request.clone()).await.unwrap();
        assert_eq!(decode(&elected), Ok(()));
        methods.log.as_ref().unwrap().shutdown().await;
        assert!(elect(methods, request).await.is_err());
    }

    // req: RFT-004, WIRE-005 (raft restore Task 5: another server may serve at
    // the address of the one that is to lead: it starts no election, nor does
    // a server of another group; the empty body of an older ronin is refused)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_election_for_another_server_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let log = lone_log(dir.path()).await;
        let methods = Methods {
            log: Some(Arc::clone(&log)),
            ..Methods::default()
        };
        let elect = async |body: Vec<u8>| {
            let answer = methods.call(METHOD_ELECT.into(), body, PEER).await;
            answer.map(|a| decode(&a).unwrap()).map_err(|e| e.text)
        };
        let of = |node, group| encode(&ElectRequest { node, group }).unwrap();
        let ours = log.group().get();
        for other in [
            of(NODE + 1, ours),
            of(NODE + 1, None),
            of(NODE, Some([9; GROUP_LEN])),
        ] {
            assert_eq!(elect(other).await, Err(ERR_NOT_OURS.into()));
        }
        let older = elect(encode(&()).unwrap()).await.unwrap_err();
        assert!(older.contains("ElectRequest"), "{older}");
        for request in [of(NODE, ours), of(NODE, None)] {
            assert_eq!(elect(request).await, Ok(()));
        }
        log.shutdown().await;
    }

    // req: WIRE-004 (a forwarded long-poll outlasts the longest blocking
    // query, its jitter and 30 s, a restore has an hour, every other forward ends
    // after 90 s; all read answers up to 16 MiB on the session byte, on streams
    // that start with theirs)
    #[test]
    fn only_the_blocking_pool_outlasts_a_blocking_query() {
        // 10 min, 10 min / 16 of jitter, 30 s.
        for (pool, timeout) in [
            (forward_pool(), "90s"),
            (blocking_pool(), "667.5s"),
            (restore_pool(), "3600s"),
        ] {
            let cfg = format!("{pool:?}");
            assert!(cfg.contains(&format!("call_timeout: {timeout}")), "{cfg}");
            assert!(cfg.contains("max_value: 16777216"), "{cfg}");
            assert!(cfg.contains("byte: 6"), "{cfg}");
            assert!(cfg.contains("stream_byte: Some(1)"), "{cfg}");
        }
    }

    /// A log whose writes wait until `open`, then count themselves done.
    #[derive(Debug, Default)]
    struct Gated {
        started: tokio::sync::Notify,
        open: tokio::sync::Notify,
        done: std::sync::atomic::AtomicBool,
    }

    impl Log for Gated {
        fn write(
            &self,
            _: ronin_server::commit::Write,
        ) -> BoxFuture<'_, Result<(u64, ronin_server::commit::Applied), ronin_server::log::LogError>>
        {
            Box::pin(async move {
                self.started.notify_one();
                self.open.notified().await;
                self.done.store(true, std::sync::atomic::Ordering::SeqCst);
                Err(ronin_server::log::LogError::Halted("gated".into()))
            })
        }

        fn reader(&self) -> ronin_state::StateReader {
            ronin_state::StateStore::new().reader()
        }
    }

    /// The API over `log`.
    pub(crate) fn api(log: Arc<dyn Log>) -> Api {
        let agent = AgentInfo::default();
        Api {
            log,
            region: "global".into(),
            clock: Arc::new(SystemClock::new()),
            rng: Arc::new(kiyome_core::SystemRng::with_seed(1)),
            ids: Arc::new(RandomIdGen),
            cluster: Arc::new(ronin_http::StaticCluster::default()),
            leader: None,
            membership: Arc::new(ronin_http::SelfOnly::new(&agent, "global")),
            agent: Arc::new(agent),
            schedulers: Arc::new(ronin_http::NoSchedulers),
            forwarder: None,
            control: None,
            job_max_count: ronin_http::JOB_MAX_COUNT,
            dispatching: ronin_http::Dispatching::default(),
            answers: ronin_http::answers::Answers::default(),
        }
    }

    /// The session's methods over `log`, with `replies` bytes of replies, on
    /// the server of the Raft log `me`.
    fn methods(log: Arc<dyn Log>, me: &Arc<RaftLog>, replies: usize) -> Methods {
        Methods {
            http: Arc::new(OnceLock::from(Local::new(api(log)))),
            log: Some(Arc::clone(me)),
            replies: Arc::new(Semaphore::new(replies)),
            ..Methods::default()
        }
    }

    fn get(path_and_query: &str) -> HttpRequest {
        HttpRequest {
            method: "GET".into(),
            path_and_query: path_and_query.into(),
            leader: NODE,
            ..HttpRequest::default()
        }
    }

    /// Creates a namespace.
    fn put() -> HttpRequest {
        HttpRequest {
            method: "PUT".into(),
            path_and_query: "/v1/namespace".into(),
            body: br#"{"Name":"n"}"#.to_vec(),
            leader: NODE,
            ..HttpRequest::default()
        }
    }

    // req: WIRE-004 (raft liveness Q7: a request that names another node or
    // another group is refused, a read too, and nothing is applied; a group
    // unknown on either side is no reason)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_request_for_another_leader_is_refused() {
        let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
        let log = lone_log(dirs[0].path()).await;
        let ours = log.group().get();
        assert!(ours.is_some());
        // The same node before it knows its group.
        let unnamed = (NODE, "127.0.0.1:1".to_owned(), false);
        let unnamed = test_log(dirs[1].path(), unnamed).await;
        assert_eq!(unnamed.group().get(), None);
        let theirs = Some([9; ronin_rpc::GROUP_LEN]);
        for (me, leader, group, served) in [
            (&log, NODE + 1, ours, false),
            (&log, NODE + 1, None, false),
            (&log, NODE, theirs, false),
            (&log, NODE, None, true),
            (&unnamed, NODE + 1, ours, false),
            (&unnamed, NODE, ours, true),
            (&unnamed, NODE, None, true),
            (&log, NODE, ours, true),
        ] {
            let methods = methods(Arc::clone(&log) as Arc<dyn Log>, me, RPC_REPLY_BUDGET);
            let last = || log.raft().metrics().borrow().last_log_index;
            for (req, writes) in [(get("/v1/namespaces"), false), (put(), true)] {
                let case = format!("{} for {leader} of {group:?}", req.method);
                let req = HttpRequest {
                    leader,
                    group,
                    ..req
                };
                let before = last();
                let body = encode(&req).unwrap();
                let answer = methods.call(METHOD_HTTP.into(), body, PEER).await;
                if served {
                    let answer: HttpResponse = decode(&answer.unwrap()).unwrap();
                    assert_eq!(answer.status, 200, "{case}");
                } else {
                    assert_eq!(answer.unwrap_err().text, ERR_NO_LEADER, "{case}");
                }
                assert_eq!(last() > before, served && writes, "{case}");
            }
        }
        unnamed.shutdown().await;
        log.shutdown().await;
    }

    // req: WIRE-004, SNAP-001 (raft restore Q6: any server of the group hands
    // out an archive, which counts as an answer waiting to be read; only the
    // server that is named takes one; neither for another group)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn archives_stay_in_their_group() {
        let dir = tempfile::tempdir().unwrap();
        let log = lone_log(dir.path()).await;
        let snap = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../fixtures/wire/rpc/nomad-2.0.7/snapshot.snap"
        );
        let bytes = std::fs::read(snap).unwrap();
        let upload = Box::new(std::io::Cursor::new(bytes.clone()));
        let ArchiveId { sha256, size } = log.hold(upload).await.unwrap();
        let methods = Methods {
            log: Some(Arc::clone(&log)),
            ..Methods::default()
        };
        let call = |methods: &Methods, method: &str, body: Vec<u8>| {
            let (methods, method) = (methods.clone(), method.to_owned());
            async move { methods.call_charged(method, Body::new(body), PEER).await }
        };
        let ours = log.group().get();
        let theirs = Some([9; GROUP_LEN]);
        for (node, group, archive, stage) in [
            (NODE, ours, true, true),
            (NODE, None, true, true),
            (NODE + 1, ours, true, false),
            (NODE, theirs, false, false),
        ] {
            let case = format!("{node} {group:?}");
            let req = ArchiveRequest {
                group,
                sha256,
                offset: 1,
            };
            let part = call(&methods, METHOD_ARCHIVE, encode(&req).unwrap()).await;
            if archive {
                let part = part.unwrap();
                assert_eq!(part.charged(), part.len(), "{case}");
                assert_eq!(
                    decode(&part),
                    Ok(ArchivePart(bytes[1..].to_vec())),
                    "{case}"
                );
            } else {
                assert_eq!(part.unwrap_err().text, ERR_NOT_OURS, "{case}");
            }
            let req = StageRequest {
                node,
                group,
                archive: ArchiveId { sha256, size },
                from: "127.0.0.1:1".into(),
            };
            let staged = call(&methods, METHOD_STAGE, encode(&req).unwrap()).await;
            if stage {
                assert_eq!(decode(&staged.unwrap()), Ok(()), "{case}");
            } else {
                assert_eq!(staged.unwrap_err().text, ERR_NOT_OURS, "{case}");
            }
        }
        // One it does not hold, which nobody serves there.
        let lacking = StageRequest {
            node: NODE,
            group: ours,
            archive: ArchiveId {
                sha256,
                size: size + 1,
            },
            from: "127.0.0.1:1".into(),
        };
        let lacking = encode(&lacking).unwrap();
        let failed = call(&methods, METHOD_STAGE, lacking.clone()).await;
        let failed = failed.unwrap_err().text;
        assert!(failed.contains("refused"), "{failed}");
        let early = call(&Methods::default(), METHOD_STAGE, lacking).await;
        assert_eq!(early.unwrap_err().text, ERR_NOT_SERVING);
        for method in [METHOD_ARCHIVE, METHOD_STAGE] {
            assert!(call(&methods, method, vec![0xc0]).await.is_err());
        }
        let other = call(&methods, "Ronin.Other", vec![0xc0]).await;
        assert_eq!(other.unwrap_err().text, "unknown method Ronin.Other");
        log.shutdown().await;
    }

    // req: RFT-004 (a server agrees to the bootstrap of one server at a time,
    // and to none once it is in a group or founds one itself; it answers only
    // for its own ID)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_server_agrees_to_one_bootstrap() {
        let dirs = [(); 3].map(|()| tempfile::tempdir().unwrap());
        let alone = |i: usize| test_log(dirs[i].path(), (2, "127.0.0.1:1".into(), false));
        let ask = async |log: Option<&Arc<RaftLog>>, node, from| {
            let methods = Methods {
                log: log.cloned(),
                ..Methods::default()
            };
            let body = encode(&BootstrapRequest { node, from }).unwrap();
            let answer = methods.call(METHOD_BOOTSTRAP.into(), body, PEER).await;
            answer.map(|a| decode(&a).unwrap()).map_err(|e| e.text)
        };
        let member = Err("it is in a Raft group already".to_owned());
        let taken = Err("another server is about to bootstrap a group with it".to_owned());

        let fresh = alone(0).await;
        assert_eq!(ask(None, 2, 1).await, Err(ERR_NOT_SERVING.into()));
        assert_eq!(ask(Some(&fresh), 3, 1).await, Err(ERR_NOT_OURS.into()));
        for _ in 0..2 {
            assert_eq!(ask(Some(&fresh), 2, 1).await, Ok(()));
        }
        assert_eq!(ask(Some(&fresh), 2, 4).await, taken);
        assert_eq!(fresh.found().map(drop), taken);

        // One that asks others itself.
        let founder = alone(1).await;
        let founding = founder.found().unwrap();
        // A caller that names the server itself is another one all the same.
        for from in [1, 2] {
            assert_eq!(ask(Some(&founder), 2, from).await, taken);
        }
        let two = [1, 2].map(|id| (id, BasicNode::new("127.0.0.1:1")));
        founding.initialize(two.into()).await.unwrap();
        assert_eq!(ask(Some(&founder), 2, 1).await, member);

        let grouped = lone_log(dirs[2].path()).await;
        assert_eq!(ask(Some(&grouped), NODE, 2).await, member);
        assert_eq!(grouped.found().map(drop), member);
        for log in [fresh, founder, grouped] {
            log.shutdown().await;
        }
    }

    // req: WIRE-004 (cancel-safety: a forwarded write runs to its end when
    // the caller goes away mid-call, and holds the read budget until then)
    #[tokio::test]
    async fn a_forwarded_write_outlives_its_caller() {
        let dir = tempfile::tempdir().unwrap();
        let me = lone_log(dir.path()).await;
        let log = Arc::new(Gated::default());
        let methods = methods(Arc::clone(&log) as Arc<dyn Log>, &me, RPC_REPLY_BUDGET);
        let reads = Arc::new(Semaphore::new(1));
        let mut body = Body::new(encode(&put()).unwrap());
        body.hold(Arc::clone(&reads).try_acquire_owned().unwrap());
        let http = METHOD_HTTP.to_owned();
        let call = tokio::spawn(async move { methods.call_charged(http, body, PEER).await });
        tokio::time::timeout(Duration::from_secs(5), log.started.notified())
            .await
            .expect("the write started");
        call.abort();
        let _ = call.await;
        assert_eq!(reads.available_permits(), 0, "the write goes on");
        log.open.notify_one();
        until("the write ran to its end", &|| {
            log.done.load(Ordering::SeqCst)
        })
        .await;
        let back = tokio::time::timeout(Duration::from_secs(5), reads.acquire()).await;
        assert!(back.is_ok(), "the request's charge is back");
        // The gated log refuses every write: nothing was committed.
        assert_eq!(log.reader().snapshot().index(), 0);
        me.shutdown().await;
    }

    // req: WIRE-004 (raft safety Q9: a forwarded answer holds its size of
    // the reply budget while its peer does not read, until the write
    // deadline cuts it)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_forwarded_reply_holds_its_charge_until_written() {
        let dir = tempfile::tempdir().unwrap();
        let log = lone_log(dir.path()).await;
        // An answer far over a yamux stream window (256 KiB): a client that
        // does not read stalls it.
        let methods = methods(Arc::clone(&log) as Arc<dyn Log>, &log, RPC_REPLY_BUDGET);
        let job = serde_json::json!({"Job": {
            "ID": "large", "Name": "large", "Type": "service", "Datacenters": ["dc1"],
            "Meta": {"k": "v".repeat(700 << 10)},
            "TaskGroups": [{"Name": "g", "Tasks": [{"Name": "t", "Driver": "raw_exec"}]}],
        }});
        let register = HttpRequest {
            method: "PUT".into(),
            path_and_query: "/v1/jobs".into(),
            body: job.to_string().into_bytes(),
            ..HttpRequest::default()
        };
        let registered = methods.http.get().unwrap().clone().answer(register).await;
        assert_eq!(registered.status, 200, "{registered:?}");
        let request = encode(&get("/v1/job/large")).unwrap();
        let free = || methods.replies.available_permits();
        let reply = methods
            .call_charged(METHOD_HTTP.into(), Body::new(request.clone()), PEER)
            .await
            .unwrap();
        let size = reply.len();
        assert!(size > 700 << 10, "{size}");
        assert_eq!(free(), RPC_REPLY_BUDGET - size);
        drop(reply);
        assert_eq!(free(), RPC_REPLY_BUDGET);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let stop = CancellationToken::new();
        let limits = RpcLimits {
            write: Duration::from_secs(1),
            ..RpcLimits::default()
        };
        let served = serve_rpc_with(
            listener,
            (&log, methods.clone()),
            stop.clone(),
            limits,
            Arc::new(|_| {}),
        );
        // The session byte, then a yamux data frame (SYN, stream 1) that starts
        // with the stream's byte.
        let head = kiyome_rpc::RequestHeader {
            seq: 1,
            service_method: METHOD_HTTP.into(),
        };
        let call = [vec![STREAM_BYTE], encode(&head).unwrap(), request].concat();
        let mut frame = vec![SESSION_BYTE, 0, 0, 0, 1, 0, 0, 0, 1];
        frame.extend(u32::try_from(call.len()).unwrap().to_be_bytes());
        frame.extend(call);
        let mut client = TcpStream::connect(addr).await.unwrap();
        client.write_all(&frame).await.unwrap();
        until("the waiting reply holds its size", &|| {
            free() == RPC_REPLY_BUDGET - size
        })
        .await;
        until("the write deadline frees it", &|| {
            free() == RPC_REPLY_BUDGET
        })
        .await;
        drop(client);
        stop.cancel();
        served.await.unwrap();
        log.shutdown().await;
    }

    // req: WIRE-004 (raft safety Q9: no answer waits for room in the reply
    // budget: without it a committed write is still answered, and a read is
    // refused, both at once; with room a read is answered again)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn no_answer_waits_for_the_reply_budget() {
        let dir = tempfile::tempdir().unwrap();
        let log = lone_log(dir.path()).await;
        let methods = methods(Arc::clone(&log) as Arc<dyn Log>, &log, 1 << 10);
        let call = |req: HttpRequest| {
            let body = Body::new(encode(&req).unwrap());
            let call = methods.call_charged(METHOD_HTTP.into(), body, PEER);
            async { tokio::time::timeout(WAIT, call).await.expect("at once") }
        };
        let status = |reply: Body| decode::<HttpResponse>(&reply).unwrap().status;
        let full = Arc::clone(&methods.replies).try_acquire_many_owned(1 << 10);
        let full = full.unwrap();
        let written = call(put()).await.unwrap();
        assert_eq!(written.charged(), 0);
        assert_eq!(status(written), 200);
        let read = || call(get("/v1/namespace/n"));
        assert_eq!(read().await.unwrap_err().text, ERR_NO_ROOM);
        drop(full);
        let answer = read().await.unwrap();
        assert_eq!(answer.charged(), answer.len());
        assert_eq!(status(answer), 200);
        log.shutdown().await;
    }

    // req: WIRE-004 (raft safety Q9: only a GET carrying `index` is a
    // long-poll)
    #[test]
    fn a_long_poll_is_a_get_with_an_index() {
        for (req, is) in [
            (get("/v1/jobs?index=5"), true),
            (get("/v1/jobs?wait=5s&index=0"), true),
            (get("/v1/jobs?wait=5s&%69nde%78=5"), true),
            (get("/v1/jobs?prefix=index"), false),
            (get("/v1/jobs"), false),
            (
                HttpRequest {
                    path_and_query: "/v1/namespace?index=5".into(),
                    ..put()
                },
                false,
            ),
        ] {
            assert_eq!(long_poll(&req), is, "{req:?}");
        }
    }

    // req: WIRE-004 (raft safety Q9: forwarded long-polls that take every
    // stream they may do not hold up a forwarded write)
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_long_poll_does_not_hold_up_a_write() {
        let dirs = [tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap()];
        let stop = CancellationToken::new();
        let mut servers = Vec::new();
        for (node, dir) in (1..).zip(&dirs) {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap().to_string();
            let log = test_log(dir.path(), (node, addr.clone(), node == 1)).await;
            let methods = methods(Arc::clone(&log) as Arc<dyn Log>, &log, RPC_REPLY_BUDGET);
            let served = serve_rpc(listener, &log, methods, stop.clone());
            servers.push((log, addr, served));
        }
        let (leader, leads_at, _) = servers.first().unwrap();
        let (follower, follows_at, _) = servers.last().unwrap();
        let learner = BasicNode::new(follows_at);
        leader.raft().add_learner(2, learner, true).await.unwrap();
        let one = || {
            let cfg = PoolConfig {
                max_streams: 1,
                ..pool_config(FORWARD_TIMEOUT)
            };
            Pool::new(TokioNet, cfg)
        };
        let forwarder = Arc::new(PoolForwarder {
            log: Arc::clone(follower),
            pool: Arc::new(one()),
            blocking_pool: one(),
            leader_wait: LEADER_WAIT,
        });
        until("the follower knows its leader", &|| {
            forwarder.leader().as_ref() == Some(leads_at)
        })
        .await;
        // One holds the only stream, the other waits for it.
        let polls = [(); 2].map(|()| {
            let forwarder = Arc::clone(&forwarder);
            let poll = get("/v1/node/pools?index=1000000&wait=5m");
            tokio::spawn(async move { forwarder.forward(poll).await })
        });
        tokio::time::sleep(Duration::from_millis(300)).await;
        let write = tokio::time::timeout(WAIT, forwarder.forward(put())).await;
        let answer = write.expect("the write is not held up").unwrap();
        assert_eq!(answer.status, 200, "{answer:?}");
        for poll in polls {
            assert!(!poll.is_finished(), "it still waits");
            poll.abort();
        }
        follower.shutdown().await;
        leader.shutdown().await;
        stop.cancel();
        for (_, _, served) in servers {
            served.await.unwrap();
        }
    }

    // req: WIRE-004 (raft liveness Q7: a follower names its group: the node
    // ID it follows, leading another group at that address, refuses it; one too
    // large is not sent)
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_forwarded_request_names_its_group() {
        let dirs = [(); 3].map(|()| tempfile::tempdir().unwrap());
        // Another group whose only server is node 1, too.
        let other = lone_log(dirs[2].path()).await;
        let stop = CancellationToken::new();
        let mut servers = Vec::new();
        for (node, dir) in (NODE..=2).zip(&dirs) {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap().to_string();
            let log = test_log(dir.path(), (node, addr.clone(), node == NODE)).await;
            let methods = methods(Arc::clone(&other) as Arc<dyn Log>, &other, RPC_REPLY_BUDGET);
            let served = serve_rpc(listener, &log, methods, stop.clone());
            servers.push((log, addr, served));
        }
        let (leader, _, _) = servers.first().unwrap();
        let (follower, follows_at, _) = servers.last().unwrap();
        let learner = BasicNode::new(follows_at);
        leader.raft().add_learner(2, learner, true).await.unwrap();
        let forwarder = PoolForwarder {
            log: Arc::clone(follower),
            pool: Arc::new(forward_pool()),
            blocking_pool: blocking_pool(),
            leader_wait: LEADER_WAIT,
        };
        until("the follower knows its group", &|| {
            follower.group().get().is_some()
        })
        .await;
        assert!(forwarder.leader().is_some(), "it took it from its leader");
        let refused = forwarder.forward(put()).await.unwrap_err();
        assert_eq!(refused, ERR_NO_LEADER);
        let huge = HttpRequest {
            body: vec![0; MAX_VALUE],
            ..put()
        };
        let refused = forwarder.forward(huge).await.unwrap_err();
        assert_eq!(refused, ERR_TOO_LARGE);
        for log in [follower, leader, &other] {
            log.shutdown().await;
        }
        stop.cancel();
        for (_, _, served) in servers {
            served.await.unwrap();
        }
    }

    // req: WIRE-001, WIRE-004 (a leader that refuses the dial got nothing; after
    // any other failure the client sees what it was)
    #[test]
    fn a_refused_dial_is_no_leader() {
        let refused = CallError::Io(ErrorKind::ConnectionRefused.into());
        assert_eq!(node_error(refused), ERR_NO_LEADER);
        for other in [ErrorKind::BrokenPipe, ErrorKind::ConnectionReset] {
            let want = format!("{ERR_BROKEN}: {other}");
            assert_eq!(node_error(CallError::Io(other.into())), want);
        }
        assert_eq!(node_error(CallError::Remote("no".into())), "no");
    }

    // req: WIRE-004 (without a leader to send it to, a request is the 500 `No
    // cluster leader`)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_forward_needs_a_leader() {
        let dir = tempfile::tempdir().unwrap();
        let log = lone_log(dir.path()).await;
        let forwarder = PoolForwarder {
            log: Arc::clone(&log),
            pool: Arc::new(forward_pool()),
            blocking_pool: blocking_pool(),
            leader_wait: LEADER_WAIT,
        };
        assert_eq!(forwarder.leader(), None, "it leads");
        let refused = forwarder.forward(HttpRequest::default()).await.unwrap_err();
        assert_eq!(refused, ERR_NO_LEADER);
        log.shutdown().await;
    }

    /// Takes the 2.0.7 capture snapshot on `log`.
    async fn held(log: &RaftLog) -> ArchiveId {
        let archive = std::fs::File::open(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../fixtures/wire/rpc/nomad-2.0.7/snapshot.snap"
        ));
        log.hold(Box::new(archive.unwrap())).await.unwrap()
    }

    // req: WIRE-004, SNAP-001 (raft restore Q8, Q9: only the leader that is
    // named restores or says how far its state is; a server that restores for
    // itself needs no other)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_restore_and_an_index_are_for_a_leader() {
        let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
        let log = lone_log(dirs[0].path()).await;
        let archive = held(&log).await;
        let methods = Methods {
            log: Some(Arc::clone(&log)),
            ..Methods::default()
        };
        let last = || log.raft().metrics().borrow().last_log_index;
        let ours = log.group().get();
        let restore = |node, group, archive| RestoreRequest {
            node,
            group,
            archive,
            // Closed: it is not asked for what is here.
            from: "127.0.0.1:1".into(),
        };
        let before = last();
        for (node, group) in [(NODE + 1, ours), (NODE, Some([9; GROUP_LEN]))] {
            for (method, body) in [
                (METHOD_RESTORE, encode(&restore(node, group, archive))),
                (METHOD_INDEX, encode(&IndexRequest { node, group })),
            ] {
                let refused = methods.call(method.into(), body.unwrap(), PEER).await;
                assert_eq!(refused.unwrap_err().text, ERR_NO_LEADER, "{method} {node}");
            }
        }
        for (method, body) in [
            (METHOD_RESTORE, encode(&restore(NODE, ours, archive))),
            (
                METHOD_INDEX,
                encode(&IndexRequest {
                    node: NODE,
                    group: ours,
                }),
            ),
        ] {
            let early = Methods::default();
            let early = early.call(method.into(), body.unwrap(), PEER).await;
            assert_eq!(early.unwrap_err().text, ERR_NOT_SERVING);
            let bad = methods.call(method.into(), vec![0xc0], PEER).await;
            assert_ne!(bad.unwrap_err().text, unknown_method(method).text);
        }
        // One that nobody hands out.
        let lacking = ArchiveId {
            sha256: [7; 32],
            ..archive
        };
        let body = encode(&restore(NODE, ours, lacking)).unwrap();
        let refused = methods.call(METHOD_RESTORE.into(), body, PEER).await;
        let refused = refused.unwrap_err().text;
        let lead = "failed to restore from snapshot: server 127.0.0.1:1 does not hold the archive";
        assert!(refused.starts_with(lead), "{refused}");
        assert_eq!(last(), before);

        let index = || log.reader().snapshot().index();
        let forwarder = forwarder(&log);
        let body = encode(&restore(NODE, ours, archive)).unwrap();
        let restored = methods.call(METHOD_RESTORE.into(), body, PEER).await;
        assert_eq!(decode(&restored.unwrap()), Ok(index()));
        let restored = forwarder.restore(archive).await;
        assert_eq!(restored, Ok(index()), "it leads");
        assert_eq!(last(), before.map(|i| i + 2));
        let body = encode(&IndexRequest {
            node: NODE,
            group: None,
        });
        let answer = methods.call(METHOD_INDEX.into(), body.unwrap(), PEER).await;
        assert_eq!(decode(&answer.unwrap()), Ok(index()));
        assert_eq!(forwarder.index().await, Ok(index()));
        log.halt("the disk is full");
        let body = encode(&IndexRequest {
            node: NODE,
            group: ours,
        });
        let refused = methods.call(METHOD_INDEX.into(), body.unwrap(), PEER).await;
        let halted = "the log halted: the disk is full";
        assert_eq!(refused.unwrap_err().text, halted);
        assert_eq!(forwarder.index().await, Err(halted.to_owned()));
        log.shutdown().await;

        let alone = (NODE + 1, "127.0.0.1:1".to_owned(), false);
        let alone = test_log(dirs[1].path(), alone).await;
        let archive = held(&alone).await;
        let forwarder = self::forwarder(&alone);
        let none = Err(ERR_NO_LEADER.to_owned());
        assert_eq!(forwarder.restore(archive).await, none);
        assert_eq!(forwarder.index().await, none);
        let body = encode(&IndexRequest {
            node: NODE + 1,
            group: None,
        });
        let methods = Methods {
            log: Some(Arc::clone(&alone)),
            ..Methods::default()
        };
        let refused = methods.call(METHOD_INDEX.into(), body.unwrap(), PEER).await;
        assert_eq!(refused.unwrap_err().text, ERR_NO_LEADER);
        alone.shutdown().await;
    }

    fn forwarder(log: &Arc<RaftLog>) -> PoolForwarder {
        PoolForwarder {
            log: Arc::clone(log),
            pool: Arc::new(forward_pool()),
            blocking_pool: blocking_pool(),
            leader_wait: LEADER_WAIT,
        }
    }

    /// The forwarder of a follower whose leader's address is `leads_at`, where
    /// a test answers for it. The leader itself is shut down.
    async fn followed(dirs: &[tempfile::TempDir; 2], leads_at: String) -> PoolForwarder {
        followed_with(dirs, leads_at, None).await
    }

    /// [`followed`], with server `NODE + 3` in the group at the address `other`.
    async fn followed_with(
        dirs: &[tempfile::TempDir; 2],
        leads_at: String,
        other: Option<String>,
    ) -> PoolForwarder {
        let leader = test_log(dirs[0].path(), (NODE, leads_at.clone(), true)).await;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let log = test_log(dirs[1].path(), (NODE + 1, addr.clone(), false)).await;
        // Ends with the test's runtime.
        drop(serve_rpc(
            listener,
            &log,
            Methods::default(),
            CancellationToken::new(),
        ));
        for (node, addr, caught_up) in other
            .map(|other| (NODE + 3, other, false))
            .into_iter()
            .chain([(NODE + 1, addr, true)])
        {
            let learner = BasicNode::new(addr);
            let added = leader.raft().add_learner(node, learner, caught_up).await;
            added.unwrap();
        }
        let forwarder = forwarder(&log);
        until("the follower knows its leader", &|| {
            forwarder.leader().as_ref() == Some(&leads_at)
        })
        .await;
        leader.shutdown().await;
        forwarder
    }

    /// Has the server of `forwarder` follow `node`, elected in `term`.
    async fn follow(forwarder: &PoolForwarder, term: u64, node: u64) {
        let heartbeat = AppendEntriesRequest {
            vote: Vote::new_committed(term, node),
            prev_log_id: None,
            entries: Vec::new(),
            leader_commit: None,
        };
        let raft = forwarder.log.raft();
        raft.append_entries(heartbeat).await.unwrap();
        let mut metrics = raft.metrics();
        let follows = metrics.wait_for(|m| m.current_leader == Some(node));
        follows.await.unwrap();
    }

    /// Answers every request with this, or never; tells the methods.
    #[derive(Clone)]
    struct Fake(Option<fn(&str) -> Reply>, UnboundedSender<String>);

    impl Router for Fake {
        async fn call(&self, method: String, _: Vec<u8>, _: SocketAddr) -> Reply {
            self.1.send(method.clone()).unwrap();
            match self.0 {
                Some(answer) => answer(&method),
                None => std::future::pending().await,
            }
        }
    }

    /// Serves `router` on `listener`, but no Raft.
    async fn fake(listener: TcpListener, router: impl Router) {
        loop {
            let (mut io, peer) = listener.accept().await.unwrap();
            if io.read_u8().await.unwrap() != SESSION_BYTE {
                continue;
            }
            let config = session_config();
            tokio::spawn(serve_session(Box::new(io), peer, router.clone(), config));
        }
    }

    const ARCHIVE: ArchiveId = ArchiveId {
        sha256: [7; 32],
        size: 3,
    };

    // req: WIRE-004 (request limits Q6: a read that the leader has no room to
    // answer is a 503, like one this server has none for)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_leader_without_room_is_a_503() {
        let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let (asks, _asked) = unbounded_channel();
        let full = Fake(Some(|_| Err(ERR_NO_ROOM.into())), asks);
        tokio::spawn(fake(listener, full));
        let forwarder = followed(&dirs, addr).await;
        for path in ["/v1/jobs", "/v1/jobs?index=1"] {
            let answer = forwarder.forward(get(path)).await.unwrap();
            assert_eq!(answer.status, 503, "{path}");
            assert_eq!(answer.body, ERR_NO_ROOM.as_bytes());
        }
        forwarder.log.shutdown().await;
    }

    // req: WIRE-004, SNAP-001 (raft restore Q6, Q8: what the leader answers is
    // the answer; one that runs an older ronin is named, and nothing was
    // restored)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_leader_that_refuses_a_restore_is_heard() {
        let own: fn(&str) -> Reply = |_| Err("its own words".into());
        let at = |addr: &str| {
            [
                format!(
                    "failed to restore from snapshot: server {addr} cannot take part in a restore"
                ),
                format!(
                    "the leader {addr} runs an older ronin, which cannot say how far its state \
                     is; save through that server, or this server's own state with ?stale"
                ),
            ]
        };
        for (answer, older) in [(own, false), (|method| Err(unknown_method(method)), true)] {
            let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap().to_string();
            let (asks, mut asked) = unbounded_channel();
            tokio::spawn(fake(listener, Fake(Some(answer), asks)));
            let forwarder = followed(&dirs, addr.clone()).await;
            let restored = forwarder.restore(ARCHIVE).await.unwrap_err();
            let index = forwarder.index().await.unwrap_err();
            let want = if older {
                at(&addr)
            } else {
                [(); 2].map(|()| "its own words".to_owned())
            };
            assert_eq!([restored, index], want);
            for method in [METHOD_RESTORE, METHOD_INDEX] {
                assert_eq!(asked.try_recv().unwrap(), method);
            }
            assert!(asked.is_empty(), "each once");
            forwarder.log.shutdown().await;
        }
    }

    // req: WIRE-004, SNAP-001 (what the leader says to a restore and of its
    // state comes back)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_leaders_index_comes_back() {
        let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let (asks, _asked) = unbounded_channel();
        let leader = Fake(Some(|_| Ok(encode(&7_u64)?)), asks);
        tokio::spawn(fake(listener, leader));
        let forwarder = followed(&dirs, addr).await;
        assert_eq!(forwarder.restore(ARCHIVE).await, Ok(7));
        assert_eq!(forwarder.index().await, Ok(7));
        forwarder.log.shutdown().await;
    }

    // req: WIRE-004, SNAP-001 (raft restore Q7, Q8: a restore that was sent may
    // be applied, whatever became of its connection, and is not sent twice; one
    // that never was is not)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_lost_connection_leaves_a_restore_open() {
        let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let sent = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&sent);
        let cut = tokio::spawn(async move {
            loop {
                let (mut io, _) = listener.accept().await.unwrap();
                let mut got = Vec::new();
                let method = METHOD_RESTORE.as_bytes();
                while !got.windows(method.len()).any(|w| w == method) {
                    assert_ne!(io.read_buf(&mut got).await.unwrap(), 0);
                }
                count.fetch_add(1, Ordering::SeqCst);
            }
        });
        let forwarder = followed(&dirs, addr).await;
        let lost = forwarder.restore(ARCHIVE).await.unwrap_err();
        assert_eq!(lost, ERR_LEADERSHIP_LOST);
        assert_eq!(sent.load(Ordering::SeqCst), 1);
        cut.abort();
        assert!(cut.await.unwrap_err().is_cancelled());
        let refused = forwarder.restore(ARCHIVE).await.unwrap_err();
        assert_eq!(refused, ERR_NO_LEADER, "nobody listens there");
        forwarder.log.shutdown().await;
    }

    // req: WIRE-004, SNAP-001 (raft restore Q8: a leader that is silent is
    // waited for while this server follows it, and `leader_wait` after; then the
    // restore is open)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_restore_does_not_wait_for_a_leader_that_is_gone() {
        let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let (asks, mut asked) = unbounded_channel();
        tokio::spawn(fake(listener, Fake(None, asks)));
        let wait = Duration::from_secs(1);
        let mut forwarder = followed(&dirs, addr).await;
        forwarder.leader_wait = wait;
        let forwarder = Arc::new(forwarder);
        let restoring = || {
            let forwarder = Arc::clone(&forwarder);
            tokio::spawn(async move { forwarder.restore(ARCHIVE).await })
        };
        let restore = restoring();
        assert_eq!(asked.recv().await.unwrap(), METHOD_RESTORE);
        follow(&forwarder, 9, NODE + 2).await;
        tokio::time::sleep(wait / 10).await;
        follow(&forwarder, 10, NODE).await;
        tokio::time::sleep(wait).await;
        assert!(!restore.is_finished(), "its leader came back");
        follow(&forwarder, 11, NODE + 2).await;
        let gone = Instant::now();
        let answer = tokio::time::timeout(WAIT, restore).await.expect("answered");
        assert_eq!(answer.unwrap(), Err(ERR_LEADERSHIP_LOST.to_owned()));
        assert!(gone.elapsed() >= wait, "{:?}", gone.elapsed());

        // This server's Raft stops: it follows nobody any more.
        follow(&forwarder, 12, NODE).await;
        let restore = restoring();
        assert_eq!(asked.recv().await.unwrap(), METHOD_RESTORE);
        forwarder.log.shutdown().await;
        let answer = tokio::time::timeout(WAIT, restore).await.expect("answered");
        assert_eq!(answer.unwrap(), Err(ERR_LEADERSHIP_LOST.to_owned()));
    }

    /// The body of a registration.
    fn registration() -> Vec<u8> {
        encode(&node_rpc::request()).unwrap()
    }

    /// A node method over [`node_rpc::leading`], on the server of `me`.
    fn node_methods(me: Option<&Arc<RaftLog>>, nodes: NodeRpc) -> Methods {
        Methods {
            log: me.cloned(),
            replies: Arc::clone(&nodes.replies),
            nodes: Arc::new(OnceLock::from(nodes)),
            ..Methods::default()
        }
    }

    // req: WIRE-004 (a call for a node that a follower passes on names the
    // leader and the group, as a forwarded HTTP request does)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_call_for_another_leader_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let log = lone_log(dir.path()).await;
        let ours = log.group().get();
        let methods = node_methods(Some(&log), node_rpc::leading());
        let request = |leader, group, body| {
            encode(&NodeRequest {
                leader,
                group,
                method: METHOD_REGISTER.into(),
                body,
            })
            .unwrap()
        };
        let to = |leader, group| request(leader, group, registration());
        let passed = |body| request(NODE, ours, body);
        let call = async |methods: &Methods, method: &str, body: Vec<u8>| {
            let body = Body::new(body);
            let answer = methods.call_charged(method.into(), body, PEER).await;
            answer.map_err(|e| e.text)
        };
        for other in [to(NODE + 1, ours), to(NODE, Some([9; GROUP_LEN]))] {
            let refused = call(&methods, METHOD_NODE, other).await;
            assert_eq!(refused.unwrap_err(), ERR_NO_LEADER);
        }
        let malformed = call(&methods, METHOD_NODE, registration()).await;
        assert_eq!(malformed.unwrap_err(), ERR_BAD_NODE_REQUEST);
        // The body is bytes in the one and the request itself in the other.
        let deep = [&b"\x81\xa1x"[..], &[0x91; 200], &[0xc0]].concat();
        for (method, body) in [(METHOD_NODE, passed(deep.clone())), (METHOD_REGISTER, deep)] {
            let refused = call(&methods, method, body).await;
            assert_eq!(refused.unwrap_err(), "nesting deeper than 100 levels");
        }
        for (method, body) in [
            (METHOD_NODE, to(NODE, ours)),
            (METHOD_NODE, to(NODE, None)),
            (METHOD_REGISTER, registration()),
        ] {
            let early = call(&Methods::default(), method, body.clone()).await;
            assert_eq!(early.unwrap_err(), ERR_NOT_SERVING);
            let answer = call(&methods, method, body).await.unwrap();
            assert_eq!(answer.charged(), answer.len());
            let answer: ronin_structs::NodeUpdateResponse = decode(&answer).unwrap();
            assert_eq!(answer.num_nodes, 1);
        }
        log.shutdown().await;
    }

    // req: WIRE-001, RFT-002 (a registration that waits in the log is answered
    // once this leader has lost its majority)
    #[tokio::test]
    async fn a_registration_does_not_wait_for_a_majority_that_is_gone() {
        let dir = tempfile::tempdir().unwrap();
        let raft = lone_log(dir.path()).await;
        let log = Arc::new(Gated::default());
        let mut nodes = node_rpc::leading();
        nodes.api.log = Arc::clone(&log) as Arc<dyn Log>;
        nodes.api.cluster = Arc::new(raft_cluster(&raft));
        let methods = node_methods(None, nodes);
        let call = methods.call(METHOD_REGISTER.into(), registration(), PEER);
        let lose = async {
            log.started.notified().await;
            // A second voter that nobody runs: the change never commits.
            let raft = raft.raft();
            let nobody = BasicNode::new("127.0.0.1:1");
            raft.add_learner(NODE + 1, nobody, false).await.unwrap();
            let (raft, voters) = (raft.clone(), [NODE, NODE + 1]);
            tokio::spawn(async move { raft.change_membership(voters, false).await });
        };
        let both = Box::pin(async { tokio::join!(call, lose) });
        let (answer, ()) = tokio::time::timeout(WAIT, both).await.expect("answered");
        assert_eq!(answer.unwrap_err().text, ERR_LEADERSHIP_LOST);
        raft.shutdown().await;
    }

    // req: WIRE-001 (cancel-safety: a registration runs to its end when its
    // caller goes away, and keeps the charge of its request until then)
    #[tokio::test]
    async fn a_registration_outlives_its_caller() {
        let log = Arc::new(Gated::default());
        let mut nodes = node_rpc::leading();
        nodes.api.log = Arc::clone(&log) as Arc<dyn Log>;
        let methods = node_methods(None, nodes);
        let reads = Arc::new(Semaphore::new(1));
        let mut body = Body::new(registration());
        body.hold(Arc::clone(&reads).try_acquire_owned().unwrap());
        let call = tokio::spawn(async move {
            let method = METHOD_REGISTER.to_owned();
            methods.call_charged(method, body, PEER).await
        });
        let started = tokio::time::timeout(WAIT, log.started.notified()).await;
        started.expect("the write started");
        call.abort();
        let _ = call.await;
        assert_eq!(reads.available_permits(), 0, "the write goes on");
        log.open.notify_waiters();
        let back = tokio::time::timeout(WAIT, reads.acquire()).await;
        assert!(back.is_ok(), "the request's charge is back");
    }

    // req: WIRE-004 (a follower passes a call for a node on once, and its
    // client hears the leader's own words; without a leader it answers itself)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[allow(clippy::too_many_lines)] // one follower for all of it
    async fn a_follower_passes_a_node_call_on() {
        let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let (asks, mut asked) = unbounded_channel();
        let leader = Fake(
            Some(|_| {
                static ASKED: AtomicBool = AtomicBool::new(false);
                if ASKED.swap(true, Ordering::Relaxed) {
                    Ok(encode(&"done").unwrap())
                } else {
                    Err("Permission denied".into())
                }
            }),
            asks,
        );
        tokio::spawn(fake(listener, leader));
        let forwarder = Arc::new(followed(&dirs, addr).await);
        let follower = NodeRpc {
            forwarder: Some(Arc::clone(&forwarder)),
            ..node_rpc::leading()
        };
        let call = |passed_on| {
            let follower = follower.clone();
            async move {
                let body = registration();
                let answer = follower
                    .call(
                        METHOD_REGISTER,
                        &body,
                        passed_on,
                        &follower.patience(None),
                        &CancellationToken::new(),
                    )
                    .await;
                answer.map_err(|e| e.text)
            }
        };
        assert_eq!(call(false).await, Err("Permission denied".into()));
        assert_eq!(call(false).await, Ok(encode(&"done").unwrap()));
        // A node that is not here yet: the leader says whether it knows it.
        let read = |allow_stale| {
            let follower = follower.clone();
            async move {
                let req = NodeSpecificRequest {
                    allow_stale,
                    ..node_rpc::read(0)
                };
                let body = Body::new(encode(&req).unwrap());
                let answer = follower.asked::<NodeSpecificRequest>(body, None);
                tokio::time::timeout(WAIT, answer)
                    .await
                    .unwrap()
                    .unwrap()
                    .into_vec()
            }
        };
        assert_eq!(read(true).await, encode(&"done").unwrap());
        for _ in 0..3 {
            assert_eq!(asked.try_recv().unwrap(), METHOD_NODE);
        }
        assert!(
            call(true).await.is_ok(),
            "answered here, not passed on again"
        );
        let here: NodeClientAllocsResponse = decode(&read(true).await).unwrap();
        assert_eq!(here.index, 1);
        assert!(asked.is_empty(), "the node is here now");
        assert_eq!(read(false).await, encode(&"done").unwrap());
        assert_eq!(asked.try_recv().unwrap(), METHOD_NODE);
        let huge = follower
            .call(
                METHOD_REGISTER,
                &vec![0; 2 << 20],
                false,
                &follower.patience(None),
                &CancellationToken::new(),
            )
            .await;
        assert_eq!(huge.unwrap_err().text, ronin_server::nodes::ERR_BODY);
        assert!(asked.is_empty(), "neither is sent");
        // The largest report crosses to the leader, which alone looks into it.
        let mut report = vec![0; MAX_UPDATES_BODY];
        let sent = follower
            .call(
                METHOD_UPDATE_ALLOC,
                &report,
                false,
                &follower.patience(None),
                &CancellationToken::new(),
            )
            .await;
        assert_eq!(sent.map_err(|e| e.text), Ok(encode(&"done").unwrap()));
        assert_eq!(asked.try_recv().unwrap(), METHOD_NODE);
        report.push(0);
        let huge = follower
            .call(
                METHOD_UPDATE_ALLOC,
                &report,
                false,
                &follower.patience(None),
                &CancellationToken::new(),
            )
            .await;
        assert_eq!(huge.unwrap_err().text, ERR_UPDATES_BODY);
        assert!(asked.is_empty());
        forwarder.log.shutdown().await;
    }

    /// A server with a state of its own, which only the test writes.
    #[derive(Clone)]
    struct Alone {
        log: Arc<RaftLog>,
        addr: String,
        methods: Methods,
        kept: Arc<node_rpc::Kept>,
        clock: FakeClock,
        cluster: Arc<dyn ClusterStatus>,
    }

    impl Alone {
        /// How many calls run here: each holds the cluster's status.
        fn calls(&self) -> usize {
            Arc::strong_count(&self.cluster) - 2
        }

        /// What a client is told that has seen `seen`.
        async fn read(&self, seen: u64, allow_stale: bool) -> Result<(u64, Vec<String>), String> {
            self.ask(&NodeSpecificRequest {
                allow_stale,
                ..node_rpc::read(seen)
            })
            .await
        }

        async fn ask(&self, req: &NodeSpecificRequest) -> Result<(u64, Vec<String>), String> {
            let body = Body::new(encode(req).unwrap());
            let method = METHOD_GET_CLIENT_ALLOCS.to_owned();
            let answer = self.methods.call_charged(method, body, PEER);
            let answer = tokio::time::timeout(WAIT, answer).await.unwrap();
            let answer: NodeClientAllocsResponse = decode(&answer.map_err(|e| e.text)?).unwrap();
            Ok((answer.index, answer.allocs.unwrap().into_keys().collect()))
        }
    }

    impl Alone {
        /// This server, where a call hardly waits for a leader.
        fn hasty(&self) -> Self {
            let nodes = NodeRpc {
                forwarder: Some(Arc::new(PoolForwarder {
                    leader_wait: Duration::from_millis(50),
                    ..forwarder(&self.log)
                })),
                ..self.methods.nodes.get().unwrap().clone()
            };
            Self {
                methods: node_methods(Some(&self.log), nodes),
                ..self.clone()
            }
        }
    }

    /// A leader and its follower, both with the node of [`node_rpc::request`].
    /// They end with the test's runtime.
    async fn leader_and_follower(dirs: &[tempfile::TempDir; 2]) -> [Alone; 2] {
        servers(dirs, false, LEADER_WAIT).await.0
    }

    /// [`leader_and_follower`], which wait for a leader for `leader_wait`; with `real`
    /// each reads the state of its Raft log instead of its own. And the leader of
    /// the first one's log.
    async fn servers(
        dirs: &[tempfile::TempDir; 2],
        real: bool,
        leader_wait: Duration,
    ) -> ([Alone; 2], LeaderHandle) {
        let one = async |node: u64, dir: &tempfile::TempDir| {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap().to_string();
            let (log, leader) = held_log(dir.path(), (node, addr.clone(), node == NODE)).await;
            let (mut nodes, kept, clock) = node_rpc::reading();
            if real {
                nodes.api.log = Arc::clone(&log) as Arc<dyn Log>;
            }
            if node != NODE {
                nodes.api.leader.as_ref().unwrap().with(Leader::revoke);
            }
            let cluster = Arc::clone(&nodes.api.cluster);
            let forwarder = Some(Arc::new(PoolForwarder {
                leader_wait,
                ..forwarder(&log)
            }));
            let methods = node_methods(Some(&log), NodeRpc { forwarder, ..nodes });
            let stop = CancellationToken::new();
            drop(serve_rpc(listener, &log, methods.clone(), stop));
            let server = Alone {
                log,
                addr,
                methods,
                kept,
                clock,
                cluster,
            };
            (server, leader)
        };
        let (first, held) = one(NODE, &dirs[0]).await;
        let servers = [first, one(NODE + 1, &dirs[1]).await.0];
        let [leader, follower] = &servers;
        let learner = BasicNode::new(&follower.addr);
        let added = leader.log.raft().add_learner(NODE + 1, learner, true);
        added.await.unwrap();
        let mut follows = follower.log.raft().metrics();
        let known = follows.wait_for(|m| m.current_leader == Some(NODE));
        known.await.unwrap();
        (servers, held)
    }

    /// Whether `call` still waits after a while.
    async fn waits<T>(call: &mut Pin<&mut impl Future<Output = T>>) -> bool {
        let while_ = Duration::from_millis(100);
        tokio::time::timeout(while_, call).await.is_err()
    }

    // req: WIRE-001, WIRE-004 (a read waits on the server that was asked and
    // nowhere else, holding nothing of its request, and ends with its caller)
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_waiting_read_ends_with_its_caller() {
        let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
        let [leader, follower] = &leader_and_follower(&dirs).await;
        let running = |want| async move {
            let what = format!("calls at the follower and the leader: {want:?}");
            until(&what, &|| (follower.calls(), leader.calls()) == want).await;
        };
        let request = |allow_stale| {
            let req = NodeSpecificRequest {
                allow_stale,
                ..node_rpc::read(5)
            };
            encode(&req).unwrap()
        };
        for (asked, stale, want) in [
            (follower, false, (1, 0)),
            (follower, true, (1, 0)),
            (leader, false, (0, 1)),
        ] {
            let room = Arc::new(Semaphore::new(1));
            let mut body = Body::new(request(stale));
            body.hold(Arc::clone(&room).try_acquire_owned().unwrap());
            let method = METHOD_GET_CLIENT_ALLOCS.to_owned();
            {
                let mut call = pin!(asked.methods.call_charged(method, body, PEER));
                assert!(waits(&mut call).await);
                assert_eq!(room.available_permits(), 1, "{stale}");
            }

            let (pool, body) = (Pool::new(TokioNet, pool_config(WAIT * 2)), request(stale));
            tokio::select! {
                r = pool.call(&asked.addr, METHOD_GET_CLIENT_ALLOCS, &body) => panic!("{r:?}"),
                () = running(want) => {}
            }
            running((0, 0)).await;
        }
        for server in [follower, leader] {
            server.log.shutdown().await;
        }
    }

    // req: WIRE-001, WIRE-004 (what may not be stale waits for the news here,
    // and is the leader's, which can have more; so it is at the end of the wait. If not
    // even the leader has the index that the client sent, a follower says so: a client
    // stops what an older answer lacks. As recorded the leader itself answers)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_followers_strict_read_has_the_leaders_news() {
        let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
        let [leader, follower] = &leader_and_follower(&dirs).await;
        let mut call = pin!(follower.read(5, false));
        assert!(waits(&mut call).await);
        leader.kept.has_alloc("a", 8);
        leader.kept.has_alloc("b", 9);
        assert!(waits(&mut call).await, "no news here yet");
        follower.kept.has_alloc("a", 8);
        let both = vec!["a".to_owned(), "b".to_owned()];
        assert_eq!(call.await, Ok((9, both)));

        let mut call = pin!(follower.read(9, false));
        assert!(waits(&mut call).await);
        leader.kept.has_alloc("c", 10);
        follower.clock.advance(Duration::from_mins(6));
        assert_eq!(call.await.unwrap().0, 10);

        for stale in [false, true] {
            let mut call = pin!(follower.read(30, stale));
            assert!(waits(&mut call).await);
            follower.clock.advance(Duration::from_mins(6));
            let behind = "the servers are behind the index that the node has seen";
            assert_eq!(call.await, Err(behind.to_owned()));
            let mut call = pin!(leader.read(30, stale));
            assert!(waits(&mut call).await);
            leader.clock.advance(Duration::from_mins(6));
            let all = ["a", "b", "c"].map(str::to_owned).to_vec();
            assert_eq!(call.await, Ok((10, all)));
        }
        for server in [follower, leader] {
            server.log.shutdown().await;
        }
    }

    // req: WIRE-001, WIRE-004 (a follower that lacks the node, from the first or
    // after a purge, asks the leader: it may only be behind. Then it waits until
    // it has the node, or tells what the leader has when the time is over)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_follower_that_lacks_the_node_asks_the_leader() {
        let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
        let [leader, follower] = &leader_and_follower(&dirs).await;
        for server in [leader, follower] {
            server.kept.has_alloc("a", 8);
        }
        // Purged and registered again, which the follower has not seen yet.
        leader.kept.purge(9);
        leader.kept.register(10);
        leader.kept.has_alloc("b", 11);
        let mut open = pin!(follower.read(8, true));
        assert!(waits(&mut open).await);
        follower.kept.purge(9);
        assert!(waits(&mut open).await, "it is there again");
        // The same for one that comes only now.
        let mut late = pin!(follower.read(8, true));
        assert!(waits(&mut late).await);
        let fresh = follower.read(0, true).await.unwrap();
        assert_eq!(fresh.0, 11, "the leader's");
        follower.kept.register(10);
        follower.kept.has_alloc("b", 11);
        let both = vec!["a".to_owned(), "b".to_owned()];
        assert_eq!(open.await, Ok((11, both.clone())));
        assert_eq!(late.await, Ok((11, both.clone())));

        // It never comes here: the leader's answer.
        leader.kept.purge(12);
        leader.kept.register(13);
        let mut open = pin!(follower.read(11, true));
        follower.kept.purge(12);
        assert!(waits(&mut open).await);
        follower.clock.advance(Duration::from_mins(6));
        assert_eq!(open.await, Ok((11, both)));

        // Purged on both: the open one ends, the next is refused.
        follower.kept.register(15);
        let mut open = pin!(follower.read(15, true));
        let mut strict = pin!(follower.read(15, false));
        assert!(waits(&mut open).await);
        assert!(waits(&mut strict).await);
        leader.kept.purge(16);
        let refused = Err("Permission denied".to_owned());
        assert_eq!(follower.read(7, false).await, refused, "it did not wait");
        follower.clock.advance(Duration::from_mins(6));
        assert_eq!(strict.await, Ok((11, Vec::new())), "only the leader knows");
        follower.kept.purge(16);
        assert_eq!(open.await, Ok((11, Vec::new())));
        for stale in [false, true] {
            for seen in [0, 15] {
                assert_eq!(follower.read(seen, stale).await, refused);
                // It leads: it asks nobody else.
                assert_eq!(leader.read(seen, stale).await, refused);
            }
        }
        for server in [follower, leader] {
            server.log.shutdown().await;
        }
    }

    // req: WIRE-001, WIRE-004 (a follower that started from its snapshot has a
    // higher index than its leader's allocations: the answer has that one, or the
    // client would ask again at once, without end)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_strict_read_at_a_restarted_follower_makes_no_loop() {
        let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
        let [leader, follower] = &leader_and_follower(&dirs).await;
        for server in [leader, follower] {
            server.kept.has_alloc("a", 8);
        }
        follower.kept.restart(100);
        leader.kept.at(100, |_| {});
        let answer = follower.read(8, false).await;
        assert_eq!(answer, Ok((100, vec!["a".to_owned()])));
        assert!(waits(&mut pin!(follower.read(100, false))).await);
        for server in [follower, leader] {
            server.log.shutdown().await;
        }
    }

    /// Keeps the server of `leader` from applying more than one entry until it is
    /// dropped.
    struct AppliesLate(
        std::sync::mpsc::Sender<()>,
        Option<std::thread::JoinHandle<()>>,
    );

    impl AppliesLate {
        fn new(leader: &LeaderHandle) -> Self {
            let (release, released) = std::sync::mpsc::channel();
            let (holds, held) = std::sync::mpsc::channel();
            let leader = leader.clone();
            let holder = std::thread::spawn(move || {
                leader.with(|_| {
                    holds.send(()).unwrap();
                    released.recv().unwrap();
                });
            });
            held.recv().unwrap();
            Self(release, Some(holder))
        }
    }

    impl Drop for AppliesLate {
        fn drop(&mut self) {
            let _ = self.0.send(());
            self.1.take().unwrap().join().unwrap();
        }
    }

    // req: WIRE-001, WIRE-004, RFT-002 (a follower can have applied what its leader
    // committed and has not applied yet itself: the leader answers once it has, a
    // read of allocations as well as one whose node was purged)
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_leader_that_applies_late_is_waited_for() {
        let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
        let ([leader, follower], held) = &servers(&dirs, true, WAIT).await;
        let node = node_rpc::request().node.unwrap();
        leader.log.write(Write::UpsertNode(node)).await.unwrap();
        let state = |server: &Alone| server.log.reader().snapshot();
        let has = |server: &Alone| state(server).allocs_by_node(node_rpc::ID).count();
        let write = |write| {
            let log = Arc::clone(&leader.log);
            tokio::spawn(async move { log.write(write).await })
        };

        let late = AppliesLate::new(held);
        // It stops in the first one, which its state has already.
        let writes = ["a", "b"].map(|id| write(node_rpc::places(id)));
        until("the follower applied both", &|| has(follower) == 2).await;
        assert!(has(leader) < 2);
        let mut call = pin!(follower.read(1, false));
        let mut fetch = pin!(follower.fetch(&["a", "b"], 1, false));
        assert!(waits(&mut call).await, "no error");
        assert!(waits(&mut fetch).await, "no error");
        drop(late);
        let (seen, allocs) = call.await.unwrap();
        assert_eq!(allocs.len(), 2);
        assert_eq!(fetch.await, whole(seen, &["a", "b"]));
        for write in writes {
            write.await.unwrap().unwrap();
        }

        let mut open = pin!(follower.read(seen, true));
        assert!(waits(&mut open).await);
        let late = AppliesLate::new(held);
        let node_id = node_rpc::ID.to_owned();
        let purge = Write::NodePurge {
            node_id,
            recorded: true,
        };
        // The first of the two is in the leader's state, so the order matters.
        let before = state(follower).index();
        let first = write(Write::Cancel(Vec::new()));
        until("the follower applied the first", &|| {
            state(follower).index() > before
        })
        .await;
        let writes = [first, write(purge)];
        let gone = || state(follower).node(node_rpc::ID).is_none();
        until("the follower applied the purge", &gone).await;
        assert!(state(leader).node(node_rpc::ID).is_some());
        assert!(waits(&mut open).await, "no error");
        drop(late);
        assert_eq!(open.await.unwrap().1, Vec::<String>::new());
        for write in writes {
            write.await.unwrap().unwrap();
        }
        for server in [follower, leader] {
            server.log.shutdown().await;
        }
    }

    // req: ACL-004, WIRE-001, WIRE-004 (an identity goes to the leader as it came:
    // a follower that has the key takes it itself, one that has none yet asks the
    // leader, and goes on alone once it has it. Each signs for itself)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_follower_takes_an_identity() {
        let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
        let [leader, follower] = &leader_and_follower(&dirs).await;
        let pkcs8 = identities::KEY.pkcs8().unwrap();
        let has_key = |server: &Alone, index| {
            let key = pkcs8.clone().into();
            server
                .kept
                .at(index, |txn| txn.set_missing_signing_key(key));
        };
        has_key(leader, 6);
        leader
            .kept
            .at(8, |txn| txn.upsert_alloc(identities::with_job("a", 8)));
        let token = {
            let nodes = leader.methods.nodes.get().unwrap();
            identities::signed_by_key(nodes)
        };
        let read = |seen, allow_stale| NodeSpecificRequest {
            auth_token: token.clone(),
            allow_stale,
            ..node_rpc::read(seen)
        };
        let fetch = |seen| AllocsGetRequest {
            auth_token: token.clone(),
            ..node_rpc::fetch(&["a"], seen)
        };
        let sign = |seen| {
            identities::sign(
                token.clone(),
                seen,
                vec![identities::entry("a", "t", "extra")],
            )
        };
        let signed = async |server: &Alone, req: AllocSignIdentitiesRequest| {
            let body = Body::new(encode(&req).unwrap());
            let method = METHOD_SIGN_IDENTITIES.to_owned();
            let answer = server.methods.call_charged(method, body, PEER);
            let answer = tokio::time::timeout(WAIT, answer).await.unwrap();
            identities::short(answer.map_err(|e| e.text).map(|a| decode(&a).unwrap()))
        };
        let a = vec!["a".to_owned()];
        let some = identities::some(8, &["a"]);
        // Without the key, and the allocation.
        for allow_stale in [true, false] {
            let told = follower.ask(&read(0, allow_stale)).await;
            assert_eq!(told, Ok((8, a.clone())));
        }
        assert_eq!(follower.fetch_as(&fetch(0)).await, whole(8, &["a"]));
        assert_eq!(signed(follower, sign(0)).await, some);
        let (list, fetched) = (read(7, true), fetch(7));
        let mut list = pin!(follower.ask(&list));
        let mut whole_one = pin!(follower.fetch_as(&fetched));
        let mut tokens = pin!(signed(follower, sign(7)));
        assert!(waits(&mut list).await);
        assert!(waits(&mut whole_one).await);
        assert!(waits(&mut tokens).await);
        let empty = identities::sign(token.clone(), 7, vec![]);
        let mut of_none = pin!(signed(follower, empty));
        assert!(waits(&mut of_none).await);
        has_key(follower, 7);
        follower
            .kept
            .at(8, |txn| txn.upsert_alloc(identities::with_job("a", 8)));
        assert_eq!(list.await, Ok((8, a.clone())));
        assert_eq!(whole_one.await, whole(8, &["a"]));
        assert_eq!(tokens.await, some);
        let why = crate::identities::ERR_NO_IDENTITIES.to_owned();
        assert_eq!(of_none.await, Err(why));
        // It asks nobody now, and the leader only for what may not be stale.
        assert_eq!(signed(follower, sign(7)).await, some);
        assert_eq!(follower.ask(&read(7, false)).await, Ok((8, a.clone())));
        // The leader is told what the client has seen.
        let strict = AllocSignIdentitiesRequest {
            allow_stale: false,
            ..sign(8)
        };
        let mut nothing_new = pin!(signed(follower, strict));
        assert!(waits(&mut nothing_new).await);
        follower.clock.advance(Duration::from_mins(6));
        assert_eq!(nothing_new.await, identities::none(8, &["a"]));

        // Purged: the follower waits with the client until the node is back.
        for server in [leader, follower] {
            server.kept.purge(9);
        }
        let strict = read(8, false);
        let mut refused = pin!(follower.ask(&strict));
        assert!(waits(&mut refused).await);
        follower.clock.advance(Duration::from_mins(6));
        assert_eq!(
            refused.await,
            Err(ronin_server::nodes::ERR_NODE_GONE.to_owned())
        );
        let gone = read(8, true);
        let mut list = pin!(follower.ask(&gone));
        assert!(waits(&mut list).await);
        for server in [leader, follower] {
            server.kept.register(10);
        }
        assert_eq!(list.await, Ok((8, a)));
        for server in [follower, leader] {
            server.log.shutdown().await;
        }
    }

    impl Alone {
        /// What a client is told that asks for `req`.
        async fn fetch_as(&self, req: &AllocsGetRequest) -> node_rpc::Fetched {
            let body = Body::new(encode(req).unwrap());
            let method = METHOD_GET_ALLOCS.to_owned();
            let answer = self.methods.call_charged(method, body, PEER);
            let answer = tokio::time::timeout(WAIT, answer).await.unwrap();
            let answer = answer.map_err(|e| e.text)?;
            assert_eq!(answer.charged(), answer.len());
            node_rpc::fetched_of(&answer)
        }

        /// What a client is told that fetches `ids` and has seen `seen`.
        async fn fetch(&self, ids: &[&str], seen: u64, allow_stale: bool) -> node_rpc::Fetched {
            self.fetch_as(&AllocsGetRequest {
                allow_stale,
                ..node_rpc::fetch(ids, seen)
            })
            .await
        }
    }

    // req: WIRE-001, WIRE-004 (a stale fetch is answered by the server asked, once
    // it has caught up; another one waits there too, and has what the leader has)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_follower_answers_a_fetch() {
        let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
        let [leader, follower] = &leader_and_follower(&dirs).await;
        for server in [leader, follower] {
            server.kept.has_alloc("a", 8);
        }
        leader.kept.has_alloc("a", 9);
        assert_eq!(follower.fetch(&["a"], 0, true).await, whole(8, &["a"]));
        assert_eq!(follower.fetch(&["a"], 0, false).await, whole(9, &["a"]));
        // The client was told of the write by the leader.
        let mut stale = pin!(follower.fetch(&["a"], 8, true));
        let mut strict = pin!(follower.fetch(&["a"], 8, false));
        assert!(waits(&mut stale).await);
        assert!(waits(&mut strict).await);
        leader.kept.has_alloc("a", 10);
        follower.kept.has_alloc("a", 9);
        assert_eq!(stale.await, whole(9, &["a"]));
        assert_eq!(strict.await, whole(10, &["a"]), "the leader's");
        for server in [follower, leader] {
            server.log.shutdown().await;
        }
    }

    impl Alone {
        /// What a client is told that asks for the allocation `id`.
        async fn one(&self, id: &str, seen: u64, allow_stale: bool) -> node_rpc::Single {
            let req = AllocGetRequest {
                allow_stale,
                ..node_rpc::one(id, seen)
            };
            let body = Body::new(encode(&req).unwrap());
            let answer = self
                .methods
                .call_charged(METHOD_GET_ALLOC.into(), body, PEER);
            let answer = tokio::time::timeout(WAIT, answer).await.unwrap();
            let answer = answer.map_err(|e| e.text)?;
            assert_eq!(answer.charged(), answer.len());
            node_rpc::one_of(&answer)
        }

        /// The same for the node `id`.
        async fn peer(&self, id: &str, allow_stale: bool) -> node_rpc::Single {
            let req = NodeSpecificRequest {
                allow_stale,
                ..node_rpc::peer(id, 0)
            };
            let body = Body::new(encode(&req).unwrap());
            let answer = self
                .methods
                .call_charged(METHOD_GET_NODE.into(), body, PEER);
            let answer = tokio::time::timeout(WAIT, answer).await.unwrap();
            node_rpc::peer_of(&answer.map_err(|e| e.text)?)
        }
    }

    // req: WIRE-001, WIRE-004, SEC-004 (a follower answers from its own state what is
    // there. It may be behind, so the leader says what it lacks: the allocation, or
    // that one of the client's own replaces it. No answer has an identity)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_follower_that_is_behind_says_of_nothing_that_it_is_missing() {
        let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
        let [leader, follower] = &leader_and_follower(&dirs).await;
        let near = |txn: &mut ronin_state::Txn<'_>| txn.upsert_node(node_rpc::named("near", 7));
        let before = |index| {
            move |txn: &mut ronin_state::Txn<'_>| {
                txn.upsert_alloc(Allocation {
                    signed_identities: Some([("t".to_owned(), "a token".into())].into()),
                    ..node_rpc::on("before", "near", index)
                });
            }
        };
        let own = |txn: &mut ronin_state::Txn<'_>| {
            let id = node_rpc::request().node.unwrap().id;
            txn.upsert_alloc(node_rpc::replaces("before", "own", &id, 9));
        };
        leader.kept.at(7, near);
        leader.kept.at(8, before(8));
        leader.kept.at(9, own);
        let not_own = follower.one("nope", 0, false).await;
        assert!(not_own.is_err());
        for stale in [true, false] {
            // The follower has neither, then the one before, but not for whom.
            assert_eq!(follower.one("before", 0, stale).await, has(8, "before"));
            assert_eq!(follower.peer("near", stale).await, has(7, "near"));
            assert_eq!(follower.one("nope", 0, stale).await, not_own);
        }
        follower.kept.at(7, near);
        follower.kept.at(8, before(8));
        for stale in [true, false] {
            assert_eq!(follower.one("before", 0, stale).await, has(8, "before"));
            assert_eq!(follower.peer("near", stale).await, has(7, "near"));
        }
        // The leader has no news of it, now and after a write here: it waits on.
        let mut open = pin!(follower.one("before", 8, true));
        assert!(waits(&mut open).await);
        follower.kept.has_alloc("another", 9);
        assert!(waits(&mut open).await);
        // Once it has both, a stale answer is its own, and so is the wait.
        follower.kept.at(10, own);
        assert!(waits(&mut open).await);
        leader.kept.at(11, before(11));
        assert_eq!(follower.one("before", 0, true).await, has(8, "before"));
        assert_eq!(follower.one("before", 0, false).await, has(11, "before"));
        assert!(waits(&mut open).await);
        follower.kept.at(11, before(11));
        assert_eq!(open.await, has(11, "before"));
        // Nor does one that stays behind say so at the end of the wait.
        leader.kept.at(13, before(13));
        let mut open = pin!(follower.one("before", 13, true));
        assert!(waits(&mut open).await);
        follower.clock.advance(Duration::from_mins(6));
        assert_eq!(open.await, has(13, "before"));
        for server in [follower, leader] {
            server.log.shutdown().await;
        }
    }

    // req: WIRE-001, WIRE-004 (also a leader says that one is gone only of a state
    // that has all that was committed when it was asked, as its majority confirms)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_leader_says_that_one_is_missing_only_when_it_is_sure() {
        let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
        let ([leader, follower], _) = &servers(&dirs, false, WAIT).await;
        for server in [leader, follower] {
            server.kept.at(8, |txn| {
                let id = node_rpc::request().node.unwrap().id;
                txn.upsert_alloc(node_rpc::replaces("gone", "own", &id, 8));
            });
            assert_eq!(server.one("gone", 0, true).await, no(8));
        }
        // What the group committed, its state lacks.
        let mut committed = 0;
        while committed <= 8 {
            let write = ronin_server::commit::Write::Cancel(Vec::new());
            (committed, _) = leader.log.write(write).await.unwrap();
        }
        let behind = Err(ERR_NO_LEADER.to_owned());
        // It tries until its time is over, so these have little.
        let hasty = [leader, follower].map(Alone::hasty);
        for server in &hasty {
            for stale in [true, false] {
                assert_eq!(server.one("gone", 0, stale).await, behind);
                assert_eq!(server.peer("nope", stale).await, behind);
                // Nor is it sure that the client may not ask.
                assert_eq!(server.one("nope", 0, stale).await, behind);
                assert_eq!(server.one("own", 0, stale).await, has(8, "own"));
            }
        }
        leader.kept.has_alloc("another", committed);
        for server in [leader, follower] {
            assert_eq!(server.one("gone", 0, true).await, no(committed));
            let refused = server.one("nope", 0, true).await.unwrap_err();
            assert!(refused.contains("of this node"), "{refused}");
        }
        for server in [follower, leader] {
            server.log.shutdown().await;
        }
    }

    // req: WIRE-001, WIRE-004, SEC-004 (a follower that lacks the node asks the
    // leader whether its token is right, and waits until it has the allocation)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_follower_that_lacks_the_node_fetches_from_the_leader() {
        let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
        let [leader, follower] = &leader_and_follower(&dirs).await;
        follower.kept.purge(6);
        leader.kept.has_alloc("a", 8);
        assert_eq!(follower.fetch(&["a"], 0, true).await, whole(8, &["a"]));
        assert_eq!(follower.fetch(&["nope"], 0, true).await, nil(8));
        let mut open = pin!(follower.fetch(&["a"], 7, true));
        let mut late = pin!(follower.fetch(&["a"], 7, true));
        // What the leader says of the node goes to no client: it needs no room.
        let replies = &follower.methods.nodes.get().unwrap().replies;
        let all = u32::try_from(RPC_REPLY_BUDGET).unwrap();
        let all = replies.try_acquire_many(all).unwrap();
        assert!(waits(&mut open).await);
        drop(all);
        follower.kept.register(7);
        follower.kept.has_alloc("a", 8);
        assert_eq!(open.await, whole(8, &["a"]));
        // It never comes here: the leader's answer.
        follower.kept.purge(9);
        leader.kept.at(9, |_| {});
        assert!(waits(&mut late).await);
        follower.clock.advance(Duration::from_mins(6));
        assert_eq!(late.await, whole(8, &["a"]));

        leader.kept.purge(10);
        for seen in [0, 7] {
            for stale in [false, true] {
                let refused = follower.fetch(&["a"], seen, stale).await;
                assert_eq!(refused, Err("Permission denied".to_owned()));
            }
        }
        for server in [follower, leader] {
            server.log.shutdown().await;
        }
    }

    // req: WIRE-001, WIRE-004 (a purge leaves the allocations: a follower that has
    // them and lacks the node answers as soon as the node is there again)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_that_comes_back_ends_a_fetch() {
        let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
        let [leader, follower] = &leader_and_follower(&dirs).await;
        for server in [leader, follower] {
            server.kept.has_alloc("a", 8);
            server.kept.purge(10);
        }
        leader.kept.register(12);
        let mut open = pin!(follower.fetch(&["a"], 7, true));
        assert!(waits(&mut open).await);
        follower.kept.register(12);
        assert_eq!(open.await, whole(8, &["a"]));
        for server in [follower, leader] {
            server.log.shutdown().await;
        }
    }

    // req: WIRE-001 (an answer larger than the budget is an error, one larger than
    // a session reads is sent whole; the session serves on after both)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_large_fetch_does_not_end_its_session() {
        let (mut nodes, kept, _) = node_rpc::reading();
        nodes.replies = Arc::new(Semaphore::new(20 << 20));
        for (id, index) in [("a", 8), ("b", 9)] {
            kept.at(index, |txn| {
                txn.upsert_alloc(Allocation {
                    id: id.into(),
                    node_id: node_rpc::request().node.unwrap().id,
                    desired_description: "x".repeat(17 << 20),
                    modify_index: index,
                    ..Allocation::default()
                });
            });
        }
        let (replies, kept_ids) = (Arc::clone(&nodes.replies), Arc::clone(&nodes.waits));
        let methods = node_methods(None, nodes);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            // One session, and no other.
            let (mut io, peer) = listener.accept().await.unwrap();
            assert_eq!(io.read_u8().await.unwrap(), SESSION_BYTE);
            serve_session(Box::new(io), peer, methods, session_config()).await
        });
        let pool = Pool::new(
            TokioNet,
            PoolConfig {
                max_value: 32 << 20,
                ..pool_config(WAIT)
            },
        );
        let ask = async |ids: &[&str]| {
            let req = encode(&node_rpc::fetch(ids, 0)).unwrap();
            let answer = pool.call(&addr, METHOD_GET_ALLOCS, &req).await;
            node_rpc::fetched_of(&answer.map_err(|e| e.to_string())?)
        };
        assert_eq!(ask(&["a"]).await, whole(8, &["a"]));
        assert_eq!(ask(&["a", "b"]).await, Err(ERR_NO_ROOM.to_owned()));
        assert_eq!(ask(&["b"]).await, whole(9, &["b"]));
        until("each answer gave its room back", &|| {
            replies.available_permits() == 20 << 20
        })
        .await;

        // The session ends while a fetch waits.
        let free = || kept_ids.available_permits();
        let all = free();
        let waiting = || free() == all - 1;
        let req = encode(&node_rpc::fetch(&["a"], 9)).unwrap();
        tokio::select! {
            answer = pool.call(&addr, METHOD_GET_ALLOCS, &req) => panic!("{answer:?}"),
            () = until("it waits", &waiting) => {}
        }
        drop(pool);
        until("its IDs are gone", &|| free() == all).await;
    }

    // req: ACL-004, WIRE-001 (a heartbeat whose caller left waits for no signer)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_heartbeat_whose_caller_left_signs_nothing() {
        let (nodes, _) = identities::signing(|txn| txn.upsert_node(identities::the_node()));
        let signers = Arc::clone(&nodes.node_signers);
        let methods = node_methods(None, nodes);
        let idle = Arc::strong_count(&signers);
        let _all = signers.acquire_many(4).await.unwrap();
        // The call has one, its task another, and its place in the queue a third.
        let waiting = || Arc::strong_count(&signers) == idle + 3;
        let body = Body::new(encode(&node_rpc::heartbeat("ready")).unwrap());
        tokio::select! {
            _ = methods.call_charged(METHOD_UPDATE_STATUS.into(), body, PEER) => panic!("signed"),
            () = until("it waits", &waiting) => {}
        }
        until("it is gone", &|| Arc::strong_count(&signers) == idle).await;
    }

    // req: WIRE-004 (a leader that comes back within `leader_wait` is waited for
    // again)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_leader_that_comes_back_is_not_given_up() {
        let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
        let mut forwarder = followed(&dirs, "127.0.0.1:1".to_owned()).await;
        forwarder.leader_wait = WAIT;
        let mut given_up = pin!(forwarder.given_up(NODE));
        assert!(waits(&mut given_up).await);
        // Each time it is polled in between, so it sees both.
        follow(&forwarder, 9, NODE + 2).await;
        assert!(waits(&mut given_up).await);
        follow(&forwarder, 10, NODE).await;
        assert!(waits(&mut given_up).await);
        forwarder.log.shutdown().await;
        given_up.await;
    }

    // req: WIRE-001, WIRE-004 (a call stays with its leader if that one leads again,
    // and leaves it only for another one that can be asked)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_leader_that_comes_back_keeps_its_call() {
        let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
        let nobody = || "127.0.0.1:1".to_owned();
        let mut forwarder = followed_with(&dirs, nobody(), Some(nobody())).await;
        forwarder.leader_wait = WAIT;
        let forwarder = Arc::new(forwarder);
        let nodes = NodeRpc {
            forwarder: Some(Arc::clone(&forwarder)),
            ..node_rpc::leading()
        };
        let patience = nodes.patience(None);
        // Each change is there before the next poll, which sees it: nothing here
        // depends on how long `waits` waits.
        let mut lost = pin!(forwarder.lost(NODE, &patience));
        assert!(waits(&mut lost).await);
        // No member, so it cannot be asked.
        follow(&forwarder, 9, NODE + 2).await;
        assert!(waits(&mut lost).await);
        follow(&forwarder, 10, NODE).await;
        assert!(waits(&mut lost).await);
        follow(&forwarder, 11, NODE + 3).await;
        assert_eq!(lost.await, ERR_NO_LEADER);
        forwarder.log.shutdown().await;
    }

    // req: WIRE-001, WIRE-004 (once the Raft of this server has ended, nobody says any
    // more who leads: a call that is with the leader ends)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_call_at_the_leader_ends_with_the_raft_of_its_server() {
        let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
        let forwarder = followed(&dirs, "127.0.0.1:1".to_owned()).await;
        forwarder.log.shutdown().await;
        let leader = forwarder.log.raft().metrics().borrow().current_leader;
        assert_eq!(leader, Some(NODE), "it was followed until the end");
        let patience = node_rpc::leading().patience(None);
        let lost = tokio::time::timeout(WAIT, forwarder.lost(NODE, &patience));
        assert_eq!(lost.await.expect("it ends"), ERR_LEADERSHIP_LOST);
    }

    // req: WIRE-004 (a call that waits for a leader that is gone is answered)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_node_call_does_not_wait_for_a_leader_that_is_gone() {
        let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let (asks, mut asked) = unbounded_channel();
        tokio::spawn(fake(listener, Fake(None, asks)));
        let mut forwarder = followed(&dirs, addr).await;
        forwarder.leader_wait = Duration::from_millis(50);
        let forwarder = Arc::new(forwarder);
        let call = tokio::spawn({
            let forwarder = Arc::clone(&forwarder);
            async move {
                let nodes = NodeRpc {
                    forwarder: Some(Arc::clone(&forwarder)),
                    ..node_rpc::leading()
                };
                let patience = nodes.patience(None);
                let body = registration();
                let call = forwarder.node(METHOD_REGISTER, &body, &patience, Duration::ZERO);
                call.await
            }
        });
        let sent = tokio::time::timeout(WAIT, asked.recv()).await;
        assert_eq!(sent.expect("sent").unwrap(), METHOD_NODE);
        follow(&forwarder, 9, NODE + 2).await;
        let answer = tokio::time::timeout(WAIT, call).await.expect("answered");
        assert_eq!(answer.unwrap(), Err(ERR_LEADERSHIP_LOST.to_owned()));
        forwarder.log.shutdown().await;
    }

    // req: WIRE-001, WIRE-004 (a call that was with the leader when it went is made at
    // the next one, also if it was there for longer than a call waits for a leader;
    // one whose connection broke is made again at the leader there is, the same one
    // too, with a pause each time)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_call_at_a_leader_that_goes_is_made_again() {
        #[derive(Clone, Copy, Debug, PartialEq)]
        enum Then {
            AnotherLeads,
            ItIsBack,
            ItBreaksAgain,
        }
        let case = async |then| {
            let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
            let listen = async || {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr = listener.local_addr().unwrap().to_string();
                (listener, addr)
            };
            let ((old, old_addr), (new, new_addr)) = (listen().await, listen().await);
            let (asks, mut asked) = unbounded_channel();
            let answers = Fake(Some(|_| Ok(encode(&()).unwrap())), asks);
            tokio::spawn(fake(new, answers.clone()));
            let mut forwarder = followed_with(&dirs, old_addr, Some(new_addr)).await;
            forwarder.leader_wait = Duration::from_secs(1);
            let forwarder = Arc::new(forwarder);
            let nodes = NodeRpc {
                forwarder: Some(Arc::clone(&forwarder)),
                ..node_rpc::leading()
            };
            let methods = node_methods(None, nodes);
            let mut call = pin!(methods.call(METHOD_REGISTER.into(), registration(), PEER));
            let mut io = tokio::select! {
                _ = &mut call => panic!("answered"),
                io = old.accept() => io.unwrap().0,
            };
            assert_eq!(io.read_u8().await.unwrap(), SESSION_BYTE);
            let mut breaks = 1;
            match then {
                Then::AnotherLeads => {
                    let long = Duration::from_millis(1100);
                    assert!(tokio::time::timeout(long, &mut call).await.is_err());
                    follow(&forwarder, 9, NODE + 3).await;
                }
                Then::ItIsBack => {
                    drop(io);
                    tokio::spawn(fake(old, answers));
                }
                Then::ItBreaksAgain => {
                    drop(io);
                    let error = loop {
                        tokio::select! {
                            answer = &mut call => break answer.unwrap_err().text,
                            io = old.accept() => drop(io.unwrap()),
                        }
                        breaks += 1;
                    };
                    // A call may dial twice.
                    assert!(error.starts_with(ERR_BROKEN), "{error}");
                    assert!((2..=10).contains(&breaks), "{breaks}");
                    forwarder.log.shutdown().await;
                    return;
                }
            }
            let answer = tokio::time::timeout(WAIT, call).await.expect("answered");
            assert_eq!(answer.unwrap(), encode(&()).unwrap(), "{then:?}");
            assert_eq!(asked.recv().await.unwrap(), METHOD_NODE);
            forwarder.log.shutdown().await;
        };
        Box::pin(async {
            tokio::join!(
                case(Then::AnotherLeads),
                case(Then::ItIsBack),
                case(Then::ItBreaksAgain)
            )
        })
        .await;
    }

    // req: WIRE-001, WIRE-004 (what counts to the time of a call for leaders: not how
    // long it was with one that answered)
    #[test]
    fn time_with_a_leader_is_not_waited_for_one() {
        let ms = Duration::from_millis;
        let broke = |kind: ErrorKind| Err(CallError::Io(kind.into()));
        for (took, answer, confirms, want) in [
            (100, Ok(vec![]), 5000, 0),
            (900, Ok(vec![]), 5000, 900),
            (9000, Ok(vec![]), 5000, 5000),
            (9000, Ok(vec![]), 0, 0),
            (100, Err(CallError::Remote("no".into())), 5000, 100),
            (9000, broke(ErrorKind::BrokenPipe), 0, 0),
            (5000, broke(ErrorKind::TimedOut), 0, 5000),
            (5000, broke(ErrorKind::TimedOut), 1000, 5000),
        ] {
            let waited = waited(ms(took), &answer, ms(confirms));
            assert_eq!(waited, ms(want), "{took} {answer:?}");
        }
    }

    // req: WIRE-001, WIRE-004 (a leader whose address drops the dial is not dialled
    // again once the time of the call is over)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_dial_without_an_answer_uses_the_time_of_a_call() {
        let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let listener = socket.listen(1).unwrap();
        let addr = listener.local_addr().unwrap();
        let mut forwarder = followed(&dirs, addr.to_string()).await;
        // Nobody accepts, so once its queue is full the system drops each dial.
        let mut queue = Vec::new();
        let dial = || tokio::time::timeout(Duration::from_millis(100), TcpStream::connect(addr));
        while let Ok(connected) = dial().await {
            queue.push(connected.unwrap());
        }
        forwarder.leader_wait = Duration::from_secs(1);
        forwarder.pool = Arc::new(Pool::new(
            TokioNet,
            PoolConfig {
                connect_timeout: forwarder.leader_wait,
                ..pool_config(WAIT)
            },
        ));
        let log = Arc::clone(&forwarder.log);
        let nodes = NodeRpc {
            forwarder: Some(Arc::new(forwarder)),
            ..node_rpc::leading()
        };
        let methods = node_methods(None, nodes);
        let from = Instant::now();
        let call = methods.call(METHOD_REGISTER.into(), registration(), PEER);
        let error = call.await.unwrap_err().text;
        assert_eq!(error, format!("{ERR_BROKEN}: dial timed out"));
        // Dialled after each pause, it would be 5 s more.
        assert!(
            from.elapsed() < Duration::from_secs(4),
            "{:?}",
            from.elapsed()
        );
        log.shutdown().await;
    }

    /// Tells of each request, and answers it once it has a turn.
    #[derive(Clone)]
    struct Slow(UnboundedSender<String>, Arc<Semaphore>);

    impl Router for Slow {
        async fn call(&self, method: String, _: Vec<u8>, _: SocketAddr) -> Reply {
            self.0.send(method).unwrap();
            self.1.acquire().await.unwrap().forget();
            Ok(encode(&()).unwrap())
        }
    }

    /// A follower whose leader answers a call for each of the turns it is given,
    /// and what the leader is asked.
    async fn behind_a_slow_leader(
        dirs: &[tempfile::TempDir; 2],
        nodes: NodeRpc,
    ) -> (
        Methods,
        Arc<PoolForwarder>,
        Arc<Semaphore>,
        UnboundedReceiver<String>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let (asks, asked) = unbounded_channel();
        let turns = Arc::new(Semaphore::new(0));
        tokio::spawn(fake(listener, Slow(asks, Arc::clone(&turns))));
        let mut forwarder = followed(dirs, addr).await;
        forwarder.leader_wait = Duration::from_millis(50);
        let forwarder = Arc::new(forwarder);
        let nodes = NodeRpc {
            forwarder: Some(Arc::clone(&forwarder)),
            ..nodes
        };
        (node_methods(None, nodes), forwarder, turns, asked)
    }

    // req: WIRE-001, WIRE-004 (what a client asked for counts to the read budget
    // while the leader is asked about it, and no longer than that)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_read_keeps_its_charge_while_the_leader_is_asked() {
        let fetch = encode(&AllocsGetRequest {
            allow_stale: true,
            ..node_rpc::fetch(&["a"], 7)
        });
        let read = encode(&NodeSpecificRequest {
            allow_stale: true,
            ..node_rpc::read(7)
        });
        for (method, request) in [
            (METHOD_GET_ALLOCS, fetch.unwrap()),
            (METHOD_GET_CLIENT_ALLOCS, read.unwrap()),
        ] {
            let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
            let (nodes, kept, _) = node_rpc::reading();
            kept.purge(9);
            let (methods, forwarder, turns, mut asked) = behind_a_slow_leader(&dirs, nodes).await;
            let room = Arc::new(Semaphore::new(1));
            let call = || {
                let mut body = Body::new(request.clone());
                body.hold(Arc::clone(&room).try_acquire_owned().unwrap());
                let methods = methods.clone();
                tokio::spawn(async move { methods.call_charged(method.into(), body, PEER).await })
            };
            let waiting = call();
            // Before it waits, and as it looks for the node first.
            for _ in 0..2 {
                let sent = tokio::time::timeout(WAIT, asked.recv()).await;
                assert_eq!(sent.expect("asked").unwrap(), METHOD_NODE);
                assert_eq!(room.available_permits(), 0, "{method}");
                turns.add_permits(1);
            }
            until("it waits", &|| room.available_permits() == 1).await;
            assert!(!waiting.is_finished());
            waiting.abort();

            let refused = call();
            let sent = tokio::time::timeout(WAIT, asked.recv()).await;
            assert_eq!(sent.expect("asked").unwrap(), METHOD_NODE);
            follow(&forwarder, 10, NODE + 2).await;
            let refused = tokio::time::timeout(WAIT, refused).await.unwrap();
            assert_eq!(refused.unwrap().unwrap_err().text, ERR_LEADERSHIP_LOST);
            assert_eq!(room.available_permits(), 1, "after an error");
            forwarder.log.shutdown().await;
        }
    }

    // req: WIRE-001, WIRE-004 (a report that a follower passes on counts to its
    // read budget until the leader has answered)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_report_keeps_its_charge_while_the_leader_is_asked() {
        let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
        let (methods, forwarder, turns, mut asked) =
            behind_a_slow_leader(&dirs, node_rpc::leading()).await;
        let room = Arc::new(Semaphore::new(1));
        let mut body = Body::new(encode(&node_rpc::update(vec![])).unwrap());
        body.hold(Arc::clone(&room).try_acquire_owned().unwrap());
        let call = tokio::spawn(async move {
            let method = METHOD_UPDATE_ALLOC.to_owned();
            methods.call_charged(method, body, PEER).await
        });
        let sent = tokio::time::timeout(WAIT, asked.recv()).await;
        assert_eq!(sent.expect("asked").unwrap(), METHOD_NODE);
        assert_eq!(room.available_permits(), 0);
        turns.add_permits(1);
        let answer = tokio::time::timeout(WAIT, call).await.unwrap().unwrap();
        assert_eq!(answer.unwrap().into_vec(), encode(&()).unwrap());
        assert_eq!(room.available_permits(), 1);
        forwarder.log.shutdown().await;
    }

    // req: WIRE-001, WIRE-004 (as recorded: a call that needs a leader waits up to 5 s
    // for one, and is then done. A heartbeat that waits is not heard of until then)
    #[tokio::test(start_paused = true)]
    async fn a_call_waits_for_a_leader() {
        let calls = [
            (METHOD_REGISTER, registration()),
            (
                METHOD_UPDATE_STATUS,
                encode(&node_rpc::heartbeat("ready")).unwrap(),
            ),
            (
                METHOD_UPDATE_ALLOC,
                encode(&node_rpc::update(vec![node_rpc::says("a", "running")])).unwrap(),
            ),
            (
                METHOD_GET_CLIENT_ALLOCS,
                encode(&node_rpc::read(0)).unwrap(),
            ),
            (
                METHOD_GET_ALLOCS,
                encode(&AllocsGetRequest {
                    allow_stale: false,
                    ..node_rpc::fetch(&["a"], 0)
                })
                .unwrap(),
            ),
        ];
        for (method, body) in calls {
            for comes in [false, true] {
                let nodes = node_rpc::placed("initializing");
                let (leader, reader) = (nodes.api.leader.clone().unwrap(), nodes.api.reader());
                leader.with(Leader::revoke);
                let methods = node_methods(None, nodes);
                let from = tokio::time::Instant::now();
                let call = methods.call_charged(method.into(), Body::new(body.clone()), PEER);
                let elected = async {
                    tokio::time::sleep(Duration::from_secs(3)).await;
                    assert_eq!(leader.read(|l| l.heartbeats().tracked()), 0);
                    assert_eq!(reader.snapshot().index(), 1, "{method}");
                    if comes {
                        leader.with(|l| l.establish(&reader.snapshot()));
                    }
                };
                let (answer, ()) = tokio::join!(call, elected);
                let took = from.elapsed().as_millis();
                if comes {
                    answer.unwrap();
                    assert!((3000..3100).contains(&took), "{method}: {took} ms");
                } else {
                    assert_eq!(answer.unwrap_err().text, ERR_NO_LEADER);
                    assert!((5000..5100).contains(&took), "{method}: {took} ms");
                }
            }
        }
    }

    // req: WIRE-001, WIRE-004 (however many calls wait for a leader, one looks for it;
    // each holds its request, which counts to the read budget, and nothing once its
    // caller is gone. All go on once there is one)
    #[tokio::test(start_paused = true)]
    async fn many_calls_wait_for_a_leader() {
        const CALLS: usize = 500;
        let nodes = node_rpc::placed("ready");
        let (leader, reader) = (nodes.api.leader.clone().unwrap(), nodes.api.reader());
        let looks = Arc::clone(&nodes.looks);
        leader.with(Leader::revoke);
        let methods = node_methods(None, nodes);
        let room = Arc::new(Semaphore::new(CALLS));
        let idle = Arc::strong_count(&looks);
        let all = || {
            let mut calls = tokio::task::JoinSet::new();
            for _ in 0..CALLS {
                let mut body = Body::new(encode(&node_rpc::heartbeat("ready")).unwrap());
                body.hold(Arc::clone(&room).try_acquire_owned().unwrap());
                let methods = methods.clone();
                calls.spawn(async move {
                    let method = METHOD_UPDATE_STATUS.to_owned();
                    methods.call_charged(method, body, PEER).await
                });
            }
            calls
        };
        let calls = all();
        tokio::time::sleep(Duration::from_secs(1)).await;
        let held = || (room.available_permits(), looks.available_permits());
        assert_eq!(held(), (0, 0));
        // No task of its own for any: each has one handle on the node's methods.
        assert_eq!(Arc::strong_count(&looks), idle + CALLS);
        drop(calls);
        tokio::time::sleep(Duration::from_millis(1)).await;
        assert_eq!(held(), (CALLS, 1));

        let mut calls = all();
        tokio::time::sleep(Duration::from_secs(1)).await;
        leader.with(|l| l.establish(&reader.snapshot()));
        let from = tokio::time::Instant::now();
        while let Some(answer) = calls.join_next().await {
            answer.unwrap().unwrap();
        }
        assert!(from.elapsed() <= Duration::from_millis(50));
        assert_eq!(held(), (CALLS, 1));
    }

    // req: WIRE-001 (a call beyond those that may wait for a leader is refused at once,
    // and one that leaves makes room)
    #[tokio::test(start_paused = true)]
    async fn the_calls_that_wait_for_a_leader_are_bounded() {
        let mut nodes = node_rpc::placed("ready");
        nodes.leaderless = Arc::new(Semaphore::new(1));
        nodes.api.leader.as_ref().unwrap().with(Leader::revoke);
        let room = Arc::clone(&nodes.leaderless);
        let methods = node_methods(None, nodes);
        let beat = || {
            let body = encode(&node_rpc::heartbeat("ready")).unwrap();
            methods.call(METHOD_UPDATE_STATUS.into(), body, PEER)
        };
        {
            let mut first = pin!(beat());
            assert!(waits(&mut first).await);
            let from = tokio::time::Instant::now();
            assert_eq!(beat().await.unwrap_err().text, ERR_NO_LEADER);
            assert!(from.elapsed().is_zero());
        }
        assert_eq!(room.available_permits(), 1);
        assert!(waits(&mut pin!(beat())).await);
    }

    // req: WIRE-004 (a call that waits for a leader ends with the server)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_shutdown_ends_a_call_that_waits_for_a_leader() {
        let dir = tempfile::tempdir().unwrap();
        let log = lone_log(dir.path()).await;
        let forwarder = PoolForwarder {
            leader_wait: 10 * WAIT,
            ..forwarder(&log)
        };
        let nodes = NodeRpc {
            forwarder: Some(Arc::new(forwarder)),
            ..node_rpc::placed("ready")
        };
        nodes.api.leader.as_ref().unwrap().with(Leader::revoke);
        let looks = Arc::clone(&nodes.looks);
        let methods = node_methods(Some(&log), nodes);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let stop = CancellationToken::new();
        let served = serve_rpc(listener, &log, methods, stop.clone());
        let call = tokio::spawn(async move {
            let body = encode(&node_rpc::heartbeat("ready")).unwrap();
            let pool = Pool::new(TokioNet, pool_config(10 * WAIT));
            pool.call(&addr, METHOD_UPDATE_STATUS, &body).await
        });
        until("it waits", &|| looks.available_permits() == 0).await;
        stop.cancel();
        let ended = tokio::time::timeout(WAIT, async { (served.await, call.await) });
        let (served, call) = ended.await.expect("both end");
        served.unwrap();
        assert!(call.unwrap().is_err());
        assert_eq!(looks.available_permits(), 1);
        log.shutdown().await;
    }

    // req: WIRE-001, WIRE-004 (a server that was elected may not know yet: what a
    // follower passes on to it is refused, and passed on again until it does)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_follower_passes_a_call_on_until_its_leader_leads() {
        let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
        let ([leader, follower], _) = &servers(&dirs, false, WAIT).await;
        for server in [leader, follower] {
            server.kept.has_alloc("a", 8);
        }
        let leads = leader.methods.nodes.get().unwrap().api.leader.clone();
        let leads = leads.unwrap();
        leads.with(Leader::revoke);
        let beat = |server: &Alone, body: Vec<u8>, method: &str| {
            let (methods, method) = (server.methods.clone(), method.to_owned());
            async move { methods.call_charged(method, Body::new(body), PEER).await }
        };
        // The leader itself does not keep what was passed on to it.
        let passed_on = encode(&NodeRequest {
            leader: NODE,
            group: None,
            method: METHOD_UPDATE_STATUS.into(),
            body: encode(&node_rpc::heartbeat("ready")).unwrap(),
        });
        let refused = beat(leader, passed_on.unwrap(), METHOD_NODE);
        let refused = tokio::time::timeout(WAIT / 2, refused).await.unwrap();
        assert_eq!(refused.unwrap_err().text, ERR_NO_LEADER);

        let mut read = pin!(follower.read(0, false));
        let body = encode(&node_rpc::heartbeat("ready")).unwrap();
        let mut heartbeat = pin!(beat(follower, body, METHOD_UPDATE_STATUS));
        assert!(waits(&mut read).await);
        assert!(waits(&mut heartbeat).await);
        leads.with(|l| l.establish(&leader.kept.reader().snapshot()));
        assert_eq!(read.await, Ok((8, vec!["a".to_owned()])));
        tokio::time::timeout(WAIT, heartbeat)
            .await
            .unwrap()
            .unwrap();
        for server in [follower, leader] {
            server.log.shutdown().await;
        }
    }

    // req: WIRE-001, WIRE-004 (the time for a leader is one for the whole call: the
    // leader takes no longer to catch up than what is left of the follower's)
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_leader_catches_up_only_for_as_long_as_the_follower_waits() {
        let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
        let ([leader, follower], held) = &servers(&dirs, true, WAIT).await;
        let node = node_rpc::request().node.unwrap();
        leader.log.write(Write::UpsertNode(node)).await.unwrap();
        let late = AppliesLate::new(held);
        let writes = ["a", "b"].map(|id| {
            let log = Arc::clone(&leader.log);
            tokio::spawn(async move { log.write(node_rpc::places(id)).await })
        });
        until("the follower applied both", &|| {
            let state = follower.log.reader().snapshot();
            state.allocs_by_node(node_rpc::ID).count() == 2
        })
        .await;
        // The leader alone would take `WAIT`.
        let nodes = NodeRpc {
            forwarder: Some(Arc::new(PoolForwarder {
                leader_wait: Duration::from_millis(100),
                ..forwarder(&follower.log)
            })),
            ..follower.methods.nodes.get().unwrap().clone()
        };
        let strict = NodeSpecificRequest {
            allow_stale: false,
            ..node_rpc::read(1)
        };
        let answer = nodes.asked::<NodeSpecificRequest>(Body::new(encode(&strict).unwrap()), None);
        let answer = tokio::time::timeout(WAIT / 2, answer).await.unwrap();
        assert_eq!(answer.unwrap_err().text, ERR_NO_LEADER);
        drop(late);
        for write in writes {
            write.await.unwrap().unwrap();
        }
        for server in [follower, leader] {
            server.log.shutdown().await;
        }
    }

    /// Hands out archives once `open`.
    #[derive(Clone)]
    struct Held {
        methods: Methods,
        asked: Arc<tokio::sync::Notify>,
        open: Arc<tokio::sync::Notify>,
    }

    impl Router for Held {
        async fn call(&self, method: String, body: Vec<u8>, peer: SocketAddr) -> Reply {
            self.asked.notify_one();
            self.open.notified().await;
            self.open.notify_one();
            self.methods.call(method, body, peer).await
        }
    }

    // req: WIRE-004, SNAP-001 (raft restore Q8: the leader goes on with a
    // restore when the server that asked for it goes away)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_restore_outlives_the_server_that_asked() {
        let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
        let log = lone_log(dirs[0].path()).await;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let from = listener.local_addr().unwrap().to_string();
        let holder = test_log(dirs[1].path(), (NODE + 1, from.clone(), false)).await;
        let archive = held(&holder).await;
        let source = Held {
            methods: Methods {
                log: Some(Arc::clone(&holder)),
                ..Methods::default()
            },
            asked: Arc::default(),
            open: Arc::default(),
        };
        drop(serve_rpc(
            listener,
            &holder,
            source.clone(),
            CancellationToken::new(),
        ));
        let methods = Methods {
            log: Some(Arc::clone(&log)),
            ..Methods::default()
        };
        let request = encode(&RestoreRequest {
            node: NODE,
            group: None,
            archive,
            from,
        });
        let request = request.unwrap();
        let before = log.reader().snapshot().index();
        let call = methods.call(METHOD_RESTORE.into(), request, PEER);
        tokio::select! {
            _ = call => panic!("the archive is held back"),
            () = source.asked.notified() => {}
        }
        source.open.notify_one();
        until("it is restored", &|| {
            log.reader().snapshot().index() != before
        })
        .await;
        log.shutdown().await;
        holder.shutdown().await;
    }
}
