//! What a client calls for its node (WIRE-001; `docs/protocol/rpc.md` §4):
//! the leader answers, a follower passes the call on to it once
//! ([`METHOD_NODE`](ronin_rpc::METHOD_NODE)). The read of a node's allocations
//! is answered by any server that knows the node, if its client allows it.
//!
//! A request carries the node's secret, so no error quotes one. The texts are
//! provisional, but for [`ERR_PERMISSION`]: no recording shows a registration
//! that is refused.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use kiyome_rpc::{Body, Reply};
use ronin_gossip::ServerTags;
use ronin_http::Api;
use ronin_http::blocking::{DEFAULT_WAIT, jittered};
use ronin_http::job_routes::ERR_NO_LEADER;
use ronin_rpc::{
    METHOD_GET_CLIENT_ALLOCS, METHOD_REGISTER, METHOD_UPDATE_STATUS, encode, unknown_method,
};
use ronin_server::commit::{Applied, Write};
use ronin_server::log::LogError;
use ronin_server::node_pools::POOL_DEFAULT;
use ronin_server::nodes::{
    ERR_BODY, ERR_PERMISSION, MAX_BODY, NodeRefused, SMALL_BODY, check, check_pool, check_status,
    computed_class, decode, full, known, merge,
};
use ronin_server::runtime::blocking;
use ronin_server::{Leader, LeaderHandle};
use ronin_state::{Snapshot, State, Table, WatchKey, WatchSet};
use ronin_structs::secret::Secret;
use ronin_structs::{
    Node, NodeClientAllocsResponse, NodeRegisterRequest, NodeServerInfo, NodeSpecificRequest,
    NodeUpdateResponse, NodeUpdateStatusRequest,
};
use tokio::sync::{Semaphore, SemaphorePermit};

use crate::rpc::PoolForwarder;

/// A registration without a node.
const ERR_NO_NODE: &str = "the request has no node";

/// How many requests over [`SMALL_BODY`] are decoded and checked at once: a hostile
/// registration takes about 50 MiB and 30 ms (measured; provisional).
static TURNS: Semaphore = Semaphore::const_new(4);

/// The turn of a request of `len` bytes; a small one needs none.
async fn turn(len: usize) -> Option<SemaphorePermit<'static>> {
    match len {
        ..=SMALL_BODY => None,
        _ => TURNS.acquire().await.ok(),
    }
}

/// The methods that a client calls for its node.
#[derive(Debug, Clone)]
pub(crate) struct NodeRpc {
    pub(crate) api: Api,
    /// To the leader; `None` on a dev agent, which leads.
    pub(crate) forwarder: Option<Arc<PoolForwarder>>,
}

/// What a request comes to on the state that the leader has.
struct Judged {
    /// To write, unless nothing changes.
    write: Option<Write>,
    node_id: String,
    secret: Secret,
    eligibility: String,
}

impl NodeRpc {
    /// Answers `method`, on the leader if this server follows one. A call that
    /// was `passed_on` goes no further.
    pub(crate) async fn call(&self, method: &str, body: &[u8], passed_on: bool) -> Reply {
        if body.len() > MAX_BODY {
            return Err(ERR_BODY.into());
        }
        let forwarder = self.forwarder.as_ref().filter(|_| !passed_on);
        if let Some(forwarder) = forwarder
            && let Some(answer) = forwarder.node(method, body, false).await?
        {
            return Ok(answer);
        }
        match method {
            METHOD_REGISTER => Ok(self.answer(body, Self::judged).await?),
            METHOD_UPDATE_STATUS => Ok(self.answer(body, Self::judged_status).await?),
            _ => Err(unknown_method(method)),
        }
    }

    /// Answers `Node.GetClientAllocs`: the allocations of a client's node, once
    /// one of them changed after the index that the client has seen, or its wait
    /// is over. `held` is the request that a follower passed it on in.
    ///
    /// This server answers if the client allows it (`AllowStale`) and it knows
    /// the node with its secret. Else the leader does: a follower that is behind
    /// lacks a new node, and a refusal makes a client register again.
    ///
    /// Drop the future when the caller goes away. While it waits it holds neither
    /// the request nor a state.
    pub(crate) async fn client_allocs(&self, body: Body, held: Option<Body>) -> Reply {
        if body.len() > MAX_BODY {
            return Err(ERR_BODY.into());
        }
        let req: NodeSpecificRequest = {
            let _turn = turn(body.len()).await;
            blocking(|| decode(&body))?
        };
        self.in_region(&req.region)?;
        let (id, seen) = (req.node_id.as_str(), req.min_query_index);
        let mut secret = None;
        if req.allow_stale && held.is_none() {
            secret = self.secret(&req);
        }
        let leads = secret.is_none();
        if leads {
            let forwarder = self.forwarder.as_ref().filter(|_| held.is_none());
            if let Some(forwarder) = forwarder {
                let answer = forwarder.node(METHOD_GET_CLIENT_ALLOCS, &body, seen > 0);
                if let Some(answer) = answer.await? {
                    return Ok(answer);
                }
            }
            self.leader()?;
            secret = self.secret(&req);
        }
        let secret = secret.ok_or(ERR_PERMISSION)?;
        // 0 and less stand for the default.
        let wait = u64::try_from(req.max_query_time).ok().filter(|n| *n > 0);
        let wait = wait.map_or(DEFAULT_WAIT, Duration::from_nanos);
        let id = id.to_owned();
        drop((req, body, held));

        let state = self.allocs_after(&id, &secret, seen, wait).await?;
        if leads {
            self.leader()?;
        }
        // Purged meanwhile: no allocations, as recorded; its next call is refused.
        let known = known(&state, &id, &secret).is_ok();
        let allocs = state.allocs_by_node(&id).filter(|_| known);
        Ok(encode(&NodeClientAllocsResponse {
            allocs: Some(
                allocs
                    .map(|a| (a.id.clone(), a.alloc_modify_index))
                    .collect(),
            ),
            // Never below what the client has seen, if this state has all of that.
            index: allocs_index(&state).max(seen.min(state.index())),
            known_leader: self.api.known_leader(),
            last_contact: i64::try_from(self.api.cluster.last_contact().as_nanos())
                .unwrap_or(i64::MAX),
            migrate_tokens: Some(<_>::default()),
            ..NodeClientAllocsResponse::default()
        })?)
    }

    /// That one of the two tokens in `req` that is the secret of its node.
    fn secret(&self, req: &NodeSpecificRequest) -> Option<Secret> {
        let state = self.api.reader().snapshot();
        let mut tokens = [&req.secret_id, &req.auth_token].into_iter();
        let own = tokens.find(|t| known(&state, &req.node_id, t).is_ok());
        own.cloned()
    }

    /// The first state with news for a client of the node `id` that has `seen`
    /// an index: another set of its allocations, one of them changed, a restore,
    /// or the node gone. After `wait` and its jitter the state as it is then.
    async fn allocs_after(
        &self,
        id: &str,
        secret: &Secret,
        seen: u64,
        wait: Duration,
    ) -> Result<Snapshot, String> {
        let reader = self.api.reader();
        let of_node = WatchKey::AllocsByNode(id.to_owned());
        let mut set = WatchSet::new();
        set.key(&of_node).key(&WatchKey::Node(id.to_owned()));
        let mut deadline = self.api.clock.sleep(jittered(&self.api, wait));
        let mut before = None;
        loop {
            let state = reader.snapshot();
            let index = state.index();
            // An older state than the client has seen may lack what it knows.
            if index >= seen {
                if known(&state, id, secret).is_err() {
                    return Ok(state);
                }
                let modified = state.allocs_by_node(id).map(|a| a.modify_index);
                let now = modified
                    .fold((state.restored_at(), 0_usize, 0), |(at, count, last), m| {
                        (at, count + 1, last.max(m))
                    });
                // Keys share buckets, so the key's index may be that of another:
                // hence the look at the table's, and at what was there before.
                let changed = state.key_index(&of_node) > seen && allocs_index(&state) > seen;
                if seen == 0 || changed && before != Some(now) {
                    return Ok(state);
                }
                before = Some(now);
            }
            drop(state);
            tokio::select! {
                () = reader.watch(&set, index) => {}
                () = &mut deadline => break,
            }
        }
        let state = reader.snapshot();
        // A client that is shown an old state stops what it lacks.
        if state.index() < seen {
            self.leader()?;
        }
        Ok(state)
    }

    /// This server's leader while it leads and has its majority.
    fn leader(&self) -> Result<&LeaderHandle, String> {
        let leader = self.api.leader.as_ref();
        let leads = leader.filter(|l| self.api.known_leader() && l.read(Leader::is_leader));
        leads.ok_or_else(|| ERR_NO_LEADER.to_owned())
    }

    /// Writes what `judge` makes of `body`, unless nothing changes, and starts
    /// the node's heartbeat anew.
    async fn answer(
        &self,
        body: &[u8],
        judge: impl FnOnce(&Self, &[u8]) -> Result<Judged, String>,
    ) -> Result<Vec<u8>, String> {
        let leader = self.leader()?;
        let Judged {
            write,
            node_id,
            secret,
            eligibility,
        } = {
            let _turn = turn(body.len()).await;
            blocking(|| judge(self, body))?
        };
        let heard = |before| self.heard(leader, &node_id, &secret, before);
        let (index, applied) = match write {
            Some(write) => {
                // Its timer must not run out behind the write.
                let _ = heard(true);
                self.api.log.write(write).await.map_err(refused)?
            }
            None => (0, Applied::default()),
        };
        // It may have changed since the node was judged.
        let written = applied.nodes.first();
        let eligibility = written.map_or(eligibility, |n| n.scheduling_eligibility.clone());
        let evals: Vec<_> = applied.evals.iter().map(|e| e.id.clone()).collect();
        let made = (!evals.is_empty()).then_some(evals);
        let ttl = heard(false)?;
        encode(&NodeUpdateResponse {
            eval_create_index: made.as_ref().map_or(0, |_| index),
            eval_i_ds: made,
            heartbeat_ttl: ttl.as_nanos().try_into().unwrap_or(i64::MAX),
            index,
            leader_rpc_addr: self.api.cluster.leader(),
            node_modify_index: index,
            num_nodes: self.num_nodes(),
            scheduling_eligibility: eligibility,
            servers: Some(self.servers()),
            ..NodeUpdateResponse::default()
        })
    }

    /// Starts the heartbeat of the node anew and returns its TTL; `before` its
    /// write, only if it is `ready` or `initializing`. A disconnected node keeps
    /// the end of its `lost_after`, as the write may fail; once it is ready, that
    /// end is void.
    ///
    /// The state is read under the leader's lock, which each commit reports to:
    /// a node that is purged, or another one by now, gets no timer.
    fn heard(
        &self,
        leader: &LeaderHandle,
        id: &str,
        secret: &Secret,
        before: bool,
    ) -> Result<Duration, String> {
        leader.with(|l| {
            let why = |NodeRefused(why)| why.to_owned();
            let state = self.api.log.reader().snapshot();
            let node = known(&state, id, secret).map_err(why)?;
            if before {
                check_status(&node.status).map_err(why)?;
            }
            l.node_heartbeat(id).ok_or_else(|| ERR_NO_LEADER.to_owned())
        })
    }

    /// Checks a registration against the limits and the state.
    fn judged(&self, body: &[u8]) -> Result<Judged, String> {
        let req: NodeRegisterRequest = decode(body)?;
        self.in_region(&req.region)?;
        let mut node = req.node.ok_or(ERR_NO_NODE)?;
        if node.node_pool.is_empty() {
            POOL_DEFAULT.clone_into(&mut node.node_pool);
        }
        let why = |NodeRefused(why)| why.to_owned();
        check(&node).map_err(why)?;
        node.computed_class = computed_class(&node);
        let state = self.api.log.reader().snapshot();
        let stored = state.node(&node.id).map(AsRef::as_ref);
        if stored.is_none() {
            full(state.node_count()).map_err(why)?;
        }
        check_pool(&state, &node.node_pool, req.create_node_pool).map_err(why)?;
        let merged = merge(stored, Node::clone(&node)).map_err(why)?;
        Ok(Judged {
            node_id: node.id.clone(),
            secret: node.secret_id.clone(),
            write: (stored != Some(&merged)).then(|| Write::RegisterNode {
                node,
                create_pool: req.create_node_pool,
                seed: Some(self.api.ids.generate().to_string()),
            }),
            eligibility: merged.scheduling_eligibility,
        })
    }

    /// Checks a heartbeat, `Node.UpdateStatus`, against the state. The request's
    /// `NodeEvent` is not looked at, nor its `UpdatedAt`, the client's time.
    fn judged_status(&self, body: &[u8]) -> Result<Judged, String> {
        let req: NodeUpdateStatusRequest = decode(body)?;
        self.in_region(&req.region)?;
        let why = |NodeRefused(why)| why.to_owned();
        let state = self.api.log.reader().snapshot();
        let stored = known(&state, &req.node_id, &req.auth_token).map_err(why)?;
        check_status(&req.status).map_err(why)?;
        Ok(Judged {
            eligibility: stored.scheduling_eligibility.clone(),
            write: (stored.status != req.status).then(|| Write::NodeStatus {
                node_id: req.node_id.clone(),
                secret: req.auth_token.clone(),
                status: req.status,
                seed: self.api.ids.generate().to_string(),
            }),
            node_id: req.node_id,
            secret: req.auth_token,
        })
    }

    /// Refuses a request for another region than this server's.
    fn in_region(&self, region: &str) -> Result<(), String> {
        if region.is_empty() || region == self.api.region {
            return Ok(());
        }
        // An answer is not as long as what somebody sends.
        let region: String = region.chars().take(64).collect();
        Err(format!("region {region:?} is not served here"))
    }

    fn num_nodes(&self) -> i32 {
        let count = self.api.log.reader().snapshot().node_count();
        count.try_into().unwrap_or(i32::MAX)
    }

    /// The region's servers that gossip shows alive, which the client may turn
    /// to. The versions are 0, as recorded.
    fn servers(&self) -> Vec<NodeServerInfo> {
        let members = self.api.membership.members().into_iter();
        members
            .filter(|m| m.status == "alive")
            .filter_map(|m| ServerTags::parse(&m.tags))
            .filter(|t| t.region == self.api.region)
            .map(|t| NodeServerInfo {
                rpc_advertise_addr: SocketAddr::new(t.rpc_addr, t.port).to_string(),
                datacenter: t.dc,
                ..NodeServerInfo::default()
            })
            .collect()
    }
}

/// The index of an answer about allocations: that of their table, as recorded,
/// also for a node without any; 1 if none was ever written. After a restore, its
/// index at least: the table's may be from long before.
fn allocs_index(state: &State) -> u64 {
    let table = state.table_index(Table::Allocs);
    table.max(state.restored_at()).max(1)
}

/// A failed write, as its client is told.
fn refused(e: LogError) -> String {
    match e {
        LogError::NotLeader(_) => ERR_NO_LEADER.to_owned(),
        LogError::Commit(e) => e.to_string(),
        e => e.to_string(),
    }
}

#[cfg(test)]
pub(crate) mod tests {
    #![allow(clippy::unwrap_used, clippy::panic)] // test-only

    use super::*;
    use crate::rpc::tests::api;
    use indexmap::IndexMap;
    use kiyome_core::{Env, RandomIdGen, SystemClock, SystemRng};
    use kiyome_testkit::FakeClock;
    use ronin_http::{AgentInfo, ClusterStatus, RaftServer, SelfOnly, StaticCluster};
    use ronin_rpc::METHOD_NODE;
    use ronin_server::commit::{CommitError, writes_of};
    use ronin_server::log::{LocalLog, Log};
    use ronin_server::nodes::{
        ERR_NO_POOL, ERR_NODE_ID, ERR_SECRET, ERR_STATUS, ERR_TOO_MANY, MAX_NODES,
    };
    use ronin_server::worker::BoxFuture;
    use ronin_server::{Expired, LeaderConfig};
    use ronin_state::{StateReader, StateStore, Txn};
    use ronin_structs::Allocation;
    use std::pin::{Pin, pin};

    /// The leader's address.
    const LEADER: &str = "127.0.0.1:4647";
    const ID: &str = "00000000-0000-4000-8000-000000000001";
    /// Made up; no text may have it.
    const SECRET: &str = "5ec2e700-0000-4000-8000-00000000beef";

    /// What the leader serves, over a log of its own.
    pub(crate) fn leading() -> NodeRpc {
        leading_over(StateStore::new())
    }

    /// [`leading`], from the state in `store`.
    fn leading_over(store: StateStore) -> NodeRpc {
        leading_with(store, LeaderConfig::default())
    }

    fn leading_with(store: StateStore, config: LeaderConfig) -> NodeRpc {
        let clock = Arc::new(SystemClock::new());
        let ids = Arc::new(RandomIdGen);
        let env = Env::new(
            clock.clone(),
            Arc::new(SystemRng::with_seed(1)),
            ids.clone(),
        );
        let leader = Leader::new(config, &env);
        let leader = LeaderHandle::new(leader, clock.clone());
        let log = LocalLog::new(store, leader.clone(), clock, ids);
        leader.with(|l| l.establish(&log.reader().snapshot()));
        let agent = AgentInfo {
            advertise_addr: "127.0.0.9".into(),
            datacenter: "dc7".into(),
            ..AgentInfo::default()
        };
        NodeRpc {
            api: Api {
                leader: Some(leader),
                cluster: Arc::new(StaticCluster {
                    leader: LEADER.into(),
                    ..StaticCluster::default()
                }),
                membership: Arc::new(SelfOnly::new(&agent, "global")),
                ..api(Arc::new(log))
            },
            forwarder: None,
        }
    }

    /// The registration of a new node.
    pub(crate) fn request() -> NodeRegisterRequest {
        let attributes = [("cpu.arch", "arm64"), ("kernel.name", "linux")];
        let attributes = attributes.map(|(k, v)| (k.to_owned(), v.to_owned()));
        NodeRegisterRequest {
            region: "global".into(),
            node: Some(Box::new(Node {
                id: ID.into(),
                secret_id: SECRET.into(),
                name: "n1".into(),
                status: "ready".into(),
                attributes: Some(IndexMap::from(attributes)),
                ..Node::default()
            })),
            ..NodeRegisterRequest::default()
        }
    }

    async fn register(
        rpc: &NodeRpc,
        req: &NodeRegisterRequest,
    ) -> Result<NodeUpdateResponse, String> {
        call(rpc, METHOD_REGISTER, req).await
    }

    /// A heartbeat of the node of [`request`].
    fn heartbeat(status: &str) -> NodeUpdateStatusRequest {
        NodeUpdateStatusRequest {
            region: "global".into(),
            node_id: ID.into(),
            auth_token: SECRET.into(),
            status: status.into(),
            ..NodeUpdateStatusRequest::default()
        }
    }

    async fn beat(
        rpc: &NodeRpc,
        req: &NodeUpdateStatusRequest,
    ) -> Result<NodeUpdateResponse, String> {
        call(rpc, METHOD_UPDATE_STATUS, req).await
    }

    async fn call(
        rpc: &NodeRpc,
        method: &str,
        req: &impl serde::Serialize,
    ) -> Result<NodeUpdateResponse, String> {
        let body = encode(req).unwrap();
        let answer = rpc.call(method, &body, false).await;
        let answer = answer.map_err(|e| e.text)?;
        Ok(ronin_rpc::decode(&answer).unwrap())
    }

    fn index(rpc: &NodeRpc) -> u64 {
        rpc.api.log.reader().snapshot().index()
    }

    // req: WIRE-001 (the answer names the index, a TTL of 10 s to 20 s and the
    // servers of the region, as recorded; a registration that changes nothing
    // writes nothing, whatever the order of its maps)
    #[tokio::test]
    async fn a_registration_is_written_once() {
        let rpc = leading();
        let first = register(&rpc, &request()).await.unwrap();
        let ttl = first.heartbeat_ttl;
        assert!((10_000_000_000..=20_000_000_000).contains(&ttl), "{ttl}");
        let want = NodeUpdateResponse {
            heartbeat_ttl: ttl,
            index: 1,
            leader_rpc_addr: LEADER.into(),
            node_modify_index: 1,
            num_nodes: 1,
            scheduling_eligibility: "eligible".into(),
            servers: Some(vec![NodeServerInfo {
                datacenter: "dc7".into(),
                rpc_advertise_addr: "127.0.0.9:4647".into(),
                ..NodeServerInfo::default()
            }]),
            ..NodeUpdateResponse::default()
        };
        assert_eq!(first, want);
        let mut again = request();
        let node = again.node.as_mut().unwrap();
        node.attributes.as_mut().unwrap().reverse();
        let second = register(&rpc, &again).await.unwrap();
        assert!(second.heartbeat_ttl > 0);
        let want = NodeUpdateResponse {
            heartbeat_ttl: second.heartbeat_ttl,
            index: 0,
            node_modify_index: 0,
            ..want
        };
        assert_eq!((second, index(&rpc)), (want, 1));

        // One that is down comes back, one that changed is written.
        let state = rpc.api.log.reader().snapshot();
        let down = Node {
            status: "down".into(),
            ..Node::clone(state.node(ID).unwrap())
        };
        let down = Write::UpsertNode(Box::new(down));
        rpc.api.log.write(down).await.unwrap();
        assert_eq!(register(&rpc, &again).await.unwrap().index, 3);
        let state = rpc.api.log.reader().snapshot();
        assert_eq!(state.node(ID).unwrap().status, "ready");
        again.node.as_mut().unwrap().name = "n2".into();
        assert_eq!(register(&rpc, &again).await.unwrap().index, 4);
    }

    // req: WIRE-001 (a node that names no pool is in `default`; another one
    // must exist, unless the node may create it; the class is the leader's)
    #[tokio::test]
    async fn a_node_has_a_pool() {
        let rpc = leading();
        let mut req = request();
        req.region = String::new();
        req.node.as_mut().unwrap().computed_class = "x".into();
        register(&rpc, &req).await.unwrap();
        let state = rpc.api.log.reader().snapshot();
        let node = state.node(ID).unwrap();
        assert_eq!(node.node_pool, "default");
        assert!(node.computed_class.starts_with("v1:"));
        req.node.as_mut().unwrap().node_pool = "gpu".into();
        assert_eq!(register(&rpc, &req).await, Err(ERR_NO_POOL.into()));
        req.create_node_pool = true;
        register(&rpc, &req).await.unwrap();
        req.create_node_pool = false;
        assert_eq!(register(&rpc, &req).await.unwrap().index, 0);
    }

    /// A log where somebody writes the second right before each write.
    #[derive(Debug)]
    struct Raced(Arc<dyn Log>, Write);

    impl Log for Raced {
        fn write(&self, write: Write) -> BoxFuture<'_, Result<(u64, Applied), LogError>> {
            Box::pin(async move {
                self.0.write(self.1.clone()).await?;
                self.0.write(write).await
            })
        }

        fn reader(&self) -> StateReader {
            self.0.reader()
        }
    }

    // req: WIRE-001 (the answer has the eligibility that was written, not the
    // one from before)
    #[tokio::test]
    async fn the_answer_has_the_written_eligibility() {
        let mut rpc = leading();
        register(&rpc, &request()).await.unwrap();
        let ineligible = Write::Eligibility {
            node_id: ID.into(),
            eligibility: "ineligible".into(),
        };
        rpc.api.log = Arc::new(Raced(rpc.api.log, ineligible));
        let mut req = request();
        req.node.as_mut().unwrap().name = "n2".into();
        let answer = register(&rpc, &req).await.unwrap();
        assert_eq!((answer.index, answer.num_nodes), (3, 1));
        assert_eq!(answer.scheduling_eligibility, "ineligible");
    }

    // req: WIRE-001 (plan Q8: a full cluster refuses a new node before it is in
    // the log; the apply, which refuses it too, does not run here)
    #[test]
    fn a_new_node_is_refused_before_the_log_when_the_cluster_is_full() {
        let mut store = StateStore::new();
        let mut txn = store.next_txn();
        for i in 0..MAX_NODES {
            txn.upsert_node(Node {
                id: i.to_string(),
                ..Node::default()
            });
        }
        txn.commit();
        let judged = leading_over(store).judged(&encode(&request()).unwrap());
        assert_eq!(judged.map(|_| ()), Err(ERR_TOO_MANY.to_owned()));
    }

    // req: WIRE-001, SEC-004 (what is refused writes nothing, and no text has
    // the secret)
    #[tokio::test]
    async fn a_refused_registration_writes_nothing() {
        let rpc = leading();
        register(&rpc, &request()).await.unwrap();
        let with = |change: fn(&mut NodeRegisterRequest)| {
            let mut req = request();
            change(&mut req);
            encode(&req).unwrap()
        };
        // The secret where the node should be.
        let odd = IndexMap::from([("Node", SECRET)]);
        for (body, want) in [
            (
                with(|r| r.region = "eu".into()),
                "region \"eu\" is not served here".to_owned(),
            ),
            (
                with(|r| r.region = "é".repeat(9999)),
                format!("region \"{}\" is not served here", "é".repeat(64)),
            ),
            (with(|r| r.node = None), ERR_NO_NODE.into()),
            (
                with(|r| r.node.as_mut().unwrap().id = "x".into()),
                ERR_NODE_ID.into(),
            ),
            (
                with(|r| r.node.as_mut().unwrap().secret_id = "other".into()),
                ERR_SECRET.into(),
            ),
            (vec![0; MAX_BODY + 1], ERR_BODY.into()),
        ] {
            let refused = rpc.call(METHOD_REGISTER, &body, false).await;
            assert_eq!(refused.unwrap_err().text, want);
        }
        for body in [encode(&odd).unwrap(), vec![0xc1], vec![0; MAX_BODY]] {
            let refused = rpc.call(METHOD_REGISTER, &body, false).await;
            let text = refused.unwrap_err().text;
            assert!(!text.contains("5ec2e700"), "{text}");
            assert_ne!(text, ERR_BODY, "it was decoded");
        }
        assert_eq!(index(&rpc), 1);
    }

    // req: WIRE-001 (a heartbeat with another status writes it and names the
    // evaluations; one with the same status writes nothing, as recorded, and
    // renews the timer)
    #[tokio::test]
    async fn a_heartbeat_writes_only_a_change() {
        let rpc = leading();
        let mut req = request();
        req.node.as_mut().unwrap().status = "initializing".into();
        let registered = register(&rpc, &req).await.unwrap();
        let system = ronin_structs::Job {
            id: "sys".into(),
            namespace: "default".into(),
            r#type: "system".into(),
            ..ronin_structs::Job::default()
        };
        let system = Write::Register {
            job: Box::new(system),
            eval_id: None,
            submission: ronin_server::commit::Submission::Carried,
        };
        rpc.api.log.write(system).await.unwrap();

        let ready = beat(&rpc, &heartbeat("ready")).await.unwrap();
        let state = rpc.api.log.reader().snapshot();
        assert_eq!(state.node(ID).unwrap().status, "ready");
        let made: Vec<_> = state.evals().map(|e| e.id.clone()).collect();
        assert_eq!(made.len(), 1);
        let want = NodeUpdateResponse {
            heartbeat_ttl: ready.heartbeat_ttl,
            index: 3,
            node_modify_index: 3,
            eval_create_index: 3,
            eval_i_ds: Some(made),
            ..registered
        };
        assert_eq!(ready, want);

        let leader = rpc.api.leader.as_ref().unwrap();
        leader.with(|l| l.node_removed(ID));
        let same = beat(&rpc, &heartbeat("ready")).await.unwrap();
        assert!((10_000_000_000..=20_000_000_000).contains(&same.heartbeat_ttl));
        let want = NodeUpdateResponse {
            heartbeat_ttl: same.heartbeat_ttl,
            index: 0,
            node_modify_index: 0,
            eval_create_index: 0,
            eval_i_ds: None,
            ..want
        };
        assert_eq!((same, index(&rpc)), (want, 3));
        assert_eq!(leader.read(|l| l.heartbeats().tracked()), 1);

        // One that the leader gave up comes back.
        for (n, away) in ["down", "disconnected"].into_iter().enumerate() {
            let node = Node::clone(rpc.api.log.reader().snapshot().node(ID).unwrap());
            let node = Node {
                status: away.into(),
                ..node
            };
            let away = Write::UpsertNode(Box::new(node));
            rpc.api.log.write(away).await.unwrap();
            let back = beat(&rpc, &heartbeat("ready")).await.unwrap();
            assert_eq!(back.index, 5 + 2 * u64::try_from(n).unwrap());
        }
    }

    // req: WIRE-001, SEC-004 (plan Q6: an unknown node, another secret and none
    // get the same answer, as recorded after a purge; no answer has the secret,
    // and nothing is written)
    #[tokio::test]
    async fn a_refused_heartbeat_writes_nothing() {
        let rpc = leading();
        register(&rpc, &request()).await.unwrap();
        let with = |change: fn(&mut NodeUpdateStatusRequest)| {
            let mut req = heartbeat("initializing");
            change(&mut req);
            req
        };
        for (req, want) in [
            (with(|r| r.auth_token = "other".into()), ERR_PERMISSION),
            (with(|r| r.auth_token = "".into()), ERR_PERMISSION),
            (with(|r| r.node_id = SECRET.into()), ERR_PERMISSION),
            (
                with(|r| (r.status, r.auth_token) = ("down".into(), "x".into())),
                ERR_PERMISSION,
            ),
            (with(|r| r.status = "down".into()), ERR_STATUS),
            (with(|r| r.status = SECRET.into()), ERR_STATUS),
            (
                with(|r| r.region = "eu".into()),
                "region \"eu\" is not served here",
            ),
        ] {
            assert_eq!(beat(&rpc, &req).await, Err(want.to_owned()));
        }
        let odd = IndexMap::from([("UpdatedAt", SECRET)]);
        let refused = call(&rpc, METHOD_UPDATE_STATUS, &odd).await.unwrap_err();
        assert!(!refused.contains("5ec2e700"), "{refused}");
        assert_eq!(format!("{:?}", heartbeat("ready").auth_token), "<secret>");
        assert_eq!(index(&rpc), 1);
    }

    // req: WIRE-001 (registrations that take every turn hold up no heartbeat, but
    // the next large request)
    #[tokio::test]
    async fn a_heartbeat_waits_for_no_turn() {
        let rpc = leading();
        register(&rpc, &request()).await.unwrap();
        let _all = TURNS.acquire_many(4).await.unwrap();
        let req = heartbeat("initializing");
        let limit = Duration::from_secs(10);
        let answer = tokio::time::timeout(limit, beat(&rpc, &req)).await;
        assert_eq!(answer.unwrap().unwrap().index, 2);
        let mut large = pin!(turn(SMALL_BODY + 1));
        assert!(now(&mut large).await.is_none(), "a large one waits");
    }

    // req: WIRE-001 (a large event in a heartbeat is decoded within the limits
    // of a registration, and kept nowhere)
    #[tokio::test]
    async fn a_heartbeats_event_is_not_kept() {
        let rpc = leading();
        register(&rpc, &request()).await.unwrap();
        let details = (0..1000).map(|i| (i.to_string(), "v".repeat(100)));
        let mut req = heartbeat("initializing");
        req.node_event = Some(Box::new(ronin_structs::NodeEvent {
            details: Some(details.collect()),
            ..ronin_structs::NodeEvent::default()
        }));
        assert_eq!(beat(&rpc, &req).await.unwrap().index, 2);
        let state = rpc.api.log.reader().snapshot();
        let events = state.node(ID).unwrap().events.as_ref();
        assert_eq!(events.unwrap().len(), 1, "only its registration");
    }

    // req: WIRE-001, SEC-004 (a node that is purged while its heartbeat is
    // written: the client is told to register again)
    #[tokio::test]
    async fn a_node_purged_meanwhile_is_refused() {
        let mut rpc = leading();
        register(&rpc, &request()).await.unwrap();
        let purge = Write::NodePurge { node_id: ID.into() };
        rpc.api.log = Arc::new(Raced(rpc.api.log, purge));
        let refused = beat(&rpc, &heartbeat("initializing")).await;
        assert_eq!(refused, Err(ERR_PERMISSION.to_owned()));
    }

    /// A log that takes long for a client's write: the timers that are due run
    /// out meanwhile, and their expiries come right behind it. `after` comes
    /// last, before the client has its answer.
    #[derive(Debug)]
    struct Held {
        log: Arc<dyn Log>,
        leader: LeaderHandle,
        after: Option<Write>,
        fails: bool,
    }

    impl Log for Held {
        fn write(&self, write: Write) -> BoxFuture<'_, Result<(u64, Applied), LogError>> {
            Box::pin(async move {
                self.leader.with(Leader::tick);
                if self.fails {
                    return Err(LogError::NotLeader(String::new()));
                }
                let outbox = self.leader.with(Leader::take_outbox);
                let expiries = writes_of(outbox, &RandomIdGen).into_iter();
                let expiries: Vec<_> = expiries.filter_map(|w| self.leader.still_due(w)).collect();
                let answer = self.log.write(write).await;
                for write in expiries.into_iter().chain(self.after.clone()) {
                    self.log.write(write).await?;
                }
                answer
            })
        }

        fn reader(&self) -> StateReader {
            self.log.reader()
        }
    }

    /// The leader of the node of [`request`], which has `status` and whose timer
    /// is due, over [`Held`].
    fn held(status: &str, fails: bool, after: Option<Write>) -> NodeRpc {
        let mut store = StateStore::new();
        let mut txn = store.next_txn();
        txn.upsert_node(Node {
            status: status.into(),
            node_pool: "default".into(),
            ..Node::clone(request().node.as_ref().unwrap())
        });
        txn.commit();
        let mut config = LeaderConfig::default();
        config.heartbeat.failover_ttl = Duration::ZERO;
        let mut rpc = leading_with(store, config);
        rpc.api.log = Arc::new(Held {
            log: rpc.api.log,
            leader: rpc.api.leader.clone().unwrap(),
            after,
            fails,
        });
        rpc
    }

    fn status(rpc: &NodeRpc) -> String {
        let state = rpc.api.log.reader().snapshot();
        state.node(ID).unwrap().status.clone()
    }

    // req: WIRE-001, spec 05 §3 (a node whose timer runs out while what it sent
    // is written stays as it says: it was heard from)
    #[tokio::test]
    async fn a_timer_that_runs_out_during_the_write_is_void() {
        for before in ["ready", "initializing", "disconnected"] {
            let rpc = held(before, false, None);
            let mut changed = request();
            changed.node.as_mut().unwrap().name = "n2".into();
            register(&rpc, &changed).await.unwrap();
            assert_eq!(status(&rpc), "ready", "{before}, registers");
        }
        for (before, says) in [("ready", "initializing"), ("disconnected", "ready")] {
            let rpc = held(before, false, None);
            beat(&rpc, &heartbeat(says)).await.unwrap();
            assert_eq!(status(&rpc), says, "{before}, heartbeat");
        }
    }

    // req: WIRE-001, spec 05 §3 (a write that fails: a living node has a new
    // timer, and a disconnected one keeps the end of its `lost_after`)
    #[tokio::test]
    async fn a_failed_write_leaves_a_disconnected_node_its_time() {
        for (before, says, lost) in [
            ("ready", "initializing", false),
            ("disconnected", "ready", true),
            ("down", "ready", false),
        ] {
            let rpc = held(before, true, None);
            let refused = beat(&rpc, &heartbeat(says)).await;
            assert_eq!(refused, Err(ERR_NO_LEADER.to_owned()));
            let leader = rpc.api.leader.as_ref().unwrap();
            let expired = leader.with(Leader::take_outbox).expired;
            let want = lost.then(|| Expired::LostAfter(ID.into()));
            assert_eq!(expired, Vec::from_iter(want), "{before}");
            let timers = leader.read(|l| l.heartbeats().tracked());
            assert_eq!(timers, usize::from(before == "ready"), "{before}");
        }
    }

    // req: WIRE-001, SEC-004 (a node that is purged before its client has the
    // answer: no timer is left, and the client is told to register again)
    #[tokio::test]
    async fn a_purged_node_gets_no_timer() {
        let purge = Write::NodePurge { node_id: ID.into() };
        let rpc = held("ready", false, Some(purge));
        let refused = beat(&rpc, &heartbeat("initializing")).await;
        assert_eq!(refused, Err(ERR_PERMISSION.to_owned()));
        let leader = rpc.api.leader.as_ref().unwrap();
        assert_eq!(leader.read(|l| l.heartbeats().tracked()), 0);
    }

    // req: WIRE-001 (only a leader with its majority answers)
    #[tokio::test]
    async fn a_registration_needs_a_leader() {
        let refused = Err(ERR_NO_LEADER.to_owned());
        let lost = leading();
        let lost = NodeRpc {
            api: Api {
                cluster: Arc::new(StaticCluster::default()),
                ..lost.api
            },
            ..lost
        };
        assert_eq!(register(&lost, &request()).await, refused);
        assert_eq!(beat(&lost, &heartbeat("ready")).await, refused);
        let deposed = leading();
        deposed.api.leader.as_ref().unwrap().with(Leader::revoke);
        assert_eq!(register(&deposed, &request()).await, refused);
        for rpc in [lost, deposed] {
            assert_eq!(index(&rpc), 0);
        }
    }

    // req: WIRE-001 (a client is told of the write's refusal as it is, and that
    // the leader is gone as anywhere else)
    #[test]
    fn a_failed_write_says_why() {
        let gone = LogError::NotLeader(LEADER.into());
        assert_eq!(refused(gone), ERR_NO_LEADER);
        let other = LogError::Commit(CommitError::Refused(ERR_SECRET));
        assert_eq!(refused(other), ERR_SECRET);
        let halted = LogError::Halted("x".into());
        assert_eq!(refused(halted), "the log halted: x");
    }

    // req: WIRE-004 (a call that was passed on is one of the node methods: none
    // of ronin's own, so nothing is passed on twice)
    #[tokio::test]
    async fn no_other_method_is_passed_on() {
        let rpc = leading();
        for method in [METHOD_NODE, "Ronin.Http", "Status.Ping", "Node.Nope"] {
            let refused = rpc.call(method, &[0xc0], true).await.unwrap_err();
            assert_eq!(refused.text, unknown_method(method).text);
        }
    }

    /// A state that the test writes itself.
    #[derive(Debug, Default)]
    pub(crate) struct Kept(std::sync::Mutex<StateStore>);

    impl Kept {
        fn at(&self, index: u64, change: impl FnOnce(&mut Txn<'_>)) {
            let mut store = self.0.lock().unwrap();
            let mut txn = store.txn(index).unwrap();
            change(&mut txn);
            txn.commit();
        }
    }

    impl Log for Kept {
        fn write(&self, _: Write) -> BoxFuture<'_, Result<(u64, Applied), LogError>> {
            panic!("a read writes nothing");
        }

        fn reader(&self) -> StateReader {
            self.0.lock().unwrap().reader()
        }
    }

    /// A server that leads, and has the node of [`request`] since index 5.
    pub(crate) fn reading() -> (NodeRpc, Arc<Kept>, FakeClock) {
        let kept = Arc::new(Kept::default());
        kept.at(5, |txn| {
            txn.upsert_node(Node::clone(request().node.as_ref().unwrap()));
        });
        let clock = FakeClock::default();
        let mut rpc = leading();
        rpc.api.log = Arc::clone(&kept) as Arc<dyn Log>;
        rpc.api.clock = Arc::new(clock.clone());
        (rpc, kept, clock)
    }

    /// The allocation `id` on `node`, written at `modified`; the client was told
    /// of it at 7.
    fn alloc(id: &str, node: &str, modified: u64) -> Allocation {
        Allocation {
            id: id.into(),
            node_id: node.into(),
            modify_index: modified,
            alloc_modify_index: 7,
            ..Allocation::default()
        }
    }

    /// What a client asks that has seen `seen`.
    pub(crate) fn read(seen: u64) -> NodeSpecificRequest {
        NodeSpecificRequest {
            region: "global".into(),
            node_id: ID.into(),
            secret_id: SECRET.into(),
            auth_token: "eyJ".into(),
            allow_stale: seen > 0,
            min_query_index: seen,
            ..NodeSpecificRequest::default()
        }
    }

    async fn allocs(
        rpc: &NodeRpc,
        req: NodeSpecificRequest,
    ) -> Result<NodeClientAllocsResponse, String> {
        let body = Body::new(encode(&req).unwrap());
        // Not for ever, if one waits that should not.
        let answer = tokio::time::timeout(Duration::from_secs(10), rpc.client_allocs(body, None));
        let answer = answer.await.unwrap();
        Ok(ronin_rpc::decode(&answer.map_err(|e| e.text)?).unwrap())
    }

    /// The answer with these allocations.
    fn told(index: u64, allocs: &[&str]) -> NodeClientAllocsResponse {
        let allocs = allocs.iter().map(|id| ((*id).to_owned(), 7));
        NodeClientAllocsResponse {
            allocs: Some(allocs.collect()),
            index,
            known_leader: true,
            migrate_tokens: Some(IndexMap::new()),
            ..NodeClientAllocsResponse::default()
        }
    }

    /// What `call` has come to by now; `None` if it waits.
    async fn now<T>(call: &mut Pin<&mut impl Future<Output = T>>) -> Option<T> {
        tokio::select! {
            biased;
            answer = call => Some(answer),
            () = std::future::ready(()) => None,
        }
    }

    // req: WIRE-001 (as recorded: every allocation of the node with its
    // `AllocModifyIndex`, those that ended too, no migrate token, and the index
    // of the allocations' table, at least 1)
    #[tokio::test]
    async fn a_read_has_the_nodes_allocations() {
        let (rpc, kept, _) = reading();
        assert_eq!(allocs(&rpc, read(0)).await, Ok(told(1, &[])));
        kept.at(8, |txn| {
            txn.upsert_alloc(alloc("a", ID, 8));
            txn.upsert_alloc(Allocation {
                desired_status: "stop".into(),
                client_status: "complete".into(),
                ..alloc("b", ID, 8)
            });
        });
        kept.at(9, |txn| txn.upsert_alloc(alloc("c", "other", 9)));
        assert_eq!(allocs(&rpc, read(0)).await, Ok(told(9, &["a", "b"])));
    }

    // req: WIRE-001 (a read waits for a change to an allocation of its node: a
    // new one, a changed one, one that is purged; not for another node's, nor for
    // its node's status)
    #[tokio::test]
    async fn a_read_waits_for_its_nodes_allocations() {
        let (rpc, kept, _) = reading();
        let mut call = pin!(allocs(&rpc, read(1)));
        assert_eq!(now(&mut call).await, None);
        kept.at(8, |txn| txn.upsert_alloc(alloc("x", "other", 8)));
        assert_eq!(now(&mut call).await, None, "another node's");
        kept.at(9, |txn| {
            let node = Node::clone(request().node.as_ref().unwrap());
            txn.upsert_node(Node {
                status: "down".into(),
                ..node
            });
        });
        assert_eq!(now(&mut call).await, None, "its status");
        kept.at(10, |txn| txn.upsert_alloc(alloc("a", ID, 10)));
        assert_eq!(now(&mut call).await, Some(Ok(told(10, &["a"]))));

        let mut call = pin!(allocs(&rpc, read(10)));
        assert_eq!(now(&mut call).await, None);
        kept.at(11, |txn| txn.upsert_alloc(alloc("a", ID, 11)));
        assert_eq!(now(&mut call).await, Some(Ok(told(11, &["a"]))), "changed");

        let mut call = pin!(allocs(&rpc, read(11)));
        assert_eq!(now(&mut call).await, None);
        kept.at(12, |txn| {
            txn.delete_alloc("a").unwrap();
        });
        assert_eq!(now(&mut call).await, Some(Ok(told(12, &[]))), "purged");

        // What changes between two calls is told at once, a purge too.
        kept.at(13, |txn| txn.upsert_alloc(alloc("a", ID, 13)));
        assert_eq!(allocs(&rpc, read(12)).await, Ok(told(13, &["a"])));
        kept.at(14, |txn| {
            txn.delete_alloc("a").unwrap();
        });
        assert_eq!(allocs(&rpc, read(13)).await, Ok(told(14, &[])));

        // Not what other nodes had meanwhile, but that one of two went, and not
        // the one that changed last.
        kept.at(15, |txn| txn.upsert_alloc(alloc("a", ID, 15)));
        kept.at(16, |txn| txn.upsert_alloc(alloc("b", ID, 16)));
        kept.at(17, |txn| txn.upsert_alloc(alloc("x", "other", 17)));
        let mut call = pin!(allocs(&rpc, read(16)));
        assert_eq!(now(&mut call).await, None);
        kept.at(18, |txn| {
            txn.delete_alloc("a").unwrap();
        });
        assert_eq!(now(&mut call).await, Some(Ok(told(18, &["b"]))));
    }

    // req: WIRE-001 (plan Q9: a read waits for `MaxQueryTime`, 5 minutes for 0
    // and less, at most 10, and up to a sixteenth more; then it answers with the
    // same index)
    #[tokio::test]
    async fn a_read_ends_after_its_time() {
        const SECOND: i64 = 1_000_000_000;
        for (asked, secs) in [
            (0, 300),
            (300 * SECOND, 300),
            (-SECOND, 300),
            (16 * SECOND, 16),
            (i64::MAX, 600),
        ] {
            let (rpc, _, clock) = reading();
            let req = NodeSpecificRequest {
                max_query_time: asked,
                ..read(1)
            };
            let mut call = pin!(allocs(&rpc, req));
            assert_eq!(now(&mut call).await, None);
            let wait = Duration::from_secs(secs);
            clock.advance(wait.mul_f64(0.999));
            assert_eq!(now(&mut call).await, None, "{asked}");
            clock.advance(wait.mul_f64(0.001 + 1.0 / 16.0));
            assert_eq!(now(&mut call).await, Some(Ok(told(1, &[]))), "{asked}");
        }
    }

    // req: WIRE-001, SEC-004 (plan Q6: either token may be the node's secret; an
    // unknown node, another secret and none get the same answer)
    #[tokio::test]
    async fn a_read_needs_the_nodes_secret() {
        let (rpc, _, _) = reading();
        for stale in [false, true] {
            let ask = |id: &str, secret: &str, token: &str| {
                let req = NodeSpecificRequest {
                    node_id: id.into(),
                    secret_id: secret.into(),
                    auth_token: token.into(),
                    allow_stale: stale,
                    ..read(0)
                };
                allocs(&rpc, req)
            };
            for (secret, token) in [(SECRET, ""), ("", SECRET), ("other", SECRET)] {
                assert_eq!(ask(ID, secret, token).await, Ok(told(1, &[])));
            }
            for (id, secret, token) in [
                (ID, "", ""),
                (ID, "other", "other"),
                (SECRET, SECRET, SECRET),
                ("", "", ""),
            ] {
                let refused = ask(id, secret, token).await;
                assert_eq!(refused, Err(ERR_PERMISSION.to_owned()));
            }
        }
        let elsewhere = NodeSpecificRequest {
            region: "eu".into(),
            ..read(0)
        };
        let refused = allocs(&rpc, elsewhere).await;
        assert_eq!(refused, Err("region \"eu\" is not served here".into()));
        for (body, want) in [
            (vec![0; MAX_BODY + 1], Some(ERR_BODY)),
            (vec![0; MAX_BODY], None),
        ] {
            let refused = rpc.client_allocs(Body::new(body), None).await;
            let text = refused.unwrap_err().text;
            assert_eq!(text == ERR_BODY, want.is_some(), "{text}");
        }
        assert!(!format!("{:?}", read(0)).contains("5ec2e700"));
    }

    // req: WIRE-001, SEC-004 (as recorded: a read that is open when its node is
    // purged ends without an error and without allocations, the next is refused;
    // so too when the node comes back with another secret)
    #[tokio::test]
    async fn a_purge_ends_a_read() {
        let taken = |txn: &mut Txn<'_>| {
            let node = Node::clone(request().node.as_ref().unwrap());
            txn.upsert_node(Node {
                secret_id: "other".into(),
                ..node
            });
        };
        let purged = |txn: &mut Txn<'_>| {
            txn.delete_node(ID).unwrap();
        };
        for gone in [&purged as &dyn Fn(&mut Txn<'_>), &taken] {
            let (rpc, kept, _) = reading();
            kept.at(8, |txn| txn.upsert_alloc(alloc("a", ID, 8)));
            let mut call = pin!(allocs(&rpc, read(8)));
            assert_eq!(now(&mut call).await, None);
            kept.at(9, gone);
            assert_eq!(now(&mut call).await, Some(Ok(told(8, &[]))));
            let refused = allocs(&rpc, read(8)).await;
            assert_eq!(refused, Err(ERR_PERMISSION.to_owned()));
        }
    }

    // req: WIRE-001, SNAP-001 (a restore answers a read, once: the table's index
    // may be from long before, and a client that got it would ask in a loop)
    #[tokio::test]
    async fn a_restore_answers_a_read_once() {
        let (rpc, kept, _) = reading();
        kept.at(8, |txn| txn.upsert_alloc(alloc("a", ID, 8)));
        let mut bin = Vec::new();
        let state = kept.reader().snapshot();
        ronin_state::StateExt::write_snapshot(&*state, &mut bin).unwrap();
        kept.at(9, |txn| txn.upsert_alloc(alloc("b", ID, 9)));
        let mut call = pin!(allocs(&rpc, read(9)));
        assert_eq!(now(&mut call).await, None);
        kept.0.lock().unwrap().restore(20, &bin).unwrap();
        assert_eq!(kept.reader().snapshot().table_index(Table::Allocs), 8);
        assert_eq!(now(&mut call).await, Some(Ok(told(20, &["a"]))));

        let mut call = pin!(allocs(&rpc, read(20)));
        assert_eq!(now(&mut call).await, None, "no loop");
        // The same allocations, but restored.
        kept.0.lock().unwrap().restore(21, &bin).unwrap();
        assert_eq!(now(&mut call).await, Some(Ok(told(21, &["a"]))));
    }

    // req: WIRE-001 (keys share buckets: a change to what shares that of the
    // node's allocations answers no read with an index that the client has, which
    // would ask again at once, nor with allocations that it has)
    #[tokio::test]
    async fn a_shared_bucket_makes_no_loop() {
        let bucket = WatchKey::AllocsByNode(ID.into()).bucket();
        let mut names = (0..).map(|n: u32| n.to_string());
        let node = names.find(|n| WatchKey::Node(n.clone()).bucket() == bucket);
        let mut names = (0..).map(|n: u32| n.to_string());
        let other = names.find(|n| WatchKey::AllocsByNode(n.clone()).bucket() == bucket);
        let (node, other) = (node.unwrap(), other.unwrap());
        let (rpc, kept, clock) = reading();
        kept.at(8, |txn| txn.upsert_alloc(alloc("a", ID, 8)));
        kept.at(9, |txn| {
            txn.upsert_node(Node {
                id: node.clone(),
                ..Node::default()
            });
        });
        assert_eq!(kept.reader().snapshot().key_index(&WatchKey::Node(node)), 9);
        let mut call = pin!(allocs(&rpc, read(8)));
        assert_eq!(now(&mut call).await, None);
        kept.at(10, |txn| txn.upsert_alloc(alloc("x", &other, 10)));
        assert_eq!(now(&mut call).await, None);
        clock.advance(Duration::from_mins(6));
        assert_eq!(now(&mut call).await, Some(Ok(told(10, &["a"]))));
    }

    // req: WIRE-001 (a server behind what the client has seen tells it nothing:
    // a client stops what an answer lacks. A purge from before that is none)
    #[tokio::test]
    async fn an_old_state_is_not_told() {
        let node = |txn: &mut Txn<'_>| {
            txn.upsert_node(Node::clone(request().node.as_ref().unwrap()));
        };
        let (rpc, kept, clock) = reading();
        let mut call = pin!(allocs(&rpc, read(20)));
        assert_eq!(now(&mut call).await, None);
        kept.at(8, |txn| txn.upsert_alloc(alloc("a", ID, 8)));
        assert_eq!(now(&mut call).await, None);
        kept.at(9, |txn| {
            txn.delete_node(ID).unwrap();
        });
        assert_eq!(now(&mut call).await, None, "purged before");
        kept.at(10, node);
        // The table's index is lower than what the client has seen.
        kept.at(21, |_| {});
        assert_eq!(now(&mut call).await, None);
        clock.advance(Duration::from_mins(6));
        assert_eq!(now(&mut call).await, Some(Ok(told(20, &["a"]))));

        // Still behind when its time is over: a follower has no answer, and a
        // leader that never had that index has its own. One that is not behind has.
        let refused = Err(ERR_NO_LEADER.to_owned());
        for (leads, seen, want) in [
            (false, 20, refused),
            (true, 20, Ok(told(5, &[]))),
            (false, 5, Ok(told(5, &[]))),
        ] {
            let (rpc, _, clock) = reading();
            if !leads {
                rpc.api.leader.as_ref().unwrap().with(Leader::revoke);
            }
            let mut call = pin!(allocs(&rpc, read(seen)));
            assert_eq!(now(&mut call).await, None);
            clock.advance(Duration::from_mins(6));
            assert_eq!(now(&mut call).await, Some(want));
        }
    }

    /// A follower that heard from its leader 3 ms ago, and knows none now.
    #[derive(Debug)]
    struct Behind;

    impl ClusterStatus for Behind {
        fn leader(&self) -> String {
            String::new()
        }

        fn peers(&self) -> Vec<String> {
            Vec::new()
        }

        fn servers(&self) -> Vec<RaftServer> {
            Vec::new()
        }

        fn last_contact(&self) -> Duration {
            Duration::from_millis(3)
        }
    }

    // req: WIRE-001, WIRE-004 (without `AllowStale` only a leader answers, at the
    // end of the wait too; with it any server, which says whether it knows a
    // leader and how long ago it heard from it)
    #[tokio::test]
    async fn a_read_that_is_not_stale_needs_a_leader() {
        let strict = |seen| NodeSpecificRequest {
            allow_stale: false,
            ..read(seen)
        };
        let refused = Err(ERR_NO_LEADER.to_owned());
        let (rpc, kept, _) = reading();
        let mut call = pin!(allocs(&rpc, strict(1)));
        assert_eq!(now(&mut call).await, None);
        rpc.api.leader.as_ref().unwrap().with(Leader::revoke);
        kept.at(8, |txn| txn.upsert_alloc(alloc("a", ID, 8)));
        assert_eq!(now(&mut call).await, Some(none.clone()));
        assert_eq!(allocs(&rpc, strict(0)).await, none);
        assert_eq!(allocs(&rpc, read(1)).await, Ok(told(8, &["a"])));
        // One that is not known here is for the leader.
        let unknown = NodeSpecificRequest {
            secret_id: "other".into(),
            ..read(1)
        };
        assert_eq!(allocs(&rpc, unknown).await, none);
        // A follower passed it on to a server that does not lead any more.
        let body = Body::new(encode(&read(1)).unwrap());
        let passed_on = rpc.client_allocs(body, Some(Body::new(Vec::new())));
        assert_eq!(passed_on.await.unwrap_err().text, ERR_NO_LEADER);

        let mut behind = rpc.clone();
        behind.api.cluster = Arc::new(Behind);
        let want = NodeClientAllocsResponse {
            known_leader: false,
            last_contact: 3_000_000,
            ..told(8, &["a"])
        };
        assert_eq!(allocs(&behind, read(1)).await, Ok(want));
    }

    // req: WIRE-001 (thousands of clients wait at a time: a read that waits
    // holds nothing of its request, and nothing at all once its caller is gone)
    #[tokio::test]
    async fn a_waiting_read_holds_no_request() {
        let (rpc, _, clock) = reading();
        let room = Arc::new(Semaphore::new(2));
        let charged = |bytes| {
            let mut body = Body::new(bytes);
            body.hold(Arc::clone(&room).try_acquire_owned().unwrap());
            body
        };
        let (body, held) = (charged(encode(&read(1)).unwrap()), charged(Vec::new()));
        {
            let mut call = pin!(rpc.client_allocs(body, Some(held)));
            assert!(now(&mut call).await.is_none());
            assert_eq!(room.available_permits(), 2);
            assert_eq!(clock.pending_sleepers(), 1);
        }
        let watches = rpc.api.reader().watch_registrations();
        assert_eq!(watches, 2, "until the next change of their keys");
    }
}
