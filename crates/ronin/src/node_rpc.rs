//! What a client calls for its node (WIRE-001; `docs/protocol/rpc.md` §4):
//! the leader answers, a follower passes the call on to it once
//! ([`METHOD_NODE`](ronin_rpc::METHOD_NODE)).
//!
//! A request carries the node's secret, so no error quotes one. The texts are
//! provisional, but for [`ERR_PERMISSION`]: no recording shows a registration
//! that is refused.

use std::net::SocketAddr;
use std::sync::Arc;

use kiyome_rpc::Reply;
use ronin_gossip::ServerTags;
use ronin_http::Api;
use ronin_http::job_routes::ERR_NO_LEADER;
use ronin_rpc::{METHOD_REGISTER, METHOD_UPDATE_STATUS, encode, unknown_method};
use ronin_server::commit::{Applied, Write};
use ronin_server::log::LogError;
use ronin_server::node_pools::POOL_DEFAULT;
use ronin_server::nodes::{
    ERR_BODY, MAX_BODY, NodeRefused, check, check_pool, check_status, computed_class, decode, full,
    known, merge,
};
use ronin_server::runtime::blocking;
use ronin_server::{Leader, LeaderHandle};
use ronin_structs::{
    Node, NodeRegisterRequest, NodeServerInfo, NodeUpdateResponse, NodeUpdateStatusRequest,
};
use tokio::sync::Semaphore;

use crate::rpc::PoolForwarder;

/// A registration without a node.
const ERR_NO_NODE: &str = "the request has no node";

/// How many requests over [`SMALL`] are decoded and checked at once: a hostile
/// registration takes about 50 MiB and 30 ms (measured; provisional).
static TURNS: Semaphore = Semaphore::const_new(4);

/// The most bytes of a request that waits for no turn, so that registrations
/// hold up no heartbeat: a recorded one has under 1100. It decodes to 1 MiB at
/// most.
const SMALL: usize = 4 << 10;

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
            && let Some(answer) = forwarder.node(method, body).await?
        {
            return Ok(answer);
        }
        match method {
            METHOD_REGISTER => Ok(self.answer(body, Self::judged).await?),
            METHOD_UPDATE_STATUS => Ok(self.answer(body, Self::judged_status).await?),
            _ => Err(unknown_method(method)),
        }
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
            eligibility,
        } = {
            let _turn = match body.len() {
                ..=SMALL => None,
                _ => Some(TURNS.acquire().await),
            };
            blocking(|| judge(self, body))?
        };
        let (index, applied) = match write {
            Some(write) => self.api.log.write(write).await.map_err(refused)?,
            None => (0, Applied::default()),
        };
        // It may have changed since the node was judged.
        let written = applied.nodes.first();
        let eligibility = written.map_or(eligibility, |n| n.scheduling_eligibility.clone());
        let evals: Vec<_> = applied.evals.iter().map(|e| e.id.clone()).collect();
        let made = (!evals.is_empty()).then_some(evals);
        let ttl = leader.with(|l| l.node_heartbeat(&node_id));
        encode(&NodeUpdateResponse {
            eval_create_index: made.as_ref().map_or(0, |_| index),
            eval_i_ds: made,
            heartbeat_ttl: ttl
                .ok_or(ERR_NO_LEADER)?
                .as_nanos()
                .try_into()
                .unwrap_or(i64::MAX),
            index,
            leader_rpc_addr: self.api.cluster.leader(),
            node_modify_index: index,
            num_nodes: self.num_nodes(),
            scheduling_eligibility: eligibility,
            servers: Some(self.servers()),
            ..NodeUpdateResponse::default()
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
                secret: req.auth_token,
                status: req.status,
                seed: self.api.ids.generate().to_string(),
            }),
            node_id: req.node_id,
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
    use ronin_http::{AgentInfo, SelfOnly, StaticCluster};
    use ronin_rpc::METHOD_NODE;
    use ronin_server::LeaderConfig;
    use ronin_server::commit::CommitError;
    use ronin_server::log::{LocalLog, Log};
    use ronin_server::nodes::{
        ERR_NO_POOL, ERR_NODE_ID, ERR_PERMISSION, ERR_SECRET, ERR_STATUS, ERR_TOO_MANY, MAX_NODES,
    };
    use ronin_server::worker::BoxFuture;
    use ronin_state::{StateReader, StateStore};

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
        let clock = Arc::new(SystemClock::new());
        let ids = Arc::new(RandomIdGen);
        let env = Env::new(
            clock.clone(),
            Arc::new(SystemRng::with_seed(1)),
            ids.clone(),
        );
        let leader = Leader::new(LeaderConfig::default(), &env);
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

    // req: WIRE-001 (registrations that take every turn hold up no heartbeat)
    #[tokio::test]
    async fn a_heartbeat_waits_for_no_turn() {
        let rpc = leading();
        register(&rpc, &request()).await.unwrap();
        let _all = TURNS.acquire_many(4).await.unwrap();
        let req = heartbeat("initializing");
        let limit = std::time::Duration::from_secs(10);
        let answer = tokio::time::timeout(limit, beat(&rpc, &req)).await;
        assert_eq!(answer.unwrap().unwrap().index, 2);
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
}
