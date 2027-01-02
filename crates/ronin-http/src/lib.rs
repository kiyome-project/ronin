//! The `/v1` HTTP API (spec 04 §1; `docs/protocol/http-api.md`).
//!
//! [`router`] serves the routes over an [`Api`]: the state to read, the
//! region the servers run in, and the injected clock and randomness. The
//! conventions every route shares live in [`response`]:
//!
//! - success bodies are JSON (`application/json`); writes carry
//!   `X-Nomad-Index`, reads also `X-Nomad-KnownLeader: true`;
//! - errors are plain text: 400 for a malformed request, 404 `… not found`
//!   with both index headers, and 500 with Go's multierror text for a
//!   request that fails validation (as Nomad answers);
//! - `region` and `namespace` (default `default`) come from the query.
//!
//! Routes: `POST`/`PUT /v1/job/:job_id/plan` ([`jobs::plan`]); the jobs
//! reads in [`reads`]; the event stream ([`events::stream`]); search
//! ([`search`]). A server that does not lead forwards requests to the
//! leader ([`forward`]); one that lost its majority still answers a write
//! ([`bounded`]).
//!
//! ACL tokens come later.

pub mod agent;
pub mod allocs;
pub mod answers;
pub mod autopilot;
pub mod blocking;
pub mod bounded;
pub mod connections;
pub mod conventions;
pub mod deployments;
pub mod evals;
pub mod events;
pub mod forward;
pub mod job_paths;
pub mod job_routes;
pub mod jobs;
pub mod listing;
pub mod metrics;
pub mod namespaces;
pub mod node_pools;
pub mod nodes;
pub mod operator;
pub mod query;
pub mod raft;
pub mod reads;
pub mod response;
pub mod schedulers;
pub mod search;
pub mod snapshot;
pub mod status;
pub mod system;
pub mod variables;
pub mod writes;

use std::collections::BTreeMap;
use std::fmt::Debug;
use std::net::IpAddr;
use std::sync::{Arc, Mutex};

use axum::Router;
use axum::extract::Path;
use axum::http::StatusCode;
use axum::routing::{get, post, put};
use kiyome_core::{Clock, IdGen, Rng};
use ronin_rpc::{ArchiveId, HttpRequest, HttpResponse};
use ronin_server::LeaderHandle;
use ronin_server::log::Log;
use ronin_server::worker::BoxFuture;
use ronin_state::StateReader;
use serde::Serialize;
use tower::ServiceExt as _;

/// [`Api::job_max_count`] when the configuration does not say (server
/// configuration docs).
pub const JOB_MAX_COUNT: u64 = 50_000;

/// What the routes work with.
#[derive(Debug, Clone)]
pub struct Api {
    /// The log writes go through; the routes read its state.
    pub log: Arc<dyn Log>,
    /// The region the servers run in.
    pub region: String,
    /// Wall-clock time.
    pub clock: Arc<dyn Clock>,
    /// Randomness for scheduling (`job plan`).
    pub rng: Arc<dyn Rng>,
    /// IDs for what the writes create (evaluations).
    pub ids: Arc<dyn IdGen>,
    /// The cluster's leader and servers.
    pub cluster: Arc<dyn ClusterStatus>,
    /// This server's leader, when it leads (forced periodic launches go
    /// through it, plan Q44); `None` answers `No cluster leader`.
    pub leader: Option<LeaderHandle>,
    /// What the agent routes report about this agent (plan Q98).
    pub agent: Arc<AgentInfo>,
    /// This agent's scheduler workers (plan Q122).
    pub schedulers: Arc<dyn Schedulers>,
    /// The server gossip pool (WIRE-003).
    pub membership: Arc<dyn Membership>,
    /// The leader requests are forwarded to (WIRE-004); `None` forwards
    /// nothing (dev mode).
    pub forwarder: Option<Arc<dyn Forwarder>>,
    /// What changes the Raft configuration (RFT-004); `None` refuses every
    /// change (dev mode).
    pub control: Option<Arc<dyn ClusterControl>>,
    /// The most that the counts of a job's groups may be together (server
    /// configuration docs, `job_max_count`); 0 for no limit.
    pub job_max_count: u64,
    /// The dispatches this server has on their way.
    pub dispatching: Dispatching,
    /// The room for the answers this server holds.
    pub answers: answers::Answers,
}

/// How many dispatches of each parent, by namespace and ID, are on their way
/// to the state.
pub type Dispatching = Arc<Mutex<BTreeMap<(String, String), u64>>>;

/// One scheduler worker, as `GET /v1/agent/schedulers` lists it (plan
/// Q122). Its fields serialize in the recorded order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SchedulerWorker {
    /// The scheduler types it dequeues.
    pub enabled_schedulers: Vec<String>,
    /// Its ID.
    pub id: String,
    /// When it started: RFC 3339 in UTC, trailing zeros trimmed.
    #[serde(serialize_with = "schedulers::rfc3339")]
    pub started: jiff::Timestamp,
    /// `Paused` or `Started`.
    pub status: &'static str,
    /// What it does: `Paused`, `WaitingToDequeue`, `Scheduling` or
    /// `Backoff`.
    pub workload_status: &'static str,
}

/// The scheduler workers' configuration (plan Q122).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SchedulerSettings {
    /// The number of workers.
    pub num_schedulers: usize,
    /// The scheduler types they dequeue, in the stored order.
    pub enabled_schedulers: Vec<String>,
}

/// The agent's scheduler workers: the one place the routes reach them
/// (plan Q122). They are async because a reconfiguration waits for the
/// workers it replaces, and reads wait for it.
pub trait Schedulers: Send + Sync + Debug {
    /// The workers, oldest first.
    fn workers(&self) -> BoxFuture<'_, Vec<SchedulerWorker>>;
    /// The configuration.
    fn config(&self) -> BoxFuture<'_, SchedulerSettings>;
    /// Applies `s` (already checked) and answers the configuration after
    /// it.
    fn configure(&self, s: SchedulerSettings) -> BoxFuture<'_, SchedulerSettings>;
}

/// An agent without scheduler workers: none listed, `{0, []}`, and
/// [`Schedulers::configure`] changes nothing.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct NoSchedulers;

impl Schedulers for NoSchedulers {
    fn workers(&self) -> BoxFuture<'_, Vec<SchedulerWorker>> {
        Box::pin(std::future::ready(Vec::new()))
    }

    fn config(&self) -> BoxFuture<'_, SchedulerSettings> {
        Box::pin(std::future::ready(SchedulerSettings::default()))
    }

    fn configure(&self, _: SchedulerSettings) -> BoxFuture<'_, SchedulerSettings> {
        self.config()
    }
}

/// This agent, as `/v1/agent/members` and `/v1/agent/self` report it
/// (plan Q98).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentInfo {
    /// The node name (the host name unless one is given).
    pub node_name: String,
    /// The datacenter.
    pub datacenter: String,
    /// The address the agent advertises, without a port.
    pub advertise_addr: String,
    /// The agent's ID (`Tags.id`).
    pub agent_id: String,
    /// ronin's source revision, `""` when unknown.
    pub revision: String,
    /// Whether it runs in dev mode.
    pub dev: bool,
}

impl Default for AgentInfo {
    fn default() -> Self {
        Self {
            node_name: "ronin".into(),
            datacenter: "dc1".into(),
            advertise_addr: "127.0.0.1".into(),
            agent_id: String::new(),
            revision: String::new(),
            dev: true,
        }
    }
}

impl Api {
    /// The committed state the routes read.
    #[must_use]
    pub fn reader(&self) -> StateReader {
        self.log.reader()
    }

    /// Whether a leader is known (reads say so in `X-Nomad-KnownLeader`).
    #[must_use]
    pub fn known_leader(&self) -> bool {
        !self.cluster.leader().is_empty()
    }
}

/// One server of the Raft configuration, as the Raft and autopilot routes
/// report it (plan Q102; raft operations plan Q10, Q11).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RaftServer {
    /// The server's ID (the agent ID).
    pub id: String,
    /// `<node name>.<region>`.
    pub name: String,
    /// Its RPC address, `host:port`.
    pub address: String,
    /// Whether it leads.
    pub leader: bool,
    /// Whether it votes.
    pub voter: bool,
    /// The term of the last entry it holds (autopilot's `LastTerm`).
    pub term: u64,
    /// The index of the last entry it holds (autopilot's `LastIndex`).
    pub last_index: u64,
    /// Its gossip status: `alive`, `failed`, `left`, …; `none` when gossip
    /// does not know it.
    pub serf_status: String,
    /// How long ago it last answered the leader; zero for the leader
    /// itself, `None` when it never did.
    pub last_contact: Option<std::time::Duration>,
    /// Whether autopilot counts it healthy ([`autopilot::healthy`]).
    pub healthy: bool,
    /// Since when it is stable (autopilot's `StableSince`).
    pub stable_since: jiff::Timestamp,
}

impl Default for RaftServer {
    /// A healthy, alive non-voter in contact now, with empty names.
    fn default() -> Self {
        Self {
            id: String::new(),
            name: String::new(),
            address: String::new(),
            leader: false,
            voter: false,
            term: 0,
            last_index: 0,
            serf_status: "alive".into(),
            last_contact: Some(std::time::Duration::ZERO),
            healthy: true,
            stable_since: jiff::Timestamp::UNIX_EPOCH,
        }
    }
}

/// The cluster's leader and servers: the one place the routes learn them
/// (plan Q17, Q102); the agent implements it over Raft.
pub trait ClusterStatus: Send + Sync + Debug {
    /// The leader's RPC address, `""` when there is no leader.
    fn leader(&self) -> String;
    /// The servers' RPC addresses.
    fn peers(&self) -> Vec<String>;
    /// The servers of the Raft configuration.
    fn servers(&self) -> Vec<RaftServer>;
    /// How long ago the leader last contacted this server; zero on the
    /// leader (raft safety plan Q8).
    fn last_contact(&self) -> std::time::Duration {
        std::time::Duration::ZERO
    }
    /// Ends once this server leads and has lost its majority, or stepped
    /// down and knows no leader for a while; never on one that needs no
    /// other or knows another leader (raft liveness plan Q4).
    fn majority_lost(&self) -> BoxFuture<'_, ()> {
        Box::pin(std::future::pending())
    }
    /// Raft's numbers for `agent/self`; `None` without a Raft log, when
    /// they come from the state (RFT-006).
    fn raft_stats(&self) -> BoxFuture<'_, Option<RaftStats>> {
        Box::pin(async { None })
    }
}

/// Raft's numbers as `agent/self` reports them in `stats.raft` (RFT-006).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RaftStats {
    /// `Leader`, `Follower`, `Candidate` or `Shutdown`.
    pub state: String,
    /// The current term.
    pub term: u64,
    /// The last entry in the log.
    pub last_log_index: u64,
    /// Its term.
    pub last_log_term: u64,
    /// The last committed entry.
    pub commit_index: u64,
    /// The last applied entry.
    pub applied_index: u64,
    /// The other voters.
    pub num_peers: usize,
    /// The servers, as `[{Suffrage:Voter ID:<id> Address:<addr>} …]`.
    pub latest_configuration: String,
}

/// A [`ClusterStatus`] that does not change.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct StaticCluster {
    /// The leader's RPC address, `""` when there is none.
    pub leader: String,
    /// The servers' RPC addresses.
    pub peers: Vec<String>,
    /// The servers of the Raft configuration.
    pub servers: Vec<RaftServer>,
}

impl ClusterStatus for StaticCluster {
    fn leader(&self) -> String {
        self.leader.clone()
    }

    fn peers(&self) -> Vec<String> {
        self.peers.clone()
    }

    fn servers(&self) -> Vec<RaftServer> {
        self.servers.clone()
    }
}

/// A member of the server gossip pool, as `/v1/agent/members` lists it
/// (WIRE-003).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GossipMember {
    /// `<node name>.<region>`.
    pub name: String,
    /// The address it gossips on.
    pub addr: IpAddr,
    /// The serf port.
    pub port: u16,
    /// The server tags.
    pub tags: BTreeMap<String, String>,
    /// Serf's status name: `alive`, `leaving`, `left`, `failed` or `none`.
    pub status: String,
}

/// The server gossip pool: the one place the routes reach it (WIRE-003);
/// the agent implements it over its pool.
pub trait Membership: Send + Sync + Debug {
    /// The members that are servers, in name order.
    fn members(&self) -> Vec<GossipMember>;
    /// Joins through each address `host[:port]`; answers how many answered.
    fn join(&self, addrs: Vec<String>) -> BoxFuture<'static, Result<usize, String>>;
    /// Forces `node` out, erasing it with `prune`.
    fn force_leave(&self, node: String, prune: bool) -> BoxFuture<'static, Result<(), String>>;
}

/// The leader a server forwards requests to (WIRE-004): the one place the
/// routes reach it ([`forward`]); the agent implements it over the RPC
/// session.
pub trait Forwarder: Send + Sync + Debug {
    /// The leader's RPC address; `None` when this server leads or no leader
    /// is known.
    fn leader(&self) -> Option<String>;
    /// `req`, answered by the leader, which it names in `req`; the error is
    /// the text of the 500.
    fn forward(&self, req: HttpRequest) -> BoxFuture<'_, Result<HttpResponse, String>>;
    /// Has the leader restore `archive`, which this server holds
    /// ([`Log::hold`]); the restore's index. The error is the text of the 500.
    fn restore(&self, archive: ArchiveId) -> BoxFuture<'_, Result<u64, String>>;
    /// The index the leader's state has reached, once a majority confirmed its
    /// lead: a state with it has every write acknowledged before the call. Also
    /// on the leader itself. The error is the text of the 500.
    fn index(&self) -> BoxFuture<'_, Result<u64, String>>;
}

/// The changes of the Raft configuration the operator routes make
/// ([`raft`]); the agent implements them over its Raft log. A server is
/// named by its Raft ID; the error is the text of the 500.
pub trait ClusterControl: Send + Sync + Debug {
    /// Removes server `raft_id`, a voter or a learner; a voter only while
    /// that can commit (raft safety plan Q4).
    fn remove(&self, raft_id: u64) -> BoxFuture<'_, Result<(), String>>;
    /// Asks voter `raft_id` to start an election, then completes once it
    /// leads.
    fn transfer(&self, raft_id: u64) -> BoxFuture<'_, Result<(), String>>;
}

/// A [`Membership`] of this agent alone, as the routes reported it before
/// the agent ran a pool (plan Q98); it joins nobody.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SelfOnly(pub GossipMember);

impl SelfOnly {
    /// `agent` in `region` on the default serf port, with the server tags.
    #[must_use]
    pub fn new(agent: &AgentInfo, region: &str) -> Self {
        let addr = agent
            .advertise_addr
            .parse()
            .unwrap_or(IpAddr::V4(std::net::Ipv4Addr::LOCALHOST));
        let tags = [
            ("bootstrap", "1"),
            ("build", agent::COMPAT_VERSION),
            ("dc", &agent.datacenter),
            ("expect", "1"),
            ("id", &agent.agent_id),
            ("port", "4647"),
            ("raft_vsn", "3"),
            ("region", region),
            ("revision", &agent.revision),
            ("role", "nomad"),
            ("rpc_addr", &agent.advertise_addr),
            ("vsn", "1"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
        .collect();
        Self(GossipMember {
            name: format!("{}.{region}", agent.node_name),
            addr,
            port: 4648,
            tags,
            status: "alive".into(),
        })
    }
}

impl Membership for SelfOnly {
    fn members(&self) -> Vec<GossipMember> {
        vec![self.0.clone()]
    }

    fn join(&self, _: Vec<String>) -> BoxFuture<'static, Result<usize, String>> {
        Box::pin(std::future::ready(Err(
            "this agent runs no gossip pool".into()
        )))
    }

    fn force_leave(&self, _: String, _: bool) -> BoxFuture<'static, Result<(), String>> {
        Box::pin(std::future::ready(Err(
            "this agent runs no gossip pool".into()
        )))
    }
}

/// Serves the routes over `api` on `listener` until `shutdown` completes;
/// requests in flight then finish before it returns, but for the snapshots that
/// wait for their turn. The connections keep to `limits`.
///
/// # Errors
/// When accepting connections fails.
pub async fn serve(
    listener: tokio::net::TcpListener,
    api: Api,
    limits: connections::Limits,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> std::io::Result<()> {
    let listener = connections::Listener::new(listener, limits);
    let saves = Arc::clone(&api.answers.saves);
    axum::serve(listener, router(api))
        .with_graceful_shutdown(async move {
            shutdown.await;
            saves.close();
        })
        .await
}

/// The `/v1` routes over `api`.
pub fn router(api: Api) -> Router {
    // axum sets `Allow` on a 405 after every layer of the routes; only a
    // router around them can take it away again (recorded: no `Allow`).
    // Go's mux redirects a bare prefix before Nomad's handlers run, so the
    // redirects sit outside the routes' layers, compressed only (plan Q65).
    let bare = axum::routing::any(conventions::redirect).layer(
        axum::middleware::from_fn_with_state(api.clone(), conventions::compress),
    );
    let routes = Router::new()
        .route("/v1/job", bare.clone())
        .route("/v1/node", bare.clone())
        .route("/v1/allocation", bare.clone())
        .route("/v1/evaluation", bare.clone())
        .route("/v1/deployment", bare)
        // A stream: outside the layers that buffer whole bodies; it applies
        // the conventions to its errors itself (plan Q111).
        .route("/v1/event/stream", axum::routing::any(events::stream))
        .fallback_service(routes(api.clone()))
        .layer(axum::middleware::from_fn(conventions::without_allow))
        .with_state(api);
    // A job ID's `/` is encoded before any route matches (plan Q136).
    Router::new().fallback_service(routes.map_request(job_paths::encode_job_id))
}

/// The operator, agent and system routes (plan H15, H16, H20).
fn operator_and_agent_routes() -> Router<Api> {
    Router::new()
        .route(
            "/v1/operator/scheduler/configuration",
            get(operator::scheduler_config)
                .put(operator::set_scheduler_config)
                .post(operator::set_scheduler_config),
        )
        .route(
            "/v1/operator/autopilot/configuration",
            get(autopilot::configuration).put(autopilot::set_configuration),
        )
        .route("/v1/operator/autopilot/health", get(autopilot::health))
        .route("/v1/metrics", get(metrics::metrics))
        .route(
            "/v1/operator/snapshot",
            get(snapshot::save)
                .put(snapshot::restore)
                .post(snapshot::restore),
        )
        .route("/v1/operator/raft/configuration", get(raft::configuration))
        .route(
            "/v1/operator/raft/peer",
            axum::routing::delete(raft::remove_peer),
        )
        .route(
            "/v1/operator/raft/transfer-leadership",
            put(raft::transfer_leadership).post(raft::transfer_leadership),
        )
        .route("/v1/regions", get(agent::regions))
        .route("/v1/agent/health", get(agent::health))
        .route("/v1/agent/servers", get(agent::servers))
        .route("/v1/agent/members", get(agent::members))
        .route("/v1/agent/join", put(agent::join).post(agent::join))
        .route(
            "/v1/agent/force-leave",
            put(agent::force_leave).post(agent::force_leave),
        )
        .route("/v1/agent/self", get(agent::agent_self))
        .route("/v1/agent/schedulers", get(schedulers::workers))
        .route(
            "/v1/agent/schedulers/config",
            get(schedulers::config)
                .put(schedulers::configure)
                .post(schedulers::configure),
        )
        .route(
            "/v1/search",
            put(search::prefix_search).post(search::prefix_search),
        )
        .route(
            "/v1/search/fuzzy",
            put(search::fuzzy_search).post(search::fuzzy_search),
        )
        .route("/v1/system/gc", put(system::gc))
        .route(
            "/v1/system/reconcile/summaries",
            put(system::reconcile_summaries),
        )
}

/// The methods some operator routes refuse in their own way (plan Q103,
/// Q104). Like every refused method they need no leader.
fn refused_operator_methods() -> Router<Api> {
    Router::new()
        .route(
            "/v1/operator/autopilot/configuration",
            post(conventions::invalid_method_not_found)
                .delete(conventions::invalid_method_not_found),
        )
        .route(
            "/v1/operator/raft/configuration",
            put(conventions::bare_method_not_allowed),
        )
        .route(
            "/v1/operator/raft/peer",
            get(conventions::invalid_method_not_found)
                .post(conventions::invalid_method_not_found)
                .put(conventions::invalid_method_not_found),
        )
}

/// `routes` behind [`forward`] and, inside it, [`bounded`]. A method a path
/// does not take is refused outside both: its fallback is set after them.
fn handled(routes: Router<Api>, api: &Api) -> Router<Api> {
    routes
        .route_layer(axum::middleware::from_fn_with_state(
            api.clone(),
            bounded::bounded,
        ))
        .route_layer(axum::middleware::from_fn_with_state(
            api.clone(),
            forward::forward,
        ))
        .method_not_allowed_fallback(|| async { StatusCode::METHOD_NOT_ALLOWED })
}

/// The variables routes, every answer marked as
/// [`variables::vary_both`] says, those of [`handled`] too.
fn variable_routes(api: &Api) -> Router<Api> {
    let routes = Router::new()
        .route("/v1/vars", get(variables::list))
        .route("/v1/var/", get(variables::no_path))
        .route(
            "/v1/var/{*path}",
            get(variables::read)
                .put(variables::put)
                .delete(variables::delete),
        );
    handled(routes, api).layer(axum::middleware::map_response(variables::vary_both))
}

/// The `<prefix>/` reads of the ID "" and the deployment reads (plan
/// Q65, Q66).
fn slash_and_deployment_routes() -> Router<Api> {
    Router::new()
        // `<prefix>/` reads the ID "" (plan Q65).
        .route(
            "/v1/allocation/",
            get(|s, b| allocs::read(s, Path(String::new()), b)),
        )
        .route(
            "/v1/evaluation/",
            get(|s, q, b| evals::read(s, Path(String::new()), q, b)),
        )
        .route(
            "/v1/node/",
            get(|s, b| nodes::read(s, Path(String::new()), b)),
        )
        .route(
            "/v1/job/",
            get(|s, q, b| reads::job(s, Path(String::new()), q, b)),
        )
        .route(
            "/v1/deployment/",
            get(|s, b| deployments::read(s, Path(String::new()), b)),
        )
        .route("/v1/namespaces", get(namespaces::list))
        .route(
            "/v1/namespace",
            put(namespaces::upsert_any).post(namespaces::upsert_any),
        )
        .route(
            "/v1/namespace/{name}",
            get(namespaces::read)
                .put(namespaces::upsert_named)
                .post(namespaces::upsert_named)
                .delete(namespaces::delete),
        )
        .route(
            "/v1/node/pools",
            get(node_pools::list)
                .put(node_pools::upsert_any)
                .post(node_pools::upsert_any),
        )
        .route(
            "/v1/node/pool/{name}",
            get(node_pools::read)
                .put(node_pools::upsert_named)
                .post(node_pools::upsert_named)
                .delete(node_pools::delete),
        )
        .route("/v1/node/pool/{name}/nodes", get(node_pools::nodes))
        .route("/v1/node/pool/{name}/jobs", get(node_pools::jobs))
        .route("/v1/deployments", get(deployments::list))
        .route("/v1/deployment/{deployment_id}", get(deployments::read))
        .route(
            "/v1/deployment/allocations/{deployment_id}",
            get(deployments::allocations),
        )
        .route("/v1/job/{job_id}/deployments", get(deployments::of_job))
        .route(
            "/v1/deployment/pause/{deployment_id}",
            post(deployments::pause).put(deployments::pause),
        )
        .route(
            "/v1/deployment/promote/{deployment_id}",
            post(deployments::promote).put(deployments::promote),
        )
        .route(
            "/v1/deployment/fail/{deployment_id}",
            post(deployments::fail).put(deployments::fail),
        )
        .route(
            "/v1/deployment/allocation-health/{deployment_id}",
            post(deployments::allocation_health).put(deployments::allocation_health),
        )
        .route(
            "/v1/deployment/unblock/{deployment_id}",
            post(deployments::unblock).put(deployments::unblock),
        )
}

/// The routes of the nodes.
fn node_routes() -> Router<Api> {
    Router::new()
        .route("/v1/nodes", get(nodes::list))
        .route("/v1/node/{node_id}", get(nodes::read))
        .route(
            "/v1/node/{node_id}/drain",
            post(nodes::drain).put(nodes::drain),
        )
        .route(
            "/v1/node/{node_id}/purge",
            post(nodes::purge).put(nodes::purge),
        )
        .route(
            "/v1/node/{node_id}/evaluate",
            post(nodes::evaluate).put(nodes::evaluate),
        )
        .route(
            "/v1/node/{node_id}/eligibility",
            post(writes::eligibility).put(writes::eligibility),
        )
        .route("/v1/node/{node_id}/allocations", get(nodes::allocations))
}

/// The routes and the conventions of every route.
fn routes(api: Api) -> Router {
    let others = Router::new()
        .route("/v1/allocations", get(allocs::list))
        .route("/v1/allocation/{alloc_id}", get(allocs::read))
        .route(
            "/v1/allocation/{alloc_id}/stop",
            post(writes::stop_alloc).put(writes::stop_alloc),
        )
        .route("/v1/evaluations", get(evals::list).delete(evals::delete))
        .route("/v1/evaluations/count", get(evals::count))
        .route("/v1/evaluation/{eval_id}", get(evals::read))
        .route(
            "/v1/evaluation/{eval_id}/allocations",
            get(evals::allocations),
        )
        .route("/v1/status/leader", get(status::leader))
        .route("/v1/status/peers", get(status::peers))
        .route(
            "/v1/jobs",
            get(reads::list)
                .put(writes::register)
                .post(writes::register),
        )
        .route(
            "/v1/job/{job_id}",
            get(reads::job).delete(writes::deregister),
        )
        .route(
            "/v1/job/{job_id}/evaluate",
            post(writes::evaluate).put(writes::evaluate),
        )
        .route("/v1/job/{job_id}/versions", get(reads::versions))
        .route("/v1/job/{job_id}/summary", get(reads::summary))
        .route("/v1/job/{job_id}/submission", get(reads::submission))
        .route("/v1/job/{job_id}/evaluations", get(reads::evaluations))
        .route("/v1/job/{job_id}/allocations", get(reads::allocations))
        .route("/v1/job/{job_id}/deployment", get(reads::deployment))
        .route("/v1/job/{job_id}/plan", post(jobs::plan).put(jobs::plan))
        .route(
            "/v1/job/{job_id}/revert",
            post(job_routes::revert).put(job_routes::revert),
        )
        .route(
            "/v1/job/{job_id}/scale",
            get(job_routes::scale_status_read)
                .post(job_routes::scale)
                .put(job_routes::scale),
        )
        .route(
            "/v1/job/{job_id}/stable",
            post(job_routes::stable).put(job_routes::stable),
        )
        .route(
            "/v1/job/{job_id}/periodic/force",
            post(job_routes::periodic_force).put(job_routes::periodic_force),
        )
        .route(
            "/v1/job/{job_id}/dispatch",
            post(job_routes::dispatch).put(job_routes::dispatch),
        )
        .route(
            "/v1/job/{job_id}/dispatch/payload",
            post(job_routes::dispatch_payload).put(job_routes::dispatch_payload),
        )
        .route(
            "/v1/validate/job",
            post(job_routes::validate).put(job_routes::validate),
        )
        .merge(node_routes())
        .merge(slash_and_deployment_routes())
        .merge(operator_and_agent_routes());
    // In this order: the fallback of the router merged last stays, and that
    // of the variables routes is marked as theirs.
    variable_routes(&api)
        .merge(handled(others, &api))
        .merge(refused_operator_methods())
        .layer(axum::middleware::from_fn_with_state(
            api.clone(),
            conventions::pretty,
        ))
        .route_layer(axum::middleware::from_fn(conventions::protocol_and_methods))
        .layer(axum::middleware::from_fn_with_state(
            api.clone(),
            conventions::compress,
        ))
        .with_state(api)
}
