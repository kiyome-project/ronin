//! The agent: `ronin agent -dev` or `ronin agent -server` (public `agent`
//! command and configuration docs; jobs HTTP API plan Q20–Q22, raft
//! cluster plan Q4–Q8).
//!
//! It serves the `/v1` routes on `<bind>:4646` and stops cleanly on SIGINT
//! or SIGTERM. It runs a server: the leader, its scheduler workers and the
//! Raft log the API writes through (RFT-003), and the server gossip pool on
//! `<bind>:4648` (WIRE-003).
//!
//! - **Dev mode** binds `127.0.0.1` by default and keeps a single-server
//!   log, Raft node 1, in a temporary data directory that goes when the
//!   agent stops. It serves the RPC session on `<bind>:4647`, but takes no
//!   Raft connection: peers cannot join its Raft.
//! - **Server mode** keeps its log and its agent UUID (`node-id`) under
//!   `<data_dir>/server/`; its Raft node ID is derived from that UUID
//!   ([`raft_id`]). It serves Raft and the RPC session to its peers on
//!   `<bind>:4647`, forwards requests it does not lead for to the leader
//!   there (WIRE-004, [`ronin_http::forward`]), gossips
//!   the ronin marker tag, and joins `-retry-join`. `-bootstrap-expect=1`
//!   starts a group of its own; with a larger value the servers form one
//!   from the gossip pool, and the leader keeps the group in line with the
//!   pool ([`crate::cluster`]).
//!
//! The scheduler workers run only while the server leads (plan Q12).
//!
//! When the log or its state machine halts (plan Q31, FSM-2), the agent
//! says why at once, stops and exits 1, also when it was stopping already. If
//! it leads, its Raft ends first, so that another server can; requests in
//! flight get [`HALT_DRAIN`].

use std::future::Future;
use std::io::Write;
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::{Arc, Weak};

use anyhow::Context;
use ronin_cli::AgentArgs;
use std::time::Duration;

use kiyome_core::{Clock, Env, IdGen, RandomIdGen, Rng, Supervisor, SystemClock, SystemRng};
use kiyome_raft::openraft::ServerState;
use ronin_gossip::{
    GossipConfig, SERF_PORT, ServerPool, ServerTags, parse_key, raft_id, status_name,
};
use ronin_http::answers::Answers;
use ronin_http::connections::Limits;
use ronin_http::forward::{LEADER_WAIT, Local};
use ronin_http::raft::RaftCluster;
use ronin_http::{
    AgentInfo, Api, ClusterControl, Forwarder, GossipMember, JOB_MAX_COUNT, Membership,
    SchedulerSettings, SchedulerWorker, Schedulers, serve,
};
use ronin_server::events::{BUFFER_BYTES, BUFFER_FRAMES, EventBroker};
use ronin_server::log::Log;
use ronin_server::raft::{
    LogDeps, RaftLog, RaftLogConfig, serve_rpc, serve_sessions, way_out, write_atomic,
};
use ronin_server::scheduler::SchedulerProcessor;
use ronin_server::worker::BoxFuture;
use ronin_server::{
    Leader, LeaderConfig, LeaderHandle, Leadership, WorkerConfig, WorkerDeps, WorkerPool,
};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::{Semaphore, oneshot, watch};
use tokio::task::{AbortHandle, JoinHandle};
use tokio_util::sync::{CancellationToken, DropGuard};
use uuid::Uuid;

use crate::cluster::{RaftControl, run_cluster};
use crate::identities::SIGNERS;
use crate::node_rpc::{LEADERLESS, NodeRpc, WAITS};
use crate::rpc::{Methods, PoolForwarder, blocking_pool, forward_pool};
use crate::warnings;

/// The HTTP port (configuration docs: `ports { http = 4646 }`).
pub const HTTP_PORT: u16 = 4646;
/// The RPC port (`ports { rpc = 4647 }`).
pub const RPC_PORT: u16 = 4647;
/// Where a dev agent binds by default ("Dev mode (-dev) defaults to
/// localhost").
pub const DEV_BIND: &str = "127.0.0.1";
/// Where a server binds by default (configuration docs: `bind_addr`).
pub const SERVER_BIND: &str = "0.0.0.0";
/// The region when none is given (configuration docs).
pub const DEFAULT_REGION: &str = "global";
/// The datacenter when none is given (configuration docs).
pub const DEFAULT_DATACENTER: &str = "dc1";
/// `-server` without `-data-dir` (provisional, plan Q4).
pub const ERR_NO_DATA_DIR: &str = "-server needs -data-dir";
/// The Raft log format version a server gossips as its `ronin` tag (plan
/// Q3, ADR-0017).
const RONIN_TAG: u32 = 1;

/// The agent's ports.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ports {
    /// The HTTP API's.
    pub http: u16,
    /// The RPC listener's.
    pub rpc: u16,
    /// The server gossip pool's, UDP and TCP.
    pub serf: u16,
}

impl Default for Ports {
    fn default() -> Self {
        Self {
            http: HTTP_PORT,
            rpc: RPC_PORT,
            serf: SERF_PORT,
        }
    }
}

impl Ports {
    /// Free ports, picked at bind.
    #[must_use]
    pub fn ephemeral() -> Self {
        Self {
            http: 0,
            rpc: 0,
            serf: 0,
        }
    }
}

/// The warning line, with its newline, for a pool on `bind` without a key:
/// `None` on loopback or with one (kiyome-gossip's accepted risks).
#[must_use]
pub fn plaintext_warning(bind: IpAddr, key: bool) -> Option<String> {
    (!key && !bind.is_loopback())
        .then(|| format!("gossip on {bind} is not encrypted; set -encrypt\n"))
}

/// How long a stopping agent waits for its leave to finish: kiyome's leave
/// waits for its intent and memberlist's leave to go out (about 1.4 s
/// measured in a pool of two; fewer than ten members send each broadcast
/// the same four times), then pauses for the 1 s leave propagate delay.
const LEAVE_TIMEOUT: Duration = Duration::from_secs(3);

/// The dev agent's Raft node ID (plan Q7).
pub(crate) const NODE: u64 = 1;

/// The agent UUID kept in `<dir>/server/node-id`: created on the first
/// start, read afterwards (plan Q7). It is written before `raft.db` is, so
/// one missing beside that was lost, and is not replaced.
///
/// # Errors
/// When the file cannot be read or written, was lost, or holds no UUID; the
/// error names it.
pub fn read_or_create_node_id(dir: &Path) -> anyhow::Result<Uuid> {
    let server = dir.join("server");
    let file = server.join("node-id");
    let context = || format!("node ID file {}", file.display());
    match std::fs::read_to_string(&file) {
        Ok(text) => Ok(Uuid::parse_str(text.trim()).with_context(context)?),
        // Asked of the path itself: a link to nothing is no missing file.
        Err(_)
            if (file.symlink_metadata())
                .is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound) =>
        {
            let db = server.join("raft.db");
            anyhow::ensure!(
                !db.try_exists().with_context(context)?,
                "{} is missing, but {} is there: this server has lost its ID. {}",
                file.display(),
                db.display(),
                way_out(&server, Some("node-id"))
            );
            let id = Uuid::new_v4();
            std::fs::create_dir_all(&server)
                .and_then(|()| write_atomic(&server, &file, id.to_string().as_bytes()))
                .with_context(context)?;
            Ok(id)
        }
        Err(e) => Err(e).with_context(context),
    }
}

/// Opens the agent's log in `data_dir` as Raft `node` at `addr`, reporting
/// to `handle`; with `bootstrap` it starts a group of its own if nothing
/// was initialized (plan Q7).
async fn open_log(
    data_dir: &Path,
    (node, addr, bootstrap): (u64, String, bool),
    handle: &LeaderHandle,
    clock: &Arc<dyn Clock>,
    ids: &Arc<dyn IdGen>,
) -> anyhow::Result<(Arc<RaftLog>, watch::Receiver<Leadership>)> {
    RaftLog::open(
        RaftLogConfig {
            data_dir: data_dir.to_path_buf(),
            node,
            addr,
            bootstrap,
            ..RaftLogConfig::default()
        },
        LogDeps {
            leader: handle.clone(),
            clock: Arc::clone(clock),
            ids: Arc::clone(ids),
            events: Arc::new(EventBroker::new(BUFFER_FRAMES, BUFFER_BYTES)),
            limits: ronin_fsm::Limits::DEFAULT,
        },
    )
    .await
    .with_context(|| format!("opening the Raft log in {}", data_dir.display()))
}

/// With `bootstrap`, waits until a log that is its group's only voter
/// leads, so the first request finds a leader; one voter of several only
/// serves its peers. Whether it leads alone.
async fn lead_alone(
    log: &RaftLog,
    leadership: &watch::Receiver<Leadership>,
    bootstrap: bool,
) -> anyhow::Result<bool> {
    let alone = bootstrap && log.sole_voter().await;
    if alone {
        leadership
            .clone()
            .wait_for(Option::is_some)
            .await
            .context("the Raft log stopped before it led")?;
    }
    Ok(alone)
}

/// A dev agent's log in `dir`, leading alone.
#[cfg(test)]
pub(crate) async fn lone_log(dir: &Path) -> Arc<RaftLog> {
    test_log(dir, (NODE, "127.0.0.1:1".to_owned(), true)).await
}

/// The log in `dir` of server `raft`: its node, address and whether it
/// bootstraps, and so leads alone.
#[cfg(test)]
pub(crate) async fn test_log(dir: &Path, raft: (u64, String, bool)) -> Arc<RaftLog> {
    held_log(dir, raft).await.0
}

/// [`test_log`], and its leader: whoever holds that one keeps the log from
/// applying on.
#[cfg(test)]
pub(crate) async fn held_log(
    dir: &Path,
    raft: (u64, String, bool),
) -> (Arc<RaftLog>, LeaderHandle) {
    let clock: Arc<dyn Clock> = Arc::new(SystemClock::new());
    let ids: Arc<dyn IdGen> = Arc::new(RandomIdGen);
    let rng: Arc<dyn Rng> = Arc::new(SystemRng::with_seed(1));
    let env = Env::new(Arc::clone(&clock), rng, Arc::clone(&ids));
    let handle = LeaderHandle::new(Leader::new(LeaderConfig::default(), &env), clock.clone());
    let bootstrap = raft.2;
    let (log, leadership) = open_log(dir, raft, &handle, &clock, &ids).await.unwrap();
    lead_alone(&log, &leadership, bootstrap).await.unwrap();
    (log, handle)
}

/// Starts the server gossip pool for `agent` in `region` on `serf` with
/// `key`, advertising its IP with the server tags (plan Q4, Q8): its RPC
/// address `rpc`, `expect`, its Raft `group` once known, and in server
/// mode the ronin marker. Prints the plaintext warning when it applies.
async fn start_pool(
    agent: &AgentInfo,
    region: &str,
    (serf, rpc, expect): (SocketAddr, SocketAddr, u32),
    (key, group): (Option<Vec<u8>>, Option<String>),
    env: Env,
) -> anyhow::Result<Arc<ServerPool>> {
    let warning = plaintext_warning(serf.ip(), key.is_some());
    let (pool, _events) = ServerPool::start(
        GossipConfig {
            name: format!("{}.{region}", agent.node_name),
            bind: serf,
            advertise: Some(serf),
            tags: ServerTags {
                region: region.to_owned(),
                dc: agent.datacenter.clone(),
                build: ronin_http::agent::COMPAT_VERSION.to_owned(),
                revision: Some(agent.revision.clone()),
                id: agent.agent_id.clone(),
                rpc_addr: rpc.ip(),
                port: rpc.port(),
                expect,
                bootstrap: expect == 1,
                ronin: (!agent.dev).then_some(RONIN_TAG),
                raft: false,
                group,
            },
            key,
        },
        env,
        CancellationToken::new(),
    )
    .await
    .with_context(|| format!("starting the gossip pool on {serf}"))?;
    // Nothing when no warning applies (on loopback, where tests bind).
    let _ = write!(std::io::stderr().lock(), "{}", warning.unwrap_or_default());
    Ok(Arc::new(pool))
}

/// What the agent routes report about this agent (plan Q98).
fn agent_info(args: &AgentArgs, http_addr: SocketAddr, agent_id: String, dev: bool) -> AgentInfo {
    AgentInfo {
        node_name: node_name(args),
        datacenter: args
            .dc
            .clone()
            .unwrap_or_else(|| DEFAULT_DATACENTER.to_owned()),
        advertise_addr: http_addr.ip().to_string(),
        agent_id,
        revision: option_env!("RONIN_REVISION").unwrap_or_default().to_owned(),
        dev,
    }
}

/// The node name: `-node`, else the host name (`HOSTNAME`, the kernel's,
/// then the `hostname` command's, as on macOS), else `ronin` (plan Q98).
fn node_name(args: &AgentArgs) -> String {
    first_name([
        args.node.clone(),
        std::env::var("HOSTNAME").ok(),
        std::fs::read_to_string("/proc/sys/kernel/hostname").ok(),
        command_host_name(),
    ])
}

/// What the `hostname` command prints, trimmed; `None` when it cannot run
/// or prints nothing.
#[must_use]
pub fn command_host_name() -> Option<String> {
    let out = std::process::Command::new("hostname").output().ok()?;
    let name = String::from_utf8(out.stdout).ok()?;
    Some(name.trim().to_owned()).filter(|n| !n.is_empty())
}

/// The first of `candidates` that is not blank, trimmed; `ronin` when all
/// are.
#[must_use]
pub fn first_name(candidates: impl IntoIterator<Item = Option<String>>) -> String {
    candidates
        .into_iter()
        .flatten()
        .map(|n| n.trim().to_owned())
        .find(|n| !n.is_empty())
        .unwrap_or_else(|| "ronin".to_owned())
}

/// A `-retry-join` address: a bare IP gets the serf port (plan Q5).
fn join_addr(addr: &str) -> String {
    addr.parse::<IpAddr>().map_or_else(
        |_| addr.to_owned(),
        |ip| SocketAddr::new(ip, SERF_PORT).to_string(),
    )
}

/// Joins `membership` through `addrs` every `interval` until a join
/// succeeds or `max` attempts failed (0: never gives up); reports each
/// failed attempt to `report` as one line.
///
/// # Errors
/// After `max` failed attempts: why, on one line, with the last error.
pub async fn retry_join(
    membership: Arc<dyn Membership>,
    addrs: &[String],
    interval: Duration,
    max: u32,
    report: impl Fn(String),
) -> Result<(), String> {
    let addrs: Vec<String> = addrs.iter().map(|a| join_addr(a)).collect();
    let mut attempt = 0_u32;
    loop {
        attempt += 1;
        let Err(e) = membership.join(addrs.clone()).await else {
            return Ok(());
        };
        let why = e.split_whitespace().collect::<Vec<_>>().join(" ");
        report(format!(
            "ronin agent: retry-join attempt {attempt} failed: {why}"
        ));
        if attempt == max {
            return Err(format!("-retry-join gave up after {max} attempts: {why}"));
        }
        tokio::time::sleep(interval).await;
    }
}

/// What the agent prints once it serves (provisional, plan Q22).
pub const MSG_LISTENING: &str = "ronin agent: HTTP API on http://";
/// A second stop signal while requests in flight were finishing
/// (provisional).
pub const ERR_FORCED: &str = "stopped before the requests in flight finished";

/// How long the server's tasks get to stop.
const SHUTDOWN_GRACE: Duration = Duration::from_secs(10);

/// How long the requests in flight get once the agent halted (provisional): a
/// blocking query waits for a write, and none comes any more.
const HALT_DRAIN: Duration = Duration::from_secs(3);

/// A running agent.
#[derive(Debug)]
pub struct Agent {
    /// Where the HTTP API listens.
    pub http_addr: SocketAddr,
    rpc_addr: SocketAddr,
    pool: Arc<ServerPool>,
    stop: oneshot::Sender<()>,
    server: JoinHandle<std::io::Result<()>>,
    /// The RPC listener and the guard that stops it.
    rpc: (DropGuard, JoinHandle<()>),
    /// The `-retry-join` loop, while it runs.
    joining: Option<JoinHandle<()>>,
    /// Why `-retry-join` gave up, once it did.
    gave_up: watch::Sender<Option<String>>,
    log: Arc<RaftLog>,
    supervisor: Supervisor,
    clock: Arc<dyn Clock>,
    _workers: Arc<tokio::sync::Mutex<WorkerPool>>,
    data_dir: PathBuf,
    /// A dev agent's data directory; dropped last.
    temp_dir: Option<TempDir>,
}

impl Agent {
    /// Starts an agent for `args` on `ports` (0 picks a free port),
    /// scheduling with `rng`: a server with `-server`, else a dev agent.
    /// The gossip pool advertises the HTTP API's IP, so a wildcard bind
    /// fails its start.
    ///
    /// # Errors
    /// When `-encrypt` is no key, a server has no data directory or a
    /// wildcard bind, an address cannot be bound or advertised, the node ID
    /// cannot be read, or the log does not open (a second agent on one data
    /// directory).
    #[allow(clippy::too_many_lines)] // the start in its order
    pub async fn start(args: &AgentArgs, ports: Ports, rng: Arc<dyn Rng>) -> anyhow::Result<Self> {
        warnings::show();
        let key = args.encrypt.as_deref().map(parse_key).transpose()?;
        let server = args.server && !args.dev;
        let bind = args
            .bind
            .as_deref()
            .unwrap_or(if server { SERVER_BIND } else { DEV_BIND });
        let (data_dir, temp_dir) = if server {
            let dir = args.data_dir.as_deref().context(ERR_NO_DATA_DIR)?;
            // shortcut: no default-interface advertise selection, add it with -config's
            // advertise {} block (R2f)
            if let Some(ip) = bind.parse::<IpAddr>().ok().filter(IpAddr::is_unspecified) {
                anyhow::bail!(
                    "bind address {ip} needs an advertise address; set -bind to a specific IP"
                );
            }
            (PathBuf::from(dir), None)
        } else {
            let temp = tempfile::Builder::new()
                .prefix("ronin-dev-")
                .tempdir()
                .context("creating the data directory")?;
            (temp.path().to_path_buf(), Some(temp))
        };
        let (listener, http_addr) = TcpListener::bind((bind, ports.http))
            .await
            .and_then(|l| l.local_addr().map(|a| (l, a)))
            .with_context(|| format!("binding {bind}:{}", ports.http))?;
        // On the HTTP API's IP, which it advertises (plan Q6).
        let (rpc_listener, rpc_addr) = TcpListener::bind((http_addr.ip(), ports.rpc))
            .await
            .and_then(|l| l.local_addr().map(|a| (l, a)))
            .with_context(|| format!("binding {}", SocketAddr::new(http_addr.ip(), ports.rpc)))?;
        let region = args.region.as_deref().unwrap_or(DEFAULT_REGION).to_owned();
        let clock: Arc<dyn Clock> = Arc::new(SystemClock::new());
        let ids: Arc<dyn IdGen> = Arc::new(RandomIdGen);
        let env = Env::new(Arc::clone(&clock), Arc::clone(&rng), Arc::clone(&ids));
        let (agent_id, node, expect) = if server {
            let id = read_or_create_node_id(&data_dir)?;
            (id.to_string(), raft_id(&id), args.bootstrap_expect)
        } else {
            (ids.generate().to_string(), NODE, 1)
        };
        let agent = Arc::new(agent_info(args, http_addr, agent_id, !server));
        // The server: the leader, its runtime, the Raft log driving it, and
        // the scheduler workers (plan Task 21).
        let handle = LeaderHandle::new(
            Leader::new(LeaderConfig::default(), &env),
            Arc::clone(&clock),
        );
        let raft = (node, rpc_addr.to_string(), expect == 1);
        let (log, leadership) = open_log(&data_dir, raft, &handle, &clock, &ids).await?;
        // Before the pool starts, so no peer sees this server without the
        // group it knows (raft safety plan Q3).
        let group = log.group().hex().filter(|_| server);
        let serf = SocketAddr::new(http_addr.ip(), ports.serf);
        let addrs = (serf, rpc_addr, expect);
        let pool = start_pool(&agent, &region, addrs, (key, group), env.clone()).await?;
        // Peers are served before anything waits on this server's Raft; a
        // start that fails from here drops the guard, which stops them. The
        // session answers forwarded requests once the routes are built.
        let methods = Methods {
            log: Some(Arc::clone(&log)),
            ..Methods::default()
        };
        let stop_rpc = CancellationToken::new();
        let serve_on = if server { serve_rpc } else { serve_sessions };
        let listening = serve_on(rpc_listener, &log, methods.clone(), stop_rpc.clone());
        let rpc = (stop_rpc.drop_guard(), listening);
        if lead_alone(&log, &leadership, expect == 1).await? {
            // Before anyone can write, so that the first request finds the
            // index after it. If it fails, the task below tries again.
            log.make_signing_key().await;
        }
        let supervisor = Supervisor::new("agent");
        drop(supervisor.spawn({
            let (log, leadership) = (Arc::clone(&log), leadership.clone());
            move |stop| async move {
                let kept = log.keep_signing_key(leadership);
                stop.run_until_cancelled(kept).await
            }
        }));
        let following = leadership.clone();
        let membership: Arc<dyn Membership> = Arc::new(PoolMembership(Arc::downgrade(&pool)));
        let cluster = Arc::new(RaftCluster::new(
            Arc::clone(&log),
            Arc::clone(&membership),
            agent.agent_id.clone(),
            format!("{}.{region}", agent.node_name),
            clock.now(),
        ));
        if server {
            drop(supervisor.spawn({
                let views = (Arc::clone(&log), Arc::clone(&cluster));
                let (pool, leadership) = (Arc::downgrade(&pool), leadership.clone());
                let region = region.clone();
                move |stop| run_cluster(pool, views, leadership, region, (node, expect), stop)
            }));
        }
        let runtime = supervisor.spawn({
            let (handle, reader, sup) = (handle.clone(), log.reader(), supervisor.child("leader"));
            move |_| ronin_server::run(handle, reader, leadership, sup)
        });
        let outbox = supervisor.spawn({
            let log = Arc::clone(&log);
            move |stop| log.run_outbox(stop)
        });
        // Either ending while the agent is not stopping halts the log.
        drop(supervisor.spawn({
            let log = Arc::clone(&log);
            move |stop| log.halt_when_done("the leader runtime", runtime, stop)
        }));
        drop(supervisor.spawn({
            let log = Arc::clone(&log);
            move |stop| log.halt_when_done("the outbox loop", outbox, stop)
        }));
        let processor = SchedulerProcessor::new(
            Arc::new(handle.clone()),
            log.reader(),
            Arc::clone(&ids),
            Arc::clone(&clock),
            Arc::clone(&rng),
            region.clone(),
        );
        let leader_handle = handle.clone();
        let workers = WorkerPool::start(
            &WorkerConfig::default(),
            WorkerDeps {
                source: Arc::new(handle),
                processor: Arc::new(processor),
                reader: log.reader(),
                clock: Arc::clone(&clock),
                ids: Arc::clone(&ids),
            },
            supervisor.child("workers"),
        );
        // At once: a leader, as a dev agent always is, pauses its share (plan
        // Q123), a follower every worker (plan Q12).
        workers.follow(following);
        let workers = Arc::new(tokio::sync::Mutex::new(workers));
        let gave_up = watch::Sender::new(None);
        let joining = (!args.retry_join.is_empty()).then(|| {
            let (membership, addrs) = (Arc::clone(&membership), args.retry_join.clone());
            let (interval, max) = (args.retry_interval, args.retry_max);
            let gave_up = gave_up.clone();
            tokio::spawn(async move {
                let joined = retry_join(membership, &addrs, interval, max, |line| {
                    let _ = writeln!(std::io::stderr().lock(), "{line}");
                })
                .await;
                if let Err(why) = joined {
                    gave_up.send_replace(Some(why));
                }
            })
        });
        // The session pool to the other servers: forwarding, but for
        // long-polls, and elections.
        let rpc_pool = Arc::new(forward_pool());
        let forwarder = server.then(|| {
            Arc::new(PoolForwarder {
                log: Arc::clone(&log),
                pool: Arc::clone(&rpc_pool),
                blocking_pool: blocking_pool(),
                leader_wait: LEADER_WAIT,
            })
        });
        let api = Api {
            log: Arc::clone(&log) as Arc<dyn Log>,
            region,
            clock: Arc::clone(&clock),
            rng,
            ids,
            cluster: cluster.clone(),
            leader: Some(leader_handle),
            agent,
            schedulers: Arc::new(PoolSchedulers(Arc::clone(&workers))),
            membership,
            forwarder: forwarder.clone().map(|f| f as Arc<dyn Forwarder>),
            control: server.then(|| {
                Arc::new(RaftControl {
                    log: Arc::clone(&log),
                    cluster: Arc::clone(&cluster),
                    pool: Arc::clone(&rpc_pool),
                }) as Arc<dyn ClusterControl>
            }),
            job_max_count: args.job_max_count.unwrap_or(JOB_MAX_COUNT),
            dispatching: ronin_http::Dispatching::default(),
            answers: Answers::default(),
        };
        let _ = methods.nodes.set(NodeRpc {
            api: api.clone(),
            forwarder,
            replies: Arc::clone(&methods.replies),
            waits: Arc::new(Semaphore::new(WAITS)),
            signers: Arc::new(Semaphore::new(SIGNERS)),
            node_signers: Arc::new(Semaphore::new(SIGNERS)),
            looks: Arc::new(Semaphore::new(1)),
            leaderless: Arc::new(Semaphore::new(LEADERLESS)),
        });
        let _ = methods.http.set(Local::new(api.clone()));
        let (stop, stopped) = oneshot::channel::<()>();
        let mut limits = Limits::default();
        if let Some(most) = args.http_max_conns_per_client {
            limits.per_client = most;
        }
        let server = tokio::spawn(serve(listener, api, limits, async {
            stopped.await.ok();
        }));
        Ok(Self {
            http_addr,
            rpc_addr,
            pool,
            stop,
            server,
            rpc,
            joining,
            gave_up,
            log,
            supervisor,
            clock,
            _workers: workers,
            data_dir,
            temp_dir,
        })
    }

    /// Where the RPC port listens: the sessions, and a server's Raft.
    #[must_use]
    pub fn rpc_addr(&self) -> SocketAddr {
        self.rpc_addr
    }

    /// Where the gossip pool listens.
    #[must_use]
    pub fn serf_addr(&self) -> SocketAddr {
        self.pool.local_addr()
    }

    /// The gossip pool, as the routes reach it.
    #[must_use]
    pub fn membership(&self) -> Arc<dyn Membership> {
        Arc::new(PoolMembership(Arc::downgrade(&self.pool)))
    }

    /// The log writes go through (the client RPC and tests write here).
    #[must_use]
    pub fn log(&self) -> Arc<dyn Log> {
        Arc::clone(&self.log) as Arc<dyn Log>
    }

    /// The Raft log itself (to halt it, and for the client RPC to come).
    #[must_use]
    pub fn raft_log(&self) -> Arc<RaftLog> {
        Arc::clone(&self.log)
    }

    /// Completes with why the agent cannot go on: its log or state machine
    /// halted, or `-retry-join` gave up (the public `server_join` docs: the
    /// agent exits).
    pub async fn halted(&self) -> String {
        let mut gave_up = self.gave_up.subscribe();
        tokio::select! {
            reason = self.log.halted() => log_halted(&reason),
            Ok(why) = gave_up.wait_for(Option::is_some) => why.clone().unwrap_or_default(),
        }
    }

    /// The directory the log lives in: `-data-dir`, or a dev agent's
    /// temporary one.
    #[must_use]
    pub fn data_dir(&self) -> &Path {
        &self.data_dir
    }

    /// Stops the agent once requests in flight have finished: the HTTP API,
    /// then the `-retry-join` loop, the gossip pool (a leave, waited for up
    /// to 3 s), the server's tasks, the RPC listener and the Raft log; then
    /// removes a dev agent's data directory. Open event streams end first:
    /// their bodies never finish on their own, and the server waits for
    /// every answer in flight.
    ///
    /// # Errors
    /// When the server failed.
    pub async fn stop(self) -> anyhow::Result<()> {
        self.end(true).await
    }

    /// Stops the agent as a crash would, for tests: the HTTP API ends at
    /// once, and the rest as in [`Agent::stop`] without the leave, so peers
    /// see the member `failed` once gossip's suspicion timeout passes
    /// (raft operations plan Q9).
    #[doc(hidden)]
    pub async fn crash(self) {
        self.server.abort();
        // The aborted HTTP API is the error a crash expects.
        let _ = self.end(false).await;
    }

    /// [`Agent::stop`]; the pool leaves only with `leave`.
    async fn end(self, leave: bool) -> anyhow::Result<()> {
        let _ = self.stop.send(());
        self.log.close_events();
        let served = self
            .server
            .await
            .map_err(anyhow::Error::from)
            .and_then(|served| served.map_err(anyhow::Error::from));
        if let Some(joining) = self.joining {
            joining.abort();
            let _ = joining.await;
        }
        if leave {
            // A leave that times out or fails still ends in the shutdown.
            let _ = tokio::time::timeout(LEAVE_TIMEOUT, self.pool.leave()).await;
        }
        // The routes hold the pool weakly, so the agent's is the last strong
        // reference once the HTTP API is gone; a call still in flight ends
        // the pool when it ends.
        if let Some(pool) = Arc::into_inner(self.pool) {
            pool.shutdown().await;
        }
        let stopped = self
            .supervisor
            .shutdown(&*self.clock, SHUTDOWN_GRACE)
            .await
            .map_err(anyhow::Error::from);
        let (stop, listener) = self.rpc;
        drop(stop);
        let _ = listener.await;
        self.log.shutdown().await;
        drop(self.temp_dir);
        served.and(stopped)
    }
}

/// The routes' view of the agent's worker pool (plan Q122). A
/// reconfiguration holds the lock while it waits for the replaced workers,
/// so reads after it see the new workers.
#[derive(Debug)]
struct PoolSchedulers(Arc<tokio::sync::Mutex<WorkerPool>>);

impl Schedulers for PoolSchedulers {
    fn workers(&self) -> BoxFuture<'_, Vec<SchedulerWorker>> {
        Box::pin(async move {
            let pool = self.0.lock().await;
            let enabled = pool.enabled_schedulers();
            pool.statuses()
                .into_iter()
                .filter_map(|w| SchedulerWorker::from_status(w, &enabled))
                .collect()
        })
    }

    fn config(&self) -> BoxFuture<'_, SchedulerSettings> {
        Box::pin(async move {
            let (num_schedulers, enabled_schedulers) = self.0.lock().await.config();
            SchedulerSettings {
                num_schedulers,
                enabled_schedulers,
            }
        })
    }

    fn configure(&self, s: SchedulerSettings) -> BoxFuture<'_, SchedulerSettings> {
        Box::pin(async move {
            self.0
                .lock()
                .await
                .reconfigure(s.num_schedulers, s.enabled_schedulers)
                .await;
            self.config().await
        })
    }
}

/// The routes' view of the agent's gossip pool; weak, so that a stopping
/// agent holds the last strong reference and can shut the pool down.
#[derive(Debug)]
pub(crate) struct PoolMembership(pub(crate) Weak<ServerPool>);

/// What a call on a pool that is gone answers.
const ERR_POOL_STOPPED: &str = "the gossip pool stopped";

impl Membership for PoolMembership {
    fn members(&self) -> Vec<GossipMember> {
        let Some(pool) = self.0.upgrade() else {
            return Vec::new();
        };
        pool.servers()
            .into_iter()
            .map(|(m, _)| GossipMember {
                name: m.name,
                addr: m.addr.ip(),
                port: m.addr.port(),
                tags: m.tags,
                status: status_name(&m.status).to_owned(),
            })
            .collect()
    }

    fn join(&self, addrs: Vec<String>) -> BoxFuture<'static, Result<usize, String>> {
        let pool = self.0.upgrade();
        Box::pin(async move {
            let pool = pool.ok_or(ERR_POOL_STOPPED)?;
            pool.join(&addrs).await.map_err(|e| e.to_string())
        })
    }

    fn force_leave(&self, node: String, prune: bool) -> BoxFuture<'static, Result<(), String>> {
        let pool = self.0.upgrade();
        Box::pin(async move {
            let pool = pool.ok_or(ERR_POOL_STOPPED)?;
            pool.force_leave(&node, prune)
                .await
                .map_err(|e| e.to_string())
        })
    }
}

/// Runs an agent for `args` on `ports` with `rng` until `shutdown`
/// completes; prints [`MSG_LISTENING`] with the address once it serves. While
/// it then waits for requests in flight, `force` ends it at once
/// ([`ERR_FORCED`]).
/// Returns the exit code: 0, or 1 when it could not start or failed.
pub async fn run_until(
    args: &AgentArgs,
    ports: Ports,
    rng: Arc<dyn Rng>,
    shutdown: impl Future<Output = ()> + Send,
    force: impl Future<Output = ()> + Send,
) -> u8 {
    let ended = async {
        let agent = Agent::start(args, ports, rng).await?;
        let _ = writeln!(
            std::io::stderr().lock(),
            "{MSG_LISTENING}{}",
            agent.http_addr
        );
        Ok(serve_until(agent, Box::pin(shutdown), Box::pin(force)).await)
    };
    ended.await.unwrap_or_else(|e| exit_code(Err(e)))
}

/// Serves with `agent` until `shutdown` completes or it halts
/// ([`Agent::halted`]), then stops it; while it waits for requests in flight,
/// `force` ends it at once ([`ERR_FORCED`]), and after a halt `shutdown` does.
/// Prints why it halted before it stops, or as soon as it halts while it does.
/// Returns the exit code: 0, or 1 after a halt, a forced stop or a failed one.
pub async fn serve_until(
    agent: Agent,
    mut shutdown: Pin<Box<dyn Future<Output = ()> + Send + '_>>,
    force: Pin<Box<dyn Future<Output = ()> + Send + '_>>,
) -> u8 {
    let say = |reason: String| exit_code(Err(anyhow::anyhow!(reason)));
    let halted = tokio::select! {
        () = &mut shutdown => None,
        reason = agent.halted() => Some(say(reason)),
    };
    let force = if halted.is_some() { shutdown } else { force };
    let (log, server) = (agent.raft_log(), agent.server.abort_handle());
    let stop = async {
        let mut stop = std::pin::pin!(agent.stop());
        let halted = if let Some(code) = halted {
            code
        } else {
            tokio::select! {
                biased;
                reason = log.halted() => say(log_halted(&reason)),
                stopped = &mut stop => return exit_code(stopped),
            }
        };
        // Why it halted is the error that counts.
        let _ = tokio::join!(give_way(&log, server), stop);
        halted
    };
    tokio::select! {
        code = stop => code,
        () = force => say(ERR_FORCED.to_owned()),
    }
}

/// What a halted agent does beside its stop: the requests in flight on
/// `server` get [`HALT_DRAIN`], and its Raft ends as soon as it leads, since
/// it refuses every write. A server that does not lead keeps its Raft until it
/// has left gossip, so that the leader of a group of two can remove it.
async fn give_way(log: &RaftLog, server: AbortHandle) {
    tokio::spawn(async move {
        tokio::time::sleep(HALT_DRAIN).await;
        server.abort();
    });
    let mut metrics = log.raft().metrics();
    // An error: its Raft has ended.
    let _ = metrics
        .wait_for(|m| m.state == ServerState::Leader)
        .await
        .map(drop);
    log.shutdown().await;
}

/// Why the agent stops once its log halted for `reason`.
fn log_halted(reason: &str) -> String {
    format!("the log halted: {reason}")
}

/// 0, or 1 after printing the error.
fn exit_code(result: anyhow::Result<()>) -> u8 {
    match result {
        Ok(()) => 0,
        Err(e) => {
            let _ = writeln!(std::io::stderr().lock(), "ronin agent: {e:#}");
            1
        }
    }
}

/// The binary's agent entry: a multi-threaded runtime (ARC-3) running an
/// agent on the default [`Ports`] until SIGINT or SIGTERM; a second signal
/// ends it at once. The signal handlers are installed before the agent
/// starts, so a signal never finds the default handler.
// coverage-exempt: OS-specific glue (runtime and signals), tested only by
// the system test the_binary_prints_its_address_and_stops_on_sigterm
// (`./dev compat-api`).
#[cfg_attr(coverage_nightly, coverage(off))]
#[must_use]
pub fn run_agent(args: &AgentArgs) -> u8 {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("starting the runtime");
    let rng = SystemRng::from_entropy().context("seeding randomness");
    match (runtime, rng) {
        (Ok(runtime), Ok(rng)) => runtime.block_on(async {
            let (count, seen) = watch::channel(0_u32);
            if let Err(e) = count_signals(count) {
                return exit_code(Err(e));
            }
            run_until(
                args,
                Ports::default(),
                Arc::new(rng),
                nth_signal(seen.clone(), 1),
                nth_signal(seen, 2),
            )
            .await
        }),
        (Err(e), _) | (_, Err(e)) => exit_code(Err(e)),
    }
}

/// Installs the SIGINT and (on Unix) SIGTERM handlers now, and counts the
/// signals into `count`.
// coverage-exempt: OS-specific glue, see run_agent.
#[cfg_attr(coverage_nightly, coverage(off))]
fn count_signals(count: watch::Sender<u32>) -> anyhow::Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut interrupt = signal(SignalKind::interrupt()).context("SIGINT handler")?;
        let mut terminate = signal(SignalKind::terminate()).context("SIGTERM handler")?;
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = interrupt.recv() => {}
                    _ = terminate.recv() => {}
                }
                count.send_modify(|n| *n += 1);
            }
        });
    }
    #[cfg(not(unix))]
    tokio::spawn(async move {
        while tokio::signal::ctrl_c().await.is_ok() {
            count.send_modify(|n| *n += 1);
        }
    });
    Ok(())
}

/// Completes once `n` stop signals arrived.
// coverage-exempt: OS-specific glue, see run_agent.
#[cfg_attr(coverage_nightly, coverage(off))]
async fn nth_signal(mut seen: watch::Receiver<u32>, n: u32) {
    let _ = seen.wait_for(|count| *count >= n).await;
}
