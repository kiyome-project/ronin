//! What the Raft log tests share: servers on loopback and their writes.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Display;
use std::hash::{BuildHasher as _, RandomState};
use std::net::Ipv4Addr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use kiyome_core::Env;
use kiyome_raft::network::{StreamNetwork, StreamNetworkFactory, frame_len};
use kiyome_raft::openraft::network::{RPCOption, RaftNetwork, RaftNetworkFactory};
use kiyome_raft::openraft::raft::{InstallSnapshotRequest, VoteRequest, VoteResponse};
use kiyome_raft::openraft::storage::SnapshotMeta;
use kiyome_raft::openraft::{
    BasicNode, CommittedLeaderId, Entry as RaftEntry, EntryPayload, LogId, Membership, Raft,
    ServerState, StoredMembership, Vote,
};
use kiyome_rpc::{Reply, Router};
use kiyome_testkit::{FakeClock, SeededRng, SeqIdGen};
use ronin_fsm::Limits;
use ronin_rpc::{
    ArchivePart, ArchiveRequest, GROUP_LEN, Group, METHOD_ARCHIVE, METHOD_STAGE, RpcConnector,
    StageRequest, decode, group_hex, unknown_method,
};
use ronin_server::commit::Write;
use ronin_server::deployments::DeploymentWrites;
use ronin_server::events::{BUFFER_BYTES, BUFFER_FRAMES, EventBroker};
use ronin_server::log::Log;
use ronin_server::raft::{
    ArchiveId, Entry, LogDeps, OpenError, RESTORE_KIND, RaftLog, RaftLogConfig, TypeConfig, encode,
    serve_raft, serve_rpc,
};
use ronin_server::{Leader, LeaderConfig, LeaderHandle, Leadership};
use ronin_structs::Evaluation;
use sha2::Digest as _;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

pub mod whole;

use whole::{Whole, whole};

/// How long a test waits for the group to get somewhere.
pub const WAIT: Duration = Duration::from_secs(20);

/// How long a restore waits for a majority to take its archive.
pub const SPREAD: Duration = Duration::from_secs(5);

/// The RPC listener serving a server's Raft and the token that stops it;
/// `None` while the server is down.
pub type Serving = Mutex<Option<(CancellationToken, JoinHandle<()>)>>;

/// One server: its log, data directory, address and own clock.
pub struct Server {
    pub node: u64,
    pub dir: PathBuf,
    pub addr: String,
    pub serving: Serving,
    pub policy: (u64, u64),
    /// The limits it reads the archives of clients within.
    pub limits: Limits,
    pub log: Arc<RaftLog>,
    pub leadership: watch::Receiver<Leadership>,
    pub handle: LeaderHandle,
    pub clock: Arc<FakeClock>,
}

/// Serves `log`'s Raft on `listener` through the RPC listener.
pub fn serve(listener: TcpListener, log: &RaftLog) -> Serving {
    let stop = CancellationToken::new();
    let task = serve_raft(listener, log, stop.clone());
    Mutex::new(Some((stop, task)))
}

/// The methods with which servers hand each other archives, as ronin's agent
/// serves them.
#[derive(Clone)]
pub struct ArchiveMethods(pub Arc<RaftLog>);

impl Router for ArchiveMethods {
    async fn call(&self, method: String, body: Vec<u8>, _: std::net::SocketAddr) -> Reply {
        let answer = match method.as_str() {
            METHOD_ARCHIVE => {
                let req: ArchiveRequest = decode(&body)?;
                ronin_rpc::encode(&ArchivePart(self.0.archive_part(&req)?))
            }
            METHOD_STAGE => {
                let req: StageRequest = decode(&body)?;
                assert_eq!(req.node, self.0.node());
                self.0.pull_turn(req.archive, &req.from).await?;
                ronin_rpc::encode(&())
            }
            _ => return Err(unknown_method(&method)),
        };
        Ok(answer?)
    }
}

impl Server {
    /// Server `node` over `dir`, snapshotting by `policy` (threshold,
    /// trailing logs), with a clock of its own time; node 1 bootstraps.
    pub async fn start(node: u64, dir: &Path, policy: (u64, u64)) -> Self {
        let listener = own_listener().await;
        let addr = listener.local_addr().unwrap().to_string();
        let clock = Arc::new(FakeClock::new(
            jiff::Timestamp::from_second(1_800_000_000 + i64::try_from(node).unwrap() * 1000)
                .unwrap(),
        ));
        let limits = Limits::DEFAULT;
        let (log, leadership, handle) = open_log(node, dir, &addr, policy, limits, &clock).await;
        Self {
            node,
            dir: dir.to_path_buf(),
            addr,
            serving: serve(listener, &log),
            policy,
            limits,
            log,
            leadership,
            handle,
            clock,
        }
    }

    /// Shuts the server down, its listener first.
    pub async fn stop(&self) {
        let serving = self.serving.lock().unwrap().take();
        if let Some((stop, task)) = serving {
            stop.cancel();
            task.await.unwrap();
        }
        self.log.shutdown().await;
    }

    /// Serves [`ArchiveMethods`] too from now on, until it is opened again.
    /// Without it no other server can pull an archive from this one.
    #[allow(dead_code)] // not used by every binary that takes this module
    pub async fn serve_archives(&self) {
        self.serve_with(ArchiveMethods(Arc::clone(&self.log))).await;
    }

    /// Serves the methods of `router` too from now on, until it is opened
    /// again.
    #[allow(dead_code)] // not used by every binary that takes this module
    pub async fn serve_with(&self, router: impl Router) {
        let serving = self.serving.lock().unwrap().take();
        let (stop, task) = serving.unwrap();
        stop.cancel();
        task.await.unwrap();
        let listener = bind_again(&self.addr).await;
        let stop = CancellationToken::new();
        let task = serve_rpc(listener, &self.log, router, stop.clone());
        *self.serving.lock().unwrap() = Some((stop, task));
    }

    /// Stops the server and opens it again over the same directory.
    pub async fn reopen(&mut self) {
        self.stop().await;
        let listener = bind_again(&self.addr).await;
        let (log, leadership, handle) = open_log(
            self.node,
            &self.dir,
            &self.addr,
            self.policy,
            self.limits,
            &self.clock,
        )
        .await;
        self.serving = serve(listener, &log);
        self.log = log;
        self.leadership = leadership;
        self.handle = handle;
    }

    /// Stops the server; why it does not open again over its directory.
    #[allow(dead_code)] // not used by every binary that takes this module
    pub async fn refused(&self) -> OpenError {
        self.stop().await;
        once_closed(|| async {
            let (dir, addr) = (&self.dir, &self.addr);
            match try_open_log(self.node, dir, addr, self.policy, self.limits, &self.clock).await {
                Ok(_) => panic!("it opens"),
                // Its files are still open: tried again.
                Err(e) if e.to_string().contains("Database already open") => Err(e),
                Err(e) => Ok(e),
            }
        })
        .await
    }

    pub fn raft(&self) -> &Raft<TypeConfig> {
        self.log.raft()
    }

    #[allow(dead_code)] // not used by every binary that takes this module
    pub fn index(&self) -> u64 {
        self.log.reader().snapshot().index()
    }

    /// All of its state.
    pub fn state(&self) -> Whole {
        whole(&self.log.reader().snapshot())
    }

    #[allow(dead_code)] // not used by every binary that takes this module
    pub fn now(&self) -> i64 {
        i64::try_from(kiyome_core::Clock::now(&*self.clock).as_nanosecond()).unwrap()
    }
}

/// An open log with its leadership watch and leader handle.
pub type Opened = (Arc<RaftLog>, watch::Receiver<Leadership>, LeaderHandle);

pub async fn open_log(
    node: u64,
    dir: &Path,
    addr: &str,
    policy: (u64, u64),
    limits: Limits,
    clock: &Arc<FakeClock>,
) -> Opened {
    once_closed(|| try_open_log(node, dir, addr, policy, limits, clock)).await
}

pub async fn try_open_log(
    node: u64,
    dir: &Path,
    addr: &str,
    (snapshot_threshold, trailing_logs): (u64, u64),
    limits: Limits,
    clock: &Arc<FakeClock>,
) -> Result<Opened, OpenError> {
    let (deps, handle) = deps(node, limits, clock);
    let cfg = RaftLogConfig {
        data_dir: dir.to_path_buf(),
        node,
        addr: addr.to_owned(),
        bootstrap: node == 1,
        snapshot_threshold,
        trailing_logs,
        // Slow enough that a loaded machine does not start elections.
        election_timeout_ms: (1000, 2000),
        spread_wait: SPREAD,
        ..RaftLogConfig::default()
    };
    let (log, leadership) = RaftLog::open(cfg, deps).await?;
    Ok((log, leadership, handle))
}

/// A listener on a port that this process has until it ends, also while nobody listens:
/// for a server that may be opened again. One that the system hands out would get to
/// another socket meanwhile, of another test or of the same one, which could keep it for
/// longer than [`once_closed`] tries. The ports and who holds them are as in `own_ports`
/// of the tests of `ronin`, which run at the same time.
pub async fn own_listener() -> TcpListener {
    loop {
        let at = RandomState::new().hash_one(()) % 5_000;
        let pair = u16::try_from(at).unwrap();
        // Nothing dials this one: who holds it has the port.
        let held = std::net::TcpListener::bind((Ipv4Addr::LOCALHOST, 20_000 + pair));
        let Some(held) = unless_taken(held) else {
            continue;
        };
        let own = TcpListener::bind((Ipv4Addr::LOCALHOST, 10_000 + 2 * pair)).await;
        if let Some(own) = unless_taken(own) {
            std::mem::forget(held);
            return own;
        }
    }
}

/// What was bound, or `None` if the port is taken: with any other error each further
/// try would fail too.
fn unless_taken<T>(bound: std::io::Result<T>) -> Option<T> {
    match bound {
        Err(e) if e.kind() == std::io::ErrorKind::AddrInUse => None,
        bound => Some(bound.unwrap()),
    }
}

/// A listener on `addr`, which a stopped one freed; tokio binds with
/// `SO_REUSEADDR`.
pub async fn bind_again(addr: &str) -> TcpListener {
    once_closed(|| TcpListener::bind(addr)).await
}

/// What `open` gives on a data directory or a port this process had open
/// before. It tries again for up to 10 s while one of two passing errors
/// holds it up; any other error fails at once:
/// - redb still has the log's file open. openraft's shutdown does not wait
///   for its replication tasks: while a peer is unreachable, one keeps the
///   file open a little longer.
/// - The port is taken, if it is not one of [`own_listener`]: once it is free, another
///   test's socket may get it.
pub async fn once_closed<T, E: Display, F>(mut open: impl FnMut() -> F) -> T
where
    F: Future<Output = Result<T, E>>,
{
    let until = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let why = match open().await {
            Ok(opened) => return opened,
            Err(e) => format!("{e:#}"),
        };
        let passing = ["Database already open", "Address already in use"];
        let passing = passing.iter().any(|p| why.contains(p));
        assert!(passing && tokio::time::Instant::now() < until, "{why}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// What server `node`'s log reports to, with its leader handle.
pub fn deps(node: u64, limits: Limits, clock: &Arc<FakeClock>) -> (LogDeps, LeaderHandle) {
    let env = Env::new(
        clock.clone(),
        Arc::new(SeededRng::new(node)),
        Arc::new(SeqIdGen::default()),
    );
    let handle = LeaderHandle::new(Leader::new(LeaderConfig::default(), &env), clock.clone());
    let deps = LogDeps {
        leader: handle.clone(),
        clock: clock.clone(),
        ids: Arc::new(SeqIdGen::default()),
        events: Arc::new(EventBroker::new(BUFFER_FRAMES, BUFFER_BYTES)),
        limits,
    };
    (deps, handle)
}

pub fn default_policy() -> (u64, u64) {
    let d = RaftLogConfig::default();
    (d.snapshot_threshold, d.trailing_logs)
}

/// A single server that leads.
pub async fn single(dir: &Path) -> Server {
    let server = Server::start(1, dir, default_policy()).await;
    server
        .raft()
        .wait(Some(WAIT))
        .state(ServerState::Leader, "the single server leads")
        .await
        .unwrap();
    server
}

/// Three voters, nodes 1–3, in `dirs`; node 1 bootstraps the group.
pub async fn group(dirs: &[tempfile::TempDir; 3], policy: (u64, u64)) -> Vec<Server> {
    let mut servers = Vec::new();
    for (node, dir) in (1..).zip(dirs) {
        servers.push(Server::start(node, dir.path(), policy).await);
    }
    let first = servers[0].raft();
    first
        .wait(Some(WAIT))
        .state(ServerState::Leader, "node 1 leads")
        .await
        .unwrap();
    for s in &servers[1..] {
        first
            .add_learner(s.node, BasicNode::new(&s.addr), true)
            .await
            .unwrap();
    }
    first.change_membership([1, 2, 3], false).await.unwrap();
    servers
}

/// The position in `servers` of the leader among the running ones.
pub async fn leader(servers: &[Server], running: &[usize]) -> usize {
    let nodes: Vec<u64> = running.iter().map(|&i| servers[i].node).collect();
    tokio::time::timeout(WAIT, async {
        loop {
            // Whom the first running server follows, then whether that one
            // leads, or has stopped thinking it does.
            let seen = servers[running[0]]
                .raft()
                .wait(Some(WAIT))
                .metrics(
                    |m| m.current_leader.is_some_and(|l| nodes.contains(&l)),
                    "a running leader",
                )
                .await
                .unwrap();
            let id = seen.current_leader.unwrap();
            let i = running
                .iter()
                .copied()
                .find(|&i| servers[i].node == id)
                .unwrap();
            let m = servers[i]
                .raft()
                .wait(Some(WAIT))
                .metrics(
                    |m| m.state == ServerState::Leader || m.current_leader != Some(id),
                    "it leads",
                )
                .await
                .unwrap();
            if m.state == ServerState::Leader {
                return i;
            }
        }
    })
    .await
    .expect("a leader")
}

/// Waits until every running server applied the leader's last entry.
pub async fn settle(servers: &[Server], running: &[usize]) {
    let l = leader(servers, running).await;
    let last = servers[l].raft().metrics().borrow().last_log_index.unwrap();
    for &i in running {
        servers[i]
            .raft()
            .wait(Some(WAIT))
            .applied_index_at_least(Some(last), "the server catches up")
            .await
            .unwrap();
    }
}

#[allow(dead_code)] // not used by every binary that takes this module
pub fn assert_identical(servers: &[Server], running: &[usize]) {
    let first = &servers[running[0]];
    for &i in &running[1..] {
        assert_eq!(
            servers[i].state(),
            first.state(),
            "node {}",
            servers[i].node
        );
    }
}

pub fn dirs() -> [tempfile::TempDir; 3] {
    [(); 3].map(|()| tempfile::tempdir().unwrap())
}

pub fn eval(id: &str) -> Evaluation {
    Evaluation {
        id: id.into(),
        namespace: "default".into(),
        job_id: format!("job-{id}"),
        r#type: "service".into(),
        status: "pending".into(),
        ..Default::default()
    }
}

/// A write that stamps its evaluation with the write's time.
pub fn eval_write(id: &str) -> Write {
    Write::Deployments(DeploymentWrites {
        evals: vec![Arc::new(eval(id))],
        ..Default::default()
    })
}

/// A write whose entry, proposed at `now`, is `len` bytes long, `len` being
/// far more than an evaluation without its description has.
#[allow(dead_code)] // not used by every binary that takes this module
pub fn write_of(len: usize, now: i64) -> Write {
    let of = |pad: usize| {
        let large = Evaluation {
            status_description: "x".repeat(pad),
            ..eval("large")
        };
        let write = Write::Deployments(DeploymentWrites {
            evals: vec![Arc::new(large)],
            ..Default::default()
        });
        let entry = encode(&write, now, None).unwrap();
        (frame_len(&entry).unwrap(), write)
    };
    // From half of it on, no length in front of the text grows any more.
    let half = len / 2;
    let (got, write) = of(half + len - of(half).0);
    assert_eq!(got, len);
    write
}

/// The 2.0.7 capture snapshot.
#[allow(dead_code)] // not used by every binary that takes this module
pub fn captured() -> Vec<u8> {
    std::fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/wire/rpc/nomad-2.0.7/snapshot.snap"
    ))
    .unwrap()
}

/// The names in the directory of the restored archives of the server over
/// `dir`.
#[allow(dead_code)] // not used by every binary that takes this module
pub fn restores(dir: &Path) -> Vec<String> {
    let files = std::fs::read_dir(dir.join("server/restores")).unwrap();
    let mut names: Vec<_> = files
        .map(|f| f.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

/// What names the archive `bytes`.
#[allow(dead_code)] // not used by every binary that takes this module
pub fn id_of(bytes: &[u8]) -> ArchiveId {
    ArchiveId {
        sha256: sha2::Sha256::digest(bytes).into(),
        size: u64::try_from(bytes.len()).unwrap(),
    }
}

/// The name an archive of `bytes` is kept under.
#[allow(dead_code)] // not used by every binary that takes this module
pub fn name_of(bytes: &[u8]) -> String {
    let sha256 = id_of(bytes).sha256;
    let hex = sha256
        .iter()
        .fold(String::new(), |hex, b| format!("{hex}{b:02x}"));
    format!("{hex}.snap")
}

/// Puts the archive `bytes` where the running server over `dir` keeps them.
#[allow(dead_code)] // not used by every binary that takes this module
pub fn put_archive(dir: &Path, bytes: &[u8]) {
    let restores = dir.join("server/restores");
    let whole = restores.join("test.part");
    std::fs::write(&whole, bytes).unwrap();
    std::fs::rename(whole, restores.join(name_of(bytes))).unwrap();
}

/// The entry that restores the archive `bytes`.
#[allow(dead_code)] // not used by every binary that takes this module
pub fn restore_entry(bytes: &[u8]) -> Entry {
    Entry {
        kind: RESTORE_KIND,
        ignore_unknown: false,
        now: 0,
        proposer: None,
        payload: kiyome_codec::to_vec(&id_of(bytes)).unwrap(),
    }
}

/// Asks node `target` at `addr` for `vote` through kiyome-raft's client
/// on ronin's connector, as a member of `group` (`None`: no group); the
/// answer, or why there is none.
pub async fn vote_as(
    (addr, target): (&str, u64),
    group: Option<[u8; GROUP_LEN]>,
    vote: Vote<u64>,
) -> Result<VoteResponse<u64>, String> {
    let mut client = dialler((addr, target), group).await;
    let request = VoteRequest::new(vote, None);
    let answered = client.vote(request, RPCOption::new(WAIT)).await;
    answered.map_err(|e| e.to_string())
}

/// kiyome-raft's client on ronin's connector for node `target` at `addr`,
/// as a member of `group` (`None`: no group).
pub async fn dialler(
    (addr, target): (&str, u64),
    group: Option<[u8; GROUP_LEN]>,
) -> StreamNetwork<TypeConfig, RpcConnector> {
    let known = Group::default();
    if let Some(id) = group {
        assert!(known.set(id));
    }
    let connector = RpcConnector::default().with_group(known);
    StreamNetworkFactory::new(connector)
        .new_client(target, &BasicNode::new(addr))
        .await
}

/// Leader 9's first entry: the membership of voter 9 and learner 2.
pub fn first_entry() -> RaftEntry<TypeConfig> {
    let nodes = BTreeMap::from([
        (9, BasicNode::new("127.0.0.1:1")),
        (2, BasicNode::new("127.0.0.1:2")),
    ]);
    RaftEntry {
        log_id: log_id(0),
        payload: EntryPayload::Membership(Membership::new(vec![BTreeSet::from([9])], nodes)),
    }
}

/// The ID of the entry of leader 9 at `index`.
pub fn log_id(index: u64) -> LogId<u64> {
    LogId::new(CommittedLeaderId::new(1, 9), index)
}

/// Sends node 2 at `addr` `archive` as leader 9's snapshot up to entry 10, as a
/// member of `group`.
#[allow(dead_code)] // not used by every binary that takes this module
pub async fn install_as(
    addr: &str,
    group: Option<[u8; GROUP_LEN]>,
    archive: Vec<u8>,
) -> Result<(), String> {
    let EntryPayload::Membership(members) = first_entry().payload else {
        unreachable!("the first entry is a membership");
    };
    let request = InstallSnapshotRequest {
        vote: Vote::new_committed(1, 9),
        meta: SnapshotMeta {
            last_log_id: Some(log_id(10)),
            last_membership: StoredMembership::new(Some(log_id(0)), members),
            snapshot_id: "100-9-1".into(),
        },
        offset: 0,
        data: archive,
        done: true,
    };
    let mut client = dialler((addr, 2), group).await;
    let sent = client.install_snapshot(request, RPCOption::new(WAIT)).await;
    sent.map(drop).map_err(|e| e.to_string())
}

/// Asks node 1 at `addr`, without a group, for a vote that changes
/// nothing.
#[allow(dead_code)] // not used by every binary that takes this module
pub async fn ask(addr: &str) -> Result<VoteResponse<u64>, String> {
    vote_as((addr, 1), None, Vote::new(0, 9)).await
}

/// The group file in `dir`.
pub fn group_file(dir: &Path) -> PathBuf {
    dir.join("server").join("raft-group")
}

/// Waits until the group file in `dir` holds `id`.
#[allow(dead_code)] // not used by every binary that takes this module
pub async fn stored(dir: &Path, id: &[u8; GROUP_LEN]) {
    let want = format!("{}\n", group_hex(id));
    tokio::time::timeout(WAIT, async {
        while std::fs::read_to_string(group_file(dir)).ok().as_ref() != Some(&want) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the group file holds the ID");
}
