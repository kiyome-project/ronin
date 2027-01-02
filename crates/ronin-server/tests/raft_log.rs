//! The Raft log: writes committed through openraft on redb and applied by
//! the replicated state machine (spec 05 §1, §2; RFT-002, RFT-003, WIRE-005,
//! FSM-2, STS-3). Here: opening it, its data directory and its halt.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::io::{Cursor, Write as _};
use std::os::unix::net::UnixStream;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use indexmap::IndexMap;
use kiyome_core::{Clock, Env, Sleep, Supervisor};
use kiyome_raft::log_store::RedbLogStore;
use kiyome_raft::network::frame_len;
use kiyome_raft::openraft::storage::{RaftLogReader, RaftLogStorage};
use kiyome_raft::openraft::{BasicNode, EntryPayload, ServerState, Vote};
use kiyome_testkit::{FakeClock, SeededRng, SeqIdGen};
use ronin_fsm::Limits;
use ronin_server::applier::PlanResult;
use ronin_server::commit::{ClientUpdate, Submission, Write};
use ronin_server::deployments::DeploymentWrites;
use ronin_server::eval_writes::EvalWrites;
use ronin_server::log::{Log, LogError};
use ronin_server::plan_request::PlanRequest;
use ronin_server::raft::log::{LEADER_WAIT, MAX_ENTRY};
use ronin_server::raft::{
    ArchiveId, Entry, OpenError, RESTORE_KIND, RaftLog, RaftLogConfig, TypeConfig, encode,
};
use ronin_server::scheduler::{PlanSink, SchedulerProcessor};
use ronin_server::snapshot::RestoreError;
use ronin_server::worker::BoxFuture;
use ronin_server::{
    Leader, LeaderConfig, LeaderHandle, ProcessError, Refused, WorkerConfig, WorkerDeps, WorkerPool,
};
use ronin_state::Table;
use ronin_structs::{
    DriverInfo, Evaluation, Job, Node, NodeCpuResources, NodeDiskResources, NodeMemoryResources,
    NodeResources, PeriodicConfig, Resources, Task, TaskEvent, TaskGroup, TaskState,
};
use tokio_util::sync::CancellationToken;

mod support;

use support::{
    Server, WAIT, captured, default_policy, deps, dirs, eval, eval_write, group, group_file, id_of,
    install_as, leader, name_of, once_closed, put_archive, restore_entry, restores, settle, single,
    stored, vote_as, write_of,
};

fn register() -> Write {
    Write::Register {
        job: Box::new(ronin_structs::Job {
            id: "web".into(),
            name: "web".into(),
            namespace: "default".into(),
            r#type: "service".into(),
            ..Default::default()
        }),
        eval_id: Some("ev1".into()),
        submission: ronin_server::commit::Submission::Carried,
    }
}

// req: RFT-003
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_single_server_commits_and_answers() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    let (index, applied) = s.log.write(register()).await.unwrap();
    let state = s.log.reader().snapshot();
    assert_eq!(state.index(), index);
    assert_eq!(state.job("default", "web").unwrap().modify_index, index);
    assert_eq!(applied.evals[0].id, "ev1");
    assert!(s.log.events().is_some());
    assert!(format!("{:?}", s.log).contains("RaftLog"));
    let config = s.raft().config();
    assert_eq!(
        (
            config.heartbeat_interval,
            config.election_timeout_min,
            config.election_timeout_max,
            config.max_in_snapshot_log_to_keep,
        ),
        (300, 1000, 2000, 10240)
    );

    // The outbox loop commits the leader's writes until it is stopped.
    let stop = CancellationToken::new();
    let looped = tokio::spawn(Arc::clone(&s.log).run_outbox(stop.clone()));
    let mut sub = s.log.events().unwrap().subscribe(0);
    s.handle.with(|l| {
        l.requeue_deployment_writes(DeploymentWrites {
            evals: vec![Arc::new(eval("o1"))],
            ..Default::default()
        });
    });
    // The outbox write's events come after the register's.
    tokio::time::timeout(WAIT, async {
        while sub.next().await.unwrap().index <= index {}
    })
    .await
    .unwrap();
    assert!(s.log.reader().snapshot().eval("o1").is_some());
    stop.cancel();
    assert_eq!(looped.await.unwrap(), Ok(()));
}

// req: spec 05 §3 (a node that is heard from before its expiry is proposed
// stays as it is; the other one of the batch goes down)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_expiry_leaves_out_who_was_heard_from() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    for id in ["heard", "silent"] {
        let node = Node {
            id: id.into(),
            status: "ready".into(),
            ..Node::default()
        };
        s.log.write(Write::UpsertNode(node.into())).await.unwrap();
    }
    let state = s.log.reader().snapshot();
    s.handle.with(|l| l.establish(&state));
    s.clock.advance(Duration::from_mins(5));
    s.handle.with(Leader::tick);
    s.handle.with(|l| l.node_heartbeat("heard"));
    tokio::spawn(Arc::clone(&s.log).run_outbox(CancellationToken::new()));
    let status = |id| {
        let state = s.log.reader().snapshot();
        state.node(id).unwrap().status.clone()
    };
    until("the silent node is down", || status("silent") == "down").await;
    assert_eq!(status("heard"), "ready");
}

// req: RFT-002 (raft liveness Q4: the only voter is its own majority, and
// does not count as one without a leader. The paused time does not age an
// answer of a majority, so this does not tell `Confirmed::Alone` from a fresh
// one: `a_majority_is_counted_from_its_answer` does)
#[tokio::test]
async fn a_lone_server_never_loses_its_majority() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    tokio::time::pause();
    let lost = tokio::time::timeout(2 * LEADER_WAIT, s.log.majority_lost()).await;
    assert!(lost.is_err());
}

// req: RFT-002 (raft liveness Q5: an entry over the limit is refused before
// it is proposed, one of exactly the limit is written)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_entry_over_the_limit_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    let last = || s.raft().metrics().borrow().last_log_index;
    let before = last();
    let refused = s.log.write(write_of(MAX_ENTRY + 1, s.now())).await;
    let refused = refused.map(drop).unwrap_err();
    assert_eq!(refused, LogError::TooLarge(MAX_ENTRY + 1));
    let why = "the write is too large for the Raft log (16777217 bytes, at most 16777216)";
    assert_eq!(refused.to_string(), why);
    assert_eq!(last(), before);
    s.log
        .write(write_of(MAX_ENTRY, s.now()))
        .await
        .expect("an entry of the limit");
    s.log.write(eval_write("next")).await.unwrap();
    assert!(s.log.reader().snapshot().eval("next").is_some());
}

// req: RFT-002 (raft liveness Q5: the task that sends the heartbeats does not
// keep a leading log alive: one dropped without a shutdown closes its files)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dropped_log_closes() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(FakeClock::new(jiff::Timestamp::UNIX_EPOCH));
    for _ in 0..2 {
        let (log, _) = once_closed(|| {
            let cfg = RaftLogConfig {
                data_dir: dir.path().to_path_buf(),
                bootstrap: true,
                ..RaftLogConfig::default()
            };
            RaftLog::open(cfg, deps(0, Limits::DEFAULT, &clock).0)
        })
        .await;
        log.raft()
            .wait(Some(WAIT))
            .state(ServerState::Leader, "it leads")
            .await
            .unwrap();
    }
}

// req: RFT-002 (raft liveness Q1, Q5: the timers and the snapshot chunk a server
// runs with)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_timers_are_those_of_the_plan() {
    let dir = tempfile::tempdir().unwrap();
    let clock = Arc::new(FakeClock::new(jiff::Timestamp::UNIX_EPOCH));
    let cfg = RaftLogConfig {
        data_dir: dir.path().to_path_buf(),
        ..RaftLogConfig::default()
    };
    assert_eq!(cfg.heartbeat_ms, 90);
    let opened = RaftLog::open(cfg, deps(1, Limits::DEFAULT, &clock).0).await;
    let (log, _) = opened.unwrap();
    let config = log.raft().config();
    assert_eq!(config.heartbeat_interval, 300);
    assert_eq!(config.election_timeout_min, 500);
    assert_eq!(config.election_timeout_max, 1000);
    assert_eq!(config.install_snapshot_timeout, 30_000);
    assert_eq!(config.snapshot_max_chunk_size, 512 << 10);
}

// req: SEC-004 (raft restore Task 6: the variables are in clear in the files of
// the server's directory, so other users of the host are shut out of it; a
// directory the operator keeps them out of is left alone)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn other_users_cannot_read_the_server_directory() {
    use std::fs::{Permissions, set_permissions};
    use std::os::unix::fs::PermissionsExt as _;
    let dir = tempfile::tempdir().unwrap();
    let server = dir.path().join("server");
    let mode = || std::fs::metadata(&server).unwrap().permissions().mode() & 0o7777;
    let mut s = single(dir.path()).await;
    assert_eq!(mode(), 0o700, "a new directory");
    for (before, after) in [
        (0o755, 0o700),
        (0o751, 0o700),
        (0o750, 0o750),
        (0o700, 0o700),
    ] {
        s.stop().await;
        set_permissions(&server, Permissions::from_mode(before)).unwrap();
        s.reopen().await;
        assert_eq!(mode(), after, "{before:o}");
    }
}

// req: RFT-003 (a log that cannot open says why)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_log_that_cannot_open_says_why() {
    let dir = tempfile::tempdir().unwrap();
    let _running = single(dir.path()).await;
    let clock = Arc::new(FakeClock::new(jiff::Timestamp::UNIX_EPOCH));
    let open = |data_dir: PathBuf| {
        let cfg = RaftLogConfig {
            data_dir,
            ..RaftLogConfig::default()
        };
        RaftLog::open(cfg, deps(1, Limits::DEFAULT, &clock).0)
    };
    // The directory of a running log.
    let twice = open(dir.path().to_path_buf()).await.map(drop);
    assert!(matches!(twice, Err(OpenError::Store(..))), "{twice:?}");
    // A file where the directory should be.
    let file = dir.path().join("file");
    std::fs::write(&file, b"x").unwrap();
    let file = open(file).await.map(drop);
    assert!(matches!(file, Err(OpenError::Io(_))), "{file:?}");
    // One that others may read and whose mode cannot be changed: the start
    // goes on, here to a store that cannot be created.
    let open_to_others = tempfile::tempdir().unwrap();
    std::os::unix::fs::symlink("/proc/self", open_to_others.path().join("server")).unwrap();
    let on = open(open_to_others.path().to_path_buf()).await.map(drop);
    assert!(matches!(on, Err(OpenError::Store(..))), "{on:?}");
    // req: RFT-002 (a group file that holds no ID, or cannot be read)
    let other = tempfile::tempdir().unwrap();
    let s = single(other.path()).await;
    for bad in ["x\n", "abc\n", "00000000000000000000000000000000\n"] {
        std::fs::write(group_file(other.path()), bad).unwrap();
        let OpenError::Io(e) = s.refused().await else {
            panic!("{bad:?}");
        };
        assert!(
            e.to_string().ends_with("raft-group holds no Raft group ID"),
            "{e}"
        );
    }
    std::fs::remove_file(group_file(other.path())).unwrap();
    std::fs::create_dir(group_file(other.path())).unwrap();
    let unread = s.refused().await;
    assert!(matches!(unread, OpenError::Io(_)), "{unread:?}");
}

// req: RFT-003 (a purged log whose snapshots are gone says so, and how one
// that did not read is used again)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_purged_log_without_its_snapshot_is_refused_clearly() {
    let dir = tempfile::tempdir().unwrap();
    let s = Server::start(2, dir.path(), default_policy()).await;
    install_as(&s.addr, None, captured()).await.unwrap();
    s.stop().await;
    std::fs::remove_dir_all(dir.path().join("server/snapshots")).unwrap();
    let why = s.refused().await.to_string();
    let log = format!(
        "raft log: the log is purged beyond the state machine (log purged up to index 10, \
         state machine at index none): the entries between them are gone. If this was the only \
         server of its group, first copy {} elsewhere: it may hold the only copy of the state, \
         or of the last writes. ",
        dir.path().join("server/raft.db").display()
    );
    let back = "Put the lost snapshot back, or delete the whole server directory to start as a \
                new server";
    assert_eq!(why, format!("{log}{back}"));
    for ext in ["snap", "json.unreadable"] {
        let file = format!("server/snapshots/{:020}.{ext}", 1);
        std::fs::write(dir.path().join(file), b"x").unwrap();
    }
    let why = s.refused().await.to_string();
    let rename = "A snapshot that did not read has its `<n>.json` renamed to \
                  `<n>.json.unreadable`: rename it back once its `<n>.snap` is put back, or for a \
                  ronin version that reads it. Put the lost snapshot back, or ";
    assert!(why.contains(rename), "{why}");
}

/// Asserts that `s`, stopped, does not open again for want of its log, nor
/// the time after, and that it says first how to keep the snapshots, if
/// `snapshots` are left.
async fn assert_lost(s: &Server, snapshots: bool) {
    let db = s.dir.join("server/raft.db");
    let keep = format!(
        " If this was the only server of its group, first copy {} elsewhere: ",
        s.dir.join("server/snapshots").display()
    );
    let back = "Put the lost raft.db back, or delete the whole server directory";
    for _ in 0..2 {
        let why = s.refused().await;
        assert!(
            matches!(&why, OpenError::LostLog(p, _) if *p == db),
            "{why:?}"
        );
        let why = why.to_string();
        let missing = format!(
            "{} is missing or empty, but this server was in a Raft group: it has forgotten its \
             vote and the entries it confirmed. In a group of several servers, an older copy of \
             the file does not do. A copy is of use only beside the `node-id` it ran with. ",
            db.display()
        );
        assert!(why.starts_with(&missing), "{why}");
        let copy = format!("copy {}", db.display());
        assert!(!why.contains(&copy), "there is nothing in it: {why}");
        let (kept, lost) = (why.find(&keep), why.find(back));
        assert_eq!(kept.is_some(), snapshots, "{why}");
        assert!(lost > kept, "{why}");
        assert_eq!(why.contains("snapshot"), snapshots, "{why}");
    }
}

// req: RFT-002 (a server whose raft.db is gone forgot its vote: it does not
// start from its snapshot, which may name it the only voter; one that has a
// vote only crashed before its first purge, and starts)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_snapshot_without_its_log_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = single(dir.path()).await;
    s.log
        .restore(Box::new(std::io::Cursor::new(captured())))
        .await
        .unwrap();
    take_snapshot(&s).await;
    let state = s.state();
    s.stop().await;
    let db = dir.path().join("server/raft.db");
    std::fs::remove_file(&db).unwrap();
    assert_lost(&s, true).await;
    // The snapshot alone tells it too, also beside an empty raft.db.
    let group = std::fs::read(group_file(dir.path())).unwrap();
    std::fs::remove_file(group_file(dir.path())).unwrap();
    assert_lost(&s, true).await;
    std::fs::write(group_file(dir.path()), &group).unwrap();
    assert_lost(&s, true).await;
    assert_eq!(std::fs::read(group_file(dir.path())).unwrap(), group);
    // What the error names holds the state: a new server takes it.
    let files = std::fs::read_dir(dir.path().join("server/snapshots")).unwrap();
    let mut files: Vec<_> = files.map(|e| e.unwrap().path()).collect();
    files.retain(|f| f.extension().is_some_and(|e| e == "snap"));
    let copy = std::fs::File::open(files.iter().max().unwrap()).unwrap();
    let fresh = tempfile::tempdir().unwrap();
    let new = single(fresh.path()).await;
    new.log.restore(Box::new(copy)).await.unwrap();
    // All of it but its index, which is the restore's.
    let back = (state.0 + 1, state.1, state.2, state.3, state.4);
    assert_eq!(new.state(), back);

    let mut store = RedbLogStore::<TypeConfig>::open(&db).unwrap();
    store.save_vote(&Vote::new(1, 1)).await.unwrap();
    drop(store);
    s.reopen().await;
    assert!(s.index() > 0, "it starts from its snapshot");
}

// req: RFT-002 (raft safety Q1: raft.db is there before raft-group is, so
// without it the server lost its vote and the entries it confirmed, also
// before its first snapshot)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_group_file_without_raft_db_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    s.log.write(eval_write("e1")).await.unwrap();
    s.stop().await;
    std::fs::remove_file(dir.path().join("server/raft.db")).unwrap();
    assert_lost(&s, false).await;
}

// req: RFT-003 (what a start left that was cut off while it created raft.db,
// also with 0 bytes, is begun anew, and the server joins its group)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_log_cut_off_at_its_creation_is_begun_anew() {
    let leader_dir = tempfile::tempdir().unwrap();
    let x = single(leader_dir.path()).await;
    let theirs = x.log.group().get().unwrap();
    for (node, left) in [(2, vec![]), (3, vec![0xa5; 4096])] {
        let dir = tempfile::tempdir().unwrap();
        let unfinished = dir.path().join("server/raft.db.new");
        std::fs::create_dir(dir.path().join("server")).unwrap();
        std::fs::write(&unfinished, left).unwrap();
        let s = Server::start(node, dir.path(), default_policy()).await;
        assert!(!unfinished.exists());
        let member = BasicNode::new(&s.addr);
        x.raft().add_learner(node, member, true).await.unwrap();
        stored(dir.path(), &theirs).await;
        s.stop().await;
    }
}

// req: RFT-003 (a log that was emptied forgot its vote and entries: refused
// and kept, not begun anew)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_emptied_log_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    s.log.write(eval_write("e1")).await.unwrap();
    s.stop().await;
    let db = dir.path().join("server/raft.db");
    std::fs::write(&db, []).unwrap();
    let why = s.refused().await.to_string();
    let start = format!("raft log store {}: ", db.display());
    assert!(why.starts_with(&start) && why.contains("is empty"), "{why}");
    // Nothing in it to hope for or to copy.
    assert!(!why.contains("may still be good"), "{why}");
    assert!(!why.contains(&format!("copy {}", db.display())), "{why}");
    let end = "delete the whole server directory to start as a new server";
    assert!(why.ends_with(end), "{why}");
    assert_eq!(std::fs::metadata(&db).unwrap().len(), 0);
}

// req: RFT-002, RFT-004 (raft safety Q1: beside a raft.db without a log the
// group file is a bootstrap's that stored no membership: a bootstrapper founds
// another group; any other server knows none, also with a vote stored, and the
// group that vote is of takes it in)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_group_file_without_its_log_is_ignored() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = single(dir.path()).await;
    let old = s.log.group().get().unwrap();
    s.stop().await;
    let db = dir.path().join("server/raft.db");
    std::fs::remove_file(&db).unwrap();
    drop(RedbLogStore::<TypeConfig>::open(&db).unwrap());
    s.reopen().await;
    let new = s.log.group().get().unwrap();
    assert_ne!(new, old);
    stored(dir.path(), &new).await;

    let dir = tempfile::tempdir().unwrap();
    let mut s = Server::start(2, dir.path(), default_policy()).await;
    std::fs::write(
        group_file(dir.path()),
        format!("{}\n", ronin_rpc::group_hex(&old)),
    )
    .unwrap();
    s.reopen().await;
    assert_eq!(s.log.group().get(), None);
    let voted = vote_as((&s.addr, 2), None, Vote::new(1, 1)).await.unwrap();
    assert!(voted.vote_granted, "{voted:?}");
    s.reopen().await;
    assert_eq!(s.log.group().get(), None, "a stored vote revives no ID");
    assert!(!group_file(dir.path()).exists());
    // A founder that crashed after that vote stopped its start.
    std::fs::write(
        group_file(dir.path()),
        format!("{}\n", ronin_rpc::group_hex(&old)),
    )
    .unwrap();
    s.reopen().await;
    assert_eq!(s.log.group().get(), None);
    assert!(!group_file(dir.path()).exists());
    let other = tempfile::tempdir().unwrap();
    let x = single(other.path()).await;
    let theirs = x.log.group().get().unwrap();
    let node = BasicNode::new(&s.addr);
    x.raft().add_learner(2, node, true).await.unwrap();
    stored(dir.path(), &theirs).await;
    assert_eq!(s.log.group().get(), Some(theirs));
    s.reopen().await;
    assert_eq!(s.log.group().get(), Some(theirs), "a log makes it count");

    // One that cannot be deleted stops the start: it would count later.
    let dir = tempfile::tempdir().unwrap();
    let s = Server::start(2, dir.path(), default_policy()).await;
    std::fs::create_dir(group_file(dir.path())).unwrap();
    let stays = s.refused().await;
    assert!(matches!(stays, OpenError::Io(_)), "{stays:?}");
}

// req: RFT-003 (the state and its index survive a restart)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_single_server_survives_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = single(dir.path()).await;
    s.log.write(eval_write("e1")).await.unwrap();
    let (index, _) = s.log.write(eval_write("e2")).await.unwrap();
    let bytes = s.state();
    s.reopen().await;
    s.raft()
        .wait(Some(WAIT))
        .state(ServerState::Leader, "it leads again")
        .await
        .unwrap();
    assert_eq!((s.index(), s.state() == bytes), (index, true));
    let (next, _) = s.log.write(eval_write("e3")).await.unwrap();
    assert!(next > index);
}

// req: FSM-2 (a server task that ends while the server is not stopping
// halts the log; closing the events ends the streams, as in `LocalLog`)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_server_task_that_ends_halts_the_log() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    let broker = s.log.events().unwrap();
    let mut sub = broker.subscribe(0);
    s.log.close_events();
    let next = tokio::time::timeout(WAIT, sub.next()).await;
    assert!(matches!(next, Ok(None)), "{next:?}");
    s.log.write(eval_write("e1")).await.unwrap();

    // A task that ends on stop halts nothing.
    let stop = CancellationToken::new();
    stop.cancel();
    Arc::clone(&s.log)
        .halt_when_done("the outbox loop", tokio::spawn(async {}), stop)
        .await;
    s.log.write(eval_write("e2")).await.unwrap();

    let stop = CancellationToken::new();
    Arc::clone(&s.log)
        .halt_when_done("the outbox loop", tokio::spawn(async {}), stop)
        .await;
    s.log.halt("a later reason");
    let halted = tokio::time::timeout(WAIT, s.log.halted()).await.unwrap();
    assert_eq!(halted, "the outbox loop ended");
    let refused = s.log.write(eval_write("e3")).await;
    assert_eq!(refused, Err(LogError::Halted(halted)));
}

// req: RFT-003 (a writer waiting on a server that shuts down is answered)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn waiters_resolve_when_the_raft_shuts_down() {
    let dirs = dirs();
    let servers = group(&dirs, default_policy()).await;
    let l = leader(&servers, &[0, 1, 2]).await;
    for i in [(l + 1) % 3, (l + 2) % 3] {
        servers[i].stop().await;
    }
    let proposed = servers[l].raft().metrics().borrow().last_log_index;
    let log = Arc::clone(&servers[l].log);
    let pending = tokio::spawn(async move { log.write(eval_write("never")).await });
    servers[l]
        .raft()
        .wait(Some(WAIT))
        .metrics(|m| m.last_log_index > proposed, "the write is proposed")
        .await
        .unwrap();
    servers[l].stop().await;
    let answered = tokio::time::timeout(WAIT, pending).await.unwrap().unwrap();
    assert!(answered.is_err(), "{answered:?}");
    assert!(servers[l].log.write(eval_write("later")).await.is_err());
}

// req: RFT-003 (03 §3: the leadership watch follows Raft)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leadership_follows_raft() {
    let dirs = dirs();
    let mut servers = group(&dirs, default_policy()).await;
    let l = leader(&servers, &[0, 1, 2]).await;
    let term = *tokio::time::timeout(WAIT, servers[l].leadership.wait_for(Option::is_some))
        .await
        .unwrap()
        .unwrap();
    let term = term.unwrap();
    for i in [(l + 1) % 3, (l + 2) % 3] {
        assert_eq!(*servers[i].leadership.borrow_and_update(), None);
    }
    // A write moves the metrics, not leadership: no watch changes.
    servers[l].leadership.borrow_and_update();
    servers[l].log.write(eval_write("e1")).await.unwrap();
    settle(&servers, &[0, 1, 2]).await;
    for s in &servers {
        assert!(!s.leadership.has_changed().unwrap(), "node {}", s.node);
    }
    servers[l].stop().await;
    tokio::time::timeout(WAIT, servers[l].leadership.wait_for(Option::is_none))
        .await
        .unwrap()
        .unwrap();
    let rest = [(l + 1) % 3, (l + 2) % 3];
    let next = leader(&servers, &rest).await;
    let later = *tokio::time::timeout(
        WAIT,
        servers[next]
            .leadership
            .wait_for(|t| t.is_some_and(|t| t > term)),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(later > Some(term));
}

// req: FSM-2 (Q31: an outbox write that fails halts the log)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_outbox_failure_halts_the_log() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    // An entry of a kind no server knows halts the machine; the leader's
    // next write fails with the halt.
    s.raft()
        .client_write(Entry {
            kind: 250,
            ignore_unknown: false,
            now: 0,
            proposer: None,
            payload: Vec::new(),
        })
        .await
        .unwrap();
    let stop = CancellationToken::new();
    let looped = tokio::spawn(Arc::clone(&s.log).run_outbox(stop));
    s.handle.with(|l| {
        l.requeue_deployment_writes(DeploymentWrites {
            evals: vec![Arc::new(eval("e1"))],
            ..Default::default()
        });
    });
    let ended = tokio::time::timeout(WAIT, looped).await.unwrap().unwrap();
    let Err(failed @ LogError::Halted(_)) = ended else {
        panic!("{ended:?}");
    };
    // The log halts with the failed write's error, as `LocalLog` does.
    let reason = failed.to_string();
    assert!(reason.contains("unknown log entry kind 250"), "{reason}");
    let refused = s.log.write(eval_write("e2")).await;
    assert_eq!(refused, Err(LogError::Halted(reason.clone())));
    let restore = s
        .log
        .restore(Box::new(std::io::Cursor::new(captured())))
        .await;
    assert!(
        matches!(restore, Err(RestoreError::Log(LogError::Halted(ref r))) if *r == reason),
        "{restore:?}"
    );
}

/// A server of [`single`] whose leader leads and whose outbox is written.
struct Leading {
    s: Server,
    sup: Supervisor,
    outbox: tokio::task::JoinHandle<Result<(), LogError>>,
    _dir: tempfile::TempDir,
}

async fn leading() -> Leading {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    let sup = Supervisor::new("test");
    drop(sup.spawn({
        let (handle, reader) = (s.handle.clone(), s.log.reader());
        let (leadership, sup) = (s.leadership.clone(), sup.child("leader"));
        move |_| ronin_server::run(handle, reader, leadership, sup)
    }));
    let outbox = tokio::spawn(Arc::clone(&s.log).run_outbox(sup.token()));
    until("the leader leads", || s.handle.read(Leader::is_leader)).await;
    Leading {
        s,
        sup,
        outbox,
        _dir: dir,
    }
}

async fn until(what: &str, done: impl Fn() -> bool) {
    let looked = async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(WAIT, looked).await.expect(what);
}

/// A job of `count` allocations that name a task of 1 MiB each.
fn wide_job(id: &str, count: i64) -> Write {
    let task = Task {
        name: "t".repeat(1 << 20),
        driver: "docker".into(),
        resources: Some(Box::new(Resources {
            cpu: 1,
            memory_mb: 1,
            ..Default::default()
        })),
        ..Default::default()
    };
    Write::Register {
        job: Box::new(Job {
            id: id.into(),
            namespace: "default".into(),
            r#type: "service".into(),
            priority: 50,
            datacenters: Some(vec!["dc1".into()]),
            task_groups: Some(vec![TaskGroup {
                name: "g".into(),
                count,
                tasks: Some(vec![task]),
                ..Default::default()
            }]),
            ..Default::default()
        }),
        eval_id: Some(format!("eval-{id}")),
        submission: Submission::Discarded,
    }
}

fn ready_node() -> Write {
    Write::UpsertNode(Box::new(Node {
        id: "n1".into(),
        name: "n1".into(),
        status: "ready".into(),
        scheduling_eligibility: "eligible".into(),
        node_pool: "default".into(),
        datacenter: "dc1".into(),
        drivers: Some(IndexMap::from([(
            "docker".to_string(),
            Some(DriverInfo {
                detected: true,
                healthy: true,
                ..Default::default()
            }),
        )])),
        node_resources: Some(Box::new(NodeResources {
            cpu: NodeCpuResources {
                cpu_shares: 4000,
                ..Default::default()
            },
            memory: NodeMemoryResources { memory_mb: 4096 },
            disk: NodeDiskResources { disk_mb: 100_000 },
            ..Default::default()
        })),
        ..Default::default()
    }))
}

/// Counts what the workers submit.
#[derive(Debug)]
struct Counted {
    to: LeaderHandle,
    plans: Mutex<Vec<String>>,
}

impl PlanSink for Counted {
    fn submit(&self, plan: PlanRequest) -> BoxFuture<'_, Result<(PlanResult, u64), ProcessError>> {
        self.plans.lock().unwrap().push(plan.eval_id.clone());
        self.to.submit(plan)
    }

    fn write_evals<'a>(
        &'a self,
        token: &'a str,
        writes: EvalWrites,
    ) -> BoxFuture<'a, Result<u64, ProcessError>> {
        PlanSink::write_evals(&self.to, token, writes)
    }
}

/// A worker for `l`, and what it submits.
fn workers(l: &Leading) -> (Arc<Counted>, WorkerPool) {
    let (log, clock) = (&l.s.log, &l.s.clock);
    let sink = Arc::new(Counted {
        to: l.s.handle.clone(),
        plans: Mutex::default(),
    });
    let processor = SchedulerProcessor::new(
        sink.clone(),
        log.reader(),
        Arc::new(SeqIdGen::default()),
        clock.clone(),
        Arc::new(SeededRng::new(1)),
        "global".into(),
    );
    let pool = WorkerPool::start(
        &WorkerConfig {
            num_schedulers: 1,
            ..WorkerConfig::default()
        },
        WorkerDeps {
            source: Arc::new(l.s.handle.clone()),
            processor: Arc::new(processor),
            reader: log.reader(),
            clock: clock.clone(),
            ids: Arc::new(SeqIdGen::default()),
        },
        l.sup.child("workers"),
    );
    (sink, pool)
}

// req: RFT-002, STS-4 (raft liveness Q5: a plan over the limit does not halt
// the log. Its evaluation is delivered again after 1 s and 20 s, then ends as
// failed; the next job is placed)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_plan_that_is_too_large_fails_its_evaluation() {
    let l = leading().await;
    let (log, clock) = (Arc::clone(&l.s.log), Arc::clone(&l.s.clock));
    let (sink, _workers) = workers(&l);
    log.write(ready_node()).await.unwrap();
    let start = l.s.now();
    log.write(wide_job("large", 20)).await.unwrap();
    let status = |id: &str| {
        let state = log.reader().snapshot();
        state.eval(id).map(|e| e.status.clone()).unwrap()
    };
    let ended = async {
        while status("eval-large") != "failed" {
            // The node stays ready.
            l.s.handle.with(|l| l.node_heartbeat("n1"));
            clock.advance(Duration::from_millis(500));
            tokio::time::sleep(Duration::from_millis(20)).await;
            assert!(!l.outbox.is_finished(), "the log halted");
        }
    };
    tokio::time::timeout(WAIT, ended).await.expect("it fails");
    let took = Duration::from_nanos(u64::try_from(l.s.now() - start).unwrap());
    assert!(took >= Duration::from_secs(21), "{took:?}");
    assert_eq!(*sink.plans.lock().unwrap(), ["eval-large"; 3]);
    let state = log.reader().snapshot();
    assert_eq!(state.allocs_by_job("default", "large").count(), 0);

    log.write(wide_job("small", 1)).await.unwrap();
    let placed = async {
        while status("eval-small") != "complete" {
            clock.advance(Duration::from_millis(500));
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    tokio::time::timeout(WAIT, placed)
        .await
        .expect("it is placed");
    let state = log.reader().snapshot();
    assert_eq!(state.allocs_by_job("default", "small").count(), 1);
    l.sup.shutdown(&*clock, WAIT).await.unwrap();
    assert_eq!(l.outbox.await.unwrap(), Ok(()));
}

// req: RFT-002, STS-4 (what one node reports of one allocation, as much as an
// entry holds, does not keep the job's allocations from being stopped)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_large_report_does_not_keep_a_job_from_being_stopped() {
    let l = leading().await;
    let (log, clock) = (Arc::clone(&l.s.log), Arc::clone(&l.s.clock));
    let (sink, _workers) = workers(&l);
    log.write(ready_node()).await.unwrap();
    let Write::Register { mut job, .. } = wide_job("web", 2) else {
        panic!("not a job");
    };
    let groups = job.task_groups.iter_mut().flatten();
    groups
        .flat_map(|g| g.tasks.iter_mut().flatten())
        .for_each(|t| t.name = "t".into());
    let placed = Write::Register {
        job,
        eval_id: Some("placed".into()),
        submission: Submission::Discarded,
    };
    log.write(placed).await.unwrap();
    let ends = async |id: &str| {
        let ended = async {
            loop {
                let status = log.reader().snapshot().eval(id).unwrap().status.clone();
                if status != "pending" {
                    return status;
                }
                l.s.handle.with(|l| l.node_heartbeat("n1"));
                clock.advance(Duration::from_millis(500));
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        tokio::time::timeout(WAIT, ended).await.expect("it ends")
    };
    assert_eq!(ends("placed").await, "complete");
    let allocs = || {
        let state = log.reader().snapshot();
        let of_job = state.allocs_by_job("default", "web").cloned();
        of_job.collect::<Vec<_>>()
    };
    let large = allocs()[0].id.clone();
    let event = TaskEvent {
        message: "m".repeat(MAX_ENTRY - 1024),
        ..Default::default()
    };
    let state = TaskState {
        events: Some(vec![event]),
        ..Default::default()
    };
    let report = Write::ClientUpdates {
        node_id: "n1".into(),
        updates: vec![ClientUpdate {
            id: large.clone(),
            client_status: "running".into(),
            task_states: Some(IndexMap::from([("t".to_owned(), Some(state))])),
            ..Default::default()
        }],
        seed: "seed".into(),
        derived: true,
        progress: true,
        away: true,
    };
    log.write(report).await.unwrap();
    let stop = Write::Deregister {
        namespace: "default".into(),
        job_id: "web".into(),
        purge: false,
        eval_id: "stopped".into(),
    };
    log.write(stop).await.unwrap();
    assert_eq!(ends("stopped").await, "complete");
    assert_eq!(*sink.plans.lock().unwrap(), ["placed", "stopped"]);
    let stopped = allocs();
    assert_eq!(stopped.len(), 2);
    assert!(stopped.iter().all(|a| a.desired_status == "stop"));
    let reported = stopped.iter().find(|a| a.id == large).unwrap();
    let states = reported.task_states.as_ref().unwrap();
    let events = states["t"].as_ref().unwrap().events.as_ref().unwrap();
    assert_eq!(events[0].message.len(), MAX_ENTRY - 1024);
}

// req: RFT-002, STS-4 (raft liveness Q5: a worker's evaluation write over the
// limit is dropped, and its writer told; the log goes on)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_evaluation_write_that_is_too_large_is_dropped() {
    let l = leading().await;
    l.s.log.write(eval_write("e1")).await.unwrap();
    let delivery = l.s.handle.dequeue(&["service"], Duration::ZERO).await;
    let token = delivery.unwrap().token;
    let write = |description: String| {
        let update = Evaluation {
            status: "complete".into(),
            status_description: description,
            ..eval("e1")
        };
        let writes = EvalWrites {
            update: Some(update),
            create: Vec::new(),
        };
        tokio::time::timeout(WAIT, l.s.handle.write_evals(&token, writes))
    };
    let refused = write("x".repeat(MAX_ENTRY)).await.expect("answered");
    assert_eq!(refused, Err(Refused::Dropped));
    write(String::new()).await.expect("answered").unwrap();
    let state = l.s.log.reader().snapshot();
    assert_eq!(state.eval("e1").unwrap().status, "complete");
}

// req: RFT-002, STS-4 (raft liveness Q5: periodic jobs due at the same minute
// that are over the limit together are all launched; the log goes on)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn launches_over_the_limit_together_are_all_written() {
    let l = leading().await;
    let ids: Vec<String> = (0..9).map(|i| format!("p{i}")).collect();
    for id in &ids {
        let Write::Register { mut job, .. } = wide_job(id, 1) else {
            panic!("not a job");
        };
        job.r#type = "batch".into();
        job.meta = Some(IndexMap::from([("m".to_owned(), "m".repeat(1 << 20))]));
        job.periodic = Some(Box::new(PeriodicConfig {
            enabled: true,
            // Once a year, 200 s after the clock's start.
            spec: "20 8 15 1 *".into(),
            spec_type: "cron".into(),
            ..Default::default()
        }));
        let write = Write::Register {
            job,
            eval_id: None,
            submission: Submission::Discarded,
        };
        l.s.log.write(write).await.unwrap();
    }
    l.s.clock.advance(Duration::from_secs(300));
    let state = || l.s.log.reader().snapshot();
    let children = |s: &ronin_state::Snapshot| -> Vec<String> {
        let launched = s.jobs().filter(|j| !j.parent_id.is_empty());
        launched.map(|j| j.parent_id.clone()).collect()
    };
    until("every job is launched", || {
        assert!(!l.outbox.is_finished(), "the log halted");
        // The timer may have begun its sleep only after the clock moved.
        l.s.clock.advance(Duration::from_secs(1));
        children(&state()).len() == ids.len()
    })
    .await;
    assert_eq!(children(&state()), ids);
    assert_eq!(state().evals().count(), ids.len());
    l.s.log.write(eval_write("later")).await.unwrap();
}

// req: RFT-002, STS-4 (request limits plan, Task 3: a periodic job that just
// fits the log has children that do not; its launches are skipped, a forced one
// is refused, and the log and the schedule go on)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_launch_that_is_too_large_is_skipped() {
    let l = leading().await;
    // In a child it stands three times, in the job twice.
    let id = "p".repeat(1000);
    let write = |pad: usize| {
        let Write::Register { mut job, .. } = wide_job(&id, 1) else {
            panic!("not a job");
        };
        job.r#type = "batch".into();
        job.meta = Some(IndexMap::from([("m".to_owned(), "m".repeat(pad))]));
        job.periodic = Some(Box::new(PeriodicConfig {
            enabled: true,
            spec: "* * * * *".into(),
            spec_type: "cron".into(),
            prohibit_overlap: true,
            ..Default::default()
        }));
        Write::Register {
            job,
            eval_id: None,
            submission: Submission::Discarded,
        }
    };
    let half = MAX_ENTRY / 2;
    let len = frame_len(&encode(&write(half), l.s.now(), None).unwrap()).unwrap();
    l.s.log.write(write(half + MAX_ENTRY - len)).await.unwrap();

    let next = || {
        let of = |leader: &ronin_server::Leader| leader.periodic().next_launch("default", &id);
        l.s.handle.read(of).unwrap()
    };
    for _ in 0..2 {
        let due = next();
        until("the launch is due", || {
            l.s.clock.advance(Duration::from_secs(1));
            next() > due
        })
        .await;
    }
    let state = l.s.log.reader().snapshot();
    let forced = l.s.handle.with(|leader| {
        l.s.clock.advance(Duration::from_secs(1));
        leader.force_periodic(&state, "default", &id).unwrap()
    });
    let write_forced = Write::Forced {
        launch: forced.clone(),
        eval_id: "forced".into(),
    };
    let refused = l.s.log.write(write_forced).await;
    assert!(matches!(refused, Err(LogError::TooLarge(_))), "{refused:?}");
    l.s.handle.with(|leader| leader.abandon_launch(&forced));

    // A smaller one is launched at its next time: none that was skipped counts
    // as running.
    l.s.log.write(write(1)).await.unwrap();
    until("it is launched", || {
        assert!(!l.outbox.is_finished(), "the log halted");
        l.s.clock.advance(Duration::from_secs(1));
        l.s.log.reader().snapshot().children("default", &id).count() == 1
    })
    .await;
}

// req: RFT-002, STS-4 (raft liveness Q5: a collection over the limit is
// written in parts; the log goes on)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_collection_over_the_limit_is_written_in_parts() {
    let l = leading().await;
    // Long IDs: as many bytes as some 330,000 evaluations have.
    let pad = "x".repeat(800);
    let evals: Vec<_> = (0..25_000)
        .map(|i| {
            Arc::new(Evaluation {
                status: "complete".into(),
                ..eval(&format!("{i:05}{pad}"))
            })
        })
        .collect();
    for some in evals.chunks(5_000) {
        let write = Write::Evaluations(some.to_vec());
        l.s.log.write(write).await.unwrap();
    }
    let state = || l.s.log.reader().snapshot();
    assert_eq!(state().evals().count(), evals.len());
    assert!(l.s.handle.with(|leader| leader.force_gc(&state())));
    until("everything is deleted", || {
        assert!(!l.outbox.is_finished(), "the log halted");
        state().evals().count() == 0
    })
    .await;
    l.s.log.write(eval_write("later")).await.unwrap();
}

// req: RFT-002, STS-4 (raft liveness Q5: a tick of deployments over the limit is
// written in parts; the log goes on)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deployments_over_the_limit_are_written_in_parts() {
    let l = leading().await;
    // Long IDs: as many bytes as the reports of some 200,000 allocations have.
    let pad = "x".repeat(800);
    let at = l.s.clock.now();
    let report = |i| ronin_server::AllocHealth {
        alloc_id: format!("{i:05}{pad}"),
        healthy: true,
        at,
    };
    let writes = DeploymentWrites {
        alloc_health: (0..20_000).map(report).collect(),
        evals: vec![Arc::new(eval("o1"))],
        ..Default::default()
    };
    let before = l.s.log.reader().snapshot().index();
    l.s.handle
        .with(|leader| leader.requeue_deployment_writes(writes));
    until("the last part is written", || {
        assert!(!l.outbox.is_finished(), "the log halted");
        l.s.log.reader().snapshot().eval("o1").is_some()
    })
    .await;
    let (index, _) = l.s.log.write(eval_write("later")).await.unwrap();
    assert_eq!(index, before + 5);
}

// req: RFT-002, STS-4 (raft liveness Q5: a drain over the limit is written in
// parts; the log goes on)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_drain_over_the_limit_is_written_in_parts() {
    use ronin_structs::{Allocation, DrainSpec};
    let l = leading().await;
    let write = async |w| l.s.log.write(w).await.unwrap();
    write(Write::UpsertNode(Box::new(Node {
        id: "n1".into(),
        status: "ready".into(),
        ..Default::default()
    })))
    .await;
    // Long IDs: as many bytes as the marks of some 450,000 allocations have.
    let pad = "x".repeat(3_200);
    let allocs: Vec<_> = (0..5_300)
        .map(|i| Allocation {
            id: format!("{i:05}{pad}"),
            namespace: "default".into(),
            job_id: "web".into(),
            node_id: "n1".into(),
            desired_status: "run".into(),
            client_status: "running".into(),
            ..Default::default()
        })
        .collect();
    for some in allocs.chunks(2_650) {
        let plan = PlanResult {
            committed: PlanRequest {
                upsert: IndexMap::from([("n1".to_owned(), some.to_vec())]),
                ..Default::default()
            },
            ..Default::default()
        };
        let ticket = ronin_server::applier::PlanQueue::default().ticket();
        write(Write::Plan(ticket, plan)).await;
    }
    write(Write::NodeDrain {
        node_id: "n1".into(),
        strategy: Some(DrainSpec {
            deadline: -1,
            ..Default::default()
        }),
        mark_eligible: false,
        meta: None,
        seed: None,
    })
    .await;
    until("every allocation is marked", || {
        assert!(!l.outbox.is_finished(), "the log halted");
        let state = l.s.log.reader().snapshot();
        assert_eq!(state.allocs().count(), allocs.len());
        let marked = |a: &Arc<Allocation>| a.desired_transition.migrate == Some(true);
        state.allocs().all(marked)
    })
    .await;
    write(eval_write("later")).await;
}

// req: FSM-2, RFT-002 (raft liveness Q5: any other outbox write over the
// limit still halts the log)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn another_outbox_write_that_is_too_large_halts_the_log() {
    let l = leading().await;
    let Write::Deployments(large) = write_of(MAX_ENTRY + 1, l.s.now()) else {
        panic!("not a deployment write");
    };
    l.s.handle
        .with(|leader| leader.requeue_deployment_writes(large));
    let ended = tokio::time::timeout(WAIT, l.outbox).await.unwrap();
    let refused = l.s.log.write(eval_write("e1")).await;
    let why = "the write is too large for the Raft log (16777217 bytes, at most 16777216)";
    assert_eq!(refused, Err(LogError::Halted(why.into())));
    assert_eq!(ended.unwrap(), Err(LogError::TooLarge(MAX_ENTRY + 1)));
}

// req: RFT-003 (03 §3: a server leads only once it applied the entries
// before its term, so the leader starts from every committed write)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leadership_waits_for_the_committed_entries() {
    use kiyome_raft::log_store::RedbLogStore;
    use kiyome_raft::openraft::storage::RaftLogStorage;
    for snapshot in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut s = single(dir.path()).await;
        if snapshot {
            // The reopened server starts with an entry of its term applied.
            s.log.write(eval_write("e")).await.unwrap();
            take_snapshot(&s).await;
        }
        // Enough entries that applying them takes a while.
        for i in 0..100 {
            s.log.write(eval_write(&format!("e{i}"))).await.unwrap();
        }
        let (index, _) = s.log.write(register()).await.unwrap();
        s.stop().await;
        // Without a stored commit, the reopened server applies its log only
        // once it leads again, in its old term.
        let path = dir.path().join("server/raft.db");
        let open = || std::future::ready(RedbLogStore::<TypeConfig>::open(&path));
        let mut store = once_closed(open).await;
        store.save_committed(None).await.unwrap();
        drop(store);
        s.reopen().await;
        let reader = s.log.reader();
        tokio::time::timeout(WAIT, s.leadership.wait_for(Option::is_some))
            .await
            .unwrap()
            .unwrap();
        let state = reader.snapshot();
        assert_eq!(state.index(), index, "snapshot: {snapshot}");
        assert!(state.job("default", "web").is_some());
    }
}

// req: FSM-2 (a halted machine halts the log, and refuses a write before
// it is proposed)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_halted_machine_halts_the_log() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    // Waiting already: the halt wakes it.
    let mut waiting = Box::pin(s.log.halted());
    let early = tokio::time::timeout(Duration::from_millis(50), &mut waiting).await;
    assert!(early.is_err(), "not halted yet");
    s.raft()
        .client_write(Entry {
            kind: 250,
            ignore_unknown: false,
            now: 0,
            proposer: None,
            payload: Vec::new(),
        })
        .await
        .unwrap();
    let reason = tokio::time::timeout(WAIT, waiting).await.unwrap();
    assert!(reason.contains("unknown log entry kind 250"), "{reason}");
    let proposed = s.raft().metrics().borrow().last_log_index;
    let refused = s.log.write(eval_write("e1")).await;
    assert_eq!(refused, Err(LogError::Halted(reason)));
    assert_eq!(s.raft().metrics().borrow().last_log_index, proposed);
}

// req: FSM-2 (a Raft that stops on a storage error halts the log with
// that error, so the agent's exit names the cause)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_storage_error_halts_the_log_with_its_cause() {
    let dir = tempfile::tempdir().unwrap();
    let s = Server::start(1, dir.path(), (2, 2)).await;
    s.raft()
        .wait(Some(WAIT))
        .state(ServerState::Leader, "the single server leads")
        .await
        .unwrap();
    // The next snapshot cannot be kept: openraft stops. One may be on its way
    // already, so the directory goes in one step.
    let snapshots = dir.path().join("server/snapshots");
    std::fs::rename(&snapshots, dir.path().join("gone")).unwrap();
    std::fs::write(&snapshots, b"x").unwrap();
    let mut halted = Box::pin(s.log.halted());
    let mut early = None;
    for i in 0..20 {
        if let Ok(reason) = tokio::time::timeout(Duration::from_millis(1), &mut halted).await {
            early = Some(reason);
            break;
        }
        let write = tokio::time::timeout(WAIT, s.log.write(eval_write(&format!("e{i}"))));
        if write.await.expect("the write is answered").is_err() {
            break;
        }
    }
    let reason = match early {
        Some(reason) => reason,
        None => tokio::time::timeout(WAIT, halted).await.unwrap(),
    };
    assert!(
        reason.starts_with("raft: ") && reason.contains("snapshot"),
        "{reason}"
    );
}

/// The clock of a leader: once armed, it panics when asked for the time.
#[derive(Debug, Default)]
struct NoTime(AtomicBool);

impl Clock for NoTime {
    fn now(&self) -> jiff::Timestamp {
        assert!(!self.0.load(Ordering::SeqCst), "no time");
        jiff::Timestamp::UNIX_EPOCH
    }

    fn monotonic(&self) -> Duration {
        Duration::ZERO
    }

    fn sleep(&self, _: Duration) -> Sleep {
        Box::pin(std::future::pending())
    }
}

// req: FSM-2, RFT-002 (raft hardening Q1: openraft goes on after a panic while
// an entry is applied; the log halts, and the write that waits is answered)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_panic_in_an_apply_halts_the_log() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = single(dir.path()).await;
    let leads = s.leadership.wait_for(Option::is_some);
    drop(tokio::time::timeout(WAIT, leads).await.unwrap().unwrap());
    let ids = Arc::new(SeqIdGen::default());
    let clock = Arc::new(NoTime::default());
    let env = Env::new(clock.clone(), Arc::new(SeededRng::new(9)), ids);
    let state = s.log.reader().snapshot();
    s.handle.with(|leader| {
        *leader = Leader::new(LeaderConfig::default(), &env);
        leader.establish(&state);
    });
    clock.0.store(true, Ordering::SeqCst);
    // The leader looks at the time once this is committed.
    let waits = Evaluation {
        wait_until: ronin_structs::go::GoTime::from_unix(1, 0),
        ..eval("e1")
    };
    let write = s.log.write(Write::Deployments(DeploymentWrites {
        evals: vec![Arc::new(waits)],
        ..Default::default()
    }));
    let answer = tokio::time::timeout(WAIT, write).await;
    let reason = "raft: the apply panicked".to_owned();
    assert_eq!(answer, Ok(Err(LogError::Halted(reason.clone()))));
    let halted = tokio::time::timeout(WAIT, s.log.halted()).await;
    assert_eq!(halted, Ok(reason));
}

// req: FSM-2, SNAP-002 (raft hardening Q1: openraft never hears of a panic
// while a snapshot is built; the log halts, also after later entries)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_panic_in_a_snapshot_halts_the_log() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = single(dir.path()).await;
    s.log.write(eval_write("e1")).await.unwrap();
    // The numbers of the snapshots go on above this one, and overflow.
    for ext in ["snap", "json.unreadable"] {
        let file = format!("server/snapshots/{}.{ext}", u64::MAX - 1);
        std::fs::write(dir.path().join(file), b"x").unwrap();
    }
    s.reopen().await;
    let leads = s.leadership.wait_for(Option::is_some);
    drop(tokio::time::timeout(WAIT, leads).await.unwrap().unwrap());
    s.raft().trigger().snapshot().await.unwrap();
    let reason = "raft: the snapshot build panicked".to_owned();
    let halted = tokio::time::timeout(WAIT, s.log.halted()).await;
    assert_eq!(halted, Ok(reason.clone()));
    let skipped = Entry {
        kind: 250,
        ignore_unknown: true,
        now: 0,
        proposer: None,
        payload: Vec::new(),
    };
    s.raft().client_write(skipped).await.unwrap();
    let refused = s.log.write(eval_write("e2")).await;
    assert_eq!(refused, Err(LogError::Halted(reason)));
}

// --- Restores (raft restore plan Q2 to Q4) ---

/// Has `s` take a snapshot of all it applied, and waits until it is stored.
async fn take_snapshot(s: &Server) {
    let last = s.raft().metrics().borrow().last_log_index.unwrap();
    s.raft().trigger().snapshot().await.unwrap();
    s.raft()
        .wait(Some(WAIT))
        .metrics(
            |m| m.snapshot.is_some_and(|id| id.index >= last),
            "a snapshot",
        )
        .await
        .unwrap();
}

/// The log store of the stopped server over `dir`.
async fn log_store(dir: &Path) -> RedbLogStore<TypeConfig> {
    let path = dir.join("server/raft.db");
    once_closed(|| std::future::ready(RedbLogStore::open(&path))).await
}

// req: SNAP-001, RFT-003 (raft restore Q2, Q3: a restore is an entry that
// names the archive, which is kept as it was sent)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restore_is_a_log_entry() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    s.log.write(eval_write("before")).await.unwrap();
    // What follows the gzip stream belongs to it.
    let sent = [captured(), b"more".to_vec()].concat();
    let restored = s.log.restore(Box::new(Cursor::new(sent.clone()))).await;
    let index = restored.unwrap();
    assert_eq!(index, 47);
    let state = s.log.reader().snapshot();
    assert!(state.eval("before").is_none(), "the archive's state");
    assert_eq!(state.table_index(Table::Jobs), 44);
    let follows = state.autopilot_config().unwrap().create_index;
    assert_eq!(follows, index);
    assert_eq!(restores(dir.path()), [name_of(&sent)]);
    let file = dir.path().join("server/restores").join(name_of(&sent));
    assert_eq!(std::fs::read(file).unwrap(), sent);
    assert!(
        !dir.path()
            .join("server/snapshots")
            .read_dir()
            .unwrap()
            .any(|_| true)
    );

    s.stop().await;
    let entries = log_store(dir.path()).await.try_get_log_entries(..).await;
    let entries: Vec<_> = entries
        .unwrap()
        .into_iter()
        .filter_map(|e| match e.payload {
            EntryPayload::Normal(e) => Some(e),
            _ => None,
        })
        .collect();
    let kinds: Vec<_> = entries.iter().map(|e| e.kind).collect();
    // Deployment writes, the restore; nothing follows it.
    assert_eq!(kinds, [10, RESTORE_KIND]);
    assert!(!entries[1].ignore_unknown);
    let id: ArchiveId = kiyome_codec::from_slice(&entries[1].payload).unwrap();
    assert_eq!(id, id_of(&sent));
}

// req: SNAP-001 (raft restore Q5: a server that joins needs the archives of
// the entries it gets from the log: one is named until its entry is purged)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_archive_is_named_until_its_entry_is_purged() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    put_archive(dir.path(), &captured());
    let entry = restore_entry(&captured());
    let at = s.raft().client_write(entry).await.unwrap().log_id.index;
    s.raft().trigger().snapshot().await.unwrap();
    s.raft()
        .wait(Some(WAIT))
        .metrics(
            |m| m.snapshot.is_some_and(|id| id.index >= at),
            "a snapshot",
        )
        .await
        .unwrap();
    for (upto, named) in [(at - 1, vec![id_of(&captured())]), (at, vec![])] {
        s.raft().trigger().purge_log(upto).await.unwrap();
        s.raft()
            .wait(Some(WAIT))
            .metrics(|m| m.purged.is_some_and(|id| id.index == upto), "purged")
            .await
            .unwrap();
        assert_eq!(s.log.named_archives(), named);
    }
}

// req: SNAP-001, RFT-003 (raft restore, Review Focus: the entry is in the log
// when the server stops, and applied only after its start)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restore_not_applied_yet_is_applied_after_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = single(dir.path()).await;
    s.log.write(eval_write("before")).await.unwrap();
    // It starts from here, before the restore.
    take_snapshot(&s).await;
    s.log
        .restore(Box::new(Cursor::new(captured())))
        .await
        .unwrap();
    s.log.write(eval_write("after")).await.unwrap();
    let ran_on = (s.index(), s.state());
    s.stop().await;
    // It does not know either that the entries are committed.
    let mut store = log_store(dir.path()).await;
    store.save_committed(None).await.unwrap();
    drop(store);
    s.reopen().await;
    tokio::time::timeout(WAIT, s.leadership.wait_for(Option::is_some))
        .await
        .unwrap()
        .unwrap();
    assert_eq!((s.index(), s.state() == ran_on.1), (ran_on.0, true));
    assert_eq!(s.log.reader().snapshot().table_index(Table::Jobs), 44);
}

// req: SNAP-001 (raft restore Q3: what no entry names goes when the log
// opens, and only then; an archive only once a snapshot is stored)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn opening_the_log_deletes_unnamed_archives() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = restored_without_trailing_logs(dir.path()).await;
    let kept = name_of(&captured());
    let server = dir.path().join("server/restores");
    let strays = [name_of(b"other"), format!("{:032x}.tmp", 7)];
    // Names ronin gives no file here.
    let operators = ["backup.snap", "backup.tmp"];
    for name in strays.iter().map(String::as_str).chain(operators) {
        std::fs::write(server.join(name), b"x").unwrap();
    }
    let bytes = s.state();
    s.reopen().await;
    let [snap, tmp] = operators;
    let mut archives = [&kept, &strays[0], snap, tmp];
    archives.sort_unstable();
    assert_eq!(restores(dir.path()), archives);
    s.raft()
        .wait(Some(WAIT))
        .state(ServerState::Leader, "it leads again")
        .await
        .unwrap();

    purge(&s).await;
    assert_eq!(restores(dir.path()), archives);
    s.reopen().await;
    assert_eq!(restores(dir.path()), operators);
    assert_eq!(s.state(), bytes);
}

/// A leading single server that restored [`captured`] and keeps no entry in
/// its log once a snapshot covers it.
async fn restored_without_trailing_logs(dir: &Path) -> Server {
    let s = Server::start(1, dir, (1000, 0)).await;
    s.raft()
        .wait(Some(WAIT))
        .state(ServerState::Leader, "the single server leads")
        .await
        .unwrap();
    s.log
        .restore(Box::new(Cursor::new(captured())))
        .await
        .unwrap();
    s
}

/// Has `s` take a snapshot, and waits until the log it covers is purged.
async fn purge(s: &Server) {
    let last = s.raft().metrics().borrow().last_log_index.unwrap();
    take_snapshot(s).await;
    s.raft()
        .wait(Some(WAIT))
        .metrics(|m| m.purged.is_some_and(|p| p.index >= last), "a purge")
        .await
        .unwrap();
}

/// What a refused start of the server over `dir` says about its archives.
fn keep_archives(dir: &Path) -> String {
    format!(
        "If this was the only server of its group, first copy {} elsewhere: ",
        dir.join("server/restores").display()
    )
}

// req: RFT-002, SNAP-001 (raft restore Q3: until the next snapshot a restored
// state is only in its archive, so a server that lost its log says to keep it)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lost_log_does_not_cost_the_archive() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    s.log
        .restore(Box::new(Cursor::new(captured())))
        .await
        .unwrap();
    s.stop().await;
    std::fs::remove_file(dir.path().join("server/raft.db")).unwrap();
    for _ in 0..2 {
        let why = s.refused().await;
        assert!(matches!(why, OpenError::LostLog(..)), "{why:?}");
        assert_eq!(restores(dir.path()), [name_of(&captured())]);
        let why = why.to_string();
        let (keep, delete) = (why.find(&keep_archives(dir.path())), why.find("delete"));
        assert!(keep.is_some() && keep < delete, "{why}");
        // Such a file stays, too.
        let which = "the archive of the last restore, or of one that failed, which";
        assert!(why.contains(which), "{why}");
        assert!(!why.contains("server/snapshots"), "{why}");
    }
}

// req: RFT-002, SNAP-001 (raft restore Q3: a log that was never initialized
// may be one that was lost; only what an upload left goes, also at the starts
// after it, until a snapshot is stored)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_log_never_initialized_keeps_its_archives() {
    for empty in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let mut s = single(dir.path()).await;
        s.log
            .restore(Box::new(Cursor::new(captured())))
            .await
            .unwrap();
        s.stop().await;
        let db = dir.path().join("server/raft.db");
        std::fs::remove_file(&db).unwrap();
        if empty {
            drop(RedbLogStore::<TypeConfig>::open(&db).unwrap());
        } else {
            std::fs::remove_file(group_file(dir.path())).unwrap();
        }
        let left = dir.path().join("server/restores");
        std::fs::write(left.join(format!("{:032x}.tmp", 7)), b"x").unwrap();
        for _ in 0..2 {
            s.reopen().await;
            assert!(
                s.log
                    .reader()
                    .snapshot()
                    .job("default", "capture")
                    .is_none()
            );
            assert_eq!(restores(dir.path()), [name_of(&captured())], "{empty}");
        }
    }
}

// req: RFT-003, SNAP-001 (raft restore Q3: a start that is refused deletes
// nothing, not even an archive no entry names any more)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lost_snapshot_does_not_cost_the_archive() {
    let dir = tempfile::tempdir().unwrap();
    let s = restored_without_trailing_logs(dir.path()).await;
    purge(&s).await;
    s.stop().await;
    std::fs::remove_dir_all(dir.path().join("server/snapshots")).unwrap();
    for _ in 0..2 {
        let why = s.refused().await;
        assert!(matches!(why, OpenError::LostSnapshot(..)), "{why:?}");
        assert_eq!(restores(dir.path()), [name_of(&captured())]);
        let why = why.to_string();
        assert!(why.contains(&keep_archives(dir.path())), "{why}");
        assert!(!why.contains(".damaged"), "{why}");
    }
    let file = dir
        .path()
        .join("server/restores")
        .join(name_of(&captured()));
    let aside = file.with_extension("damaged");
    std::fs::rename(file, aside).unwrap();
    let why = s.refused().await.to_string();
    // It may be whole, and the last copy of the state.
    let keep = format!(
        "{}a `<hash>.damaged` file in it whose SHA-256 is its name is the archive: rename it back \
         to `<hash>.snap` for a ronin version that reads it. Any other `.damaged` file is \
         damaged. Put the lost ",
        keep_archives(dir.path())
    );
    assert!(why.contains(&keep), "{why}");
}

// req: FSM-2, SNAP-001 (a log that halts while an archive arrives does not
// restore it; once halted it does not wait for an upload it refuses)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_halted_log_restores_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    let bytes = s.state();
    let (mut upload, archive) = UnixStream::pair().unwrap();
    let arriving = tokio::spawn({
        let log = Arc::clone(&s.log);
        async move { log.restore(Box::new(archive)).await }
    });
    until("the archive arrives", || !restores(dir.path()).is_empty()).await;
    s.log.halt("stop");
    upload.write_all(&captured()).unwrap();
    drop(upload);
    let halted = "the log halted: stop";
    assert_eq!(arriving.await.unwrap().unwrap_err().to_string(), halted);
    assert_eq!(s.state(), bytes);

    let (_upload, archive) = UnixStream::pair().unwrap();
    let refused = tokio::time::timeout(Duration::from_secs(2), s.log.restore(Box::new(archive)));
    let refused = refused.await.expect("no wait").unwrap_err();
    assert_eq!(refused.to_string(), halted);
}

/// An upload whose reader panics.
struct Panics;

impl std::io::Read for Panics {
    fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
        panic!("a test's upload")
    }
}

// req: SNAP-001 (a decoding that panics fails its restore, and no other)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restore_that_panics_fails_alone() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    let failed = s.log.restore(Box::new(Panics)).await.unwrap_err();
    assert_eq!(
        failed.to_string(),
        "the log halted: the snapshot decoding panicked"
    );
    let next = s.log.restore(Box::new(Cursor::new(captured()))).await;
    assert_eq!(next.unwrap(), 47);
}

// req: SNAP-001 (the recorded `restore-*` errors of `snapshot.toml`, whose
// texts ronin-http makes from these)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bad_archive_leaves_no_file_and_no_entry() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    s.log.write(eval_write("e1")).await.unwrap();
    let last = || s.raft().metrics().borrow().last_log_index;
    let before = (last(), s.index());
    let file = |name: &str| {
        let files = concat!(env!("CARGO_MANIFEST_DIR"), "/../../fixtures/api/files/");
        std::fs::read(format!("{files}{name}")).unwrap()
    };
    for (bad, why) in [
        (Vec::new(), "snapshot archive: gzip: "),
        (b"garbage".to_vec(), "snapshot archive: gzip: "),
        (
            b"this is not a snapshot archive, only text".to_vec(),
            "snapshot archive: gzip: ",
        ),
        (file("not-tar.gz"), "snapshot archive: tar: "),
        (
            file("bad-sum.snap"),
            "snapshot state.bin does not match its SHA-256 checksum",
        ),
        (file("no-sums.snap"), "snapshot archive has no SHA256SUMS"),
    ] {
        let refused = s.log.restore(Box::new(Cursor::new(bad))).await.unwrap_err();
        assert!(matches!(refused, RestoreError::Archive(_)), "{refused:?}");
        assert!(refused.to_string().starts_with(why), "{refused}");
        assert_eq!((last(), s.index()), before, "{why}");
        assert_eq!(restores(dir.path()), [""; 0], "{why}");
    }
    assert!(s.log.reader().snapshot().eval("e1").is_some());
    // The next one is restored.
    let good = s.log.restore(Box::new(Cursor::new(captured()))).await;
    assert_eq!(good.unwrap(), 47);
}

// req: RFT-002, SNAP-001 (raft restore Q7: neither a write nor the leader's
// outbox waits while an archive arrives or is decoded)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writes_go_on_while_an_archive_arrives() {
    let l = leading().await;
    let (mut upload, archive) = UnixStream::pair().unwrap();
    let restore = tokio::spawn({
        let log = Arc::clone(&l.s.log);
        async move { log.restore(Box::new(archive)).await }
    });
    let sent = captured();
    upload.write_all(&sent[..sent.len() / 2]).unwrap();
    let restores = l.s.dir.join("server/restores");
    until("the archive arrives", || {
        restores.read_dir().unwrap().next().is_some()
    })
    .await;
    let write = tokio::time::timeout(WAIT, l.s.log.write(eval_write("e1"))).await;
    write.expect("no wait").unwrap();
    l.s.handle.with(|l| {
        l.requeue_deployment_writes(DeploymentWrites {
            evals: vec![Arc::new(eval("o1"))],
            ..Default::default()
        });
    });
    let reader = l.s.log.reader();
    until("the outbox is written", || {
        reader.snapshot().eval("o1").is_some()
    })
    .await;
    assert!(!restore.is_finished());
    upload.write_all(&sent[sent.len() / 2..]).unwrap();
    drop(upload);
    restore.await.unwrap().unwrap();
    assert!(reader.snapshot().eval("o1").is_none());
    l.sup.shutdown(&*l.s.clock, WAIT).await.unwrap();
    assert_eq!(l.outbox.await.unwrap(), Ok(()));
}

// req: SNAP-001, RFT-002 (a caller that goes away stops no restore)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restore_outlives_its_caller() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    let (mut upload, archive) = UnixStream::pair().unwrap();
    let restore = s.log.restore(Box::new(archive));
    let started = tokio::time::timeout(Duration::from_millis(10), restore).await;
    assert!(started.is_err(), "it waits for the archive");
    upload.write_all(&captured()).unwrap();
    drop(upload);
    let reader = s.log.reader();
    until("the restore", || reader.snapshot().index() == 47).await;
    let state = reader.snapshot();
    assert_eq!(state.autopilot_config().unwrap().create_index, 47);
}
