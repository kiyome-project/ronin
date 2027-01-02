//! The Raft log on three servers over the RPC listener on loopback: what
//! they replicate, and snapshots (spec 05 §1, §2; RFT-002, RFT-003).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use kiyome_core::{Clock, Env, Sleep};
use kiyome_raft::durable;
use kiyome_raft::log_store::RedbLogStore;
use kiyome_raft::network::{
    self, Envelope, MAX_FRAME, Request, StreamNetworkFactory, frame_len, read_frame, write_frame,
};
use kiyome_raft::openraft::network::{RPCOption, RaftNetwork, RaftNetworkFactory};
use kiyome_raft::openraft::raft::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, VoteRequest,
};
use kiyome_raft::openraft::storage::{RaftLogStorage, RaftStateMachine, Snapshot, SnapshotMeta};
use kiyome_raft::openraft::{
    BasicNode, CommittedLeaderId, Entry as RaftEntry, EntryPayload, LogId, OptionalSend, Raft,
    RaftMetrics, ServerState, StorageError, StoredMembership, Vote,
};
use kiyome_rpc::{Reply, Router};
use kiyome_testkit::{FakeClock, SeededRng, SeqIdGen};
use ronin_fsm::archive::ArchiveError;
use ronin_fsm::{ArchiveStateError, Limits};
use ronin_rpc::{GROUP_LEN, METHOD_STAGE, RpcConnector};
use ronin_server::commit::{Applied, CommitError, VarOp, Write};
use ronin_server::deployments::DeploymentWrites;
use ronin_server::log::{Log, LogError};
use ronin_server::raft::log::{LEADER_WAIT, MAX_ENTRY, QUORUM_LOST};
use ronin_server::raft::{
    ArchiveBuf, Entry, Machine, RaftLog, RaftLogConfig, TypeConfig, Waiters, encode,
};
use ronin_server::snapshot::RestoreError;
use ronin_server::variables::new_lock;
use ronin_server::{Leader, LeaderConfig};
use ronin_state::{StateReader, StateStore};
use ronin_structs::autopilot::AutopilotConfig;
use ronin_structs::variable::Items;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, watch};
use tokio::task::{JoinHandle, JoinSet};
use tokio_util::sync::CancellationToken;

mod support;

use support::whole::{autopilot_write, variable_write};
use support::{
    ArchiveMethods, SPREAD, Server, Serving, WAIT, ask, assert_identical, bind_again, captured,
    default_policy, deps, dialler, dirs, eval, eval_write, first_entry, group, id_of, install_as,
    leader, log_id, name_of, once_closed, own_listener, put_archive, restore_entry, restores,
    serve, settle, single, write_of,
};

fn refused_variable() -> Write {
    Write::SetVariable {
        namespace: "default".into(),
        path: "p".into(),
        items: Items::default(),
        cas: Some(7),
        op: VarOp::Set { lock: None },
    }
}

// req: RFT-002 (a follower's RPC listener notes each AppendEntries of its
// leader: its last contact is never older than a few heartbeats)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_notes_its_leaders_contact() {
    let dirs = dirs();
    let servers = group(&dirs, default_policy()).await;
    let l = leader(&servers, &[0, 1, 2]).await;
    let f = (l + 1) % 3;
    for _ in 0..5 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        let since = servers[f].log.heard().since().unwrap();
        assert!(since < Duration::from_millis(250), "{since:?}");
    }
}

// req: RFT-002 (neither a Vote nor an AppendEntries or a snapshot chunk of an
// older vote is a leader's contact)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_an_accepted_request_is_a_leaders_contact() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    ask(&s.addr).await.expect("a vote reply");
    let mut client = StreamNetworkFactory::<TypeConfig, _>::new(RpcConnector::default())
        .new_client(1, &BasicNode::new(&s.addr))
        .await;
    let request = AppendEntriesRequest {
        vote: Vote::new_committed(0, 9),
        prev_log_id: None,
        entries: Vec::new(),
        leader_commit: None,
    };
    let answered = client.append_entries(request, RPCOption::new(WAIT)).await;
    assert!(
        matches!(answered, Ok(AppendEntriesResponse::HigherVote(_))),
        "{answered:?}"
    );
    let vote = Vote::new_committed(0, 9);
    let chunk = InstallSnapshotRequest {
        vote,
        meta: SnapshotMeta::default(),
        offset: 0,
        data: Vec::new(),
        done: false,
    };
    let answered = client.install_snapshot(chunk, RPCOption::new(WAIT)).await;
    assert!(answered.unwrap().vote > vote);
    assert_eq!(s.log.heard().since(), None);
}

// req: RFT-002, RFT-003 (every server applies the same writes over the RPC
// listener; a follower sends the writer to the leader)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_servers_apply_the_same_writes() {
    let dirs = dirs();
    let servers = group(&dirs, default_policy()).await;
    let l = leader(&servers, &[0, 1, 2]).await;
    for i in 0..20 {
        servers[l]
            .log
            .write(eval_write(&format!("e{i}")))
            .await
            .unwrap();
    }
    settle(&servers, &[0, 1, 2]).await;
    assert_identical(&servers, &[0, 1, 2]);
    assert!(servers[0].log.reader().snapshot().eval("e19").is_some());

    let follower = (l + 1) % 3;
    let refused = servers[follower].log.write(eval_write("f")).await;
    assert_eq!(refused, Err(LogError::NotLeader(servers[l].addr.clone())));

    // An outbox write a follower is refused does not halt its log.
    let looped =
        tokio::spawn(Arc::clone(&servers[follower].log).run_outbox(CancellationToken::new()));
    servers[follower].handle.with(|l| {
        l.requeue_deployment_writes(DeploymentWrites {
            evals: vec![Arc::new(eval("f"))],
            ..Default::default()
        });
    });
    // Once the loop took the write, it is refused at once: a halt would
    // end the loop.
    tokio::time::timeout(WAIT, async {
        while servers[follower].handle.with(|l| {
            let writes = l.take_deployment_writes();
            let waiting = !writes.is_empty();
            l.requeue_deployment_writes(writes);
            waiting
        }) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let ended = tokio::time::timeout(Duration::from_millis(300), looped).await;
    assert!(ended.is_err(), "the loop goes on: {ended:?}");
    let refused = servers[follower].log.write(eval_write("f")).await;
    assert!(
        matches!(refused, Err(LogError::NotLeader(_))),
        "{refused:?}"
    );
}

/// Sends node 2 `s` `entry` of leader 9 at `index`, after `before`, and
/// commits them; it applies them.
async fn commit_as(s: &Server, before: Vec<RaftEntry<TypeConfig>>, index: u64, entry: Entry) {
    let mut entries = before;
    let prev = index - u64::try_from(entries.len()).unwrap();
    entries.push(RaftEntry {
        log_id: log_id(index),
        payload: EntryPayload::Normal(entry),
    });
    let request = AppendEntriesRequest {
        vote: Vote::new_committed(1, 9),
        prev_log_id: prev.checked_sub(1).map(log_id),
        entries,
        leader_commit: Some(log_id(index)),
    };
    let mut client = dialler((&s.addr, 2), None).await;
    let sent = client.append_entries(request, RPCOption::new(WAIT)).await;
    assert!(
        matches!(sent, Ok(AppendEntriesResponse::Success)),
        "{sent:?}"
    );
    s.raft()
        .wait(Some(WAIT))
        .applied_index(Some(index), "the entry is applied")
        .await
        .unwrap();
}

// req: RFT-002, FSM-1 (a refused write answers its writer and changes no
// server)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_refused_write_leaves_every_server_identical() {
    let dirs = dirs();
    let servers = group(&dirs, default_policy()).await;
    let l = leader(&servers, &[0, 1, 2]).await;
    let (index, _) = servers[l].log.write(eval_write("e1")).await.unwrap();
    let refused = servers[l].log.write(refused_variable()).await;
    assert!(
        matches!(refused, Err(LogError::Commit(CommitError::Variable(_)))),
        "{refused:?}"
    );
    settle(&servers, &[0, 1, 2]).await;
    assert_identical(&servers, &[0, 1, 2]);
    assert_eq!(servers[0].index(), index);
}

// req: FSM-1 (followers store the leader's time, not their own)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn followers_store_the_leaders_time() {
    let dirs = dirs();
    let servers = group(&dirs, default_policy()).await;
    let l = leader(&servers, &[0, 1, 2]).await;
    servers[l].log.write(eval_write("e1")).await.unwrap();
    settle(&servers, &[0, 1, 2]).await;
    let now = servers[l].now();
    for s in &servers {
        let stored = s.log.reader().snapshot().eval("e1").unwrap().clone();
        assert_eq!(stored.create_time, now, "node {}", s.node);
    }
}

// req: RFT-003, STS-3 (a server behind a purged log catches up by snapshot,
// at the leader's index)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lagging_server_installs_a_snapshot() {
    let dirs = dirs();
    let mut servers = group(&dirs, (4, 0)).await;
    let l = leader(&servers, &[0, 1, 2]).await;
    let lag = (l + 1) % 3;
    let running = [l, (l + 2) % 3];
    servers[lag].stop().await;
    let behind = servers[lag].raft().metrics().borrow().last_log_index;
    for i in 0..20 {
        servers[l]
            .log
            .write(eval_write(&format!("e{i}")))
            .await
            .unwrap();
    }
    servers[l]
        .raft()
        .wait(Some(WAIT))
        .metrics(
            |m| m.purged.map(|p| p.index) > behind,
            "the leader purges what the stopped server lacks",
        )
        .await
        .unwrap();
    settle(&servers, &running).await;

    servers[lag].reopen().await;
    servers[l].log.write(eval_write("last")).await.unwrap();
    settle(&servers, &[0, 1, 2]).await;
    let installed = servers[lag].raft().metrics().borrow().snapshot;
    assert!(installed.map(|s| s.index) > behind, "{installed:?}");
    assert_identical(&servers, &[0, 1, 2]);
    assert!(servers[lag].log.reader().snapshot().eval("last").is_some());
}

/// Writes what only a Raft snapshot keeps, then evaluations until `s`, which
/// leads, purged its log past those writes; its autopilot configuration.
async fn write_and_purge(s: &Server) -> AutopilotConfig {
    s.log.write(autopilot_write(7)).await.unwrap();
    s.log.write(variable_write("free", false)).await.unwrap();
    s.log.write(variable_write("held", true)).await.unwrap();
    let written = s.raft().metrics().borrow().last_log_index;
    for i in 0..10 {
        s.log.write(eval_write(&format!("p{i}"))).await.unwrap();
    }
    let purged = |m: &RaftMetrics<_, _>| m.purged.map(|p| p.index) > written;
    s.raft()
        .wait(Some(WAIT))
        .metrics(purged, "the leader purges those writes")
        .await
        .unwrap();
    let config = **s.log.reader().snapshot().autopilot_config().unwrap();
    assert_eq!(config.max_trailing_logs, 7);
    assert!(config.modify_index > config.create_index, "{config:?}");
    config
}

// req: RFT-003, FSM-3 (raft restore Task 6: also what is in no operator's
// save survives a restart whose log no longer has it)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_raft_snapshot_keeps_the_autopilot_configuration() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = Server::start(1, dir.path(), (4, 0)).await;
    leader(std::slice::from_ref(&s), &[0]).await;
    let config = write_and_purge(&s).await;
    let before = s.state();
    s.reopen().await;
    leader(std::slice::from_ref(&s), &[0]).await;
    let state = s.log.reader().snapshot();
    assert_eq!(state.autopilot_config().map(|c| **c), Some(config));
    assert_eq!(s.state(), before);
}

// req: RFT-003, FSM-3 (raft restore Task 6: the same on a follower that got
// the leader's snapshot; the servers' states are the same as a whole)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_that_installs_a_snapshot_has_the_autopilot_configuration() {
    let dirs = dirs();
    let mut servers = group(&dirs, (4, 0)).await;
    let l = leader(&servers, &[0, 1, 2]).await;
    let lag = (l + 1) % 3;
    servers[lag].stop().await;
    let config = write_and_purge(&servers[l]).await;
    servers[lag].reopen().await;
    settle(&servers, &[0, 1, 2]).await;
    let state = servers[lag].log.reader().snapshot();
    assert_eq!(state.autopilot_config().map(|c| **c), Some(config));
    assert_identical(&servers, &[0, 1, 2]);
}

// req: SNAP-001, RFT-003 (request limits Q7: the limits a server has for the
// archives of clients do not count for a leader's snapshot, nor for its own)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_snapshot_over_the_limits_of_a_client_is_read() {
    let dirs = dirs();
    let mut servers = group(&dirs, (4, 0)).await;
    let l = leader(&servers, &[0, 1, 2]).await;
    let lag = (l + 1) % 3;
    let running = [l, (l + 2) % 3];
    servers[lag].stop().await;
    let behind = servers[lag].raft().metrics().borrow().last_log_index;
    for i in 0..20 {
        servers[l]
            .log
            .write(eval_write(&format!("e{i}")))
            .await
            .unwrap();
    }
    servers[l]
        .raft()
        .wait(Some(WAIT))
        .metrics(
            |m| m.purged.map(|p| p.index) > behind,
            "the leader purges what the stopped server lacks",
        )
        .await
        .unwrap();
    settle(&servers, &running).await;

    servers[lag].limits = Limits {
        state_bin: 0,
        small_member: 0,
    };
    servers[lag].reopen().await;
    settle(&servers, &[0, 1, 2]).await;
    assert!(servers[lag].log.reader().snapshot().eval("e19").is_some());

    // It opens again from what it got.
    servers[lag].reopen().await;
    settle(&servers, &[0, 1, 2]).await;
    assert_identical(&servers, &[0, 1, 2]);
}

/// Node 2 applies `entry` of leader 9, then gets a snapshot it cannot read
/// and stops. It opens again over the same directory, takes a good one, and
/// goes on with the entry after it.
async fn a_failed_install_leaves_what_opens(entry: Entry) {
    let dir = tempfile::tempdir().unwrap();
    let mut s = Server::start(2, dir.path(), default_policy()).await;
    commit_as(&s, vec![first_entry()], 1, entry).await;
    let failed = install_as(&s.addr, None, b"x".to_vec()).await;
    assert!(failed.is_err(), "{failed:?}");

    s.reopen().await;
    install_as(&s.addr, None, captured()).await.unwrap();
    let after = encode(&eval_write("after"), 0, None).unwrap();
    commit_as(&s, vec![], 11, after).await;
    let state = s.log.reader().snapshot();
    assert!(state.eval("after").is_some());
    assert_eq!(state.index(), 111, "the snapshot's base counts");
}

// req: RFT-003 (raft safety Q11: the log is purged only once the snapshot
// that covers it is stored)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_install_leaves_a_directory_that_opens() {
    let write = encode(&eval_write("e1"), 0, None).unwrap();
    a_failed_install_leaves_what_opens(write).await;
}

// req: RFT-003, FSM-2 (raft safety Q11: an entry that cannot be applied
// halts the machine; the failed install after it purges nothing either)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_apply_failing_before_an_install_leaves_a_directory_that_opens() {
    let unknown = Entry {
        kind: 250,
        ignore_unknown: false,
        now: 0,
        proposer: None,
        payload: Vec::new(),
    };
    a_failed_install_leaves_what_opens(unknown).await;
}

// req: RFT-003, FSM-2 (raft safety Q11: a snapshot that reads but cannot be
// stored, as on a full disk, replaces the state in memory and halts the
// server; it starts again from its old state)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_snapshot_that_cannot_be_stored_leaves_the_old_state() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = Server::start(2, dir.path(), default_policy()).await;
    let write = encode(&eval_write("e1"), 0, None).unwrap();
    commit_as(&s, vec![first_entry()], 1, write).await;
    let old = s.state();
    let snapshots = dir.path().join("server/snapshots");
    std::fs::remove_dir_all(&snapshots).unwrap();
    std::fs::write(&snapshots, b"x").unwrap();
    install_as(&s.addr, None, captured()).await.unwrap_err();
    assert!(s.log.reader().snapshot().eval("e1").is_none(), "replaced");
    let halted = tokio::time::timeout(WAIT, s.log.halted()).await.unwrap();
    assert!(halted.contains("snapshot"), "{halted}");

    s.stop().await;
    std::fs::remove_file(&snapshots).unwrap();
    s.reopen().await;
    assert!(s.state() == old, "the old state");
    install_as(&s.addr, None, captured()).await.unwrap();
}

// req: SNAP-001, RFT-003 (a restore and its index survive a restart; what
// the snapshot lacks comes with it)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restored_state_survives_a_restart() {
    use ronin_state::Table;
    let dir = tempfile::tempdir().unwrap();
    let mut s = single(dir.path()).await;
    s.log.write(eval_write("before")).await.unwrap();
    let index = s
        .log
        .restore(Box::new(std::io::Cursor::new(captured())))
        .await
        .unwrap();
    assert_eq!(index, 47);
    let state = s.log.reader().snapshot();
    assert!(
        state.eval("before").is_none(),
        "the state is the snapshot's"
    );
    assert_eq!(state.table_index(Table::Jobs), 44);
    assert_eq!(state.autopilot_config().unwrap().create_index, index);
    let (bytes, restored) = (s.state(), s.index());

    s.reopen().await;
    s.raft()
        .wait(Some(WAIT))
        .state(ServerState::Leader, "it leads again")
        .await
        .unwrap();
    assert_eq!((s.index(), s.state() == bytes), (restored, true));
    assert_eq!(s.log.reader().snapshot().table_index(Table::Jobs), 44);
    let (next, _) = s.log.write(eval_write("after")).await.unwrap();
    assert!(next > restored);
}

// req: SNAP-001 (a restore whose archive cannot be kept says so)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restore_that_cannot_be_kept_fails() {
    let dir = tempfile::tempdir().unwrap();
    let s = single(dir.path()).await;
    let restores = dir.path().join("server/restores");
    std::fs::remove_dir_all(&restores).unwrap();
    std::fs::write(&restores, b"x").unwrap();
    let index = s.index();
    let failed = s
        .log
        .restore(Box::new(std::io::Cursor::new(captured())))
        .await;
    assert!(
        matches!(
            &failed,
            Err(RestoreError::Archive(ArchiveStateError::Archive(
                ArchiveError::Io(_)
            )))
        ),
        "{failed:?}"
    );
    assert_eq!(s.index(), index);
}

// --- The signing key (ADR-0018) ---

/// The bytes of the signing key that `s` has.
fn key_of(s: &Server) -> Option<Vec<u8>> {
    let state = s.log.reader().snapshot();
    state.signing_key().map(|key| key.as_bytes().to_vec())
}

// req: ACL-004, RFT-003 (every server has the one key that the leader made,
// also after a change of leader, a restart, and at one that gets a snapshot)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_group_has_one_signing_key() {
    let dirs = dirs();
    let mut servers = group(&dirs, (1000, 0)).await;
    // As in the agent: each looks whether it leads.
    let keep = |s: &Server| {
        let (log, leadership) = (Arc::clone(&s.log), s.leadership.clone());
        tokio::spawn(async move { log.keep_signing_key(leadership).await })
    };
    let keeping: Vec<_> = servers.iter().map(keep).collect();
    let all = async {
        while servers.iter().any(|s| key_of(s).is_none()) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::time::timeout(WAIT, all).await.unwrap();
    let key = key_of(&servers[0]);
    settle(&servers, &[0, 1, 2]).await;
    assert_identical(&servers, &[0, 1, 2]);
    let l = leader(&servers, &[0, 1, 2]).await;
    let index = servers[l].index();

    // The next leader finds it, and writes none.
    servers[l].stop().await;
    let rest = [(l + 1) % 3, (l + 2) % 3];
    let next = leader(&servers, &rest).await;
    let mut leads = servers[next].leadership.clone();
    leads.wait_for(Option::is_some).await.unwrap();
    assert!(servers[next].log.make_signing_key().await);
    assert_eq!(servers[next].index(), index);
    servers[next].log.write(eval_write("e")).await.unwrap();

    // One whose log is purged beyond what this server has.
    let raft = servers[next].raft();
    raft.trigger().snapshot().await.unwrap();
    raft.wait(Some(WAIT))
        .metrics(|m| m.purged == m.last_applied, "purged")
        .await
        .unwrap();
    servers[l].reopen().await;
    servers[next].log.write(eval_write("last")).await.unwrap();
    // The others first: this one led when it stopped.
    let all = [rest[0], rest[1], l];
    settle(&servers, &all).await;
    assert_identical(&servers, &all);
    assert_eq!(key_of(&servers[l]), key);
    for s in &servers {
        s.stop().await;
    }
    // Each ends with its log.
    for kept in keeping {
        tokio::time::timeout(WAIT, kept).await.unwrap().unwrap();
    }
}

// req: ACL-004, RFT-003 (a server that cannot write the key yet is no worse for
// it, and tries again; after a restart it is read from the log)
#[tokio::test]
async fn a_leader_tries_again_to_write_the_signing_key() {
    let dir = tempfile::tempdir().unwrap();
    // Node 2 starts no group by itself.
    let mut s = Server::start(2, dir.path(), default_policy()).await;
    assert!(!s.log.make_signing_key().await);
    let (lead, leadership) = watch::channel(Some(1));
    let log = Arc::clone(&s.log);
    // A paused clock moves on only once nothing runs, no key is being made and
    // no task has work: so the first try has failed when this sleep ends, and
    // the pause after it, which is longer, has not.
    tokio::time::pause();
    let kept = tokio::spawn(async move { log.keep_signing_key(leadership).await });
    tokio::time::sleep(Duration::from_millis(500)).await;
    tokio::time::resume();
    let halted = tokio::time::timeout(Duration::ZERO, s.log.halted()).await;
    assert_eq!((key_of(&s), halted.ok()), (None, None));
    s.raft().initialize(BTreeSet::from([2])).await.unwrap();
    let written = async {
        while key_of(&s).is_none() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::time::timeout(WAIT, written).await.unwrap();
    drop(lead);
    tokio::time::timeout(WAIT, kept).await.unwrap().unwrap();
    let key = key_of(&s);
    s.reopen().await;
    settle(std::slice::from_ref(&s), &[0]).await;
    assert_eq!(key_of(&s), key);
}

// --- Servers that lack a restore's archive (raft restore plan Q5) ---

/// Has `first`, which leads, add `joiner` as a learner, and waits until that
/// one has applied its log.
async fn join(first: &Server, joiner: &Server) {
    let node = BasicNode::new(&joiner.addr);
    let raft = first.raft();
    raft.add_learner(joiner.node, node, true).await.unwrap();
    let last = raft.metrics().borrow().last_log_index;
    let applied = joiner.raft().wait(Some(WAIT));
    applied
        .applied_index_at_least(last, "the learner caught up")
        .await
        .unwrap();
}

// req: SNAP-001, RFT-003 (raft restore Q5, Review Focus: a server that joins
// after a restore has the restored state and what followed, whether the
// restore's entry is still in the log or purged; also after it restarted)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_server_joining_after_a_restore_has_its_state() {
    for purged in [false, true] {
        let dirs = dirs();
        let policy = (1000, if purged { 0 } else { 1000 });
        let first = Server::start(1, dirs[0].path(), policy).await;
        first
            .raft()
            .wait(Some(WAIT))
            .state(ServerState::Leader, "node 1 leads")
            .await
            .unwrap();
        first.serve_archives().await;
        let archive = captured();
        first
            .log
            .restore(Box::new(std::io::Cursor::new(archive.clone())))
            .await
            .unwrap();
        let (last, _) = first.log.write(eval_write("after")).await.unwrap();
        assert_eq!(first.log.named_archives(), [id_of(&archive)]);
        if purged {
            first.raft().trigger().snapshot().await.unwrap();
            first
                .raft()
                .wait(Some(WAIT))
                .metrics(|m| m.purged == m.last_applied, "purged")
                .await
                .unwrap();
            assert_eq!(first.log.named_archives(), []);
        }

        let mut servers = [first, Server::start(2, dirs[1].path(), policy).await];
        join(&servers[0], &servers[1]).await;
        assert_eq!(servers[0].index(), last);
        assert_identical(&servers, &[0, 1]);
        let pulled = restores(dirs[1].path());
        assert_eq!(pulled.is_empty(), purged, "{pulled:?}");
        let named = servers[1].log.named_archives();
        assert_eq!(named, servers[0].log.named_archives());

        servers[1].reopen().await;
        servers[0].log.write(eval_write("again")).await.unwrap();
        let last = servers[0].raft().metrics().borrow().last_log_index;
        servers[1]
            .raft()
            .wait(Some(WAIT))
            .applied_index_at_least(last, "it goes on")
            .await
            .unwrap();
        assert_identical(&servers, &[0, 1]);
        assert_eq!(servers[1].log.named_archives(), named);
    }
}

// req: SNAP-001, RFT-003 (raft restore Q5, Review Focus: a server that can
// never take the archive does not stop the leader's purge, and the snapshot
// then brings it the restored state)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_server_that_never_gets_the_archive_is_caught_up_by_snapshot() {
    let dirs = dirs();
    let servers = group(&dirs, (10, 0)).await;
    settle(&servers, &[0, 1, 2]).await;
    let l = leader(&servers, &[0, 1, 2]).await;
    let without = (l + 1) % 3;
    let archive = captured();
    for i in (0..3).filter(|i| *i != without) {
        put_archive(dirs[i].path(), &archive);
    }
    let raft = servers[l].raft();
    let term = |s: &Server| s.raft().metrics().borrow().current_term;
    let before: Vec<_> = servers.iter().map(term).collect();
    let entry = restore_entry(&archive);
    let id = raft.client_write(entry).await.unwrap().log_id;
    for i in 0..60 {
        let write = eval_write(&format!("e{i}"));
        servers[l].log.write(write).await.unwrap();
    }
    raft.wait(Some(WAIT))
        .metrics(|m| m.purged > Some(id), "the restore is purged")
        .await
        .unwrap();
    settle(&servers, &[0, 1, 2]).await;
    assert_identical(&servers, &[0, 1, 2]);
    assert_eq!(servers.iter().map(term).collect::<Vec<_>>(), before);
    assert_eq!(restores(dirs[without].path()), [""; 0]);
}

// req: SNAP-001, RFT-002 (raft restore Q5: the leader that restored is gone
// with its disk; the one elected, which must hold the archive, hands it on)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_leader_serves_the_archive() {
    let dirs = dirs();
    let servers = group(&dirs, default_policy()).await;
    settle(&servers, &[0, 1, 2]).await;
    let old = leader(&servers, &[0, 1, 2]).await;
    let [with, without] = [(old + 1) % 3, (old + 2) % 3];
    let archive = captured();
    put_archive(dirs[old].path(), &archive);
    put_archive(dirs[with].path(), &archive);
    let raft = servers[old].raft();
    let entry = restore_entry(&archive);
    let id = raft.client_write(entry).await.unwrap().log_id;
    servers[old].stop().await;
    std::fs::remove_dir_all(dirs[old].path()).unwrap();

    assert_eq!(leader(&servers, &[with, without]).await, with);
    let applied = servers[without].raft().metrics().borrow().last_applied;
    assert!(applied.unwrap() < id, "{applied:?}");
    servers[with].serve_archives().await;
    settle(&servers, &[with, without]).await;
    assert_identical(&servers, &[with, without]);
    let applied = servers[without].raft().metrics().borrow().last_applied;
    assert!(applied.unwrap() >= id, "{applied:?}");
    assert_eq!(restores(dirs[without].path()), [name_of(&archive)]);
}

// --- Long transfers and installs (raft liveness plan Q1, Q3) ---

/// A server with the default timers, small snapshot chunks and no log
/// behind its snapshots. Only [`Small::write_and_purge`] takes one: a newer
/// one during a transfer would need a second transfer.
struct Small {
    log: Arc<RaftLog>,
    addr: String,
    serving: Serving,
}

impl Small {
    /// Server `node` over `dir` on `addr`, or on a port of its own for port 0; node 1
    /// bootstraps.
    async fn start(node: u64, dir: &Path, addr: &str) -> Self {
        let timers = RaftLogConfig::default().election_timeout_ms;
        Self::start_with(node, dir, addr, timers).await
    }

    /// As [`Small::start`], with these election timers.
    async fn start_with(node: u64, dir: &Path, addr: &str, election: (u64, u64)) -> Self {
        let listener = if addr.ends_with(":0") {
            own_listener().await
        } else {
            bind_again(addr).await
        };
        let addr = listener.local_addr().unwrap().to_string();
        let clock = Arc::new(FakeClock::new(jiff::Timestamp::UNIX_EPOCH));
        let (log, _) = once_closed(|| {
            let cfg = RaftLogConfig {
                data_dir: dir.to_path_buf(),
                node,
                addr: addr.clone(),
                bootstrap: node == 1,
                trailing_logs: 0,
                snapshot_chunk: 120,
                election_timeout_ms: election,
                ..RaftLogConfig::default()
            };
            RaftLog::open(cfg, deps(node, Limits::DEFAULT, &clock).0)
        })
        .await;
        let serving = serve(listener, &log);
        Self { log, addr, serving }
    }

    async fn stop(self) {
        let (stop, task) = self.serving.lock().unwrap().take().unwrap();
        stop.cancel();
        task.await.unwrap();
        self.log.shutdown().await;
    }

    fn raft(&self) -> &Raft<TypeConfig> {
        self.log.raft()
    }

    /// Writes as the leader, `name` in the evaluations' IDs, then takes a
    /// snapshot, which purges the log up to the last entry; its index.
    async fn write_and_purge(&self, name: &str) -> u64 {
        let mut last = 0;
        for i in 0..20 {
            let write = eval_write(&format!("{name}{i}"));
            (last, _) = self.log.write(write).await.unwrap();
        }
        self.raft().trigger().snapshot().await.unwrap();
        self.raft()
            .wait(Some(WAIT))
            .metrics(
                |m| m.purged.is_some_and(|p| p.index == last) && m.last_log_index == Some(last),
                "purged",
            )
            .await
            .unwrap();
        last
    }
}

/// Servers 1, the leader, and 2, the only voters, with a purged log.
async fn two_voters(dirs: &[tempfile::TempDir; 3]) -> [Small; 2] {
    let one = Small::start(1, dirs[0].path(), "127.0.0.1:0").await;
    let two = Small::start(2, dirs[1].path(), "127.0.0.1:0").await;
    let raft = one.raft();
    raft.wait(Some(WAIT))
        .state(ServerState::Leader, "node 1 leads")
        .await
        .unwrap();
    raft.add_learner(2, BasicNode::new(&two.addr), true)
        .await
        .unwrap();
    raft.change_membership([1, 2], false).await.unwrap();
    one.write_and_purge("a").await;
    [one, two]
}

/// The longest wait of a follower before it calls an election: the leader's
/// lease, then its own timeout.
fn longest_wait(raft: &Raft<TypeConfig>) -> Duration {
    Duration::from_millis(2 * raft.config().election_timeout_max)
}

/// The term and the leader each of `rafts` sees.
fn seen(rafts: &[&Raft<TypeConfig>]) -> Vec<(u64, Option<u64>)> {
    let of = |r: &&Raft<TypeConfig>| {
        let m = r.metrics().borrow().clone();
        (m.current_term, m.current_leader)
    };
    rafts.iter().map(of).collect()
}

/// The offsets of the snapshot chunks a [`link`] carried.
type Chunks = Arc<Mutex<Vec<u64>>>;

/// An address that hands Raft requests on to `to`, each snapshot chunk
/// `delay` late; while nobody listens there it closes them.
async fn link(to: String, delay: Duration) -> (String, Chunks) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let chunks = Chunks::default();
    let carried = Arc::clone(&chunks);
    tokio::spawn(async move {
        loop {
            let (mut from, _) = listener.accept().await.unwrap();
            let (to, carried) = (to.clone(), Arc::clone(&carried));
            tokio::spawn(async move {
                let mut server = TcpStream::connect(to).await?;
                let mut prefix = [0; 1 + GROUP_LEN];
                from.read_exact(&mut prefix).await?;
                let envelope: Envelope<TypeConfig> = read_frame(&mut from).await?;
                if let Request::Snapshot(chunk) = &envelope.request {
                    carried.lock().unwrap().push(chunk.offset);
                    tokio::time::sleep(delay).await;
                }
                server.write_all(&prefix).await?;
                write_frame(&mut server, &envelope).await?;
                tokio::io::copy(&mut server, &mut from).await
            });
        }
    });
    (addr, chunks)
}

/// Asserts that `chunks` are those of one transfer, at least 8, and forgets
/// them.
fn assert_one_transfer(chunks: &Chunks) {
    let sent = std::mem::take(&mut *chunks.lock().unwrap());
    assert!(sent.len() >= 8, "{sent:?}");
    assert!(sent.is_sorted_by(|a, b| a < b), "sent again: {sent:?}");
}

// req: RFT-002, RFT-003 (raft liveness Q1: a snapshot whose transfer takes
// longer than any wait before an election reaches a learner and a voter in
// one transfer, without other writes, and costs no election)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_snapshot_costs_no_election() {
    let dirs = dirs();
    let [one, two] = two_voters(&dirs).await;
    let longest = longest_wait(one.raft());
    let mut three = Small::start(3, dirs[2].path(), "127.0.0.1:0").await;
    // Far below the shortest wait, 3/4 of the longest: a stall costs nothing.
    let (addr, chunks) = link(three.addr.clone(), longest / 4).await;
    let before = seen(&[one.raft()])[0];

    // Server 3 needs the learner's entry too, not only the snapshot: then the
    // leader has the snapshot's answer. A membership change before that drops
    // the answer, and the snapshot is sent again.
    let learner = one.raft().add_learner(3, BasicNode::new(&addr), false);
    let mut last = learner.await.unwrap().log_id.index;
    for voter in [false, true] {
        if voter {
            let voters = one.raft().change_membership([1, 2, 3], false);
            voters.await.unwrap();
            let addr = three.addr.clone();
            three.stop().await;
            last = one.write_and_purge("b").await;
            three = Small::start(3, dirs[2].path(), &addr).await;
        }
        let started = Instant::now();
        three
            .raft()
            .wait(Some(WAIT))
            .metrics(
                |m| m.last_applied.map(|id| id.index) >= Some(last) || m.current_term > before.0,
                "the snapshot or an election",
            )
            .await
            .unwrap();
        let all = [one.raft(), two.raft(), three.raft()];
        assert_eq!(seen(&all), [before; 3], "voter: {voter}");
        assert!(started.elapsed() > longest, "{:?}", started.elapsed());
        assert_one_transfer(&chunks);
    }
    assert!(three.log.reader().snapshot().eval("b0").is_some());
}

// req: RFT-002 (raft liveness Q3: each accepted snapshot chunk is a leader's
// contact)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_snapshot_chunk_counts_as_contact() {
    let dirs = dirs();
    let [one, _two] = two_voters(&dirs).await;
    let delay = longest_wait(one.raft()) / 2;
    let three = Small::start(3, dirs[2].path(), "127.0.0.1:0").await;
    let (addr, chunks) = link(three.addr.clone(), delay).await;
    let node = BasicNode::new(&addr);
    one.raft().add_learner(3, node, false).await.unwrap();
    let mut contacts = Vec::new();
    let sampled = tokio::time::timeout(WAIT, async {
        while three.raft().metrics().borrow().last_applied.is_none() {
            contacts.extend(three.log.heard().since());
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    });
    sampled.await.expect("the snapshot is installed");
    let oldest = contacts.iter().max().expect("a contact before the install");
    assert!(*oldest < 2 * delay, "{oldest:?}");
    assert_one_transfer(&chunks);
}

/// A machine that waits this long before it installs a snapshot.
struct SlowInstall(Machine, Duration);

impl RaftStateMachine<TypeConfig> for SlowInstall {
    type SnapshotBuilder = Machine;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogId<u64>>, StoredMembership<u64, BasicNode>), StorageError<u64>> {
        self.0.applied_state().await
    }

    async fn apply<I>(&mut self, entries: I) -> Result<Vec<()>, StorageError<u64>>
    where
        I: IntoIterator<Item = RaftEntry<TypeConfig>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        self.0.apply(entries).await
    }

    fn get_snapshot_builder(&mut self) -> impl Future<Output = Machine> {
        std::future::ready(self.0.clone())
    }

    async fn begin_receiving_snapshot(&mut self) -> Result<Box<ArchiveBuf>, StorageError<u64>> {
        self.0.begin_receiving_snapshot().await
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta<u64, BasicNode>,
        snapshot: Box<ArchiveBuf>,
    ) -> Result<(), StorageError<u64>> {
        tokio::time::sleep(self.1).await;
        self.0.install_snapshot(meta, snapshot).await
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<Snapshot<TypeConfig>>, StorageError<u64>> {
        self.0.get_current_snapshot().await
    }
}

/// Server 3 again over `dir` on `addr`, as [`RaftLog`] opens it with the
/// configuration of `like`, but with installs that take `install`.
async fn slow_installer(
    dir: &Path,
    addr: &str,
    like: &Raft<TypeConfig>,
    install: Duration,
) -> (Raft<TypeConfig>, StateReader) {
    let dir = dir.join("server");
    let log = once_closed(|| std::future::ready(RedbLogStore::open(dir.join("raft.db")))).await;
    let clock = Arc::new(FakeClock::new(jiff::Timestamp::UNIX_EPOCH));
    let deps = deps(3, Limits::DEFAULT, &clock).0;
    let mut state = StateStore::new();
    ronin_server::node_pools::bootstrap(&mut state);
    let machine = Machine::open(
        dir.join("snapshots"),
        3,
        state,
        Waiters::default(),
        deps.leader,
        watch::channel(None).1,
        deps.events,
    )
    .unwrap();
    let reader = machine.reader();
    let (log, machine) = durable::pair(log, SlowInstall(machine, install))
        .await
        .unwrap();
    let network = StreamNetworkFactory::new(RpcConnector::default());
    let config = Arc::clone(like.config());
    let raft = Raft::new(3, config, network, log, machine).await.unwrap();
    let listener = bind_again(addr).await;
    let served = raft.clone();
    tokio::spawn(async move {
        loop {
            let (mut conn, _) = listener.accept().await.unwrap();
            let raft = served.clone();
            tokio::spawn(async move {
                conn.read_exact(&mut [0; 1 + GROUP_LEN]).await?;
                network::serve(&raft, conn).await
            });
        }
    });
    (raft, reader)
}

// req: RFT-002, RFT-003 (raft liveness Q1: a voter whose install takes longer
// than any wait before an election calls none, with and without entries after
// the snapshot, and the snapshot is sent once)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_long_install_costs_no_election() {
    tokio::join!(long_install(0), long_install(3));
}

/// Lets a voter that lags behind the purged log install the snapshot for
/// longer than any wait before an election, with `later` entries written
/// after the snapshot; asserts that the term and the leader stay.
async fn long_install(later: usize) {
    let dirs = dirs();
    let [one, two] = two_voters(&dirs).await;
    let three = Small::start(3, dirs[2].path(), "127.0.0.1:0").await;
    let behind = three.addr.clone();
    let (addr, chunks) = link(behind.clone(), Duration::ZERO).await;
    let node = BasicNode::new(&addr);
    one.raft().add_learner(3, node, true).await.unwrap();
    let voters = one.raft().change_membership([1, 2, 3], false);
    voters.await.unwrap();
    let last = one.raft().metrics().borrow().last_log_index;
    three
        .raft()
        .wait(Some(WAIT))
        .applied_index_at_least(last, "node 3 has the log")
        .await
        .unwrap();
    three.stop().await;
    let mut last = one.write_and_purge("b").await;
    for i in 0..later {
        let write = eval_write(&format!("later{i}"));
        (last, _) = one.log.write(write).await.unwrap();
    }
    chunks.lock().unwrap().clear();
    let before = seen(&[one.raft()])[0];

    let install = longest_wait(one.raft()) + Duration::from_secs(1);
    let (three, state) = slow_installer(dirs[2].path(), &behind, one.raft(), install).await;
    three
        .wait(Some(WAIT))
        .applied_index_at_least(Some(last), "the snapshot is installed")
        .await
        .unwrap();
    // Longer than any wait before an election.
    tokio::time::sleep(install).await;
    let all = [one.raft(), two.raft(), &three];
    assert_eq!(seen(&all), [before; 3], "{later} later entries");
    assert!(state.snapshot().eval("b0").is_some());
    assert_one_transfer(&chunks);
}

// --- A write whose leader lost its majority or its lead (raft liveness plan Q4) ---

/// What `write` gives, or `None` once `log`'s server lost its majority: the
/// race of the HTTP API.
async fn raced(log: &RaftLog, write: Write) -> Option<Result<(u64, Applied), LogError>> {
    tokio::select! {
        biased;
        answer = log.write(write) => Some(answer),
        () = log.majority_lost() => None,
    }
}

/// Waits until `raft` has an entry after `last`.
async fn proposed(raft: &Raft<TypeConfig>, last: Option<u64>) {
    raft.wait(Some(WAIT))
        .metrics(|m| m.last_log_index > last, "the write is proposed")
        .await
        .unwrap();
}

// req: RFT-002 (raft liveness Q4: a write of a leader with its majority is
// waited for, however long it takes)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_slow_write_with_a_majority_is_waited_for() {
    let dirs = dirs();
    let mut servers = group(&dirs, default_policy()).await;
    let l = leader(&servers, &[0, 1, 2]).await;
    let leads = servers[l].leadership.wait_for(Option::is_some);
    tokio::time::timeout(WAIT, leads).await.unwrap().unwrap();
    // The machine reports the write to the leader's handle, held meanwhile.
    let handle = servers[l].handle.clone();
    let (ready, taken) = tokio::sync::oneshot::channel();
    let hold = std::thread::spawn(move || {
        handle.with(|_| {
            ready.send(()).unwrap();
            std::thread::sleep(QUORUM_LOST + Duration::from_secs(1));
        });
    });
    taken.await.unwrap();
    let started = Instant::now();
    let answer = raced(&servers[l].log, eval_write("slow")).await;
    assert!(matches!(answer, Some(Ok(_))), "{answer:?}");
    assert!(started.elapsed() > QUORUM_LOST, "{:?}", started.elapsed());
    hold.join().unwrap();
}

// req: RFT-002 (raft liveness Q4: a write whose leader steps down and is
// elected again is waited for, and commits)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_survives_a_reelection() {
    let dirs = dirs();
    let [one, two] = two_voters(&dirs).await;
    // A leader refuses votes just after its election.
    tokio::time::sleep(longest_wait(one.raft())).await;
    let before = one.raft().metrics().borrow().clone();
    let (stop, task) = two.serving.lock().unwrap().take().unwrap();
    stop.cancel();
    task.await.unwrap();
    let log = Arc::clone(&one.log);
    let answer = tokio::spawn(async move { raced(&log, eval_write("waiting")).await });
    proposed(one.raft(), before.last_log_index).await;
    let last = LogId::new(CommittedLeaderId::new(8, 9), 1000);
    let asked = VoteRequest::new(Vote::new(9, 9), Some(last));
    let mut client = dialler((&one.addr, 1), None).await;
    let voted = client.vote(asked, RPCOption::new(WAIT)).await.unwrap();
    assert!(voted.vote_granted, "{voted:?}");
    // The other server, reachable again, elects the one with the entry.
    let _serving = serve(bind_again(&two.addr).await, &two.log);
    let answer = tokio::time::timeout(WAIT, answer).await.unwrap().unwrap();
    assert!(matches!(answer, Some(Ok(_))), "{answer:?}");
    let now = one.raft().metrics().borrow().clone();
    assert!(now.current_term > 9, "{now:?}");
    assert!(one.log.reader().snapshot().eval("waiting").is_some());
}

// req: RFT-002 (raft liveness Q4: a server that knows another leader has no
// majority to lose, however long that lasts)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_loses_no_majority() {
    let dirs = dirs();
    let servers = group(&dirs, default_policy()).await;
    let l = leader(&servers, &[0, 1, 2]).await;
    let follower = &servers[(l + 1) % 3];
    let known = follower.raft().wait(Some(WAIT));
    known
        .current_leader(servers[l].node, "it follows")
        .await
        .unwrap();
    let longer = LEADER_WAIT + Duration::from_secs(1);
    let lost = tokio::time::timeout(longer, follower.log.majority_lost()).await;
    assert!(lost.is_err());
}

// req: RFT-002 (raft liveness Q4: while another leader is known a write is
// waited for without a bound; it is answered since that leader's log replaces
// its entry)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_replaced_by_a_new_leader_is_answered() {
    let dirs = dirs();
    let servers = group(&dirs, default_policy()).await;
    let l = leader(&servers, &[0, 1, 2]).await;
    servers[l].log.write(eval_write("before")).await.unwrap();
    settle(&servers, &[0, 1, 2]).await;
    let rest = [(l + 1) % 3, (l + 2) % 3];
    for i in rest {
        servers[i].stop().await;
    }
    let old = &servers[l];
    let before = old.raft().metrics().borrow().clone();
    let log = Arc::clone(&old.log);
    let answer = tokio::spawn(async move { log.write(eval_write("replaced")).await });
    proposed(old.raft(), before.last_log_index).await;
    // What the new leader sends: its own entry in place of the write's.
    let new = &servers[rest[0]];
    let index = before.last_log_index.unwrap() + 1;
    let log_id = LogId::new(CommittedLeaderId::new(9, new.node), index);
    let entry = encode(&eval_write("other"), 0, None).unwrap();
    let request = AppendEntriesRequest {
        vote: Vote::new_committed(9, new.node),
        prev_log_id: before.last_applied,
        entries: vec![RaftEntry {
            log_id,
            payload: EntryPayload::Normal(entry),
        }],
        leader_commit: Some(log_id),
    };
    let mut client = dialler((&old.addr, old.node), None).await;
    let sent = client.append_entries(request, RPCOption::new(WAIT)).await;
    assert!(
        matches!(sent, Ok(AppendEntriesResponse::Success)),
        "{sent:?}"
    );
    let answer = tokio::time::timeout(Duration::from_secs(1), answer).await;
    let answer = answer.expect("the write is answered").unwrap();
    assert_eq!(answer, Err(LogError::NotLeader(new.addr.clone())));
    let applied = old.raft().wait(Some(WAIT));
    applied
        .applied_index(Some(index), "the other entry")
        .await
        .unwrap();
    let state = old.log.reader().snapshot();
    assert!(state.eval("other").is_some());
    assert!(state.eval("replaced").is_none());
}

// req: VAR-001, RFT-002 (a lapse that is proposed when the majority goes commits
// once it is back: a renewal before that is refused)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lapse_proposed_without_a_majority_is_not_renewed() {
    let dirs = dirs();
    let mut servers = group(&dirs, default_policy()).await;
    let l = leader(&servers, &[0, 1, 2]).await;
    let (handle, log) = (servers[l].handle.clone(), Arc::clone(&servers[l].log));
    let state = || log.reader().snapshot();
    handle.with(|h| h.establish(&state()));
    let lock = new_lock("a".into(), Duration::from_secs(10), Duration::from_secs(1));
    let acquire = Write::SetVariable {
        namespace: "default".into(),
        path: "l".into(),
        items: Items::default(),
        cas: None,
        op: VarOp::Acquire(lock),
    };
    log.write(acquire).await.unwrap();
    settle(&servers, &[0, 1, 2]).await;
    for i in [(l + 1) % 3, (l + 2) % 3] {
        servers[i].stop().await;
    }
    let before = servers[l].raft().metrics().borrow().last_log_index;
    servers[l].clock.advance(Duration::from_secs(21));
    handle.with(|h| h.tick_with(&state()));
    let outbox = tokio::spawn(Arc::clone(&log).run_outbox(CancellationToken::new()));
    proposed(servers[l].raft(), before).await;
    handle.with(|h| h.restart_timers(&state()));
    assert!(!handle.with(|h| h.renew_lock("default", "l", "a")));
    servers[(l + 1) % 3].reopen().await;
    let cleared = async {
        while state().variable("default", "l").unwrap().lock.is_some() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::time::timeout(WAIT, cleared).await.unwrap();
    assert!(!outbox.is_finished(), "the log halted");
}

// --- Large entries (raft liveness plan Q5) ---

/// Of each request a [`slow_link`] carried: when it began, its length, and
/// when it had crossed whole, if it did.
type Lengths = Arc<Mutex<Vec<(Instant, usize, Option<Instant>)>>>;

/// An address that hands Raft requests on to `to` as a link does that needs
/// 250 ms for [`MAX_ENTRY`] bytes.
async fn slow_link(to: String) -> (String, Lengths) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let lengths = Lengths::default();
    let carried = Arc::clone(&lengths);
    tokio::spawn(async move {
        loop {
            let (mut from, _) = listener.accept().await.unwrap();
            let (to, carried) = (to.clone(), Arc::clone(&carried));
            tokio::spawn(async move {
                let mut server = TcpStream::connect(to).await?;
                let mut head = [0; 1 + GROUP_LEN + 4];
                from.read_exact(&mut head).await?;
                let len = u32::from_be_bytes(*head.last_chunk().unwrap());
                let at = {
                    let mut carried = carried.lock().unwrap();
                    carried.push((Instant::now(), len as usize, None));
                    carried.len() - 1
                };
                server.write_all(&head).await?;
                let started = tokio::time::Instant::now();
                let (mut left, mut sent) = (len as usize, 0);
                let mut part = vec![0; 1 << 18];
                while left > 0 {
                    let n = from.read(&mut part[..left.min(1 << 18)]).await?;
                    if n == 0 {
                        break;
                    }
                    (left, sent) = (left - n, sent + n);
                    let [done, all] = [sent, MAX_ENTRY].map(|n| u32::try_from(n).unwrap());
                    let due = Duration::from_millis(250) * done / all;
                    tokio::time::sleep_until(started + due).await;
                    server.write_all(&part[..n]).await?;
                }
                // Gone if the test took the list meanwhile.
                if left == 0
                    && let Some(request) = carried.lock().unwrap().get_mut(at)
                {
                    request.2 = Some(Instant::now());
                }
                tokio::io::copy(&mut server, &mut from).await
            });
        }
    });
    (addr, lengths)
}

/// Servers 1, the leader, and 2, the only voters: requests to 2 cross a
/// [`slow_link`], which carried these lengths.
async fn slow_voters(dirs: &[tempfile::TempDir; 3]) -> ([Small; 2], Lengths) {
    // No election while a slow disk takes its time.
    let start =
        |node, i: usize| Small::start_with(node, dirs[i].path(), "127.0.0.1:0", (1000, 2000));
    let one = start(1, 0).await;
    let two = start(2, 1).await;
    let (addr, lengths) = slow_link(two.addr.clone()).await;
    let raft = one.raft();
    raft.wait(Some(WAIT))
        .state(ServerState::Leader, "node 1 leads")
        .await
        .unwrap();
    let node = BasicNode::new(&addr);
    raft.add_learner(2, node, true).await.unwrap();
    raft.change_membership([1, 2], false).await.unwrap();
    ([one, two], lengths)
}

// req: RFT-002 (raft liveness Q5: the largest entry crosses a link that needs
// 250 ms for it: it commits after a few tries at most, and costs no election)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_large_entry_is_replicated() {
    let dirs = dirs();
    let ([one, two], lengths) = slow_voters(&dirs).await;
    let before = seen(&[one.raft()])[0];
    let write = one.log.write(write_of(MAX_ENTRY, 0));
    let written = tokio::time::timeout(WAIT, write).await;
    written.expect("it commits").unwrap();
    let mut sent = std::mem::take(&mut *lengths.lock().unwrap());
    sent.retain(|&(_, len, _)| len > MAX_ENTRY);
    // The leader sends again while the follower writes what has crossed,
    // which a slow disk does for long: what began after the entry first
    // crossed whole is not limited here.
    let whole = sent.iter().filter_map(|&(.., whole)| whole).min();
    let whole = whole.expect("it crossed whole");
    sent.retain(|&(began, ..)| began <= whole);
    // Two here; a slow machine may need more.
    assert!((1..=4).contains(&sent.len()), "{sent:?}");
    assert_eq!(seen(&[one.raft(), two.raft()]), [before; 2]);
}

// req: RFT-002 (raft liveness Q5: large entries that wait together are sent
// one by one: two in one request would never cross in time)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn waiting_large_entries_go_one_by_one() {
    let dirs = dirs();
    let ([one, _two], lengths) = slow_voters(&dirs).await;
    let write = || one.log.write(write_of(MAX_ENTRY, 0));
    let all = async { tokio::try_join!(write(), write(), write()) };
    let written = tokio::time::timeout(WAIT, all).await;
    written.expect("they commit").unwrap();
    let longest = lengths.lock().unwrap().iter().map(|&(_, len, _)| len).max();
    assert!(longest < Some(MAX_ENTRY + 1024), "{longest:?}");
}

// req: RFT-002 (an entry over the limit, which a log from before it can hold,
// reaches a server that joins and commits in the group; so does what follows)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_older_larger_entry_is_replicated() {
    let dirs = dirs();
    let one = Small::start(1, dirs[0].path(), "127.0.0.1:0").await;
    let raft = one.raft();
    raft.wait(Some(WAIT))
        .state(ServerState::Leader, "node 1 leads")
        .await
        .unwrap();
    // Not with `log.write`, which refuses it.
    let large = || encode(&write_of(MAX_ENTRY + (1 << 20), 0), 0, None).unwrap();
    raft.client_write(large()).await.unwrap();
    let two = Small::start(2, dirs[1].path(), "127.0.0.1:0").await;
    let written = tokio::time::timeout(WAIT, async {
        raft.add_learner(2, BasicNode::new(&two.addr), true)
            .await
            .unwrap();
        raft.change_membership([1, 2], false).await.unwrap();
        raft.client_write(large()).await.unwrap();
        one.log.write(eval_write("after")).await.unwrap()
    });
    let (index, _) = written.await.expect("they commit");
    let applied = two.raft().wait(Some(WAIT));
    applied
        .applied_index_at_least(Some(index), "the follower has them")
        .await
        .unwrap();
    assert!(two.log.reader().snapshot().eval("large").is_some());
}

// req: RFT-002 (the RPC listener takes the largest frame kiyome-raft sends)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_listener_takes_the_largest_frame() {
    let dir = tempfile::tempdir().unwrap();
    let s = Server::start(2, dir.path(), default_policy()).await;
    let request = |len| AppendEntriesRequest::<TypeConfig> {
        vote: Vote::new_committed(1, 9),
        prev_log_id: Some(log_id(0)),
        entries: vec![RaftEntry {
            log_id: log_id(1),
            payload: EntryPayload::Normal(Entry {
                kind: 250,
                ignore_unknown: true,
                now: 0,
                proposer: None,
                payload: vec![0; len],
            }),
        }],
        leader_commit: Some(log_id(1)),
    };
    let max = usize::try_from(MAX_FRAME).unwrap();
    let framed = |len| {
        let request = Request::Append(request(len));
        frame_len(&Envelope { target: 2, request }).unwrap()
    };
    let around = framed(max / 2) - max / 2;
    assert_eq!(framed(max - around), max);
    let first = AppendEntriesRequest {
        prev_log_id: None,
        entries: vec![first_entry()],
        ..request(0)
    };
    let mut client = dialler((&s.addr, 2), None).await;
    for rpc in [first, request(max - around)] {
        let sent = client.append_entries(rpc, RPCOption::new(WAIT)).await;
        assert!(
            matches!(sent, Ok(AppendEntriesResponse::Success)),
            "{sent:?}"
        );
    }
    let applied = s.raft().wait(Some(WAIT));
    applied
        .applied_index(Some(1), "the entry is applied")
        .await
        .unwrap();
}

// req: RFT-002 (raft liveness Q5: a leader without writes sends a heartbeat
// every 90 ms, not only with openraft's tick of 450 ms; a follower sends
// nothing)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_idle_leader_sends_its_heartbeats() {
    let dirs = dirs();
    let ([one, two], lengths) = slow_voters(&dirs).await;
    lengths.lock().unwrap().clear();
    tokio::time::sleep(Duration::from_secs(2)).await;
    let sent = lengths.lock().unwrap().len();
    assert!(sent >= 15, "{sent}");
    assert_eq!(two.log.contacts().since(&one.addr), None);
}

// --- Restores on a running group (raft restore plan Q7) ---

/// [`group`] whose servers hand each other archives.
async fn archive_group(dirs: &[tempfile::TempDir; 3]) -> Vec<Server> {
    let servers = group(dirs, default_policy()).await;
    for s in &servers {
        s.serve_archives().await;
    }
    settle(&servers, &[0, 1, 2]).await;
    servers
}

/// The leader among all three `servers`, and the other two.
async fn led(servers: &[Server]) -> (usize, [usize; 2]) {
    let l = leader(servers, &[0, 1, 2]).await;
    (l, [(l + 1) % 3, (l + 2) % 3])
}

/// Restores `archive` through `log` in a task of its own.
fn restoring(log: &Arc<RaftLog>, archive: &[u8]) -> JoinHandle<Result<u64, RestoreError>> {
    let (log, archive) = (Arc::clone(log), archive.to_vec());
    tokio::spawn(async move { log.restore(Box::new(std::io::Cursor::new(archive))).await })
}

fn last_index(s: &Server) -> Option<u64> {
    s.raft().metrics().borrow().last_log_index
}

/// Waits until each of `servers` applied the log's entry `index`.
async fn caught_up(servers: &[Server], index: Option<u64>) {
    for s in servers {
        s.raft()
            .wait(Some(WAIT))
            .applied_index_at_least(index, "the server catches up")
            .await
            .unwrap();
    }
}

fn terms(servers: &[Server]) -> Vec<u64> {
    let term = |s: &Server| s.raft().metrics().borrow().current_term;
    servers.iter().map(term).collect()
}

/// Whether `s` has the job of [`captured`].
fn restored(s: &Server) -> bool {
    s.log
        .reader()
        .snapshot()
        .job("default", "capture")
        .is_some()
}

// req: SNAP-001, RFT-002 (raft restore Q7: while servers write, a restore
// replaces the state on all of them at the same index; a write acknowledged
// after it is on all of them)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writes_around_a_restore_agree_everywhere() {
    let dirs = dirs();
    let servers = archive_group(&dirs).await;
    let (l, _) = led(&servers).await;
    let log = &servers[l].log;
    log.write(eval_write("before")).await.unwrap();
    let before = terms(&servers);
    let done = Arc::new(AtomicBool::new(false));
    let writers: Vec<_> = (0..8)
        .map(|w| {
            let (log, done) = (Arc::clone(log), Arc::clone(&done));
            tokio::spawn(async move {
                let mut acknowledged = Vec::new();
                let mut later = 0;
                while later < 5 {
                    later += usize::from(done.load(Ordering::SeqCst));
                    let id = format!("w{w}-{}", acknowledged.len());
                    let (index, _) = log.write(eval_write(&id)).await.unwrap();
                    acknowledged.push((index, id));
                }
                acknowledged
            })
        })
        .collect();
    let index = restoring(log, &captured()).await.unwrap().unwrap();
    done.store(true, Ordering::SeqCst);
    let mut acknowledged = Vec::new();
    for w in writers {
        acknowledged.extend(w.await.unwrap());
    }
    settle(&servers, &[0, 1, 2]).await;
    assert_identical(&servers, &[0, 1, 2]);
    assert_eq!(terms(&servers), before);
    let state = servers[l].log.reader().snapshot();
    assert!(restored(&servers[l]) && state.eval("before").is_none());
    for (at, id) in &acknowledged {
        assert_eq!(state.eval(id).is_some(), *at > index, "{id} at {at}");
    }
    let after = acknowledged.iter().filter(|(at, _)| *at > index).count();
    assert!(after >= 40, "{after}");
}

/// The log index of the newest Raft snapshot that the server over `dir` stored,
/// and how far its state's index is above that of the log; zeros without one.
fn newest_snapshot(dir: &Path) -> (u64, u64) {
    let files = std::fs::read_dir(dir.join("server/snapshots")).unwrap();
    let metas = files.map(|f| f.unwrap().path());
    let newest = metas.filter(|f| f.extension().is_some_and(|e| e == "json"));
    let Some(newest) = newest.max() else {
        return (0, 0);
    };
    let meta = std::fs::read(newest).unwrap();
    let meta: SnapshotMeta<u64, BasicNode> = serde_json::from_slice(&meta).unwrap();
    let (base, _) = meta.snapshot_id.split_once('-').unwrap();
    (meta.last_log_id.unwrap().index, base.parse().unwrap())
}

// req: SNAP-001, RFT-003 (raft hardening, Task 3: a restore that is applied while
// a server builds a Raft snapshot of the state before it, and purges its log,
// leaves every server with one state, also after its start)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restore_while_a_raft_snapshot_is_built() {
    let dirs = dirs();
    let mut servers = group(&dirs, (5, 5)).await;
    for s in &servers {
        s.serve_archives().await;
    }
    settle(&servers, &[0, 1, 2]).await;
    let (l, _) = led(&servers).await;
    let log = Arc::clone(&servers[l].log);
    let done = CancellationToken::new();
    let writers: Vec<_> = (0..4)
        .map(|w| {
            let (log, done) = (Arc::clone(&log), done.clone());
            tokio::spawn(async move {
                let mut n = 0;
                while !done.is_cancelled() {
                    let id = format!("w{w}-{n}");
                    log.write(eval_write(&id)).await.unwrap();
                    n += 1;
                }
            })
        })
        .collect();
    let (mut rounds, mut beside) = (0, 0);
    while rounds < 3 || beside == 0 {
        assert!(rounds < 20, "no snapshot was built beside a restore");
        rounds += 1;
        // Building this takes long, and the writers have it built again and again.
        let large = write_of(8 << 20, servers[l].now());
        log.write(large).await.unwrap();
        for s in &servers {
            s.raft().trigger().snapshot().await.unwrap();
        }
        let index = restoring(&log, &captured()).await.unwrap().unwrap();
        let (stored, _) = newest_snapshot(dirs[l].path());
        let newer = async |than| {
            let wait = servers[l].raft().wait(Some(WAIT));
            let newer = |m: &RaftMetrics<_, _>| m.snapshot.is_some_and(|id| id.index > than);
            let m = wait.metrics(newer, "a newer snapshot").await.unwrap();
            m.snapshot.unwrap().index
        };
        // Not stored when the restore was applied, but of the state before it.
        let next = newer(stored).await;
        newer(index).await;
        let (_, base) = newest_snapshot(dirs[l].path());
        beside += usize::from(next + base < index);
    }
    done.cancel();
    for w in writers {
        w.await.unwrap();
    }
    drop(log);
    settle(&servers, &[0, 1, 2]).await;
    assert_identical(&servers, &[0, 1, 2]);
    assert!(restored(&servers[l]));
    let state = servers[l].log.reader().snapshot();
    assert!(state.eval("large").is_none(), "of before the restore");
    let (state, last) = (servers[l].state(), last_index(&servers[l]));
    for s in &mut servers {
        s.reopen().await;
        s.serve_archives().await;
    }
    caught_up(&servers, last).await;
    for s in &servers {
        assert_eq!(s.state(), state, "node {}", s.node);
    }
}

// req: SNAP-001, RFT-002 (raft restore, Review Focus: the leader dies with the
// restore's entry on no follower, on one, on two: all servers are restored, or
// none is)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_lost_after_proposing_leaves_all_or_nothing() {
    for followers in 0..=2 {
        let dirs = dirs();
        let mut servers = archive_group(&dirs).await;
        let (l, rest) = led(&servers).await;
        servers[l].log.write(eval_write("before")).await.unwrap();
        settle(&servers, &[0, 1, 2]).await;
        // One whose Raft stopped still takes the archive.
        for &i in &rest[followers..] {
            servers[i].raft().shutdown().await.unwrap();
        }
        let last = last_index(&servers[l]);
        let restore = restoring(&servers[l].log, &captured());
        for &i in [l].iter().chain(&rest[..followers]) {
            proposed(servers[i].raft(), last).await;
        }
        servers[l].stop().await;
        // openraft does not wait for a request on its way, which would bring the
        // entry to a server that is back; until it ended the log's file is open.
        let db = dirs[l].path().join("server/raft.db");
        let open = || std::future::ready(RedbLogStore::<TypeConfig>::open(&db));
        drop(once_closed(open).await);
        let answer = restore.await.unwrap();
        for &i in &rest[followers..] {
            servers[i].reopen().await;
        }
        let new = leader(&servers, &rest).await;
        assert!(followers != 1 || new == rest[0], "the one with the entry");
        servers[new].serve_archives().await;
        servers[l].reopen().await;
        servers[new].log.write(eval_write("after")).await.unwrap();
        // Not `settle`: the old leader leads on in its term until it hears of
        // the new one.
        caught_up(&servers, last_index(&servers[new])).await;
        assert_identical(&servers, &[0, 1, 2]);
        assert_eq!(restored(&servers[l]), followers > 0, "{followers}");
        // Once it is proposed the caller learns that it is restored, or that
        // nobody knows, never that it is not.
        match answer {
            Ok(_) => assert!(followers > 0),
            Err(RestoreError::MajorityLost | RestoreError::Log(LogError::Halted(_))) => {}
            Err(e) => panic!("{e:?}"),
        }
        let state = servers[l].log.reader().snapshot();
        assert_eq!(state.eval("before").is_some(), followers == 0);
        assert!(state.eval("after").is_some());
        for s in servers.iter().filter(|_| followers > 0) {
            let state = s.log.reader().snapshot();
            assert!(state.autopilot_config().is_some(), "{followers}");
            assert!(state.scheduler_config().is_some(), "{followers}");
        }
    }
}

// req: SNAP-001, RFT-003, FSM-3 (raft restore Q3, Q4: a server that stops once
// it holds the archive, once its log has the entry, once it applied that, or
// once a snapshot covers it, is restored like the others after its start)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restore_survives_a_crash_at_every_step() {
    for step in ["hold", "append", "apply", "snapshot"] {
        let dirs = dirs();
        let mut servers = archive_group(&dirs).await;
        let (l, [victim, _]) = led(&servers).await;
        let archive = captured();
        if step == "hold" {
            put_archive(dirs[l].path(), &archive);
            let addr = servers[l].addr.clone();
            servers[victim]
                .log
                .pull_turn(id_of(&archive), &addr)
                .await
                .unwrap();
            servers[victim].stop().await;
        }
        let index = restoring(&servers[l].log, &archive).await.unwrap().unwrap();
        if step != "hold" {
            settle(&servers, &[0, 1, 2]).await;
            assert!(restored(&servers[victim]));
        }
        if step == "snapshot" {
            let raft = servers[victim].raft();
            raft.trigger().snapshot().await.unwrap();
            raft.wait(Some(WAIT))
                .metrics(|m| m.snapshot == m.last_applied, "a snapshot")
                .await
                .unwrap();
        }
        servers[victim].stop().await;
        if step == "append" {
            // It does not know that the entry is committed.
            let db = dirs[victim].path().join("server/raft.db");
            let open = || std::future::ready(RedbLogStore::<TypeConfig>::open(&db));
            let mut store = once_closed(open).await;
            store.save_committed(None).await.unwrap();
        }
        servers[l].log.write(eval_write("meanwhile")).await.unwrap();
        servers[victim].reopen().await;
        settle(&servers, &[0, 1, 2]).await;
        assert_identical(&servers, &[0, 1, 2]);
        assert!(restored(&servers[victim]), "{step}");
        assert!(servers[victim].index() > index, "{step}");
        assert_eq!(restores(dirs[victim].path()), [name_of(&archive)]);
    }
}

// req: SNAP-001, API-003 (raft restore Q7: without a majority that takes the
// archive nothing is proposed; once it is proposed the caller is answered like
// a writer, one that waits behind it too, and the restore may still come)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restore_without_a_majority_is_answered() {
    let dirs = dirs();
    let mut servers = archive_group(&dirs).await;
    let (l, rest) = led(&servers).await;
    let before = (last_index(&servers[l]), servers[l].index());
    for i in rest {
        servers[i].stop().await;
    }
    let archive = captured();
    let started = Instant::now();
    let refused = restoring(&servers[l].log, &archive).await.unwrap();
    assert!(
        matches!(refused, Err(RestoreError::NoMajority)),
        "{refused:?}"
    );
    assert!(started.elapsed() >= SPREAD, "{:?}", started.elapsed());
    assert_eq!((last_index(&servers[l]), servers[l].index()), before);

    // They take the archive now, but no entry.
    for i in rest {
        servers[i].reopen().await;
        servers[i].serve_archives().await;
    }
    settle(&servers, &[0, 1, 2]).await;
    let (l, rest) = led(&servers).await;
    // Until then the majority counts as lost, and nothing is proposed.
    let back = async {
        let old = |ago| ago >= Duration::from_secs(1);
        while servers[l].log.confirmed().is_none_or(old) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    let back = tokio::time::timeout(WAIT, back).await;
    back.expect("the majority is back");
    for i in rest {
        servers[i].raft().shutdown().await.unwrap();
    }
    let last = last_index(&servers[l]);
    let first = restoring(&servers[l].log, &archive);
    proposed(servers[l].raft(), last).await;
    let second = restoring(&servers[l].log, &archive);
    let within = Duration::from_secs(3);
    for restore in [first, second] {
        let answer = tokio::time::timeout(within, restore).await;
        let answer = answer.expect("answered").unwrap();
        assert!(
            matches!(answer, Err(RestoreError::MajorityLost)),
            "{answer:?}"
        );
    }
    assert!(!restored(&servers[l]));
    for i in rest {
        servers[i].reopen().await;
    }
    settle(&servers, &[0, 1, 2]).await;
    // The next one has its turn once the restore has ended.
    let next = restoring(&servers[l].log, b"").await.unwrap();
    assert!(matches!(next, Err(RestoreError::Archive(_))), "{next:?}");
    settle(&servers, &[0, 1, 2]).await;
    assert_identical(&servers, &[0, 1, 2]);
    assert!(restored(&servers[l]));
}

/// Proposes a restore that stays in the log of the leader of `servers`: the
/// others take the archive, but their Raft is stopped. The leader, its log as
/// it was before, and the restore's answer.
async fn proposed_alone(
    servers: &[Server],
) -> (
    &Server,
    RaftMetrics<u64, BasicNode>,
    JoinHandle<Result<u64, RestoreError>>,
) {
    let (l, rest) = led(servers).await;
    for i in rest {
        servers[i].raft().shutdown().await.unwrap();
    }
    let before = servers[l].raft().metrics().borrow().clone();
    let restore = restoring(&servers[l].log, &captured());
    proposed(servers[l].raft(), before.last_log_index).await;
    (&servers[l], before, restore)
}

/// The answer to `restore`, faster than one for want of a majority.
async fn answered(restore: JoinHandle<Result<u64, RestoreError>>) -> Result<u64, RestoreError> {
    let answer = tokio::time::timeout(Duration::from_secs(1), restore).await;
    answer.expect("the restore is answered").unwrap()
}

// req: SNAP-001, API-003 (raft restore Q7: a new leader's log replaces the
// entry here, but another server may still hold it: nobody knows)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restore_replaced_by_a_new_leader_may_still_come() {
    let dirs = dirs();
    let servers = archive_group(&dirs).await;
    let (old, before, restore) = proposed_alone(&servers).await;
    let node = old.node % 3 + 1;
    let log_id = LogId::new(
        CommittedLeaderId::new(9, node),
        before.last_log_index.unwrap() + 1,
    );
    let request = AppendEntriesRequest {
        vote: Vote::new_committed(9, node),
        prev_log_id: before.last_applied,
        entries: vec![RaftEntry {
            log_id,
            payload: EntryPayload::Blank,
        }],
        leader_commit: Some(log_id),
    };
    let mut client = dialler((&old.addr, old.node), None).await;
    let sent = client.append_entries(request, RPCOption::new(WAIT)).await;
    assert!(
        matches!(sent, Ok(AppendEntriesResponse::Success)),
        "{sent:?}"
    );
    let answer = answered(restore).await;
    assert!(
        matches!(answer, Err(RestoreError::MajorityLost)),
        "{answer:?}"
    );
}

// req: SNAP-001, API-003 (raft restore Q7: a new leader's snapshot covers the
// entry: the caller must not hear that nothing was restored)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restore_in_a_new_leaders_snapshot_is_not_denied() {
    let dirs = dirs();
    let servers = archive_group(&dirs).await;
    let (old, before, restore) = proposed_alone(&servers).await;
    let own = before.vote.leader_id;
    let entry = LogId::new(
        CommittedLeaderId::new(own.term, own.node_id),
        before.last_log_index.unwrap() + 1,
    );
    let request = InstallSnapshotRequest {
        vote: Vote::new_committed(9, old.node % 3 + 1),
        meta: SnapshotMeta {
            last_log_id: Some(entry),
            last_membership: StoredMembership::clone(&before.membership_config),
            snapshot_id: "100-9-1".into(),
        },
        offset: 0,
        data: captured(),
        done: true,
    };
    let mut client = dialler((&old.addr, old.node), None).await;
    let sent = client.install_snapshot(request, RPCOption::new(WAIT)).await;
    sent.expect("the snapshot is installed");
    let answer = answered(restore).await;
    assert!(restored(old));
    assert!(
        matches!(answer, Err(RestoreError::MajorityLost)),
        "{answer:?}"
    );
}

// req: SNAP-001, RFT-002 (raft restore Q7: a member that runs a ronin from
// before restores, a learner too, would halt on the entry: none is proposed)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_older_server_refuses_the_restore() {
    let dirs = dirs();
    let first = single(dirs[0].path()).await;
    first.serve_archives().await;
    let mut servers = vec![first];
    for node in [2, 3] {
        // One that does not call `serve_archives` knows no method.
        let s = Server::start(node, dirs[servers.len()].path(), default_policy()).await;
        join(&servers[0], &s).await;
        servers.push(s);
    }
    let voters = servers[0].raft().change_membership([1, 2], true);
    voters.await.unwrap();
    servers[1].serve_archives().await;
    settle(&servers, &[0, 1, 2]).await;
    let before = last_index(&servers[0]);
    let refused = restoring(&servers[0].log, &captured()).await.unwrap();
    let want = format!("server {} cannot take part in a restore", servers[2].addr);
    assert_eq!(refused.unwrap_err().to_string(), want);
    assert_eq!(last_index(&servers[0]), before);

    // A learner that can is staged, and counts for no majority.
    servers[2].serve_archives().await;
    servers[1].stop().await;
    let refused = restoring(&servers[0].log, &captured()).await.unwrap();
    assert!(
        matches!(refused, Err(RestoreError::NoMajority)),
        "{refused:?}"
    );
    assert_eq!(restores(dirs[2].path()), [name_of(&captured())]);
    assert_eq!(last_index(&servers[0]), before);
}

// req: SNAP-001 (raft restore, Review Focus: the same archive restored twice in
// a row; the second one replaces what was written in between)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_same_archive_restored_twice() {
    let dirs = dirs();
    let servers = archive_group(&dirs).await;
    let (l, _) = led(&servers).await;
    let archive = captured();
    let mut last = 0;
    for id in ["first", "second"] {
        let index = restoring(&servers[l].log, &archive).await.unwrap().unwrap();
        assert!(index > last, "{index}");
        settle(&servers, &[0, 1, 2]).await;
        assert_identical(&servers, &[0, 1, 2]);
        assert!(servers[l].log.reader().snapshot().eval("first").is_none());
        (last, _) = servers[l].log.write(eval_write(id)).await.unwrap();
    }
    settle(&servers, &[0, 1, 2]).await;
    assert_identical(&servers, &[0, 1, 2]);
}

// req: SNAP-001, WIRE-004 (raft restore Q7: a caller that goes away once the
// entry is proposed stops nothing)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_client_that_goes_away_stops_no_restore() {
    let dirs = dirs();
    let servers = archive_group(&dirs).await;
    let (l, _) = led(&servers).await;
    let archive = captured();
    put_archive(dirs[l].path(), &archive);
    // The leader's machine applies the entry only once this is let go.
    let (go, gone) = std::sync::mpsc::channel::<()>();
    let handle = servers[l].handle.clone();
    let (ready, taken) = tokio::sync::oneshot::channel();
    let hold = std::thread::spawn(move || {
        handle.with(|_| {
            ready.send(()).unwrap();
            gone.recv().unwrap();
        });
    });
    taken.await.unwrap();
    let last = last_index(&servers[l]);
    let (log, id) = (Arc::clone(&servers[l].log), id_of(&archive));
    // Port 1 is closed: it is not asked for what is here.
    let restore = tokio::spawn(async move { log.commit_restore(id, "127.0.0.1:1").await });
    proposed(servers[l].raft(), last).await;
    restore.abort();
    assert!(restore.await.unwrap_err().is_cancelled());
    go.send(()).unwrap();
    hold.join().unwrap();
    let applied = servers[l].raft().wait(Some(WAIT));
    applied
        .applied_index_at_least(last.map(|i| i + 1), "the restore")
        .await
        .unwrap();
    settle(&servers, &[0, 1, 2]).await;
    assert_identical(&servers, &[0, 1, 2]);
    assert!(restored(&servers[l]));
}

/// [`ArchiveMethods`] that refuse to take an archive until `willing`.
#[derive(Clone)]
struct Unwilling(ArchiveMethods, Arc<AtomicBool>);

impl Router for Unwilling {
    async fn call(&self, method: String, body: Vec<u8>, peer: std::net::SocketAddr) -> Reply {
        if method == METHOD_STAGE && !self.1.load(Ordering::SeqCst) {
            return Err("not yet".into());
        }
        self.0.call(method, body, peer).await
    }
}

// req: SNAP-001, RFT-002 (raft restore Q5, Q7: a server added while the
// archive spreads is asked to take it as well; one that fails is asked again)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_server_added_while_the_archive_spreads_takes_it() {
    let dirs = dirs();
    let one = single(dirs[0].path()).await;
    one.serve_archives().await;
    let two = Server::start(2, dirs[1].path(), default_policy()).await;
    let willing = Arc::new(AtomicBool::new(false));
    let methods = ArchiveMethods(Arc::clone(&two.log));
    two.serve_with(Unwilling(methods, Arc::clone(&willing)))
        .await;
    join(&one, &two).await;
    let voters = one.raft().change_membership([1, 2], false);
    voters.await.unwrap();
    let before = last_index(&one);

    let restore = restoring(&one.log, &captured());
    let held = [name_of(&captured())];
    let wait = |dir: std::path::PathBuf| {
        let held = held.clone();
        async move {
            let there = async {
                while restores(&dir) != held {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            };
            tokio::time::timeout(WAIT, there)
                .await
                .expect("it holds the archive");
        }
    };
    wait(dirs[0].path().to_path_buf()).await;
    let three = Server::start(3, dirs[2].path(), default_policy()).await;
    three.serve_archives().await;
    join(&one, &three).await;
    wait(dirs[2].path().to_path_buf()).await;
    assert_eq!(
        last_index(&one),
        before.map(|i| i + 1),
        "only the new member"
    );
    assert!(!restore.is_finished());
    willing.store(true, Ordering::SeqCst);
    restore.await.unwrap().unwrap();
    let servers = [one, two, three];
    settle(&servers, &[0, 1, 2]).await;
    assert_identical(&servers, &[0, 1, 2]);
    assert!(restored(&servers[2]));
}

/// [`ArchiveMethods`] that never answer whether they took an archive, and
/// count how often they were asked to.
#[derive(Clone)]
struct Silent(ArchiveMethods, Arc<AtomicUsize>);

impl Router for Silent {
    async fn call(&self, method: String, body: Vec<u8>, peer: std::net::SocketAddr) -> Reply {
        if method == METHOD_STAGE {
            self.1.fetch_add(1, Ordering::SeqCst);
            std::future::pending::<()>().await;
        }
        self.0.call(method, body, peer).await
    }
}

// req: SNAP-001, RFT-002 (raft restore Q7: once a majority holds the archive, a
// member that does not answer holds the restore up for a second only, in which
// one that must refuse it could; it is not asked again meanwhile)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_that_does_not_answer_stops_no_restore() {
    let dirs = dirs();
    let first = single(dirs[0].path()).await;
    first.serve_archives().await;
    let mut servers = vec![first];
    let asked = Arc::new(AtomicUsize::new(0));
    for node in [2, 3] {
        let s = Server::start(node, dirs[servers.len()].path(), default_policy()).await;
        let methods = ArchiveMethods(Arc::clone(&s.log));
        match node {
            2 => s.serve_with(methods).await,
            _ => s.serve_with(Silent(methods, Arc::clone(&asked))).await,
        }
        join(&servers[0], &s).await;
        servers.push(s);
    }
    let voters = servers[0].raft().change_membership([1, 2, 3], false);
    voters.await.unwrap();
    let started = Instant::now();
    let restore = restoring(&servers[0].log, &captured());
    let restore = tokio::time::timeout(SPREAD, restore).await;
    restore.expect("restored").unwrap().unwrap();
    assert!(started.elapsed() >= Duration::from_secs(1));
    assert_eq!(asked.load(Ordering::SeqCst), 1);
    settle(&servers, &[0, 1, 2]).await;
    assert_identical(&servers, &[0, 1, 2]);
    assert!(restored(&servers[2]));
}

// req: SNAP-001, RFT-002 (raft restore Q7: only the leader has the archive
// spread and proposes the restore)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_restores_nothing() {
    let dirs = dirs();
    let servers = archive_group(&dirs).await;
    let (l, [f, o]) = led(&servers).await;
    let before = last_index(&servers[l]);
    put_archive(dirs[f].path(), &captured());
    for (s, from) in [(f, &servers[f].addr), (o, &servers[f].addr)] {
        let log = Arc::clone(&servers[s].log);
        let refused = log.commit_restore(id_of(&captured()), from).await;
        assert!(
            matches!(refused, Err(RestoreError::Log(LogError::NotLeader(_)))),
            "{refused:?}"
        );
    }
    assert_eq!(last_index(&servers[l]), before);
    for s in [l, o] {
        assert_eq!(restores(dirs[s].path()), [""; 0]);
    }
}

// req: SNAP-001, WIRE-004 (raft restore Q8: the leader takes an archive that
// another server holds, then restores it, also if it has it already; with
// nobody to take it from it says so and nothing has changed)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_restores_what_a_follower_took() {
    let dirs = dirs();
    let servers = archive_group(&dirs).await;
    let (l, [f, _]) = led(&servers).await;
    let id = id_of(&captured());
    let before = last_index(&servers[l]);
    let restore = |from: &str| {
        let (log, from) = (Arc::clone(&servers[l].log), from.to_owned());
        async move { log.commit_restore(id, &from).await }
    };
    let why = restore("127.0.0.1:1").await.unwrap_err().to_string();
    let lacks = format!(
        "server {} does not hold the archive {}: ",
        servers[l].addr,
        name_of(&captured()).trim_end_matches(".snap")
    );
    assert!(why.starts_with(&lacks) && why.contains("refused"), "{why}");
    assert_eq!(last_index(&servers[l]), before);

    let upload = Box::new(std::io::Cursor::new(captured()));
    assert_eq!(servers[f].log.hold(upload).await.unwrap(), id);
    let mut last = 0;
    for name in ["first", "second"] {
        let index = restore(&servers[f].addr).await.unwrap();
        assert!(index > last, "{index}");
        settle(&servers, &[0, 1, 2]).await;
        assert_identical(&servers, &[0, 1, 2]);
        assert!(restored(&servers[l]));
        assert!(servers[l].log.reader().snapshot().eval("first").is_none());
        (last, _) = servers[l].log.write(eval_write(name)).await.unwrap();
    }
}

/// Puts [`captured`] where the server over `dir` keeps it, with one byte
/// changed.
fn put_damaged(dir: &Path) {
    let mut damaged = captured();
    *damaged.last_mut().unwrap() ^= 1;
    let file = dir.join("server/restores").join(name_of(&captured()));
    std::fs::write(file, damaged).unwrap();
}

/// What `restores` lists once a damaged [`captured`] was taken again.
fn set_aside_and_taken() -> [String; 2] {
    let name = name_of(&captured());
    [name.replace(".snap", ".damaged"), name]
}

// req: SNAP-001, FSM-2 (raft restore Q4, Q8; raft hardening Q2: a leader that
// has the archive decodes it before it proposes the restore, not while it
// applies it and writes wait: one that is damaged is refused at once if no
// other server is there to send it, halts nobody, and is taken from one that is)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_archive_the_leader_has_is_decoded_before_the_proposal() {
    let dirs = dirs();
    let servers = archive_group(&dirs).await;
    let (l, [f, o]) = led(&servers).await;
    for i in [f, o] {
        put_archive(dirs[i].path(), &captured());
    }
    put_damaged(dirs[l].path());
    let before = last_index(&servers[l]);
    let restore = |from: usize| {
        let (log, from) = (Arc::clone(&servers[l].log), servers[from].addr.clone());
        async move { log.commit_restore(id_of(&captured()), &from).await }
    };
    let refused = tokio::time::timeout(Duration::from_secs(3), restore(l)).await;
    let why = refused.expect("at once").unwrap_err().to_string();
    let [aside, name] = set_aside_and_taken();
    let lacks = format!(
        "server {} does not hold the archive {}: ",
        servers[l].addr,
        name.trim_end_matches(".snap")
    );
    assert!(why.starts_with(&lacks), "{why}");
    let again = format!("; taking it again from {} failed: ", servers[l].addr);
    assert!(why.contains(&again), "{why}");
    assert_eq!(last_index(&servers[l]), before);
    assert_eq!(restores(dirs[l].path()), [aside]);
    servers[l].log.write(eval_write("before")).await.unwrap();

    put_damaged(dirs[l].path());
    restore(f).await.unwrap();
    assert_eq!(restores(dirs[l].path()), set_aside_and_taken());
    settle(&servers, &[0, 1, 2]).await;
    assert_identical(&servers, &[0, 1, 2]);
    assert!(restored(&servers[l]));
    // An upload is written anew, whatever is there.
    put_damaged(dirs[l].path());
    restoring(&servers[l].log, &captured())
        .await
        .unwrap()
        .unwrap();
    let file = dirs[l].path().join("server/restores").join(name);
    assert_eq!(std::fs::read(file).unwrap(), captured());
}

// req: SNAP-001, FSM-2 (request limits Q7: a restore that a client asks for is
// within its limits also when the leader holds the archive, decoded or not:
// nothing is proposed yet, so the refusal halts nobody; the file may be named by
// the log and stays)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_archive_the_leader_has_is_within_the_limits_of_a_client() {
    let dirs = dirs();
    let mut servers = [single(dirs[0].path()).await];
    servers[0].limits = Limits {
        state_bin: 0,
        small_member: 1 << 20,
    };
    servers[0].reopen().await;
    leader(&servers, &[0]).await;
    let log = &servers[0].log;
    put_archive(dirs[0].path(), &captured());
    let before = last_index(&servers[0]);
    let id = id_of(&captured());
    for held in ["not decoded", "decoded"] {
        let refused = Arc::clone(log).commit_restore(id, "127.0.0.1:1").await;
        let why = refused.unwrap_err().to_string();
        let limit = "state.bin is larger than the limit of 0 bytes";
        assert!(why.ends_with(limit), "{held}: {why}");
        assert_eq!(last_index(&servers[0]), before);
        assert_eq!(restores(dirs[0].path()), [name_of(&captured())]);
        // As a member it takes what another server accepted, and has it decoded.
        log.pull_turn(id, "127.0.0.1:2").await.unwrap();
    }
    log.write(eval_write("after")).await.unwrap();
}

// req: SNAP-001, FSM-2 (raft hardening Q2: a follower whose archive is damaged
// finds it before a restore that names it is in its log, and takes it again: no
// server halts)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_damaged_archive_is_pulled_again() {
    let dirs = dirs();
    let servers = archive_group(&dirs).await;
    let (l, [f, _]) = led(&servers).await;
    // One it took for a restore that was never proposed, and one of a restore
    // it applied.
    for again in [false, true] {
        let (written, _) = servers[l].log.write(eval_write("before")).await.unwrap();
        settle(&servers, &[0, 1, 2]).await;
        put_damaged(dirs[f].path());
        let index = restoring(&servers[l].log, &captured()).await.unwrap();
        assert!(index.unwrap() > written);
        settle(&servers, &[0, 1, 2]).await;
        assert_identical(&servers, &[0, 1, 2]);
        for s in &servers {
            let halted = tokio::time::timeout(Duration::ZERO, s.log.halted()).await;
            assert!(halted.is_err(), "{again}: {halted:?}");
            assert!(restored(s) && s.log.reader().snapshot().eval("before").is_none());
        }
        assert_eq!(restores(dirs[f].path()), set_aside_and_taken());
        let good = dirs[f].path().join("server/restores");
        let good = std::fs::read(good.join(name_of(&captured()))).unwrap();
        assert_eq!(good, captured());
    }
}

// req: SNAP-002, RFT-002 (raft restore Q6: the leader's index has every write
// it acknowledged; without a majority for 5 s, though it goes on leading, and
// at once on a follower there is none)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_index_needs_a_majority() {
    let dirs = dirs();
    let servers = archive_group(&dirs).await;
    let (l, others) = led(&servers).await;
    let (written, _) = servers[l].log.write(eval_write("one")).await.unwrap();
    assert_eq!(servers[l].log.confirmed_index().await.unwrap(), written);
    let refused = servers[others[0]].log.confirmed_index().await;
    assert!(
        matches!(refused, Err(LogError::NotLeader(_))),
        "{refused:?}"
    );
    servers[others[0]].stop().await;
    assert_eq!(servers[l].log.confirmed_index().await.unwrap(), written);
    servers[others[1]].stop().await;
    let started = Instant::now();
    let refused = servers[l].log.confirmed_index().await;
    assert!(
        matches!(refused, Err(LogError::NotLeader(_))),
        "{refused:?}"
    );
    let took = started.elapsed();
    assert!(took >= LEADER_WAIT && took < 2 * LEADER_WAIT, "{took:?}");
    let metrics = servers[l].raft().metrics();
    assert_eq!(metrics.borrow().state, ServerState::Leader);
}

// req: SNAP-002, RFT-002 (raft restore Q6: a majority that is slow to confirm
// the lead is asked again, while the server leads)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_index_waits_for_a_majority() {
    let dirs = dirs();
    let mut servers = archive_group(&dirs).await;
    let (l, others) = led(&servers).await;
    let (written, _) = servers[l].log.write(eval_write("one")).await.unwrap();
    for i in others {
        servers[i].stop().await;
    }
    let log = Arc::clone(&servers[l].log);
    let index = tokio::spawn(async move { log.confirmed_index().await });
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(!index.is_finished(), "{:?}", index.await);
    servers[others[0]].reopen().await;
    assert_eq!(index.await.unwrap().unwrap(), written);
}

// req: SNAP-002, RFT-002 (a caller that goes away while its round has no majority
// takes nobody with it: the next one makes a round of its own)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_index_outlives_the_caller_before() {
    let dirs = dirs();
    let mut servers = archive_group(&dirs).await;
    let (l, others) = led(&servers).await;
    let (written, _) = servers[l].log.write(eval_write("one")).await.unwrap();
    for i in others {
        servers[i].stop().await;
    }
    let ask = || {
        let log = Arc::clone(&servers[l].log);
        tokio::spawn(async move { log.confirmed_index().await })
    };
    let first = ask();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let second = ask();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!first.is_finished() && !second.is_finished());
    first.abort();
    assert!(first.await.unwrap_err().is_cancelled());
    servers[others[0]].reopen().await;
    let index = tokio::time::timeout(WAIT, second).await.unwrap();
    assert_eq!(index.unwrap().unwrap(), written);
}

// req: SNAP-001, SNAP-002, FSM-2 (a leader whose log halted, which goes on
// counting entries it does not apply, says no index, and takes no archive for a
// restore it would refuse)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_halted_leader_gives_no_index_and_takes_no_archive() {
    let dirs = dirs();
    let servers = archive_group(&dirs).await;
    let (l, [f, _]) = led(&servers).await;
    put_archive(dirs[f].path(), &captured());
    servers[l].log.halt("the disk is full");
    let halted = |e: &LogError| matches!(e, LogError::Halted(why) if why == "the disk is full");
    let index = servers[l].log.confirmed_index().await;
    assert!(index.as_ref().is_err_and(halted), "{index:?}");
    let log = Arc::clone(&servers[l].log);
    let refused = log.commit_restore(id_of(&captured()), &servers[f].addr);
    let refused = refused.await.unwrap_err();
    assert!(
        matches!(&refused, RestoreError::Log(e) if halted(e)),
        "{refused:?}"
    );
    assert_eq!(restores(dirs[l].path()), [""; 0]);
}

/// Holds back the applies of `s`, which leads, until the answer is dropped.
async fn hold_applies(s: &Server) -> std::sync::mpsc::Sender<()> {
    let (release, released) = std::sync::mpsc::channel();
    let (holds, held) = tokio::sync::oneshot::channel();
    let handle = s.handle.clone();
    std::thread::spawn(move || {
        handle.with(|_| {
            holds.send(()).unwrap();
            // Fails once `release` is dropped.
            let _ = released.recv();
        });
    });
    held.await.unwrap();
    release
}

/// Writes on `s`, whose applies are held back, and asks for its index once the
/// write is committed; both answers.
async fn index_behind_an_apply(s: &Server) -> [JoinHandle<Result<u64, LogError>>; 2] {
    let (writes, asks) = (Arc::clone(&s.log), Arc::clone(&s.log));
    let written = tokio::spawn(async move {
        let written = writes.write(eval_write("one")).await;
        written.map(|(index, _)| index)
    });
    let committed = async {
        loop {
            let (read, applied) = s.raft().get_read_log_id().await.unwrap();
            if read > applied {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(WAIT, committed).await.unwrap();
    let index = tokio::spawn(async move { asks.confirmed_index().await });
    [written, index]
}

// req: SNAP-002, RFT-002 (raft restore Q6: a leader that a majority confirmed
// waits for its state however long an apply takes)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_index_waits_for_a_slow_apply() {
    let dirs = dirs();
    let servers = archive_group(&dirs).await;
    let (l, _) = led(&servers).await;
    let held = hold_applies(&servers[l]).await;
    let [written, index] = index_behind_an_apply(&servers[l]).await;
    tokio::time::sleep(LEADER_WAIT + Duration::from_secs(1)).await;
    assert!(!index.is_finished(), "{:?}", index.await);
    drop(held);
    let written = written.await.unwrap().unwrap();
    assert_eq!(index.await.unwrap().unwrap(), written);
}

// req: SNAP-002, FSM-2 (raft restore Q6: nobody waits for the apply of a log
// that halted or stopped)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_index_waits_for_no_apply_of_a_log_that_ended() {
    for stop in [false, true] {
        let dirs = dirs();
        let servers = archive_group(&dirs).await;
        let (l, _) = led(&servers).await;
        let held = hold_applies(&servers[l]).await;
        let [_, index] = index_behind_an_apply(&servers[l]).await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(!index.is_finished(), "{:?}", index.await);
        if stop {
            servers[l].log.shutdown().await;
        } else {
            servers[l].log.halt("the disk is full");
        }
        let index = tokio::time::timeout(Duration::from_secs(1), index).await;
        let index = index.expect("it is answered").unwrap();
        assert!(matches!(index, Err(LogError::Halted(_))), "{index:?}");
        drop(held);
    }
}

/// The clock of a leader that has much to start with: once armed, the next
/// look at it, which starting to lead takes, lasts that long.
#[derive(Debug)]
struct LongStart {
    clock: Arc<FakeClock>,
    armed: Mutex<Option<Duration>>,
    starts: Notify,
}

impl Clock for LongStart {
    fn now(&self) -> jiff::Timestamp {
        self.clock.now()
    }

    fn monotonic(&self) -> Duration {
        let armed = self.armed.lock().unwrap().take();
        if let Some(long) = armed {
            self.starts.notify_one();
            std::thread::sleep(long);
        }
        self.clock.monotonic()
    }

    fn sleep(&self, duration: Duration) -> Sleep {
        self.clock.sleep(duration)
    }
}

// req: RFT-002, SNAP-001 (raft restore Q4: a leader that starts over on a large
// restored state for longer than any wait before an election goes on sending
// its heartbeats, on one runtime thread and with writers and workers waiting)
#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn a_long_start_on_a_restored_state_costs_no_election() {
    let dirs = dirs();
    let servers = archive_group(&dirs).await;
    let (l, _) = led(&servers).await;
    let clock = Arc::new(LongStart {
        clock: Arc::clone(&servers[l].clock),
        armed: Mutex::default(),
        starts: Notify::new(),
    });
    let ids = Arc::new(SeqIdGen::default());
    let env = Env::new(clock.clone(), Arc::new(SeededRng::new(9)), ids);
    let state = servers[l].log.reader().snapshot();
    servers[l].handle.with(|leader| {
        *leader = Leader::new(LeaderConfig::default(), &env);
        leader.establish(&state);
    });
    let rafts: Vec<_> = servers.iter().map(Server::raft).collect();
    let before = seen(&rafts);

    let duration = longest_wait(rafts[l]) + Duration::from_secs(1);
    *clock.armed.lock().unwrap() = Some(duration);
    let restore = restoring(&servers[l].log, &captured());
    let starts = tokio::time::timeout(WAIT, clock.starts.notified());
    starts.await.expect("the leader starts over");
    let mut waiting = JoinSet::new();
    for i in 0..100 {
        let (log, handle) = (Arc::clone(&servers[l].log), servers[l].handle.clone());
        waiting.spawn(async move { drop(log.write(eval_write(&format!("e{i}"))).await.unwrap()) });
        waiting.spawn(async move { assert!(handle.read(Leader::is_leader)) });
    }
    restore.await.unwrap().unwrap();
    waiting.join_all().await;
    settle(&servers, &[0, 1, 2]).await;
    assert_eq!(seen(&rafts), before);
    assert_identical(&servers, &[0, 1, 2]);
    assert!(restored(&servers[l]));
}
