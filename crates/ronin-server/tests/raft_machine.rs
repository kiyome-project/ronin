//! The replicated state machine: committed Raft entries applied to the
//! state store, results handed to the proposer, snapshots as the Nomad
//! archive (spec 05 §1, §2; FSM-1, FSM-2, FSM-3, RFT-003).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::io::{SeekFrom, Write as _};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock, mpsc};
use std::time::Duration;

use kiyome_core::{Clock, Env, Sleep};
use kiyome_raft::openraft::storage::{RaftStateMachine, SnapshotMeta};
use kiyome_raft::openraft::{
    BasicNode, CommittedLeaderId, Entry as RaftEntry, EntryPayload, LogId, Membership,
    RaftSnapshotBuilder, StoredMembership,
};
use kiyome_testkit::{FakeClock, SeededRng, SeqIdGen};
use proptest::prelude::*;
use ronin_fsm::{Configuration, SnapshotMeta as ArchiveMeta, write_archive};
use ronin_server::commit::{Applied, CommitError, VarOp, Write};
use ronin_server::deployments::DeploymentWrites;
use ronin_server::events::{BUFFER_BYTES, BUFFER_FRAMES, EventBroker};
use ronin_server::log::{LocalLog, Log, LogError};
use ronin_server::raft::{
    ArchiveBuf, ArchiveId, Entry, GROUP_KIND, Machine, Outcome, Proposal, RESTORE_KIND, TypeConfig,
    Waiters, encode,
};
use ronin_server::{Leader, LeaderConfig, LeaderHandle, Leadership};
use ronin_state::{StateStore, Table};
use ronin_structs::autopilot::AutopilotConfig;
use ronin_structs::variable::Items;
use ronin_structs::{Evaluation, Namespace, Node};
use sha2::Digest as _;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::sync::{oneshot, watch};

#[path = "support/one_thread.rs"]
mod one_thread;
#[path = "support/own_process.rs"]
mod own_process;
#[path = "support/whole.rs"]
mod whole;

use one_thread::assert_leaves_the_thread;
use own_process::stderr_of;
use whole::{Whole, autopilot_write, variable_write, whole};

/// This server's Raft node ID.
const NODE: u64 = 1;

/// A machine with what it reports to.
struct Fixture {
    machine: Machine,
    waiters: Waiters,
    leader: LeaderHandle,
    leadership: watch::Sender<Leadership>,
    events: Arc<EventBroker>,
}

fn leader_handle() -> LeaderHandle {
    let clock = Arc::new(FakeClock::new(jiff::Timestamp::UNIX_EPOCH));
    let env = Env::new(
        clock.clone(),
        Arc::new(SeededRng::new(1)),
        Arc::new(SeqIdGen::default()),
    );
    LeaderHandle::new(Leader::new(LeaderConfig::default(), &env), clock)
}

/// A machine keeping its snapshots in `dir`.
fn open(dir: &Path) -> Fixture {
    let waiters = Waiters::default();
    let leader = leader_handle();
    let (leadership, watching) = watch::channel(None);
    let events = Arc::new(EventBroker::new(BUFFER_FRAMES, BUFFER_BYTES));
    let machine = Machine::open(
        dir.to_path_buf(),
        NODE,
        StateStore::new(),
        waiters.clone(),
        leader.clone(),
        watching,
        Arc::clone(&events),
    )
    .unwrap();
    Fixture {
        machine,
        waiters,
        leader,
        leadership,
        events,
    }
}

fn log_id(index: u64) -> LogId<u64> {
    LogId::new(CommittedLeaderId::new(1, NODE), index)
}

fn at(index: u64, payload: EntryPayload<TypeConfig>) -> RaftEntry<TypeConfig> {
    RaftEntry {
        log_id: log_id(index),
        payload,
    }
}

/// `write` proposed at `now` by `proposer`, as the entry at `index`.
fn write_at(
    index: u64,
    write: &Write,
    now: i64,
    proposer: Option<Proposal>,
) -> RaftEntry<TypeConfig> {
    at(
        index,
        EntryPayload::Normal(encode(write, now, proposer).unwrap()),
    )
}

fn mine(seq: u64) -> Proposal {
    Proposal { node: NODE, seq }
}

fn eval(id: &str) -> Evaluation {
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
fn eval_write(id: &str) -> Write {
    Write::Deployments(DeploymentWrites {
        evals: vec![Arc::new(eval(id))],
        ..Default::default()
    })
}

fn refused_variable() -> Write {
    Write::SetVariable {
        namespace: "default".into(),
        path: "p".into(),
        items: Items::default(),
        cas: Some(7),
        op: VarOp::Set { lock: None },
    }
}

fn unknown(kind: u8, ignore_unknown: bool, proposer: Option<Proposal>) -> EntryPayload<TypeConfig> {
    EntryPayload::Normal(Entry {
        kind,
        ignore_unknown,
        now: 0,
        proposer,
        payload: vec![0xc0],
    })
}

fn received(rx: &mut oneshot::Receiver<Outcome>) -> Outcome {
    rx.try_recv().expect("an outcome")
}

fn state_index(f: &Fixture) -> u64 {
    f.machine.reader().snapshot().index()
}

fn state(m: &Machine) -> Whole {
    whole(&m.reader().snapshot())
}

// req: FSM-1
#[tokio::test]
async fn applies_at_raft_index_plus_base() {
    let dir = tempfile::tempdir().unwrap();
    let mut f = open(dir.path());
    let mut sub = f.events.subscribe(0);

    // `now` means what the local log stamps a write with at that time.
    let at_time = jiff::Timestamp::from_second(1_800_000_000).unwrap();
    let clock = Arc::new(FakeClock::new(at_time));
    let local = LocalLog::new(
        StateStore::new(),
        leader_handle(),
        clock,
        Arc::new(SeqIdGen::default()),
    );
    local.write(eval_write("e1")).await.unwrap();
    let local_time = local.reader().snapshot().eval("e1").unwrap().create_time;
    let now = i64::try_from(at_time.as_nanosecond()).unwrap();
    assert_eq!(local_time, now);

    let (seq, mut rx) = f.waiters.register();
    f.machine
        .apply([write_at(5, &eval_write("e1"), now, Some(mine(seq)))])
        .await
        .unwrap();
    let stored = f.machine.reader().snapshot().eval("e1").unwrap().clone();
    assert_eq!((stored.create_index, stored.modify_index), (5, 5));
    assert_eq!(stored.create_time, local_time);
    assert_eq!(state_index(&f), 5);
    let (index, applied) = received(&mut rx).unwrap();
    assert_eq!((index, applied.evals[0].id.as_str()), (5, "e1"));
    assert_eq!(sub.next().await.unwrap().index, 5);
    assert_eq!(f.machine.base(), 0);
    let (last, _) = f.machine.applied_state().await.unwrap();
    assert_eq!(last, Some(log_id(5)));
}

// req: RFT-003
#[tokio::test]
async fn blank_and_membership_entries_change_no_state() {
    let dir = tempfile::tempdir().unwrap();
    let mut f = open(dir.path());
    let membership = Membership::new(vec![[NODE].into()], None);
    f.machine
        .apply([
            at(1, EntryPayload::Blank),
            at(2, EntryPayload::Membership(membership.clone())),
            at(3, EntryPayload::Blank),
        ])
        .await
        .unwrap();
    let (last, stored) = f.machine.applied_state().await.unwrap();
    assert_eq!(last, Some(log_id(3)));
    assert_eq!(stored.membership(), &membership);
    assert_eq!(stored.log_id(), &Some(log_id(2)));
    assert_eq!(state_index(&f), 0);
}

// req: FSM-2
#[tokio::test]
async fn unknown_ignorable_kinds_are_skipped() {
    let dir = tempfile::tempdir().unwrap();
    let mut f = open(dir.path());
    let (seq, mut rx) = f.waiters.register();
    f.machine
        .apply([
            at(1, unknown(200, true, Some(mine(seq)))),
            write_at(2, &eval_write("e1"), 0, None),
            // req: RFT-002 (a group entry changes no state; a machine
            // without a group file passes it by)
            at(3, unknown(GROUP_KIND, false, None)),
        ])
        .await
        .unwrap();
    // The skipped entry has no outcome: its writer is let go.
    assert!(matches!(
        rx.try_recv(),
        Err(oneshot::error::TryRecvError::Closed)
    ));
    assert_eq!(f.machine.halted(), None);
    assert_eq!(state_index(&f), 2);
}

// req: FSM-2
#[tokio::test]
async fn unknown_kinds_halt() {
    let bad_payload = EntryPayload::Normal(Entry {
        kind: eval_write("x").kind(),
        ignore_unknown: false,
        now: 0,
        proposer: None,
        payload: b"\xa3abc".to_vec(),
    });
    let cases = [
        (
            unknown(200, false, None),
            "log entry 1: unknown log entry kind 200",
        ),
        (bad_payload, "log entry 1: decoding a log entry: "),
    ];
    for (payload, want) in cases {
        let dir = tempfile::tempdir().unwrap();
        let mut f = open(dir.path());
        let (first, mut first_rx) = f.waiters.register();
        let (later, mut later_rx) = f.waiters.register();
        let payload = match payload {
            EntryPayload::Normal(e) => EntryPayload::Normal(Entry {
                proposer: Some(mine(first)),
                ..e
            }),
            other => other,
        };
        let membership = Membership::new(vec![[NODE].into()], None);
        f.machine
            .apply([
                at(1, payload),
                write_at(2, &eval_write("e1"), 0, Some(mine(later))),
                at(3, EntryPayload::Membership(membership)),
            ])
            .await
            .unwrap();
        let reason = f.machine.halted().unwrap();
        assert!(reason.starts_with(want), "{reason}");
        let halted = LogError::Halted(reason);
        assert_eq!(received(&mut first_rx).unwrap_err(), halted);
        assert_eq!(received(&mut later_rx).unwrap_err(), halted);
        // Nothing after the halt is applied, not even membership.
        assert_eq!(state_index(&f), 0);
        let (last, stored) = f.machine.applied_state().await.unwrap();
        assert_eq!((last, stored.log_id()), (None, &None));
    }
}

// req: FSM-1
#[tokio::test]
async fn a_refused_write_reaches_its_proposer_and_the_machine_goes_on() {
    let dir = tempfile::tempdir().unwrap();
    let mut f = open(dir.path());
    let (refused, mut refused_rx) = f.waiters.register();
    let (next, mut next_rx) = f.waiters.register();
    f.machine
        .apply([
            write_at(1, &refused_variable(), 0, Some(mine(refused))),
            write_at(2, &eval_write("e1"), 0, Some(mine(next))),
        ])
        .await
        .unwrap();
    assert!(matches!(
        received(&mut refused_rx),
        Err(LogError::Commit(CommitError::Variable(_)))
    ));
    assert_eq!(received(&mut next_rx).unwrap().0, 2);
    assert_eq!(f.machine.halted(), None);
    assert!(
        f.machine
            .reader()
            .snapshot()
            .variable("default", "p")
            .is_none()
    );
    assert_eq!(state_index(&f), 2);
}

// req: FSM-1
#[tokio::test]
async fn results_go_only_to_this_servers_proposals() {
    let dir = tempfile::tempdir().unwrap();
    let mut f = open(dir.path());
    let (seq, mut rx) = f.waiters.register();
    f.machine
        .apply([
            write_at(1, &eval_write("e1"), 0, Some(Proposal { node: 2, seq })),
            write_at(2, &eval_write("e2"), 0, None),
        ])
        .await
        .unwrap();
    assert!(matches!(
        rx.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    f.machine
        .apply([
            write_at(3, &eval_write("e3"), 0, Some(mine(seq))),
            // One of this server's, from before a restart: nobody waits.
            write_at(4, &eval_write("e4"), 0, Some(mine(seq))),
        ])
        .await
        .unwrap();
    assert_eq!(received(&mut rx).unwrap().0, 3);
    assert_eq!(state_index(&f), 4);
}

// req: STS-3 (an invariant guard: an entry the state index is already past halts)
#[tokio::test]
async fn an_entry_below_the_state_halts() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = StateStore::new();
    store.txn(5).unwrap().commit();
    let (_leadership, watching) = watch::channel(None);
    let mut machine = Machine::open(
        dir.path().to_path_buf(),
        NODE,
        store,
        Waiters::default(),
        leader_handle(),
        watching,
        Arc::new(EventBroker::new(BUFFER_FRAMES, BUFFER_BYTES)),
    )
    .unwrap();
    machine
        .apply([write_at(1, &eval_write("e1"), 0, None)])
        .await
        .unwrap();
    let reason = machine.halted().unwrap();
    assert!(reason.starts_with("log entry 1: "), "{reason}");
}

// req: RFT-003
#[tokio::test]
async fn a_snapshot_that_cannot_be_kept_fails() {
    let dir = tempfile::tempdir().unwrap();
    let mut f = open(&dir.path().join("snapshots"));
    let (meta, data) = sent_snapshot(9, 2, "7-2-1");
    std::fs::remove_dir_all(dir.path().join("snapshots")).unwrap();
    assert!(f.machine.install_snapshot(&meta, data).await.is_err());
    let built = f
        .machine
        .get_snapshot_builder()
        .await
        .build_snapshot()
        .await;
    assert!(built.is_err());
    assert!(f.machine.get_current_snapshot().await.is_err());
}

#[tokio::test]
async fn failing_all_waiters_answers_each_with_the_error() {
    let waiters = Waiters::default();
    let (_, mut a) = waiters.register();
    let (_, mut b) = waiters.register();
    let halted = LogError::Halted("stop".into());
    waiters.fail_all(&halted);
    assert_eq!(received(&mut a).unwrap_err(), halted);
    assert_eq!(received(&mut b).unwrap_err(), halted);
}

/// A restarted server's writers do not take the numbers of the writes it
/// proposed before, which it may apply again from its log: each set of
/// waiters starts at a random number.
#[test]
fn a_new_set_of_waiters_numbers_elsewhere() {
    let before = Waiters::default();
    let (first, _rx) = before.register();
    let (last, _rx) = before.register();
    assert_eq!(last, first.wrapping_add(1));
    let (after, _rx) = Waiters::default().register();
    assert!(after != first && after != last, "{after} after {first}");
}

// req: spec 03 §3 (leadership-scoped: the leader hears of commits only while it leads)
#[tokio::test]
async fn reports_only_while_leading() {
    let dir = tempfile::tempdir().unwrap();
    let mut f = open(dir.path());
    let empty = f.machine.reader().snapshot();
    f.leader.with(|l| l.establish(&empty));
    let ready = |f: &Fixture| f.leader.read(|l| l.broker().stats().total_ready);

    f.machine
        .apply([write_at(1, &eval_write("e1"), 0, None)])
        .await
        .unwrap();
    assert_eq!(ready(&f), 0);

    f.leadership.send_replace(Some(1));
    f.machine
        .apply([write_at(2, &eval_write("e2"), 0, None)])
        .await
        .unwrap();
    assert_eq!(ready(&f), 1);
}

async fn snapshot_of(m: &mut Machine) -> kiyome_raft::openraft::storage::Snapshot<TypeConfig> {
    m.get_snapshot_builder()
        .await
        .build_snapshot()
        .await
        .unwrap()
}

#[derive(Debug, Clone)]
enum Op {
    Node(String, String),
    Namespace(String),
    Autopilot(u64),
    Variable(String, bool),
    NoVariable(String),
    Refused,
    Blank,
}

fn op() -> impl Strategy<Value = Op> {
    prop_oneof![
        ("[a-e]{1,2}", "[xy]").prop_map(|(id, pool)| Op::Node(id, pool)),
        "[a-e]{1,2}".prop_map(Op::Namespace),
        any::<u64>().prop_map(Op::Autopilot),
        ("[a-c]", any::<bool>()).prop_map(|(path, locked)| Op::Variable(path, locked)),
        "[a-c]".prop_map(Op::NoVariable),
        Just(Op::Refused),
        Just(Op::Blank),
    ]
}

fn payload(op: &Op) -> EntryPayload<TypeConfig> {
    let write = match op {
        Op::Node(id, pool) => Write::UpsertNode(Box::new(Node {
            id: id.clone(),
            node_pool: pool.clone(),
            status: "ready".into(),
            ..Default::default()
        })),
        Op::Namespace(name) => Write::UpsertNamespace(Box::new(Namespace {
            name: name.clone(),
            ..Default::default()
        })),
        Op::Autopilot(logs) => autopilot_write(*logs),
        Op::Variable(path, locked) => variable_write(path, *locked),
        Op::NoVariable(path) => Write::DeleteVariable {
            namespace: "default".into(),
            path: path.clone(),
            cas: None,
        },
        Op::Refused => refused_variable(),
        Op::Blank => return EntryPayload::Blank,
    };
    EntryPayload::Normal(encode(&write, 0, None).unwrap())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]
    // req: FSM-3
    #[test]
    fn restore_of_save_is_the_same_state(ops in prop::collection::vec(op(), 0..30)) {
        let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
        rt.block_on(async {
            let (a, b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
            let mut source = open(a.path()).machine;
            let entries = ops.iter().enumerate().map(|(i, op)| at(i as u64 + 1, payload(op)));
            source.apply(entries.collect::<Vec<_>>()).await.unwrap();
            let mut snapshot = snapshot_of(&mut source).await;
            let mut archive = Vec::new();
            snapshot.snapshot.read_to_end(&mut archive).await.unwrap();

            let mut copy = open(b.path()).machine;
            let mut buffer = copy.begin_receiving_snapshot().await.unwrap();
            buffer.write_all(&archive).await.unwrap();
            copy.install_snapshot(&snapshot.meta, buffer).await.unwrap();

            // The copy is at the source's index, with its base.
            assert_eq!(copy.reader().snapshot().index(), source.reader().snapshot().index());
            assert_eq!(copy.base(), source.base());
            assert_eq!(state(&copy), state(&source));
            assert_eq!(copy.applied_state().await.unwrap(), source.applied_state().await.unwrap());
            assert_eq!(copy.get_current_snapshot().await.unwrap().unwrap().meta, snapshot.meta);
        });
    }
}

/// An archive at `meta_index` of a state with the node `restored` and the
/// pending evaluation `kept`.
fn archive(meta_index: u64) -> Vec<u8> {
    let mut store = StateStore::new();
    let mut txn = store.next_txn();
    txn.upsert_node(Node {
        id: "restored".into(),
        ..Default::default()
    });
    txn.upsert_eval(eval("kept"));
    let meta = ArchiveMeta::new(1, meta_index, 0, Configuration::default(), 1);
    ronin_server::snapshot::save(&txn.commit(), &meta, 0).unwrap()
}

/// The archive of `meta_index`, sent under raft log index `log_index` with
/// snapshot ID `id`.
fn sent_snapshot(
    meta_index: u64,
    log_index: u64,
    id: &str,
) -> (SnapshotMeta<u64, BasicNode>, Box<ArchiveBuf>) {
    let meta = SnapshotMeta {
        last_log_id: Some(log_id(log_index)),
        last_membership: StoredMembership::new(
            Some(log_id(1)),
            Membership::new(vec![[NODE].into()], None),
        ),
        snapshot_id: id.into(),
    };
    (meta, Box::new(ArchiveBuf::from(archive(meta_index))))
}

// req: RFT-002, RFT-003 (raft restore, final review: neither building a large
// snapshot nor installing one keeps a runtime thread from Raft's heartbeats)
#[test]
fn a_large_snapshot_leaves_the_runtime_its_thread() {
    let dirs = [(); 2].map(|()| tempfile::tempdir().unwrap());
    let [mut from, mut to] = [0, 1].map(|n: usize| open(dirs[n].path()).machine);
    let evals = (0..50_000).map(|n| Arc::new(eval(&format!("e{n}"))));
    let write = Write::Deployments(DeploymentWrites {
        evals: evals.collect(),
        ..Default::default()
    });
    let entry = write_at(1, &write, 0, None);
    let (built, snapshot) = std::sync::mpsc::channel();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime.block_on(from.apply([entry])).unwrap();
    assert_leaves_the_thread(async move {
        built.send(from.build_snapshot().await.unwrap()).unwrap();
    });
    let snapshot = snapshot.recv().unwrap();
    let reader = to.reader();
    assert_leaves_the_thread(async move {
        let installed = to.install_snapshot(&snapshot.meta, snapshot.snapshot);
        installed.await.unwrap();
    });
    assert_eq!(reader.snapshot().evals().count(), 50_000);
}

// req: SNAP-001 (a snapshot from the leader takes no more memory than the
// leader sent: a part that begins behind the end is refused)
#[tokio::test]
async fn a_received_snapshot_has_no_gaps() {
    let dir = tempfile::tempdir().unwrap();
    let mut machine = open(dir.path()).machine;
    let mut buffer = machine.begin_receiving_snapshot().await.unwrap();
    buffer.write_all(&[1; 32]).await.unwrap();
    buffer.flush().await.unwrap();
    // A chunk sent again overwrites.
    buffer.seek(SeekFrom::Start(0)).await.unwrap();
    buffer.write_all(&[2; 16]).await.unwrap();
    for from in [33, u64::MAX - 1] {
        buffer.seek(SeekFrom::Start(from)).await.unwrap();
        let err = buffer.write_all(&[3; 4]).await.unwrap_err();
        assert_eq!(err.to_string(), "snapshot from leader has a gap");
    }
    buffer.seek(SeekFrom::Start(32)).await.unwrap();
    buffer.write_all(&[3; 4]).await.unwrap();
    let want = [[2; 16].as_slice(), &[1; 16], &[3; 4]].concat();
    assert_eq!(buffer.get_ref(), want);
}

// req: SNAP-001, RFT-003 (request limits Q7: a leader's snapshot is installed,
// and the own one opened, also when a client could not restore it)
#[tokio::test]
async fn a_machine_reads_what_a_client_may_not_send() {
    // Two records in 5 bytes.
    let dense = [0x80, 120, 0x80, 120, 0x80];
    StateStore::decode_snapshot(&dense).unwrap_err();
    let archive_meta = ArchiveMeta::new(1, 5, 0, Configuration::default(), 1);
    let archive = write_archive(Vec::new(), &archive_meta, &dense, 0).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let mut f = open(dir.path());
    let (meta, _) = sent_snapshot(5, 4, "1-2-1");
    let data = Box::new(ArchiveBuf::from(archive));
    f.machine.install_snapshot(&meta, data).await.unwrap();
    let records = |f: &Fixture| f.machine.reader().snapshot().opaque_records().count();
    assert_eq!(records(&f), 2);

    let mut f = open(dir.path());
    assert_eq!((state_index(&f), records(&f)), (5, 2), "the leader's");
    f.machine
        .apply([write_at(5, &eval_write("e1"), 0, None)])
        .await
        .unwrap();
    let built = snapshot_of(&mut f.machine).await.meta;
    let mut f = open(dir.path());
    assert_eq!((state_index(&f), records(&f)), (6, 2), "its own");
    let newest = f.machine.get_current_snapshot().await.unwrap().unwrap();
    assert_eq!(newest.meta, built);
}

// req: STS-3 (index rule: a snapshot install sets base and the index)
#[tokio::test]
async fn a_snapshot_install_sets_base() {
    let dir = tempfile::tempdir().unwrap();
    let mut f = open(dir.path());
    let (meta, data) = sent_snapshot(900, 10, "890-2-7");
    f.machine.install_snapshot(&meta, data).await.unwrap();
    assert_eq!((state_index(&f), f.machine.base()), (900, 890));
    assert!(f.machine.reader().snapshot().node("restored").is_some());
    assert_eq!(
        f.machine.applied_state().await.unwrap(),
        (meta.last_log_id, meta.last_membership.clone())
    );

    f.machine
        .apply([write_at(11, &eval_write("e1"), 0, None)])
        .await
        .unwrap();
    assert_eq!(state_index(&f), 901);

    // An archive above its log index plus base, an ID without a base,
    // and no archive at all are refused and change nothing.
    for (index, id) in [
        (921, "900-2-8"),
        (5, "leaders"),
        (5, "1-2"),
        (5, "1-2-x"),
        (5, "1-2-3-4"),
        (5, "18446744073709551615-2-1"),
    ] {
        let (refused, data) = sent_snapshot(index, 20, id);
        assert!(
            f.machine.install_snapshot(&refused, data).await.is_err(),
            "{id}"
        );
    }
    let (at_most, data) = sent_snapshot(920, 20, "900-2-8");
    let other = tempfile::tempdir().unwrap();
    let mut ok = open(other.path()).machine;
    ok.install_snapshot(&at_most, data).await.unwrap();
    let garbage = Box::new(ArchiveBuf::from(b"not gzip".to_vec()));
    assert!(f.machine.install_snapshot(&meta, garbage).await.is_err());
    assert_eq!((state_index(&f), f.machine.base()), (901, 890));
}

// req: RFT-003 (an archive at index 0, of a store never written, keeps the
// receiver's store and takes the log position)
#[tokio::test]
async fn an_unwritten_snapshot_keeps_the_store() {
    let dir = tempfile::tempdir().unwrap();
    let mut f = open(dir.path());
    let empty = StateStore::new().reader().snapshot();
    let archive = ronin_server::snapshot::save(
        &empty,
        &ArchiveMeta::new(1, 0, 0, Configuration::default(), 1),
        0,
    )
    .unwrap();
    let meta = SnapshotMeta {
        last_log_id: Some(log_id(1)),
        last_membership: StoredMembership::default(),
        snapshot_id: "0-2-1".into(),
    };
    f.machine
        .install_snapshot(&meta, Box::new(ArchiveBuf::from(archive)))
        .await
        .unwrap();
    assert_eq!(state_index(&f), 0);
    assert_eq!(f.machine.applied_state().await.unwrap().0, Some(log_id(1)));
}

// req: RFT-003 (a snapshot install answers the writers still waiting: their
// entries are in it or gone)
#[tokio::test]
async fn a_snapshot_install_answers_the_waiting_writers() {
    let dir = tempfile::tempdir().unwrap();
    let mut f = open(dir.path());
    let (_, mut rx) = f.waiters.register();
    let (meta, data) = sent_snapshot(5, 4, "1-2-1");
    f.machine.install_snapshot(&meta, data).await.unwrap();
    assert_eq!(received(&mut rx), Err(LogError::NotLeader(String::new())));
}

// req: FSM-2, STS-3 (an entry whose state index is out of range halts)
#[tokio::test]
async fn a_state_index_out_of_range_halts() {
    let dir = tempfile::tempdir().unwrap();
    let mut f = open(dir.path());
    let base = u64::MAX - 20;
    let (meta, data) = sent_snapshot(5, 20, &format!("{base}-2-1"));
    f.machine.install_snapshot(&meta, data).await.unwrap();
    f.machine
        .apply([write_at(21, &eval_write("e1"), 0, None)])
        .await
        .unwrap();
    assert!(f.machine.halted().unwrap().contains("out of range"));
    assert_eq!(state_index(&f), 5);
}

// req: RFT-003
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn open_loads_the_newest_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let mut f = open(dir.path());
    assert!(f.machine.get_current_snapshot().await.unwrap().is_none());
    f.machine
        .apply([write_at(1, &eval_write("e1"), 0, None)])
        .await
        .unwrap();
    snapshot_of(&mut f.machine).await;
    f.machine
        .apply([
            write_at(2, &eval_write("e2"), 0, None),
            at(3, EntryPayload::Blank),
        ])
        .await
        .unwrap();
    let newer = snapshot_of(&mut f.machine).await;

    let mut reopened = open(dir.path()).machine;
    assert_eq!(state(&reopened), state(&f.machine));
    // At the store's own index: the blank entry wrote nothing.
    assert_eq!(reopened.reader().snapshot().index(), 2);
    assert!(reopened.reader().snapshot().eval("e2").is_some());
    assert_eq!(
        reopened.applied_state().await.unwrap().0,
        newer.meta.last_log_id
    );
    let current = reopened.get_current_snapshot().await.unwrap().unwrap();
    assert_eq!(current.meta, newer.meta);
    assert_eq!(current.snapshot.get_ref(), newer.snapshot.get_ref());

    // A third snapshot, from the reopened machine: two pairs are kept, the
    // newest is its own.
    reopened
        .apply([write_at(4, &eval_write("e4"), 0, None)])
        .await
        .unwrap();
    let third = snapshot_of(&mut reopened).await;
    let mut files: Vec<String> = std::fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    files.sort();
    // Pair 1 is gone; the reopened machine went on after pair 2.
    let pair = |n: u64, ext: &str| format!("{n:020}.{ext}");
    assert_eq!(
        files,
        [
            pair(2, "json"),
            pair(2, "snap"),
            pair(3, "json"),
            pair(3, "snap")
        ]
    );
    assert_eq!(
        open(dir.path())
            .machine
            .get_current_snapshot()
            .await
            .unwrap()
            .unwrap()
            .meta,
        third.meta
    );
}

/// The write of an evaluation, then of all that only a Raft snapshot keeps,
/// as entries 1 to 4.
fn unsaved_writes() -> [RaftEntry<TypeConfig>; 4] {
    [
        write_at(1, &eval_write("e1"), 0, None),
        write_at(2, &autopilot_write(7), 0, None),
        write_at(3, &variable_write("free", false), 0, None),
        write_at(4, &variable_write("held", true), 0, None),
    ]
}

/// What an operator's save of `m`'s state has as `state.bin`.
fn saved(m: &Machine) -> Vec<u8> {
    let state = m.reader().snapshot();
    let meta = ArchiveMeta::new(1, state.index(), 0, Configuration::default(), 1);
    let archive = ronin_server::snapshot::save(&state, &meta, 0).unwrap();
    ronin_fsm::read_archive(archive.as_slice())
        .unwrap()
        .state_bin
}

// req: SNAP-002, FSM-3 (raft restore Task 6: what only a Raft snapshot keeps
// is in no save, also after a start from such a snapshot)
#[tokio::test]
async fn a_saved_snapshot_has_no_autopilot_configuration() {
    let (a, b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    // The same state without those writes.
    let mut bare = open(a.path()).machine;
    let writes = unsaved_writes();
    bare.apply([writes[0].clone()]).await.unwrap();
    let want = saved(&bare);

    let mut machine = open(b.path()).machine;
    machine.apply(writes).await.unwrap();
    assert_eq!(saved(&machine), want);
    snapshot_of(&mut machine).await;
    let reopened = open(b.path()).machine;
    assert_eq!(state(&reopened), state(&machine));
    assert_eq!(saved(&reopened), want);
}

// req: RFT-003 (raft restore Task 6: a snapshot of an earlier build has no
// autopilot configuration: it gets the default one, at the index every
// server's store starts with)
#[tokio::test]
async fn an_older_raft_snapshot_gets_the_default_autopilot_configuration() {
    let dir = tempfile::tempdir().unwrap();
    let mut machine = open(dir.path()).machine;
    let scheduler = Write::SchedulerConfig {
        config: Box::default(),
        cas: None,
    };
    let scheduler = write_at(5, &scheduler, 0, None);
    machine.apply(unsaved_writes()).await.unwrap();
    machine.apply([scheduler]).await.unwrap();
    snapshot_of(&mut machine).await;
    // An earlier build stored what an operator's save has.
    let before = machine.reader().snapshot();
    let meta = ArchiveMeta::new(1, before.index(), 0, Configuration::default(), 0);
    let older = ronin_server::snapshot::save(&before, &meta, 0).unwrap();
    std::fs::write(dir.path().join(format!("{:020}.snap", 1)), older).unwrap();

    let state = open(dir.path()).machine.reader().snapshot();
    assert_eq!(state.index(), 5);
    let default = AutopilotConfig {
        create_index: 1,
        modify_index: 1,
        ..Default::default()
    };
    assert_eq!(state.autopilot_config().map(|c| **c), Some(default));
    assert_eq!(state.scheduler_config(), before.scheduler_config());
    assert_eq!(state.variables(None, "").count(), 0);
}

/// A machine over `dir` that keeps restored archives there, one of each
/// `archives` among them.
fn restoring(dir: &Path, archives: &[&[u8]]) -> (Fixture, Vec<ArchiveId>) {
    let ids: Vec<_> = archives.iter().map(|a| id_of(a)).collect();
    std::fs::create_dir_all(dir.join("restores")).unwrap();
    for (id, archive) in ids.iter().zip(archives) {
        std::fs::write(file_of(dir, id), archive).unwrap();
    }
    let mut f = open(&dir.join("snapshots"));
    f.machine = f.machine.with_archives(dir).unwrap();
    (f, ids)
}

fn id_of(archive: &[u8]) -> ArchiveId {
    ArchiveId {
        sha256: sha2::Sha256::digest(archive).into(),
        size: archive.len().try_into().unwrap(),
    }
}

/// Where a server over `dir` keeps the archive `id`.
fn file_of(dir: &Path, id: &ArchiveId) -> PathBuf {
    let hex = id
        .sha256
        .iter()
        .fold(String::new(), |hex, b| format!("{hex}{b:02x}"));
    dir.join("restores").join(format!("{hex}.snap"))
}

/// The entry at `index` that restores `id`.
fn restore_at(index: u64, id: &ArchiveId, proposer: Option<Proposal>) -> RaftEntry<TypeConfig> {
    let entry = Entry {
        kind: RESTORE_KIND,
        ignore_unknown: false,
        now: 0,
        proposer,
        payload: kiyome_codec::to_vec(id).unwrap(),
    };
    at(index, EntryPayload::Normal(entry))
}

// req: STS-3, SNAP-001 (raft restore Q4, Q7: a restore lands above the log and
// the archive, and the next entry above it; what the archive lacks is there at
// the same index)
#[tokio::test]
async fn a_restore_lands_above_the_state_and_the_archive() {
    let dir = tempfile::tempdir().unwrap();
    let (mut f, ids) = restoring(dir.path(), &[&archive(1), &archive(50)]);
    let (low, high) = (&ids[0], &ids[1]);
    f.leader
        .with(|l| l.establish(&StateStore::new().snapshot()));
    let (seq, mut rx) = f.waiters.register();
    f.machine
        .apply([
            write_at(1, &eval_write("e1"), 0, None),
            at(2, EntryPayload::Blank),
            restore_at(3, low, Some(mine(seq))),
        ])
        .await
        .unwrap();
    // Below the log: at the entry's own index.
    assert_eq!(received(&mut rx), Ok((3, Applied::default())));
    assert_eq!((state_index(&f), f.machine.base()), (3, 0));
    let state = f.machine.reader().snapshot();
    assert!(state.eval("e1").is_none() && state.node("restored").is_some());
    assert_eq!(state.scheduler_config().unwrap().modify_index, 3);
    assert_eq!(state.autopilot_config().unwrap().modify_index, 3);
    assert_eq!(f.machine.applied_state().await.unwrap().0, Some(log_id(3)));
    // Above the log: above the archive's index.
    f.machine.apply([restore_at(4, high, None)]).await.unwrap();
    assert_eq!((state_index(&f), f.machine.base()), (51, 47));
    // Below the log again: above the state before it.
    f.machine.apply([restore_at(5, low, None)]).await.unwrap();
    assert_eq!((state_index(&f), f.machine.base()), (52, 47));
    // The leader started over on the restored state: `kept` is ready.
    assert_eq!(f.leader.read(|l| l.broker().stats().total_ready), 1);
    f.machine
        .apply([write_at(6, &eval_write("e6"), 0, None)])
        .await
        .unwrap();
    assert_eq!(state_index(&f), 53);
    assert_eq!(f.machine.halted(), None);
}

// req: SNAP-001 (raft restore Q7, Task 6: a file of the snapshot directory
// may be the last copy of a state, so an operator's restore takes all it has)
#[tokio::test]
async fn a_restored_raft_snapshot_gives_all_it_has() {
    let (a, b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let mut source = open(a.path()).machine;
    source.apply(unsaved_writes()).await.unwrap();
    let archive = snapshot_of(&mut source).await.snapshot.into_inner();
    let (mut f, ids) = restoring(b.path(), &[&archive]);
    let restore = restore_at(9, &ids[0], None);
    f.machine.apply([restore]).await.unwrap();
    assert_eq!(state_index(&f), 9);
    let (was, is) = (source.reader().snapshot(), f.machine.reader().snapshot());
    assert!(is.eval("e1").is_some());
    assert_eq!(is.autopilot_config().unwrap().max_trailing_logs, 7);
    assert_eq!(is.autopilot_config(), was.autopilot_config());
    assert_eq!(state(&f.machine).3, state(&source).3);
    assert_eq!(is.variables(None, "").count(), 2);
    assert_eq!(is.table_index(Table::Variables), 4);
    // What it lacks comes with the restore, and a save has no more than ever.
    assert_eq!(is.scheduler_config().unwrap().modify_index, 9);
    assert_eq!(is.opaque_records().count(), 0);
}

// --- The signing key (ADR-0018) ---

/// The write of a signing key that holds `key`.
fn key_write(key: &str) -> Write {
    Write::SigningKey(key.as_bytes().to_vec().into())
}

/// The signing key in `m`'s state, as text.
fn key_of(m: &Machine) -> Option<String> {
    let state = m.reader().snapshot();
    let key = state.signing_key()?;
    Some(String::from_utf8(key.as_bytes().to_vec()).unwrap())
}

// req: ACL-004, API-007 (the first key that is applied counts, a later one is
// no error; neither shows in an event, an evaluation or a table's index)
#[tokio::test]
async fn the_first_signing_key_counts() {
    let dir = tempfile::tempdir().unwrap();
    let mut f = open(dir.path());
    f.machine
        .apply([write_at(1, &eval_write("e1"), 0, None)])
        .await
        .unwrap();
    let before = f.machine.reader().snapshot();
    let mut events = f.events.subscribe(0);
    assert_eq!(events.next().await.unwrap().index, 1);
    for (index, key) in [(2, "first"), (3, "second")] {
        let (seq, mut rx) = f.waiters.register();
        let entry = write_at(index, &key_write(key), 0, Some(mine(seq)));
        f.machine.apply([entry]).await.unwrap();
        assert_eq!(received(&mut rx), Ok((index, Applied::default())));
        assert_eq!(key_of(&f.machine).as_deref(), Some("first"));
    }
    let after = f.machine.reader().snapshot();
    assert_eq!(after.index(), 3);
    assert!(after.table_indexes().eq(before.table_indexes()));
    assert!(after.evals().eq(before.evals()));
    f.machine
        .apply([write_at(4, &eval_write("e4"), 0, None)])
        .await
        .unwrap();
    assert_eq!(events.next().await.unwrap().index, 4);
}

// req: ACL-004, RFT-003, SNAP-002 (a start from a Raft snapshot and an install
// of the leader's give what the file has, a key or none; a save has none)
#[tokio::test]
async fn a_raft_snapshot_brings_its_signing_key() {
    let dirs = [(); 3].map(|()| tempfile::tempdir().unwrap());
    let [mut with, mut without, mut to] = [0, 1, 2].map(|n: usize| open(dirs[n].path()).machine);
    let eval = write_at(1, &eval_write("e1"), 0, None);
    without.apply([eval.clone()]).await.unwrap();
    with.apply([eval]).await.unwrap();
    with.apply([write_at(2, &key_write("the key"), 0, None)])
        .await
        .unwrap();
    assert_eq!(saved(&with), saved(&without));
    let snapshot = snapshot_of(&mut with).await;
    let reopened = open(dirs[0].path()).machine;
    assert_eq!(key_of(&reopened).as_deref(), Some("the key"));

    to.apply([write_at(1, &key_write("another"), 0, None)])
        .await
        .unwrap();
    to.install_snapshot(&snapshot.meta, snapshot.snapshot)
        .await
        .unwrap();
    assert_eq!(key_of(&to).as_deref(), Some("the key"));
    let bare = snapshot_of(&mut without).await;
    to.install_snapshot(&bare.meta, bare.snapshot)
        .await
        .unwrap();
    assert_eq!(key_of(&to), None);
}

// req: ACL-004, SNAP-001 (an operator's restore: of a save, or of a Raft
// snapshot without a key, the running key stays; of one with a key, whose nodes
// have identities signed with it, that one counts)
#[tokio::test]
async fn a_restore_keeps_the_signing_key_or_brings_its_own() {
    let dirs = [(); 3].map(|()| tempfile::tempdir().unwrap());
    let [mut keyed, mut older] = [0, 1].map(|n: usize| open(dirs[n].path()).machine);
    keyed
        .apply([write_at(1, &key_write("of the file"), 0, None)])
        .await
        .unwrap();
    older
        .apply([write_at(1, &eval_write("e1"), 0, None)])
        .await
        .unwrap();
    let keyed = snapshot_of(&mut keyed).await.snapshot.into_inner();
    let older = snapshot_of(&mut older).await.snapshot.into_inner();
    let (mut f, ids) = restoring(dirs[2].path(), &[&archive(1), &older, &keyed]);
    let mut restored = Vec::new();
    // Without a key on either side there is none.
    f.machine
        .apply([restore_at(1, &ids[0], None)])
        .await
        .unwrap();
    restored.push(key_of(&f.machine));
    f.machine
        .apply([write_at(2, &key_write("running"), 0, None)])
        .await
        .unwrap();
    for (index, id) in (3..).zip(&ids) {
        f.machine
            .apply([restore_at(index, id, None)])
            .await
            .unwrap();
        restored.push(key_of(&f.machine));
    }
    let restored: Vec<_> = restored.iter().map(Option::as_deref).collect();
    let (running, file) = (Some("running"), Some("of the file"));
    assert_eq!(restored, [None, running, running, file]);
}

// req: SEC-004, FSM-2 (why a damaged entry of a key halts the log, which goes
// to stderr and to every writer, shows none of it)
#[tokio::test]
async fn a_halt_at_a_signing_key_does_not_show_it() {
    let dir = tempfile::tempdir().unwrap();
    let mut f = open(dir.path());
    let mut entry = encode(&key_write("unused"), 0, None).unwrap();
    let damaged = std::collections::BTreeMap::from([("Cancel", "a private key")]);
    entry.payload = kiyome_codec::to_vec(&damaged).unwrap();
    f.machine
        .apply([at(1, EntryPayload::Normal(entry))])
        .await
        .unwrap();
    let reason = f.machine.halted().unwrap();
    assert!(reason.starts_with("log entry 1: decoding a log entry: "));
    assert!(!reason.contains("private"), "{reason}");
}

/// Applies a write, the restore of `id` and a write on `f`, which must halt
/// at the restore with nothing of it or after it applied; the reason.
async fn halts_at_the_restore(f: &mut Fixture, id: &ArchiveId) -> String {
    let (seq, mut rx) = f.waiters.register();
    f.machine
        .apply([
            write_at(1, &eval_write("e1"), 0, None),
            restore_at(2, id, Some(mine(seq))),
            write_at(3, &eval_write("e3"), 0, None),
        ])
        .await
        .unwrap();
    let reason = f.machine.halted().expect("halted");
    assert_eq!(received(&mut rx), Err(LogError::Halted(reason.clone())));
    let state = f.machine.reader().snapshot();
    assert_eq!((state.index(), f.machine.base()), (1, 0));
    assert!(state.eval("e1").is_some() && state.eval("e3").is_none());
    assert_eq!(f.machine.applied_state().await.unwrap().0, Some(log_id(1)));
    reason
}

// req: FSM-2, SNAP-001 (raft restore Q4)
#[tokio::test]
async fn a_missing_archive_halts_the_machine() {
    let dir = tempfile::tempdir().unwrap();
    let (mut f, _) = restoring(dir.path(), &[]);
    let id = id_of(&archive(5));
    let reason = halts_at_the_restore(&mut f, &id).await;
    let file = file_of(dir.path(), &id);
    let want = format!("log entry 2: restoring {}: ", file.display());
    assert!(reason.starts_with(&want), "{reason}");
    let way_out = "; in a group, copy this file from another server, or delete this server's \
                   data and let it join again";
    assert!(
        reason.contains("No such file") && reason.ends_with(way_out),
        "{reason}"
    );
    // A machine that keeps no archives has none either.
    let mut bare = open(&dir.path().join("other"));
    let reason = halts_at_the_restore(&mut bare, &id).await;
    assert_eq!(reason, "log entry 2: this server keeps no archives");
}

// req: FSM-2, SNAP-001 (raft restore Q4: also when what is wrong lies
// behind the end of the gzip stream)
#[tokio::test]
async fn a_damaged_archive_halts_the_machine() {
    let whole = [archive(5), vec![0; 100]].concat();
    let id = id_of(&whole);
    let flipped = |at: usize| {
        let mut bytes = whole.clone();
        bytes[at] ^= 1;
        bytes
    };
    let longer = [whole.as_slice(), &[0]].concat();
    let bad = [
        flipped(0),
        flipped(whole.len() / 3),
        flipped(whole.len() - 1),
        whole[..whole.len() - 1].to_vec(),
        longer,
    ];
    for bytes in bad {
        let dir = tempfile::tempdir().unwrap();
        let (mut f, _) = restoring(dir.path(), &[&whole]);
        let file = file_of(dir.path(), &id);
        std::fs::write(&file, bytes).unwrap();
        let reason = halts_at_the_restore(&mut f, &id).await;
        let want = format!("log entry 2: restoring {}: ", file.display());
        assert!(reason.starts_with(&want), "{reason}");
        // It lost its name (raft hardening Q2), which the next start says too.
        let aside = format!(
            " (a damaged file of it is kept as {}); in a group, copy this file",
            file.with_extension("damaged").display()
        );
        assert!(reason.contains(&aside), "{reason}");
        let mut next = open(&dir.path().join("snapshots"));
        next.machine = next.machine.with_archives(dir.path()).unwrap();
        let reason = halts_at_the_restore(&mut next, &id).await;
        assert_eq!(
            reason,
            format!(
                "log entry 2: restoring {}: snapshot archive: No such file or directory (os error \
                 2) (a damaged file of it is kept as {}); in a group, copy this file from another \
                 server, or delete this server's data and let it join again",
                file.display(),
                file.with_extension("damaged").display()
            )
        );
    }
}

// req: FSM-2, STS-3 (a restore entry that does not decode, or whose state
// index is out of range)
#[tokio::test]
async fn a_restore_that_cannot_be_applied_halts() {
    let dir = tempfile::tempdir().unwrap();
    let (mut f, ids) = restoring(dir.path(), &[&archive(u64::MAX)]);
    let reason = halts_at_the_restore(&mut f, &ids[0]).await;
    assert_eq!(reason, "log entry 2: its state index is out of range");
    // A halted machine stays halted for its first reason.
    f.machine
        .apply([restore_at(3, &ids[0], None)])
        .await
        .unwrap();
    assert_eq!(f.machine.halted(), Some(reason));

    let dir = tempfile::tempdir().unwrap();
    let (mut f, _) = restoring(dir.path(), &[]);
    f.machine
        .apply([at(1, unknown(RESTORE_KIND, false, None))])
        .await
        .unwrap();
    let reason = f.machine.halted().unwrap();
    assert!(reason.contains("decoding a log entry"), "{reason}");
}

/// Makes the archive `file` a pipe, which gives `bytes` when the test likes:
/// hears that it is read, lets it go on, and says whether that came in time.
fn as_pipe(
    file: PathBuf,
    bytes: Vec<u8>,
) -> (
    oneshot::Receiver<()>,
    mpsc::Sender<()>,
    std::thread::JoinHandle<bool>,
) {
    std::fs::remove_file(&file).unwrap();
    let made = std::process::Command::new("mkfifo").arg(&file).status();
    assert!(made.unwrap().success());
    let (opened, reading) = oneshot::channel();
    let (release, waits) = mpsc::channel();
    let writer = std::thread::spawn(move || {
        let mut pipe = std::fs::OpenOptions::new().write(true).open(file).unwrap();
        opened.send(()).unwrap();
        let in_time = waits.recv_timeout(Duration::from_secs(10)).is_ok();
        pipe.write_all(&bytes).unwrap();
        in_time
    });
    (reading, release, writer)
}

/// Has the next snapshot of a machine opened on `dir` panic: their numbers go
/// on above the one it leaves here, and overflow. Only a build with overflow
/// checks panics then: with `--release` the tests that use this fail.
fn overflow_snapshots(dir: &Path) {
    std::fs::create_dir_all(dir).unwrap();
    for ext in ["snap", "json.unreadable"] {
        std::fs::write(dir.join(format!("{}.{ext}", u64::MAX - 1)), b"x").unwrap();
    }
}

/// Builds a snapshot of `machine`, which panics.
async fn assert_build_panics(machine: &Machine) {
    let mut machine = machine.clone();
    let built = tokio::spawn(async move { machine.build_snapshot().await.map(drop) });
    assert!(built.await.unwrap_err().is_panic());
}

// req: FSM-2, SNAP-002 (raft hardening Q1: a panic while a snapshot is built
// or installed halts the machine, and no later install hides it)
#[tokio::test]
async fn a_panic_halts_for_good() {
    for what in ["build", "install"] {
        let dir = tempfile::tempdir().unwrap();
        overflow_snapshots(dir.path());
        let machine = open(dir.path()).machine;
        if what == "build" {
            assert_build_panics(&machine).await;
        }
        let mut installs = machine.clone();
        let installed = tokio::spawn(async move {
            let (meta, data) = sent_snapshot(7, 4, "3-2-1");
            installs.install_snapshot(&meta, data).await
        });
        assert!(installed.await.unwrap_err().is_panic());
        let halted = format!("raft: the snapshot {what} panicked");
        assert_eq!(machine.halted(), Some(halted), "the first reason stays");
        assert_eq!(machine.cleared_halt(), None);
    }
}

/// The clock of a leader: once armed, whoever asks it for the time says so,
/// waits until it is let go, and panics.
#[derive(Debug, Default)]
struct NoTime(Mutex<Option<(oneshot::Sender<()>, mpsc::Receiver<()>)>>);

impl Clock for NoTime {
    fn now(&self) -> jiff::Timestamp {
        let armed = self.0.lock().unwrap().take();
        if let Some((asked, go)) = armed {
            asked.send(()).unwrap();
            go.recv_timeout(Duration::from_secs(20)).unwrap();
            panic!("no time");
        }
        jiff::Timestamp::UNIX_EPOCH
    }

    fn monotonic(&self) -> Duration {
        Duration::ZERO
    }

    fn sleep(&self, _: Duration) -> Sleep {
        Box::pin(std::future::pending())
    }
}

// req: FSM-2, SNAP-002 (raft hardening Q1: an apply that panics leaves the
// store ahead of the last applied entry; a build that waited for it stores no
// such pair, from which every start would halt)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_build_behind_an_apply_that_panics_stores_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let f = open(dir.path());
    let clock = Arc::new(NoTime::default());
    let ids = Arc::new(SeqIdGen::default());
    let env = Env::new(clock.clone(), Arc::new(SeededRng::new(1)), ids);
    let state = f.machine.reader().snapshot();
    f.leader.with(|leader| {
        *leader = Leader::new(LeaderConfig::default(), &env);
        leader.establish(&state);
    });
    f.leadership.send(Some(1)).unwrap();
    // The leader looks at the time once this is committed.
    let waits = Evaluation {
        wait_until: ronin_structs::go::GoTime::from_unix(1, 0),
        ..eval("e1")
    };
    let write = Write::Deployments(DeploymentWrites {
        evals: vec![Arc::new(waits)],
        ..Default::default()
    });
    let entry = write_at(1, &write, 0, None);
    let (asked, asks) = oneshot::channel();
    let (go, going) = mpsc::channel();
    *clock.0.lock().unwrap() = Some((asked, going));
    let apply = tokio::spawn({
        let (mut machine, entry) = (f.machine.clone(), entry.clone());
        async move { machine.apply([entry]).await }
    });
    let asks = tokio::time::timeout(Duration::from_secs(20), asks).await;
    asks.expect("the entry is committed").unwrap();
    let thread = Arc::new(OnceLock::new());
    let behind = tokio::spawn({
        let (mut machine, thread) = (f.machine.clone(), Arc::clone(&thread));
        async move {
            thread
                .set(std::fs::read_link("/proc/thread-self").unwrap())
                .unwrap();
            machine.build_snapshot().await.map(drop)
        }
    });
    // From there on its thread sleeps only to wait for the machine.
    let waits = || {
        let status = thread
            .get()
            .map(|t| Path::new("/proc").join(t).join("status"));
        status.is_some_and(|s| std::fs::read_to_string(s).unwrap().contains("\nState:\tS"))
    };
    let begun = std::time::Instant::now();
    while !waits() {
        assert!(
            begun.elapsed() < Duration::from_secs(20),
            "it does not wait"
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    go.send(()).unwrap();
    assert!(apply.await.unwrap_err().is_panic());
    let built = behind.await.unwrap();
    let halted = Some("raft: the apply panicked".into());
    assert_eq!(f.machine.halted(), halted);

    let mut again = open(dir.path());
    again.machine.apply([entry]).await.unwrap();
    assert_eq!(again.machine.halted(), None);
    assert_eq!(state_index(&again), 1);
    let why = built.unwrap_err().to_string();
    assert!(why.contains("a panic left the state"), "{why}");
}

// req: FSM-2, SNAP-002 (raft hardening Q1: also a panic while a stored snapshot
// is read halts the machine)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_panic_in_a_snapshot_read_halts_the_machine() {
    let dir = tempfile::tempdir().unwrap();
    let machine = open(dir.path()).machine;
    let mut reads = machine.clone();
    // tokio refuses to give a thread away in a `LocalSet`: with a panic.
    let local = tokio::task::LocalSet::new();
    let read = local.spawn_local(async move { reads.get_current_snapshot().await.map(drop) });
    let read = local.run_until(read).await;
    assert!(read.unwrap_err().is_panic());
    let halted = Some("raft: the snapshot read panicked".into());
    assert_eq!(machine.halted(), halted);
}

// req: FSM-2, SNAP-001 (raft hardening Q1: a build can panic while the archive
// of a restore is decoded; the halted machine does not apply the restore then)
#[tokio::test]
async fn a_halt_while_a_restore_is_decoded_stops_it() {
    let dir = tempfile::tempdir().unwrap();
    let bytes = archive(5);
    overflow_snapshots(&dir.path().join("snapshots"));
    let (f, ids) = restoring(dir.path(), &[&bytes]);
    let (reading, release, writer) = as_pipe(file_of(dir.path(), &ids[0]), bytes);
    let apply = tokio::spawn({
        let (mut machine, restore) = (f.machine.clone(), restore_at(1, &ids[0], None));
        async move { machine.apply([restore]).await }
    });
    let reads = tokio::time::timeout(Duration::from_secs(20), reading).await;
    reads.expect("the archive is read").unwrap();
    assert_build_panics(&f.machine).await;
    release.send(()).unwrap();
    assert!(writer.join().unwrap(), "in time");
    apply.await.unwrap().unwrap();
    assert!(f.machine.reader().snapshot().node("restored").is_none());
    let halted = Some("raft: the snapshot build panicked".into());
    assert_eq!(f.machine.halted(), halted);
}

// req: RFT-003, SNAP-001 (raft restore Q4: decoding takes seconds, and holds
// neither the machine nor, on a runtime of one thread, any other task)
#[tokio::test]
async fn a_decoding_apply_does_not_hold_the_machine() {
    let dir = tempfile::tempdir().unwrap();
    let bytes = archive(5);
    let (mut f, ids) = restoring(dir.path(), &[&bytes]);
    f.machine
        .apply([write_at(1, &eval_write("e1"), 0, None)])
        .await
        .unwrap();
    let (reading, release, writer) = as_pipe(file_of(dir.path(), &ids[0]), bytes);
    let apply = tokio::spawn({
        let mut machine = f.machine.clone();
        let entries = [
            restore_at(2, &ids[0], None),
            write_at(3, &eval_write("e3"), 0, None),
        ];
        async move { machine.apply(entries).await }
    });
    let reads = tokio::time::timeout(Duration::from_secs(20), reading).await;
    reads.expect("the archive is read").unwrap();
    assert_eq!(f.machine.halted(), None);
    let state = f.machine.reader().snapshot();
    assert_eq!(state.index(), 1, "the old state answers");
    assert_eq!(f.machine.applied_state().await.unwrap().0, Some(log_id(1)));
    release.send(()).unwrap();
    assert!(writer.join().unwrap(), "the machine was held");
    apply.await.unwrap().unwrap();
    let state = f.machine.reader().snapshot();
    assert!(state.node("restored").is_some() && state.eval("e3").is_some());
    assert_eq!(state.index(), 7);
}

// req: STS-3 (a server that installs a snapshot is at the index of one that
// applied the entries)
#[tokio::test]
async fn an_installed_server_matches_one_that_applied() {
    let (a, b) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let (f, ids) = restoring(a.path(), &[&archive(10)]);
    let mut first = f.machine;
    // A restore moves base, which the snapshot carries.
    first
        .apply([
            restore_at(1, &ids[0], None),
            write_at(2, &eval_write("e2"), 0, None),
            at(3, EntryPayload::Blank),
            write_at(4, &refused_variable(), 0, None),
            at(5, unknown(200, true, None)),
        ])
        .await
        .unwrap();
    assert_eq!((first.reader().snapshot().index(), first.base()), (12, 10));

    let snapshot = snapshot_of(&mut first).await;
    let mut second = open(b.path()).machine;
    second
        .install_snapshot(
            &snapshot.meta,
            Box::new(ArchiveBuf::from(snapshot.snapshot.into_inner())),
        )
        .await
        .unwrap();
    assert_eq!(
        (second.reader().snapshot().index(), second.base()),
        (12, 10)
    );

    let next = [write_at(6, &eval_write("e6"), 0, None)];
    first.apply(next.clone()).await.unwrap();
    second.apply(next).await.unwrap();
    assert_eq!(first.reader().snapshot().index(), 16);
    assert_eq!(second.reader().snapshot().index(), 16);
    assert_eq!(state(&first), state(&second));
}

// req: FSM-2 (a halted machine snapshots its frozen state once and hands
// that pair back; an install brings it back)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_halted_machine_snapshots_its_frozen_state() {
    let dir = tempfile::tempdir().unwrap();
    let mut f = open(dir.path());
    f.machine
        .apply([write_at(1, &eval_write("e1"), 0, None)])
        .await
        .unwrap();
    let before = snapshot_of(&mut f.machine).await;
    f.machine
        .apply([
            write_at(2, &eval_write("e2"), 0, None),
            at(3, unknown(200, false, None)),
        ])
        .await
        .unwrap();
    let reason = f.machine.halted().unwrap();
    let before_halt = state(&f.machine);

    let frozen = snapshot_of(&mut f.machine).await;
    assert_ne!(frozen.meta.snapshot_id, before.meta.snapshot_id);
    assert_eq!(frozen.meta.last_log_id, Some(log_id(2)));
    let again = snapshot_of(&mut f.machine).await;
    assert_eq!(again.meta, frozen.meta);
    assert_eq!(again.snapshot.get_ref(), frozen.snapshot.get_ref());
    assert_eq!(dir_files(dir.path()).len(), 4);
    assert_eq!((state(&f.machine), state_index(&f)), (before_halt, 2));
    assert_eq!(f.machine.halted(), Some(reason.clone()));
    let halts = f.machine.halts();
    assert_eq!(*halts.borrow(), Some(reason.clone()));

    // The install clears the halt and keeps its reason.
    assert_eq!(f.machine.cleared_halt(), None);
    let (meta, data) = sent_snapshot(7, 4, "3-2-1");
    f.machine.install_snapshot(&meta, data).await.unwrap();
    assert_eq!(f.machine.halted(), None);
    assert_eq!(*halts.borrow(), None);
    assert_eq!(f.machine.cleared_halt(), Some(reason));
    f.machine
        .apply([write_at(5, &eval_write("e5"), 0, None)])
        .await
        .unwrap();
    assert_eq!(state_index(&f), 8);
}

fn dir_files(dir: &Path) -> Vec<String> {
    let mut files: Vec<String> = std::fs::read_dir(dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .collect();
    files.sort();
    files
}

// req: RFT-003 (an unreadable newest pair falls back to the older one, and
// stderr says so, also when the pair stays one)
#[tokio::test]
async fn open_falls_back_to_the_older_pair() {
    if let Some(shown) = stderr_of("open_falls_back_to_the_older_pair") {
        let lines: Vec<&str> = shown.lines().filter(|l| l.contains("raft: ")).collect();
        assert_eq!(lines.len(), 2, "{shown}");
        let why = "snapshot directory: Is a directory (os error 21)";
        let want = format!(
            "raft: snapshot {:020}.snap does not read: {why}; using {:020}.snap",
            2, 1
        );
        assert_eq!(lines[1], want);
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let mut f = open(dir.path());
    f.machine
        .apply([write_at(1, &eval_write("e1"), 0, None)])
        .await
        .unwrap();
    let older = snapshot_of(&mut f.machine).await;
    f.machine
        .apply([write_at(2, &eval_write("e2"), 0, None)])
        .await
        .unwrap();
    let newer = snapshot_of(&mut f.machine).await;
    let files = dir_files(dir.path());
    std::fs::write(dir.path().join(&files[3]), b"not gzip").unwrap();

    let mut reopened = open(dir.path()).machine;
    assert_eq!(reopened.reader().snapshot().index(), 1);
    assert_eq!(
        reopened.applied_state().await.unwrap().0,
        older.meta.last_log_id
    );
    // It serves the pair it loaded; the other counts as none any more.
    let current = reopened.get_current_snapshot().await.unwrap().unwrap();
    assert_eq!(current.meta, older.meta);
    assert!(!dir.path().join(&files[2]).exists());

    // A newer pair that fails to read, not to decode, stays.
    let blocked = dir.path().join(&files[3]);
    std::fs::remove_file(&blocked).unwrap();
    std::fs::create_dir(&blocked).unwrap();
    let meta = serde_json::to_vec(&newer.meta).unwrap();
    std::fs::write(dir.path().join(&files[2]), meta).unwrap();
    let pairs_before = dir_files(dir.path());
    let reopened = open(dir.path()).machine;
    assert_eq!(reopened.reader().snapshot().index(), 1);
    assert_eq!(dir_files(dir.path()), pairs_before);
    std::fs::remove_dir(&blocked).unwrap();

    // No pair reads: the machine does not open.
    std::fs::write(dir.path().join(&files[0]), b"{").unwrap();
    let (_leadership, watching) = watch::channel(None);
    let opened = Machine::open(
        dir.path().to_path_buf(),
        NODE,
        StateStore::new(),
        Waiters::default(),
        leader_handle(),
        watching,
        Arc::new(EventBroker::new(BUFFER_FRAMES, BUFFER_BYTES)),
    );
    assert!(opened.is_err());
}

// req: RFT-003 (a newer pair that does not read is kept, its `.json` renamed
// to `.json.unreadable`: it may be the last copy of what it holds. stderr says
// so once, not at the next opens. openraft is served the older pair, and no
// later snapshot takes its number)
#[tokio::test]
async fn an_unreadable_newer_pair_is_kept() {
    if let Some(shown) = stderr_of("an_unreadable_newer_pair_is_kept") {
        let lines: Vec<&str> = shown.lines().filter(|l| l.contains("raft: ")).collect();
        let why = "snapshot archive: gzip: unexpected end of file";
        let want = format!(
            "raft: snapshot {:020}.snap does not read: {why}; using {:020}.snap",
            2, 1
        );
        assert_eq!(lines, [want], "{shown}");
        return;
    }
    let dir = tempfile::tempdir().unwrap();
    let mut f = open(dir.path());
    let mut metas = Vec::new();
    for index in 1..=2 {
        let write = eval_write(&format!("e{index}"));
        f.machine
            .apply([write_at(index, &write, 0, None)])
            .await
            .unwrap();
        metas.push(snapshot_of(&mut f.machine).await.meta);
    }
    let name = |n: u64, ext: &str| format!("{n:020}.{ext}");
    let broken = dir.path().join(name(2, "snap"));
    std::fs::write(&broken, b"not gzip").unwrap();
    let kept = [
        name(1, "json"),
        name(1, "snap"),
        name(2, "json.unreadable"),
        name(2, "snap"),
    ];
    // The second open tidies the directory again.
    for _ in 0..2 {
        let mut reopened = open(dir.path()).machine;
        assert_eq!(reopened.reader().snapshot().index(), 1);
        let served = reopened.get_current_snapshot().await.unwrap().unwrap();
        assert_eq!(served.meta, metas[0]);
        assert_eq!(dir_files(dir.path()), kept);
    }
    let meta = std::fs::read(dir.path().join(&kept[2])).unwrap();
    assert_eq!(meta, serde_json::to_vec(&metas[1]).unwrap());

    let mut f = open(dir.path());
    snapshot_of(&mut f.machine).await;
    assert_eq!(std::fs::read(&broken).unwrap(), b"not gzip");
    assert!(dir.path().join(name(3, "json")).exists());
}

// req: RFT-003 (an old pair that cannot be deleted does not fail the new
// one, which is stored by then)
#[tokio::test]
async fn an_old_pair_that_cannot_be_deleted_does_not_fail_the_snapshot() {
    let dir = tempfile::tempdir().unwrap();
    let mut f = open(dir.path());
    for index in 1..=2 {
        let write = eval_write(&format!("e{index}"));
        f.machine
            .apply([write_at(index, &write, 0, None)])
            .await
            .unwrap();
        snapshot_of(&mut f.machine).await;
    }
    let old = dir.path().join(format!("{:020}.json", 1));
    std::fs::remove_file(&old).unwrap();
    std::fs::create_dir(&old).unwrap();
    f.machine
        .apply([write_at(3, &eval_write("e3"), 0, None)])
        .await
        .unwrap();
    f.machine.build_snapshot().await.unwrap();
    assert!(old.exists());
    let stored = f.machine.get_current_snapshot().await.unwrap().unwrap();
    assert_eq!(stored.meta.last_log_id, Some(log_id(3)));
}

// req: RFT-003 (open removes what an interrupted write left)
#[tokio::test]
async fn open_removes_leftovers() {
    let dir = tempfile::tempdir().unwrap();
    let mut f = open(dir.path());
    f.machine
        .apply([write_at(1, &eval_write("e1"), 0, None)])
        .await
        .unwrap();
    snapshot_of(&mut f.machine).await;
    let kept = dir_files(dir.path());
    for stray in [
        "00000000000000000001.snap.tmp",
        "00000000000000000001.json.tmp",
        "00000000000000000007.snap",
        "00000000000000000008.json",
    ] {
        std::fs::write(dir.path().join(stray), b"x").unwrap();
    }
    // A file that is not the machine's stays.
    std::fs::write(dir.path().join("notes"), b"x").unwrap();
    let reopened = open(dir.path()).machine;
    let mut kept = kept;
    kept.push("notes".into());
    assert_eq!(dir_files(dir.path()), kept);
    assert_eq!(reopened.reader().snapshot().index(), 1);
}

// req: FSM-2 (a halted machine builds a pair of its frozen state when none
// on disk is it)
#[tokio::test]
async fn a_halted_machine_builds_when_no_pair_is_its_state() {
    let dir = tempfile::tempdir().unwrap();
    let mut f = open(dir.path());
    f.machine
        .apply([at(1, unknown(200, false, None))])
        .await
        .unwrap();
    // No pair at all.
    let first = snapshot_of(&mut f.machine).await;
    assert_eq!(first.meta.last_log_id, None);

    let other = tempfile::tempdir().unwrap();
    let mut g = open(other.path());
    g.machine
        .apply([write_at(1, &eval_write("e1"), 0, None)])
        .await
        .unwrap();
    let older = snapshot_of(&mut g.machine).await;
    g.machine
        .apply([at(2, EntryPayload::Blank), at(3, unknown(200, false, None))])
        .await
        .unwrap();
    // A pair of an older applied ID.
    let frozen = snapshot_of(&mut g.machine).await;
    assert_ne!(frozen.meta.snapshot_id, older.meta.snapshot_id);
    assert_eq!(frozen.meta.last_log_id, Some(log_id(2)));
    // A pair whose metadata does not read.
    let files = dir_files(other.path());
    let newest_meta = &files[files.len() - 2];
    std::fs::write(other.path().join(newest_meta), b"{").unwrap();
    let rebuilt = snapshot_of(&mut g.machine).await;
    assert_ne!(rebuilt.meta.snapshot_id, frozen.meta.snapshot_id);
    assert_eq!(rebuilt.meta.last_log_id, Some(log_id(2)));
}
