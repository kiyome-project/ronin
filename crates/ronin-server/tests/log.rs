//! The local log: writes applied one at a time at the next index and
//! reported to the leader (spec 05 §2; jobs HTTP API plan Q31, Task 21).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::sync::Arc;
use std::time::Duration;

use indexmap::IndexMap;
use kiyome_core::{Env, Supervisor};
use kiyome_testkit::{FakeClock, SeededRng, SeqIdGen};
use ronin_server::commit::Write;
use ronin_server::drainer::DrainWrites;
use ronin_server::log::{LocalLog, Log};
use ronin_server::plan_request::PlanRequest;
use ronin_server::{Leader, LeaderConfig, LeaderHandle};
use ronin_state::StateStore;
use ronin_structs::{Allocation, Evaluation, Node};
use tokio::sync::watch;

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

/// A log over an empty store, with its leader handle.
fn log() -> (Arc<LocalLog>, LeaderHandle) {
    log_over(StateStore::new())
}

/// A log over `store`, with its leader handle.
fn log_over(store: StateStore) -> (Arc<LocalLog>, LeaderHandle) {
    let clock = Arc::new(FakeClock::new(jiff::Timestamp::UNIX_EPOCH));
    let env = Env::new(
        clock.clone(),
        Arc::new(SeededRng::new(1)),
        Arc::new(SeqIdGen::default()),
    );
    let handle = LeaderHandle::new(Leader::new(LeaderConfig::default(), &env), clock.clone());
    let log = Arc::new(LocalLog::new(
        store,
        handle.clone(),
        clock,
        Arc::new(SeqIdGen::default()),
    ));
    (log, handle)
}

fn drain_eval(id: &str) -> Write {
    Write::Drain(DrainWrites {
        evals: vec![Arc::new(eval(id))],
        ..Default::default()
    })
}

// req: STS-4 (concurrent writes each get their own index, in order)
#[tokio::test]
async fn writes_apply_in_order_at_the_next_index() {
    let (log, _) = log();
    let writes = (0..10).map(|i| {
        let log = Arc::clone(&log);
        tokio::spawn(async move { log.write(drain_eval(&format!("e{i}"))).await.unwrap() })
    });
    let mut indexes: Vec<u64> = Vec::new();
    for w in writes {
        let (index, applied) = w.await.unwrap();
        let id = applied.evals[0].id.clone();
        let stored = log.reader().snapshot().eval(&id).unwrap().modify_index;
        assert_eq!(stored, index, "{id}");
        indexes.push(index);
    }
    indexes.sort_unstable();
    assert_eq!(indexes, (1..=10).collect::<Vec<u64>>());
    assert_eq!(log.reader().snapshot().index(), 10);
}

// req: STS-4 (a node registration write)
#[tokio::test]
async fn a_node_is_written_and_reported() {
    let (log, handle) = log();
    handle.with(|l| l.establish(&log.reader().snapshot()));
    let node = Node {
        id: "n1".into(),
        status: "ready".into(),
        scheduling_eligibility: "eligible".into(),
        ..Default::default()
    };
    let (index, applied) = log.write(Write::UpsertNode(Box::new(node))).await.unwrap();
    let stored = log.reader().snapshot().node("n1").unwrap().clone();
    assert_eq!((stored.create_index, stored.modify_index), (index, index));
    assert_eq!(applied.nodes.len(), 1);
}

// req: STS-4 (the outbox loop commits what the leader wants written)
#[tokio::test]
async fn the_outbox_loop_commits_a_submitted_plan() {
    let (log, handle) = log();
    let supervisor = Supervisor::new("test");
    let (_lead, leadership) = watch::channel(Some(1));
    supervisor.spawn({
        let handle = handle.clone();
        let reader = log.reader();
        let supervisor = supervisor.clone();
        move |_| ronin_server::run(handle, reader, leadership, supervisor)
    });
    supervisor.spawn({
        let log = Arc::clone(&log);
        move |stop| log.run_outbox(stop)
    });
    // Wait for the term to start, then put an evaluation and an allocation
    // in the state through the log.
    tokio::time::timeout(Duration::from_secs(5), async {
        while !handle.read(Leader::is_leader) {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let alloc = Allocation {
        id: "a0".into(),
        namespace: "default".into(),
        job_id: "job-e1".into(),
        node_id: "n1".into(),
        desired_status: "run".into(),
        client_status: "running".into(),
        ..Default::default()
    };
    log.write(Write::Plan(
        ronin_server::applier::PlanQueue::default().ticket(),
        ronin_server::applier::PlanResult {
            committed: PlanRequest {
                upsert: IndexMap::from([("n1".to_string(), vec![alloc.clone()])]),
                ..Default::default()
            },
            ..Default::default()
        },
    ))
    .await
    .unwrap();
    log.write(drain_eval("e1")).await.unwrap();
    let delivery = handle
        .dequeue(&["service"], Duration::from_secs(5))
        .await
        .expect("the committed evaluation is delivered");
    let (_, index) = tokio::time::timeout(
        Duration::from_secs(5),
        handle.submit_plan(PlanRequest {
            eval_id: "e1".into(),
            eval_token: delivery.token,
            stop: IndexMap::from([(
                "n1".to_string(),
                vec![Allocation {
                    desired_status: "stop".into(),
                    ..alloc
                }],
            )]),
            ..Default::default()
        }),
    )
    .await
    .expect("the plan commits")
    .unwrap();
    let a0 = log.reader().snapshot().alloc("a0").unwrap().clone();
    assert_eq!(
        (a0.desired_status.as_str(), a0.modify_index),
        ("stop", index)
    );
    supervisor
        .shutdown(
            &FakeClock::new(jiff::Timestamp::UNIX_EPOCH),
            Duration::from_secs(5),
        )
        .await
        .unwrap();
}

// req: STS-4 (a halted log refuses every later write with its first
// reason, and says it halted)
#[tokio::test]
async fn a_halted_log_refuses_writes() {
    let (log, _) = log();
    log.write(drain_eval("e1")).await.unwrap();
    log.halt("the leader runtime ended");
    log.halt("a later reason");
    let refused = log.write(drain_eval("e2")).await;
    assert_eq!(
        refused,
        Err(ronin_server::log::LogError::Halted(
            "the leader runtime ended".into()
        ))
    );
    assert_eq!(log.reader().snapshot().index(), 1, "nothing written");
    let reason = tokio::time::timeout(Duration::from_secs(1), log.halted())
        .await
        .unwrap();
    assert_eq!(reason, "the leader runtime ended");
}

// req: STS-4 (the outbox loop of a halted log ends with the halt)
#[tokio::test]
async fn the_outbox_loop_ends_when_the_log_halts() {
    let (log, _) = log();
    let stop = tokio_util::sync::CancellationToken::new();
    let looped = tokio::spawn(Arc::clone(&log).run_outbox(stop));
    log.halt("boom");
    let ended = tokio::time::timeout(Duration::from_secs(1), looped)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        ended,
        Err(ronin_server::log::LogError::Halted("boom".into()))
    );
}

// req: STS-4 (a server task that ends or panics while the server is not
// stopping halts the log; one that ends on stop does not)
#[tokio::test]
async fn a_server_task_that_ends_halts_the_log() {
    for (panics, stopping, halted) in [
        (true, false, Some("the outbox loop panicked")),
        (false, false, Some("the outbox loop ended")),
        (false, true, None),
    ] {
        let (log, _) = log();
        let stop = tokio_util::sync::CancellationToken::new();
        if stopping {
            stop.cancel();
        }
        let task = tokio::spawn(async move {
            assert!(!panics, "the task fails");
        });
        Arc::clone(&log)
            .halt_when_done("the outbox loop", task, stop)
            .await;
        let got = log.write(drain_eval("e1")).await.err();
        assert_eq!(
            got,
            halted.map(|r| ronin_server::log::LogError::Halted(r.into())),
            "panics {panics}, stopping {stopping}"
        );
    }
}

/// A snapshot archive of `store`'s committed state.
fn archive_of(store: &StateStore) -> Vec<u8> {
    use ronin_fsm::archive::{Configuration, SnapshotMeta};
    let state = store.reader().snapshot();
    let meta = SnapshotMeta::new(1, state.index(), 0, Configuration::default(), 1);
    ronin_server::snapshot::save(&state, &meta, 0).unwrap()
}

/// A snapshot of a Raft group with the signing key `key`.
fn with_key(key: &[u8]) -> Vec<u8> {
    use ronin_fsm::archive::{Configuration, SnapshotMeta, write_archive};
    let mut store = StateStore::new();
    let mut txn = store.next_txn();
    txn.set_missing_signing_key(key.to_vec().into());
    txn.commit();
    let mut bin = Vec::new();
    let state = store.reader().snapshot();
    ronin_state::StateExt::write_raft_snapshot(&*state, &mut bin).unwrap();
    let meta = SnapshotMeta::new(1, 5, 0, Configuration::default(), 1);
    write_archive(Vec::new(), &meta, &bin, 0).unwrap()
}

/// The 2.0.7 capture snapshot.
fn captured() -> Vec<u8> {
    std::fs::read(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/wire/rpc/nomad-2.0.7/snapshot.snap"
    ))
    .unwrap()
}

// req: SNAP-001 (a restore lands above both the log's index and the
// snapshot's; the tables keep the snapshot's indexes; plan Q101)
#[tokio::test]
async fn a_restore_takes_the_next_index() {
    use ronin_state::Table;
    // A snapshot at index 2 with one evaluation.
    let mut older = StateStore::new();
    ronin_server::node_pools::bootstrap(&mut older);
    let mut txn = older.next_txn();
    txn.upsert_eval(eval("old"));
    txn.commit();
    let older = archive_of(&older);
    // A log already at index 5.
    let (log, _) = crate::log();
    for id in ["a", "b", "c", "d", "e"] {
        log.write(drain_eval(id)).await.unwrap();
    }
    assert_eq!(log.reader().snapshot().index(), 5);
    let index = log
        .restore(Box::new(std::io::Cursor::new(older)))
        .await
        .unwrap();
    assert_eq!(index, 6);
    let state = log.reader().snapshot();
    assert_eq!(state.index(), 6);
    assert_eq!(state.table_index(Table::Evals), 2);
    assert!(state.eval("old").is_some());
    assert!(state.eval("a").is_none(), "the state is the snapshot's");
    // A snapshot ahead of the log: the restore lands above it.
    let (log, _) = crate::log();
    let index = log
        .restore(Box::new(std::io::Cursor::new(captured())))
        .await
        .unwrap();
    assert_eq!(index, 47);
    // The capture's own table index (its job list answers 46, the
    // summaries' index).
    assert_eq!(log.reader().snapshot().table_index(Table::Jobs), 44);
}

// req: SNAP-001 (what a snapshot lacks comes with its restore, at the same
// index: the scheduler configuration when missing, the autopilot configuration
// always; plan Q101, H15 ruling, raft restore Q7)
#[tokio::test]
async fn a_restore_sets_the_missing_configurations() {
    // No scheduler configuration in the snapshot.
    let mut bare = StateStore::new();
    let mut txn = bare.next_txn();
    txn.upsert_eval(eval("x"));
    txn.commit();
    let (log, _) = crate::log();
    let index = log
        .restore(Box::new(std::io::Cursor::new(archive_of(&bare))))
        .await
        .unwrap();
    let state = log.reader().snapshot();
    let sched = state.scheduler_config().unwrap();
    assert_eq!(sched.scheduler_algorithm, "binpack");
    assert!(sched.preemption_config.system_scheduler_enabled);
    assert_eq!(sched.create_index, index);
    let auto = state.autopilot_config().unwrap();
    assert_eq!(auto.create_index, index);
    assert_eq!(auto.max_trailing_logs, 250);
    // A snapshot with one keeps it; autopilot is written anew all the same.
    let mut full = StateStore::new();
    ronin_server::node_pools::bootstrap(&mut full);
    let (log, _) = crate::log();
    let index = log
        .restore(Box::new(std::io::Cursor::new(archive_of(&full))))
        .await
        .unwrap();
    let state = log.reader().snapshot();
    assert_eq!(state.scheduler_config().unwrap().create_index, 1);
    assert_eq!(state.autopilot_config().unwrap().create_index, index);
}

// req: SNAP-001, FSM-2 (the leader starts over on the restored state: a
// pending evaluation of the snapshot is queued; a delivery from before the
// restore cannot be acked; plan Q101)
#[tokio::test]
async fn the_leader_starts_over_after_a_restore() {
    let (log, handle) = crate::log();
    handle.with(|l| l.establish(&log.reader().snapshot()));
    log.write(drain_eval("before")).await.unwrap();
    let delivery = handle
        .with(|l| l.broker_mut().dequeue(&["service"]))
        .expect("queued");
    let mut snap = StateStore::new();
    let mut txn = snap.next_txn();
    txn.upsert_eval(eval("restored"));
    txn.commit();
    log.restore(Box::new(std::io::Cursor::new(archive_of(&snap))))
        .await
        .unwrap();
    assert!(
        handle
            .with(|l| l.ack(&delivery.eval.id, &delivery.token))
            .is_err()
    );
    let next = handle
        .with(|l| l.broker_mut().dequeue(&["service"]))
        .expect("the snapshot's evaluation");
    assert_eq!(next.eval.id, "restored");
}

/// An upload whose reader panics.
struct Panics;

impl std::io::Read for Panics {
    fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
        panic!("a test's upload")
    }
}

// req: SNAP-001, ACL-004 (a readable signing key comes with its file)
#[tokio::test]
async fn a_restore_brings_a_signing_key_that_can_be_read() {
    let key = ronin_identity::SigningKey::generate().unwrap();
    let pkcs8 = key.pkcs8().unwrap();
    let (log, _) = crate::log();
    let archive = Box::new(std::io::Cursor::new(with_key(&pkcs8)));
    log.restore(archive).await.unwrap();
    let state = log.reader().snapshot();
    assert_eq!(state.signing_key().unwrap().as_bytes(), pkcs8);
}

// req: SNAP-001 (a restore that fails changes nothing; plan Q101)
#[tokio::test]
async fn a_failed_restore_changes_nothing() {
    use ronin_server::snapshot::RestoreError;
    let (log, _) = crate::log();
    log.write(drain_eval("a")).await.unwrap();
    let before = log.reader().snapshot();
    for bad in [Vec::new(), b"garbage".to_vec(), captured()[..100].to_vec()] {
        assert!(matches!(
            log.restore(Box::new(std::io::Cursor::new(bad)))
                .await
                .unwrap_err(),
            RestoreError::Archive(_)
        ));
    }
    // A state.bin that does not decode.
    let mut bad_state = archive_of(&StateStore::new());
    bad_state.truncate(10);
    assert!(
        log.restore(Box::new(std::io::Cursor::new(bad_state)))
            .await
            .is_err()
    );
    // A file of the Raft group whose signing key cannot be read.
    let refused = log.restore(Box::new(std::io::Cursor::new(with_key(b"5ec2e7"))));
    let refused = refused.await.unwrap_err();
    assert!(matches!(refused, RestoreError::SigningKey));
    assert!(!format!("{refused} {refused:?}").contains("5ec2e7"));
    // A reader that panics.
    let panics = log.restore(Box::new(Panics)).await.unwrap_err();
    assert_eq!(
        panics.to_string(),
        "the log halted: the snapshot decoding panicked"
    );
    let after = log.reader().snapshot();
    assert_eq!(after.index(), before.index());
    assert!(after.eval("a").is_some());
    // A halted log takes no restore.
    log.halt("stop");
    assert!(matches!(
        log.restore(Box::new(std::io::Cursor::new(captured())))
            .await
            .unwrap_err(),
        RestoreError::Log(_)
    ));
}

// req: SNAP-001, FSM-2 (final review of H16: writes the leader queued
// before a restore are never committed onto the restored state; a batch
// carries the leader generation it was taken in, and every establish, a
// restore's included, starts a new one)
#[tokio::test]
async fn a_restore_drops_the_writes_queued_before_it() {
    let (log, handle) = crate::log();
    handle.with(|l| l.establish(&log.reader().snapshot()));
    let before = handle.read(Leader::generation);
    // A write queued before the restore, taken by the outbox loop but not
    // yet committed (the window of the review's finding).
    log.write(drain_eval("queued")).await.unwrap();
    let delivery = handle
        .with(|l| l.broker_mut().dequeue(&["service"]))
        .expect("queued");
    handle
        .with(|l| {
            l.submit_evals(
                &delivery.token,
                ronin_server::eval_writes::EvalWrites {
                    update: Some(delivery.eval.as_ref().clone()),
                    create: vec![eval("stale")],
                },
            )
        })
        .unwrap();
    let mut snap = StateStore::new();
    ronin_server::node_pools::bootstrap(&mut snap);
    log.restore(Box::new(std::io::Cursor::new(archive_of(&snap))))
        .await
        .unwrap();
    assert_ne!(handle.read(Leader::generation), before);
    // The loop commits only batches of the current generation.
    let stop = tokio_util::sync::CancellationToken::new();
    let looped = tokio::spawn(Arc::clone(&log).run_outbox(stop.clone()));
    log.write(drain_eval("fresh")).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    stop.cancel();
    looped.await.unwrap().unwrap();
    let state = log.reader().snapshot();
    assert!(state.eval("stale").is_none());
    assert!(state.eval("fresh").is_some());
}

fn register(namespace: &str) -> Write {
    Write::Register {
        job: Box::new(ronin_structs::Job {
            id: "web".into(),
            name: "web".into(),
            namespace: namespace.into(),
            r#type: "service".into(),
            ..Default::default()
        }),
        eval_id: Some("ev1".into()),
        submission: ronin_server::commit::Submission::Carried,
    }
}

// req: API-007 (a frame comes out after its commit: the state has its write)
#[tokio::test]
async fn the_log_publishes_after_commit() {
    let mut store = StateStore::new();
    ronin_server::node_pools::bootstrap(&mut store);
    let (log, _) = log_over(store);
    let mut sub = log.events().expect("a broker").subscribe(0);
    let reader = log.reader();
    let received = tokio::spawn(async move {
        let mut got = Vec::new();
        for _ in 0..2 {
            let frame = sub.next().await.unwrap();
            // Read on receipt: the commit came first.
            let state = reader.snapshot();
            assert!(state.index() >= frame.index);
            assert!(state.job("default", "web").is_some());
            got.push((frame.index, frame.events[0].topic));
        }
        got
    });
    tokio::task::yield_now().await;
    let (index, _) = log.write(register("default")).await.unwrap();
    let got = tokio::time::timeout(Duration::from_secs(5), received)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got, [(index, "Job"), (index, "Evaluation")]);
}

// req: API-007 (a write that fails is not committed and emits nothing)
#[tokio::test(start_paused = true)]
async fn a_failed_write_publishes_nothing() {
    let (log, _) = log();
    let mut sub = log.events().expect("a broker").subscribe(0);
    // No namespace `nowhere`: the registration fails.
    assert!(log.write(register("nowhere")).await.is_err());
    let next = tokio::time::timeout(Duration::from_secs(60), sub.next()).await;
    assert!(next.is_err(), "{next:?}");
}

// req: API-007 (closing the log's events ends its subscriptions, and
// commits go on; Q114: the agent's stop)
#[tokio::test(start_paused = true)]
async fn close_events_ends_the_subscriptions() {
    let (log, _) = log();
    let broker = log.events().expect("a broker");
    let mut sub = broker.subscribe(0);
    log.close_events();
    let next = tokio::time::timeout(Duration::from_secs(1), sub.next()).await;
    assert!(matches!(next, Ok(None)), "{next:?}");
    assert!(broker.subscribe(0).next().await.is_none());
    log.write(register("default")).await.unwrap();
}
