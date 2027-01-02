//! Running the leader: leadership transitions, blocking dequeue, broker
//! timers, the outbox (spec 03 §3, spec 05 §3).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use kiyome_core::{Clock, Env, Sleep, Supervisor};
use kiyome_testkit::{FakeClock, SeededRng, SeqIdGen};
use ronin_server::{BrokerConfig, Leader, LeaderConfig, LeaderHandle, Leadership, run};
use ronin_state::{StateReader, StateStore};
use ronin_structs::Evaluation;
use tokio::sync::watch;
use tokio::task::JoinHandle;

const ALL: &[&str] = &["service"];

fn handle_on(config: BrokerConfig, clock: Arc<dyn Clock>) -> LeaderHandle {
    let env = Env::new(
        Arc::clone(&clock),
        Arc::new(SeededRng::new(1)),
        Arc::new(SeqIdGen::default()),
    );
    let leader = Leader::new(
        LeaderConfig {
            broker: config,
            ..LeaderConfig::default()
        },
        &env,
    );
    LeaderHandle::new(leader, clock)
}

fn handle(config: BrokerConfig) -> (LeaderHandle, FakeClock) {
    let clock = FakeClock::default();
    (handle_on(config, Arc::new(clock.clone())), clock)
}

fn pending(id: &str) -> Evaluation {
    Evaluation {
        id: id.into(),
        r#type: "service".into(),
        namespace: "default".into(),
        job_id: id.into(),
        priority: 50,
        status: "pending".into(),
        ..Default::default()
    }
}

fn delayed(id: &str, secs: i64) -> Evaluation {
    Evaluation {
        wait: secs * 1_000_000_000,
        ..pending(id)
    }
}

/// Lets every spawned task run until it waits. For checking that nothing
/// happens; to wait for something, use [`until`].
async fn settle() {
    for _ in 0..50 {
        tokio::task::yield_now().await;
    }
}

/// Yields until `cond` holds, failing after a bound.
async fn until(what: &str, cond: impl Fn() -> bool) {
    for _ in 0..10_000 {
        if cond() {
            return;
        }
        tokio::task::yield_now().await;
    }
    panic!("never happened: {what}");
}

fn leading(h: &LeaderHandle) -> bool {
    h.read(Leader::is_leader)
}

fn ready(h: &LeaderHandle) -> usize {
    h.read(|l| l.broker().stats().total_ready)
}

fn commit(store: &mut StateStore, index: u64, eval: Evaluation) {
    let mut txn = store.txn(index).unwrap();
    txn.upsert_eval(eval);
    txn.commit();
}

fn start(
    h: &LeaderHandle,
    reader: StateReader,
    signal: Leadership,
) -> (watch::Sender<Leadership>, Supervisor, JoinHandle<()>) {
    let (tx, rx) = watch::channel(signal);
    let sup = Supervisor::new("leader");
    let task = sup.spawn({
        let (h, sup) = (h.clone(), sup.clone());
        move |_| run(h, reader, rx, sup)
    });
    (tx, sup, task)
}

// req: spec 03 §3 (one test per leadership transition)
#[tokio::test]
async fn follows_leadership_transitions() {
    let (h, clock) = handle(BrokerConfig::default());
    let mut store = StateStore::new();
    commit(&mut store, 1, pending("p1"));
    let (tx, sup, task) = start(&h, store.reader(), None);
    settle().await;
    // Follower: nothing.
    assert!(!leading(&h));

    // Follower → leader: established from the latest state.
    tx.send(Some(1)).unwrap();
    until("established", || leading(&h)).await;
    assert_eq!(ready(&h), 1);

    // Leader → follower: revoked.
    tx.send(None).unwrap();
    until("revoked", || !leading(&h)).await;
    assert_eq!(ready(&h), 0);

    // Follower → leader again, with a newer state.
    commit(&mut store, 2, pending("p2"));
    tx.send(Some(3)).unwrap();
    until("established again", || ready(&h) == 2).await;

    // Shutdown while leading: revoked, and the loop ends.
    sup.shutdown(&clock, Duration::from_secs(1)).await.unwrap();
    task.await.unwrap();
    assert!(!leading(&h));
}

// req: spec 03 §3 (leadership transitions); review: coalesced flap
#[tokio::test]
async fn a_lost_and_regained_leadership_starts_a_new_term() {
    let (h, clock) = handle(BrokerConfig::default());
    let mut store = StateStore::new();
    commit(&mut store, 1, pending("p"));
    let (tx, sup, _task) = start(&h, store.reader(), Some(1));
    until("established", || ready(&h) == 1).await;
    let d = h.with(|l| l.broker_mut().dequeue(ALL)).unwrap();

    // Lost and regained before the loop looks: the watch only shows term 2.
    tx.send(None).unwrap();
    tx.send(Some(2)).unwrap();
    until("re-established", || ready(&h) == 1).await;
    // The old term's delivery is gone.
    assert!(h.with(|l| l.ack("p", &d.token)).is_err());

    sup.shutdown(&clock, Duration::from_secs(1)).await.unwrap();
}

// req: spec 03 §3 (leadership signal gone)
#[tokio::test]
async fn ends_when_the_leadership_signal_is_gone() {
    let (h, _) = handle(BrokerConfig::default());
    let store = StateStore::new();
    let (tx, _sup, task) = start(&h, store.reader(), Some(1));
    until("established", || leading(&h)).await;
    drop(tx);
    task.await.unwrap();
    assert!(!leading(&h));
}

// req: spec 03 §3 (ordered shutdown); review: shutdown before establish
#[tokio::test]
async fn a_supervisor_already_shut_down_ends_at_once_without_a_leader() {
    let (h, clock) = handle(BrokerConfig::default());
    let store = StateStore::new();
    let sup = Supervisor::new("leader");
    sup.shutdown(&clock, Duration::from_secs(1)).await.unwrap();
    let (_tx, rx) = watch::channel(Some(1));
    run(h.clone(), store.reader(), rx, sup).await;
    assert!(!leading(&h));
}

/// A fake clock whose sleeps panic on demand, to kill the timer task.
#[derive(Debug)]
struct FailingClock {
    inner: FakeClock,
    fail: AtomicBool,
}

impl Clock for FailingClock {
    fn now(&self) -> jiff::Timestamp {
        self.inner.now()
    }

    fn monotonic(&self) -> Duration {
        self.inner.monotonic()
    }

    fn sleep(&self, duration: Duration) -> Sleep {
        assert!(!self.fail.load(Ordering::SeqCst), "sleep failed");
        self.inner.sleep(duration)
    }
}

// req: spec 03 §3 (supervision); review: timer task dies
#[tokio::test]
async fn a_dead_timer_task_restarts_the_term() {
    let clock = Arc::new(FailingClock {
        inner: FakeClock::default(),
        fail: AtomicBool::new(false),
    });
    let h = handle_on(BrokerConfig::default(), clock.clone());
    let mut store = StateStore::new();
    commit(&mut store, 1, pending("p"));
    let (_tx, sup, _task) = start(&h, store.reader(), Some(1));
    until("established", || ready(&h) == 1).await;

    // The timer task dies arming a timer for this evaluation.
    clock.fail.store(true, Ordering::SeqCst);
    h.with(|l| l.eval_committed(delayed("d", 5), 2));
    // The term starts over from the state, which does not have `d`.
    until("restarted", || {
        h.read(|l| l.broker().stats().total_waiting) == 0
    })
    .await;
    assert!(leading(&h));
    assert_eq!(ready(&h), 1);

    // Its timers run again: once a timer task sleeps (until garbage
    // collection), the term stays.
    clock.fail.store(false, Ordering::SeqCst);
    until("sleeping", || clock.inner.pending_sleepers() == 1).await;
    settle().await;
    h.with(|l| l.eval_committed(delayed("d2", 5), 3));
    // The timer task, sleeping until garbage collection, rearms for d2.
    until("due", || {
        h.read(Leader::next_deadline) == Some(Duration::from_secs(5))
    })
    .await;
    settle().await;
    clock.inner.advance(Duration::from_secs(5));
    until("ready", || ready(&h) == 2).await;

    sup.shutdown(&clock.inner, Duration::from_secs(1))
        .await
        .unwrap();
}

// req: spec 05 §3 (delayed evals, nack timeouts on a fake clock)
#[tokio::test]
async fn timers_rearm_when_an_earlier_deadline_appears() {
    let (h, clock) = handle(BrokerConfig {
        nack_timeout: Duration::from_secs(10),
        ..BrokerConfig::default()
    });
    let store = StateStore::new();
    let (_tx, sup, _task) = start(&h, store.reader(), Some(1));
    until("established", || leading(&h)).await;

    // The timer sleeps until the nack timeout, 10s out.
    h.with(|l| l.eval_committed(pending("p"), 1));
    let _d = h.with(|l| l.broker_mut().dequeue(ALL)).unwrap();
    until("nack timer", || clock.pending_sleepers() == 1).await;
    // A 5s delay comes in: the timer must wake for it, not at 10s.
    h.with(|l| l.eval_committed(delayed("d", 5), 2));
    until("rearmed", || clock.pending_sleepers() == 2).await;
    clock.advance(Duration::from_secs(5));
    until("delayed ready", || ready(&h) == 1).await;
    assert_eq!(h.read(|l| l.broker().stats().total_unacked), 1);

    sup.shutdown(&clock, Duration::from_secs(1)).await.unwrap();
}

// req: spec 05 §3 (workers wait for evaluations)
#[tokio::test]
async fn dequeue_waits_for_an_evaluation() {
    let (h, _) = handle(BrokerConfig::default());
    h.with(|l| l.establish(&StateStore::new().snapshot()));
    let worker = tokio::spawn({
        let h = h.clone();
        async move { h.dequeue(ALL, Duration::from_secs(10)).await }
    });
    settle().await;
    assert!(!worker.is_finished());

    h.with(|l| l.eval_committed(pending("p"), 1));
    let d = worker.await.unwrap().unwrap();
    assert_eq!(d.eval.id, "p");
    assert!(h.with(|l| l.ack("p", &d.token)).is_ok());
}

// req: spec 05 §3 (workers wait for evaluations)
#[tokio::test]
async fn dequeue_times_out() {
    // A worker that wakes itself on a miss spins here and never returns.
    let (h, clock) = handle(BrokerConfig::default());
    h.with(|l| l.establish(&StateStore::new().snapshot()));
    let workers: Vec<_> = (0..2)
        .map(|_| {
            let h = h.clone();
            tokio::spawn(async move { h.dequeue(ALL, Duration::from_secs(5)).await })
        })
        .collect();
    until("both waiting", || clock.pending_sleepers() == 2).await;
    clock.advance(Duration::from_secs(5));
    for w in workers {
        assert!(w.await.unwrap().is_none());
    }
    // A zero timeout returns at once.
    assert!(h.dequeue(ALL, Duration::ZERO).await.is_none());
}

// req: spec 03 §3 (leadership-scoped subsystems)
#[tokio::test]
async fn a_follower_delivers_nothing() {
    let (h, clock) = handle(BrokerConfig::default());
    let worker = tokio::spawn({
        let h = h.clone();
        async move { h.dequeue(ALL, Duration::from_secs(5)).await }
    });
    until("waiting", || clock.pending_sleepers() == 1).await;
    h.with(|l| l.eval_committed(pending("p"), 1));
    clock.advance(Duration::from_secs(5));
    assert!(worker.await.unwrap().is_none());
}

// req: spec 05 §3 (delayed evals, nack timeouts on a fake clock)
#[tokio::test]
async fn timers_run_while_leading_and_failures_reach_the_outbox() {
    let (h, clock) = handle(BrokerConfig {
        delivery_limit: 1,
        nack_timeout: Duration::from_secs(10),
        ..BrokerConfig::default()
    });
    let store = StateStore::new();
    let (_tx, sup, _task) = start(&h, store.reader(), Some(1));
    until("established", || leading(&h)).await;

    // A delayed evaluation becomes ready without anyone asking.
    h.with(|l| l.eval_committed(delayed("delayed", 5), 1));
    until("armed", || clock.pending_sleepers() == 1).await;
    assert_eq!(h.read(|l| l.broker().stats().total_waiting), 1);
    clock.advance(Duration::from_secs(5));
    until("ready", || ready(&h) == 1).await;

    // A delivery never acked fails at the delivery limit.
    let outbox = tokio::spawn({
        let h = h.clone();
        async move { h.next_outbox().await }
    });
    let d = h.dequeue(ALL, Duration::ZERO).await.unwrap();
    assert_eq!(d.eval.id, "delayed");
    settle().await;
    assert!(!outbox.is_finished());
    clock.advance(Duration::from_secs(10));
    let out = outbox.await.unwrap();
    assert_eq!(out.failed.len(), 1);
    assert_eq!(out.failed[0].id, "delayed");
    assert_eq!(out.cancel, Vec::<Arc<Evaluation>>::new());

    sup.shutdown(&clock, Duration::from_secs(1)).await.unwrap();
}

// req: spec 05 §3 (heartbeats on a fake clock)
#[tokio::test]
async fn missed_heartbeats_reach_the_outbox() {
    let (h, clock) = handle(BrokerConfig::default());
    let store = StateStore::new();
    let (_tx, sup, _task) = start(&h, store.reader(), Some(1));
    until("established", || leading(&h)).await;

    let ttl = h.with(|l| l.node_heartbeat("n")).unwrap();
    let outbox = tokio::spawn({
        let h = h.clone();
        async move { h.next_outbox().await }
    });
    until("armed", || clock.pending_sleepers() == 1).await;
    clock.advance(ttl + Duration::from_secs(10));
    let out = outbox.await.unwrap();
    assert_eq!(out.expired, [ronin_server::Expired::Missed("n".into())]);

    sup.shutdown(&clock, Duration::from_secs(1)).await.unwrap();
}

// req: spec 05 §3 (drainer: deadline)
#[tokio::test]
async fn a_drain_deadline_reaches_the_outbox() {
    use ronin_structs::go::GoTime;
    use ronin_structs::{Allocation, DrainStrategy, Job, Node};

    let (h, clock) = handle(BrokerConfig::default());
    let mut store = StateStore::new();
    let now = clock.now();
    let mut txn = store.txn(5).unwrap();
    txn.upsert_node(Node {
        id: "n1".into(),
        status: "down".into(),
        drain_strategy: Some(Box::new(DrainStrategy {
            deadline: 60_000_000_000,
            started_at: GoTime::from_unix(
                now.as_second(),
                u32::try_from(now.subsec_nanosecond()).unwrap(),
            ),
            ..Default::default()
        })),
        ..Default::default()
    });
    txn.upsert_alloc(Allocation {
        id: "b1".into(),
        node_id: "n1".into(),
        namespace: "default".into(),
        job_id: "report".into(),
        desired_status: "run".into(),
        client_status: "running".into(),
        job: Some(Arc::new(Job {
            id: "report".into(),
            r#type: "batch".into(),
            ..Default::default()
        })),
        ..Default::default()
    });
    txn.commit();
    let (_tx, sup, _task) = start(&h, store.reader(), Some(1));
    until("established", || leading(&h)).await;

    let outbox = tokio::spawn({
        let h = h.clone();
        async move { h.next_outbox().await }
    });
    until("armed", || clock.pending_sleepers() == 1).await;
    clock.advance(Duration::from_secs(60));
    let out = outbox.await.unwrap();
    assert_eq!(out.drain[0].migrate, ["b1"]);
    // A passed deadline is not waited for again (garbage collection keeps
    // one timer).
    until("idle", || {
        h.read(|l| l.drainer().next_deadline().is_none()) && clock.pending_sleepers() == 1
    })
    .await;

    sup.shutdown(&clock, Duration::from_secs(1)).await.unwrap();
}

// req: spec 05 §3 (periodic: launches)
#[tokio::test]
async fn a_periodic_launch_reaches_the_outbox() {
    use ronin_structs::{Job, PeriodicConfig};

    let (h, clock) = handle(BrokerConfig::default());
    let mut store = StateStore::new();
    let mut txn = store.txn(5).unwrap();
    txn.upsert_job(Job {
        id: "report".into(),
        namespace: "default".into(),
        r#type: "batch".into(),
        periodic: Some(Box::new(PeriodicConfig {
            enabled: true,
            spec: "*/10 * * * *".into(),
            ..Default::default()
        })),
        ..Default::default()
    });
    txn.commit();
    let (_tx, sup, _task) = start(&h, store.reader(), Some(1));
    until("established", || leading(&h)).await;

    let outbox = tokio::spawn({
        let h = h.clone();
        async move { h.next_outbox().await }
    });
    until("armed", || clock.pending_sleepers() == 1).await;
    clock.advance(Duration::from_secs(600));
    let out = outbox.await.unwrap();
    assert_eq!(out.launches.len(), 1);
    assert_eq!(out.launches[0].child.parent_id, "report");
    // The next launch is armed.
    until("rearmed", || clock.pending_sleepers() == 1).await;

    sup.shutdown(&clock, Duration::from_secs(1)).await.unwrap();
}

// req: API-003 (request limits plan Q5: the timers say that a launch had no
// room, and go on)
#[tokio::test]
async fn the_timers_take_what_the_dispatcher_says() {
    use ronin_server::dispatch::{MAX_CHILDREN, room_within};
    use ronin_structs::{Job, JobChildrenSummary, JobSummary, PeriodicConfig};

    let (h, clock) = handle(BrokerConfig::default());
    let mut store = StateStore::new();
    let job = Job {
        id: "report".into(),
        namespace: "default".into(),
        r#type: "batch".into(),
        periodic: Some(Box::new(PeriodicConfig {
            enabled: true,
            spec: "* * * * *".into(),
            ..Default::default()
        })),
        ..Default::default()
    };
    let empty = store.reader().snapshot();
    let size = room_within(&empty, &job, 1, 0).unwrap_err().size;
    let mut txn = store.txn(5).unwrap();
    txn.upsert_job(job);
    txn.upsert_job_summary(JobSummary {
        job_id: "report".into(),
        namespace: "default".into(),
        children: Some(Box::new(JobChildrenSummary {
            running: i64::try_from(MAX_CHILDREN / size).unwrap(),
            ..Default::default()
        })),
        ..Default::default()
    });
    txn.commit();
    let (_tx, sup, _task) = start(&h, store.reader(), Some(1));
    until("established", || leading(&h)).await;
    let next = || h.read(|l| l.periodic().next_launch("default", "report"));
    let first = next();
    until("armed", || clock.pending_sleepers() == 1).await;
    clock.advance(Duration::from_secs(60));
    until("the time has passed", || next() > first).await;
    until("rearmed", || clock.pending_sleepers() == 1).await;
    let launches = h.with(ronin_server::Leader::take_outbox).launches;
    assert_eq!(launches, [] as [ronin_server::Launch; 0]);
    let left = h.with(ronin_server::Leader::take_notices);
    assert_eq!(left, [] as [String; 0], "the timers took it");

    sup.shutdown(&clock, Duration::from_secs(1)).await.unwrap();
}

mod plans {
    use super::*;
    use indexmap::IndexMap;
    use ronin_server::eval_writes::EvalWrites;
    use ronin_server::leader::Refused;
    use ronin_server::plan_request::PlanRequest;
    use ronin_structs::{Allocation, Node};

    fn plan(token: &str) -> PlanRequest {
        PlanRequest {
            eval_id: "e1".into(),
            eval_token: token.into(),
            upsert: IndexMap::from([(
                "n1".to_string(),
                vec![Allocation {
                    id: "a1".into(),
                    node_id: "n1".into(),
                    ..Default::default()
                }],
            )]),
            ..PlanRequest::default()
        }
    }

    fn store_with_node() -> StateStore {
        let mut store = StateStore::new();
        let mut txn = store.txn(1).unwrap();
        txn.upsert_node(Node {
            id: "n1".into(),
            status: "ready".into(),
            scheduling_eligibility: "eligible".into(),
            ..Default::default()
        });
        txn.commit();
        store
    }

    // req: spec 05 §3 (a worker's plan returns once committed)
    #[tokio::test]
    async fn a_submitted_plan_returns_after_its_commit() {
        let (h, clock) = handle(BrokerConfig::default());
        let mut store = store_with_node();
        let (_tx, sup, _task) = start(&h, store.reader(), Some(1));
        until("established", || leading(&h)).await;
        h.with(|l| l.eval_committed(pending("e1"), 5));
        let token = h.dequeue(ALL, Duration::ZERO).await.unwrap().token;

        let submitted = tokio::spawn({
            let (h, token) = (h.clone(), token.clone());
            async move { h.submit_plan(plan(&token)).await }
        });
        let out = h.next_outbox().await;
        let [(ticket, result)] = out.plans.as_slice() else {
            panic!("{out:?}")
        };
        // The writer commits, then reports.
        let mut txn = store.txn(2).unwrap();
        for a in result.committed.upsert.values().flatten() {
            txn.upsert_alloc(a.clone());
        }
        txn.commit();
        settle().await;
        assert!(!submitted.is_finished());
        h.with(|l| l.committed(*ticket, 2));
        let (r, index) = submitted.await.unwrap().unwrap();
        assert_eq!(index, 2);
        assert_eq!(&r, result);

        // Evaluation writes wait for their commit the same way.
        let written = tokio::spawn({
            let (h, token) = (h.clone(), token.clone());
            async move {
                h.write_evals(
                    &token,
                    EvalWrites {
                        update: Some(pending("e1")),
                        create: vec![],
                    },
                )
                .await
            }
        });
        let out = h.next_outbox().await;
        h.with(|l| l.committed(out.evals[0].0, 3));
        assert_eq!(written.await.unwrap(), Ok(3));

        sup.shutdown(&clock, Duration::from_secs(1)).await.unwrap();
    }

    // req: spec 05 §3 (plans of a lost term fail their submitters)
    #[tokio::test]
    async fn losing_leadership_fails_waiting_submitters() {
        let (h, clock) = handle(BrokerConfig::default());
        let store = store_with_node();
        let (tx, sup, _task) = start(&h, store.reader(), Some(1));
        until("established", || leading(&h)).await;
        h.with(|l| l.eval_committed(pending("e1"), 5));
        let token = h.dequeue(ALL, Duration::ZERO).await.unwrap().token;

        let submitted = tokio::spawn({
            let (h, token) = (h.clone(), token.clone());
            async move { h.submit_plan(plan(&token)).await }
        });
        let written = tokio::spawn({
            let (h, token) = (h.clone(), token.clone());
            async move {
                h.write_evals(
                    &token,
                    EvalWrites {
                        update: Some(pending("e1")),
                        create: vec![],
                    },
                )
                .await
            }
        });
        until("out", || h.read(|l| !l.plans_ready())).await;
        settle().await;
        tx.send(None).unwrap();
        assert_eq!(submitted.await.unwrap(), Err(Refused::NotLeader));
        assert_eq!(written.await.unwrap(), Err(Refused::NotLeader));
        // Not leading: refused at once.
        assert_eq!(h.submit_plan(plan(&token)).await, Err(Refused::NotLeader));

        sup.shutdown(&clock, Duration::from_secs(1)).await.unwrap();
    }
}

// req: spec 05 §3 (a write the writer gave up fails its submitter)
#[tokio::test]
async fn a_failed_commit_fails_its_submitter() {
    use indexmap::IndexMap;
    use ronin_server::leader::Refused;
    use ronin_server::plan_request::PlanRequest;
    let (h, clock) = handle(BrokerConfig::default());
    let store = StateStore::new();
    let (_tx, sup, _task) = start(&h, store.reader(), Some(1));
    until("established", || leading(&h)).await;
    h.with(|l| l.eval_committed(pending("e1"), 5));
    let token = h.dequeue(ALL, Duration::ZERO).await.unwrap().token;
    let submitted = tokio::spawn({
        let h = h.clone();
        async move {
            h.submit_plan(PlanRequest {
                eval_id: "e1".into(),
                eval_token: token,
                cancel_deployment: Some("d".into()),
                upsert: IndexMap::new(),
                ..PlanRequest::default()
            })
            .await
        }
    });
    let out = h.next_outbox().await;
    h.with(|l| l.failed(out.plans[0].0));
    assert_eq!(submitted.await.unwrap(), Err(Refused::Dropped));
    sup.shutdown(&clock, Duration::from_secs(1)).await.unwrap();
}
