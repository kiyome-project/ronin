//! A failed allocation from its client's report to its replacement: the evaluations
//! in between and the time that they wait for (SCH-001, as recorded in
//! `docs/protocol/scheduler.md`, "How long a failed allocation waits").

#![allow(clippy::unwrap_used, clippy::panic, clippy::indexing_slicing)] // test-only

use std::sync::Arc;
use std::time::Duration;

use indexmap::IndexMap;
use kiyome_core::Clock as _;
use kiyome_testkit::FakeClock;
use ronin_server::Leader;
use ronin_server::commit::{ClientUpdate, Submission, Write};
use ronin_server::log::Log as _;
use ronin_state::StateStore;
use ronin_structs::go::{GoTime, is_go_zero};
use ronin_structs::{
    Allocation, DriverInfo, Evaluation, Job, Node, NodeCpuResources, NodeDiskResources,
    NodeMemoryResources, NodeResources, ReschedulePolicy, TaskState,
};

#[path = "support/stack.rs"]
mod stack;

use stack::{Stack, until};

const SECOND: i64 = 1_000_000_000;

fn node() -> Node {
    let driver = DriverInfo {
        detected: true,
        healthy: true,
        ..Default::default()
    };
    Node {
        id: "n1".into(),
        status: "ready".into(),
        scheduling_eligibility: "eligible".into(),
        node_pool: "default".into(),
        datacenter: "dc1".into(),
        drivers: Some(IndexMap::from([("raw_exec".to_owned(), Some(driver))])),
        node_resources: Some(Box::new(NodeResources {
            cpu: NodeCpuResources {
                cpu_shares: 1000,
                ..Default::default()
            },
            memory: NodeMemoryResources { memory_mb: 4096 },
            disk: NodeDiskResources { disk_mb: 10_000 },
            ..Default::default()
        })),
        ..Default::default()
    }
}

/// The job `cf` in the pool of the node: its replacements wait for 10 s, 20 s and so
/// on. With a `deployment` if `tracked`.
fn job(tracked: bool) -> Job {
    let mut job = stack::cf();
    job.node_pool = "default".into();
    let group = &mut job.task_groups.as_mut().unwrap()[0];
    group.reschedule_policy = Some(Box::new(ReschedulePolicy {
        delay: 10 * SECOND,
        delay_function: "exponential".into(),
        max_delay: 3_600 * SECOND,
        unlimited: true,
        ..Default::default()
    }));
    if !tracked {
        group.update = None;
    }
    job
}

/// The stack with the node and `job`, whose allocation is placed.
async fn running(job: Job) -> (Stack, FakeClock) {
    let clock = FakeClock::default();
    let mut store = StateStore::new();
    let mut txn = store.txn(1).unwrap();
    txn.upsert_node(node());
    txn.commit();
    let s = stack::start_from(store, Arc::new(clock.clone()), |sink| sink).await;
    let write = Write::Register {
        job: Box::new(job),
        eval_id: Some("registered".into()),
        submission: Submission::Carried,
    };
    s.log.write(write).await.unwrap();
    until("placed", || allocs(&s).len() == 1).await;
    s.settle().await;
    (s, clock)
}

fn allocs(s: &Stack) -> Vec<Allocation> {
    let state = s.state();
    let allocs = state.allocs_by_job("default", "cf");
    allocs.map(|a| a.as_ref().clone()).collect()
}

/// What its replacement waits for.
fn waiting(s: &Stack) -> Option<Evaluation> {
    let evals = s.evals_with("pending");
    evals.into_iter().find(|e| !is_go_zero(&e.wait_until))
}

/// The client says that `alloc` has failed now.
async fn fail(s: &Stack, clock: &FakeClock, alloc: &str) {
    let end = clock.now();
    let state = TaskState {
        state: "dead".into(),
        failed: true,
        finished_at: GoTime::from_unix(end.as_second(), 0),
        ..Default::default()
    };
    let update = ClientUpdate {
        id: alloc.into(),
        client_status: "failed".into(),
        task_states: Some(IndexMap::from([("t".to_owned(), Some(state))])),
        ..Default::default()
    };
    let write = Write::ClientUpdates {
        node_id: "n1".into(),
        updates: vec![update],
        seed: format!("{alloc} fails"),
        derived: true,
    };
    s.log.write(write).await.unwrap();
}

/// How many evaluations of the job have this trigger.
fn triggered(s: &Stack, trigger: &str) -> usize {
    let state = s.state();
    let evals = state.evals_by_job("default", "cf");
    evals.filter(|e| e.triggered_by == trigger).count()
}

// req: SCH-001 (as recorded: the evaluation of the failure makes the one that waits,
// which the failed allocation and its evaluation name)
#[tokio::test]
async fn a_failed_allocation_waits_for_its_followup() {
    let (s, clock) = running(job(false)).await;
    let first = allocs(&s).remove(0);
    fail(&s, &clock, &first.id).await;
    until("waiting", || waiting(&s).is_some()).await;
    let next = waiting(&s).unwrap();
    assert_eq!(next.triggered_by, "alloc-reschedule");
    assert_eq!(next.status_description, "created for delayed rescheduling");
    let due = clock.now().as_second() + 10;
    assert_eq!(next.wait_until, GoTime::from_unix(due, 0));
    until("complete", || s.evals_with("complete").len() == 2).await;
    let failure = s.state().eval(&next.previous_eval).unwrap().clone();
    assert_eq!(failure.triggered_by, "alloc-failure");
    assert_eq!(failure.next_eval, next.id);
    let old = s.state().alloc(&first.id).unwrap().clone();
    assert_eq!(old.followup_eval_id, next.id);
    assert_eq!(old.desired_status, "run");
    clock.advance(Duration::from_secs(9));
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(allocs(&s).len(), 1);
    clock.advance(Duration::from_secs(1));
    until("replaced", || allocs(&s).len() == 2).await;
    let old = s.state().alloc(&first.id).unwrap().clone();
    assert_eq!(old.desired_status, "stop");
    let new = s.state().alloc(&old.next_allocation).unwrap().clone();
    let tracker = new.reschedule_tracker.as_deref().unwrap();
    let events = tracker.events.as_ref().unwrap();
    assert_eq!((events.len(), events[0].delay), (1, 10 * SECOND));
    s.stop().await;
}

// req: SCH-001 (a new leader takes over what waits, and it is replaced once)
#[tokio::test]
async fn a_leader_change_while_it_waits_starts_one_replacement() {
    let (s, clock) = running(job(false)).await;
    let first = allocs(&s).remove(0);
    fail(&s, &clock, &first.id).await;
    until("waiting", || waiting(&s).is_some()).await;
    until("complete", || s.evals_with("complete").len() == 2).await;
    s.lead.send_replace(None);
    until("revoked", || !s.handle.read(Leader::is_leader)).await;
    clock.advance(Duration::from_secs(5));
    s.lead.send_replace(Some(2));
    until("leading", || s.handle.read(Leader::is_leader)).await;
    assert_eq!(allocs(&s).len(), 1);
    clock.advance(Duration::from_secs(5));
    until("replaced", || allocs(&s).len() == 2).await;
    s.settle().await;
    assert_eq!(allocs(&s).len(), 2);
    assert_eq!(triggered(&s, "alloc-reschedule"), 1);
    s.stop().await;
}

// req: SCH-001 (as recorded: while the deployment runs its watcher marks the failed
// allocation, once, and after the delay it is replaced, once)
#[tokio::test]
async fn a_failure_in_a_deployment_is_marked_and_replaced_once() {
    let (s, clock) = running(job(true)).await;
    let first = allocs(&s).remove(0);
    assert_ne!(first.deployment_id, "");
    fail(&s, &clock, &first.id).await;
    until("waiting", || waiting(&s).is_some()).await;
    let marked = s.state().alloc(&first.id).unwrap().clone();
    assert_eq!(marked.desired_transition.reschedule, Some(true));
    let by = waiting(&s).unwrap().previous_eval;
    let by = s.state().eval(&by).unwrap().clone();
    assert_eq!(by.triggered_by, "deployment-watcher");
    assert_eq!(allocs(&s).len(), 1);
    clock.advance(Duration::from_secs(10));
    until("replaced", || allocs(&s).len() == 2).await;
    s.settle().await;
    assert_eq!(allocs(&s).len(), 2);
    for trigger in ["alloc-failure", "deployment-watcher", "alloc-reschedule"] {
        assert_eq!(triggered(&s, trigger), 1, "{trigger}");
    }
    s.stop().await;
}

// req: SCH-001 (a task that fails at once makes two evaluations for each replacement,
// and no more replacements than its delays allow)
#[tokio::test]
async fn a_task_that_fails_at_once_makes_few_evaluations() {
    let (s, clock) = running(job(false)).await;
    // After 10, 20, 40 and 80 s; the next one would be at 310 s.
    for wait in [10, 20, 40, 80] {
        let n = allocs(&s).len();
        let live = |a: &Allocation| a.client_status != "failed";
        let last = allocs(&s).into_iter().find(live).unwrap();
        fail(&s, &clock, &last.id).await;
        until("waiting", || waiting(&s).is_some()).await;
        clock.advance(Duration::from_secs(wait - 1));
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(allocs(&s).len(), n, "{wait} s");
        clock.advance(Duration::from_secs(1));
        until("replaced", || allocs(&s).len() == n + 1).await;
    }
    s.settle().await;
    let state = s.state();
    assert_eq!(state.evals_by_job("default", "cf").count(), 1 + 4 * 2);
    s.stop().await;
}

// req: SCH-001, RFT-002 (an evaluation that an earlier build left waiting, as
// `alloc-failure`, runs and replaces what waits for it)
#[tokio::test]
async fn an_evaluation_of_an_earlier_build_still_runs() {
    let clock = FakeClock::default();
    let now = clock.now();
    let job = Arc::new(job(false));
    let failed = Allocation {
        id: "a1".into(),
        name: "cf.g[0]".into(),
        namespace: "default".into(),
        job_id: "cf".into(),
        task_group: "g".into(),
        node_id: "n1".into(),
        job: Some(Arc::clone(&job)),
        desired_status: "run".into(),
        client_status: "failed".into(),
        modify_time: i64::try_from(now.as_nanosecond()).unwrap(),
        followup_eval_id: "old".into(),
        ..Default::default()
    };
    let old = Evaluation {
        id: "old".into(),
        namespace: "default".into(),
        job_id: "cf".into(),
        r#type: "service".into(),
        priority: 50,
        status: "pending".into(),
        triggered_by: "alloc-failure".into(),
        // The delay that the earlier build took was a shorter one.
        wait_until: GoTime::from_unix(now.as_second() + 5, 0),
        ..Default::default()
    };
    let mut store = StateStore::new();
    let mut txn = store.txn(1).unwrap();
    txn.upsert_node(node());
    txn.upsert_job(job.as_ref().clone());
    txn.upsert_alloc(failed);
    txn.upsert_eval(old);
    txn.commit();
    let s = stack::start_from(store, Arc::new(clock.clone()), |sink| sink).await;
    assert_eq!(allocs(&s).len(), 1);
    clock.advance(Duration::from_secs(5));
    until("replaced", || allocs(&s).len() == 2).await;
    s.settle().await;
    assert_eq!(s.evals_with("complete").len(), 1);
    s.stop().await;
}
