//! A failed allocation from its client's report to its replacement: the evaluations
//! in between and the time that they wait for (SCH-001, as recorded in
//! `docs/protocol/scheduler.md`, "When an allocation ends or its node is away").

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
    NodeMemoryResources, NodeResources, RescheduleEvent, ReschedulePolicy, RescheduleTracker,
    TaskState,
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
    register(&s, job, "registered").await;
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
    fail_in(s, clock, alloc, true).await;
}

/// The same in an entry of this build, or with `derived` false of an earlier one.
async fn fail_in(s: &Stack, clock: &FakeClock, alloc: &str, derived: bool) {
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
        derived,
        progress: derived,
        away: derived,
    };
    s.log.write(write).await.unwrap();
}

/// Registers `job`.
async fn register(s: &Stack, job: Job, eval_id: &str) {
    let write = Write::Register {
        job: Box::new(job),
        eval_id: Some(eval_id.into()),
        submission: Submission::Carried,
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

// req: SCH-001 (what was due and found no place is replaced as soon as there is one,
// also if its policy has a longer delay by then)
#[tokio::test]
async fn what_found_no_place_does_not_wait_again() {
    let (s, clock) = running(job(false)).await;
    let first = allocs(&s).remove(0);
    fail(&s, &clock, &first.id).await;
    until("waiting", || waiting(&s).is_some()).await;
    // Another job takes the room.
    let mut other = job(false);
    other.id = "other".into();
    let task = &mut other.task_groups.as_mut().unwrap()[0]
        .tasks
        .as_mut()
        .unwrap()[0];
    task.resources.as_mut().unwrap().cpu = 980;
    register(&s, other, "other").await;
    let others = || -> Vec<String> {
        let state = s.state();
        let allocs = state.allocs_by_job("default", "other");
        allocs.map(|a| a.id.clone()).collect()
    };
    until("the other", || others().len() == 1).await;
    let mut slow = job(false);
    let policy = &mut slow.task_groups.as_mut().unwrap()[0].reschedule_policy;
    policy.as_mut().unwrap().delay = 3_600 * SECOND;
    register(&s, slow, "slower").await;
    until("slower", || {
        s.state()
            .eval("slower")
            .is_some_and(|e| e.status == "complete")
    })
    .await;
    clock.advance(Duration::from_secs(10));
    until("no place", || {
        let state = s.state();
        let tracker = &state.alloc(&first.id).unwrap().reschedule_tracker;
        tracker
            .as_ref()
            .is_some_and(|t| t.last_reschedule == "no placement")
    })
    .await;
    until("blocked", || s.evals_with("blocked").len() == 1).await;
    assert_eq!(allocs(&s).len(), 1);
    let write = Write::Deregister {
        namespace: "default".into(),
        job_id: "other".into(),
        purge: false,
        eval_id: "stopped".into(),
    };
    s.log.write(write).await.unwrap();
    until("stopped", || {
        s.state().alloc(&others()[0]).unwrap().desired_status == "stop"
    })
    .await;
    fail(&s, &clock, &others()[0]).await;
    until("replaced", || allocs(&s).len() == 2).await;
    s.stop().await;
}

// req: SCH-001, RFT-002 (as recorded, `exponential-drops`, and as an earlier build
// applied it: a failure makes its evaluation also if the next delay is longer than the
// interval, which then places nothing)
#[tokio::test]
async fn a_delay_beyond_the_interval_ends_with_its_evaluation() {
    let clock = FakeClock::default();
    let now = i64::try_from(clock.now().as_nanosecond()).unwrap();
    let mut job = job(false);
    job.task_groups.as_mut().unwrap()[0].reschedule_policy = Some(Box::new(ReschedulePolicy {
        attempts: 3,
        interval: 40 * SECOND,
        delay: 2 * SECOND,
        delay_function: "exponential".into(),
        max_delay: 3_600 * SECOND,
        unlimited: false,
    }));
    let event = RescheduleEvent {
        reschedule_time: now - 14 * SECOND,
        delay: 32 * SECOND,
        ..Default::default()
    };
    let running = Allocation {
        id: "a1".into(),
        name: "cf.g[0]".into(),
        namespace: "default".into(),
        job_id: "cf".into(),
        task_group: "g".into(),
        node_id: "n1".into(),
        job: Some(Arc::new(job.clone())),
        desired_status: "run".into(),
        client_status: "running".into(),
        reschedule_tracker: Some(Box::new(RescheduleTracker {
            events: Some(vec![event]),
            last_reschedule: "ok".into(),
        })),
        ..Default::default()
    };
    let mut store = StateStore::new();
    let mut txn = store.txn(1).unwrap();
    txn.upsert_node(node());
    txn.upsert_job(job);
    txn.upsert_alloc(running);
    txn.commit();
    let s = stack::start_from(store, Arc::new(clock.clone()), |sink| sink).await;
    fail_in(&s, &clock, "a1", false).await;
    until("complete", || s.evals_with("complete").len() == 1).await;
    s.settle().await;
    let by = s.evals_with("complete").remove(0);
    assert_eq!(
        (by.triggered_by.as_str(), by.next_eval.as_str()),
        ("alloc-failure", "")
    );
    assert_eq!((allocs(&s).len(), waiting(&s)), (1, None));
    s.stop().await;
}
