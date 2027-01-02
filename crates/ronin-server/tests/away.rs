//! A node that misses its heartbeats and comes back, through the log, the leader and
//! the schedulers: what its allocation says meanwhile, and which evaluations wait for
//! it (SCH-001, as recorded in `docs/protocol/scheduler.md`, "When an allocation ends
//! or its node is away").

#![allow(clippy::unwrap_used, clippy::panic, clippy::indexing_slicing)] // test-only

use std::sync::Arc;
use std::time::Duration;

use indexmap::IndexMap;
use kiyome_core::Clock as _;
use kiyome_testkit::FakeClock;
use ronin_server::commit::{ClientUpdate, Submission, Write};
use ronin_server::log::Log as _;
use ronin_server::{Expired, Leader};
use ronin_state::StateStore;
use ronin_structs::go::{GoTime, is_go_zero};
use ronin_structs::{
    Allocation, DisconnectStrategy, DriverInfo, Evaluation, Job, Node, NodeCpuResources,
    NodeDiskResources, NodeMemoryResources, NodeResources, ReschedulePolicy, TaskGroup, TaskState,
    UpdateStrategy,
};

#[path = "support/stack.rs"]
mod stack;

use stack::{Stack, until};

const SECOND: i64 = 1_000_000_000;
const SECRET: &str = "5ec2e700-0000-4000-8000-00000000beef";

fn node(id: &str) -> Node {
    let driver = DriverInfo {
        detected: true,
        healthy: true,
        ..Default::default()
    };
    Node {
        id: id.into(),
        secret_id: SECRET.into(),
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

/// The job `cf` without a deployment: it waits 60 s for a client that is away, and a
/// replacement for 10 s.
fn job() -> Job {
    let mut job = stack::cf();
    job.node_pool = "default".into();
    let group = &mut job.task_groups.as_mut().unwrap()[0];
    group.update = None;
    group.disconnect = Some(Box::new(DisconnectStrategy {
        lost_after: 60 * SECOND,
        replace: Some(true),
        reconcile: "keep_original".into(),
        ..Default::default()
    }));
    group.reschedule_policy = Some(Box::new(ReschedulePolicy {
        delay: 10 * SECOND,
        delay_function: "constant".into(),
        unlimited: true,
        ..Default::default()
    }));
    job
}

fn replacing(replace: bool) -> Job {
    let mut job = job();
    let group = &mut job.task_groups.as_mut().unwrap()[0];
    group.disconnect.as_mut().unwrap().replace = Some(replace);
    job
}

/// The stack with two nodes and the allocation of `job`, which runs on one of them.
async fn running(job: Job) -> (Stack, FakeClock, Allocation) {
    let clock = FakeClock::default();
    let mut store = StateStore::new();
    let mut txn = store.txn(1).unwrap();
    txn.upsert_node(node("n1"));
    txn.upsert_node(node("n2"));
    txn.commit();
    let s = stack::start_from(store, Arc::new(clock.clone()), |sink| sink).await;
    register(&s, job, "registered").await;
    until("placed", || allocs(&s).len() == 1).await;
    s.settle().await;
    let first = allocs(&s).remove(0);
    report(&s, &first, "running").await;
    (s, clock, first)
}

async fn register(s: &Stack, job: Job, eval_id: &str) {
    let write = Write::Register {
        job: Box::new(job),
        eval_id: Some(eval_id.into()),
        submission: Submission::Carried,
    };
    s.log.write(write).await.unwrap();
}

fn allocs(s: &Stack) -> Vec<Allocation> {
    let state = s.state();
    let allocs = state.allocs_by_job("default", "cf");
    allocs.map(|a| a.as_ref().clone()).collect()
}

fn now(s: &Stack, id: &str) -> Allocation {
    s.state().alloc(id).unwrap().as_ref().clone()
}

/// The evaluations of the job with this trigger.
fn triggered(s: &Stack, trigger: &str) -> Vec<Evaluation> {
    let state = s.state();
    let evals = state.evals_by_job("default", "cf");
    let evals = evals.filter(|e| e.triggered_by == trigger);
    evals.map(|e| e.as_ref().clone()).collect()
}

/// The client of its node says that `alloc` has `status`.
async fn report(s: &Stack, alloc: &Allocation, status: &str) {
    let update = ClientUpdate {
        id: alloc.id.clone(),
        client_status: status.into(),
        ..Default::default()
    };
    let write = Write::ClientUpdates {
        node_id: alloc.node_id.clone(),
        updates: vec![update],
        seed: format!("{} {status} {}", alloc.id, s.state().index()),
        derived: true,
        progress: true,
        away: true,
    };
    s.log.write(write).await.unwrap();
}

/// The node of `alloc` misses a heartbeat.
async fn miss(s: &Stack, alloc: &Allocation) {
    let write = Write::NodesExpired {
        expired: vec![Expired::Missed(alloc.node_id.clone())],
        seed: format!("missed {}", s.state().index()),
        away: true,
        recorded: true,
    };
    s.log.write(write).await.unwrap();
}

/// The node of `alloc` sends a heartbeat with `ready`; returns its status after it.
async fn beat(s: &Stack, alloc: &Allocation) -> String {
    let write = Write::NodeStatus {
        node_id: alloc.node_id.clone(),
        secret: SECRET.into(),
        status: "ready".into(),
        seed: format!("beat {}", s.state().index()),
        signing_key_id: String::new(),
        away: true,
        recorded: true,
    };
    s.log.write(write).await.unwrap();
    s.state().node(&alloc.node_id).unwrap().status.clone()
}

/// The `AllocStates` of the allocation `id`, each with its second.
fn states(s: &Stack, id: &str) -> Vec<(String, i64)> {
    let states = now(s, id).alloc_states.unwrap_or_default();
    let states = states.into_iter();
    states.map(|a| (a.value, a.time.unix_secs())).collect()
}

/// Waits until no evaluation is left but those that wait for a time.
async fn quiet(s: &Stack) {
    let idle = || {
        let state = s.state();
        let mut pending = state.evals().filter(|e| e.status == "pending");
        pending.all(|e| !is_go_zero(&e.wait_until))
            && s.handle.read(|l| {
                let b = l.broker().stats();
                b.total_ready + b.total_unacked + b.total_pending == 0
            })
    };
    for _ in 0..2 {
        until("quiet", idle).await;
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    until("quiet", idle).await;
}

// req: SCH-001 (as recorded, `back-alone`: the allocation has the time of each state,
// and its `FollowupEvalID` names the end of `lost_after`; the report of its return
// cancels that one and empties the field, and `reconnect` writes that it is back)
#[tokio::test]
async fn an_allocation_that_is_back_cancels_its_end() {
    let (s, clock, first) = running(replacing(false)).await;
    let gone = clock.now().as_second();
    miss(&s, &first).await;
    quiet(&s).await;
    let away = now(&s, &first.id);
    assert_eq!(away.client_status, "unknown");
    assert_eq!(states(&s, &first.id), [("unknown".to_owned(), gone)]);
    let end = triggered(&s, "max-disconnect-timeout").remove(0);
    assert_eq!(
        end.status_description,
        "created for delayed disconnect timeout"
    );
    assert_eq!(end.wait_until, GoTime::from_unix(gone + 60, 0));
    assert_eq!(away.followup_eval_id, end.id);

    clock.advance(Duration::from_secs(5));
    assert_eq!(beat(&s, &first).await, "initializing");
    quiet(&s).await;
    assert_eq!(now(&s, &first.id).client_status, "unknown");
    assert_eq!(beat(&s, &first).await, "initializing");
    report(&s, &first, "running").await;
    assert_eq!(now(&s, &first.id).followup_eval_id, "");
    let end = s.state().eval(&end.id).unwrap().clone();
    let why = (end.status.as_str(), end.status_description.as_str());
    assert_eq!(why, ("canceled", "allocs reconnected"));
    // ronin's own: its plan is not refused though the node is not `ready` yet.
    quiet(&s).await;
    let back = triggered(&s, "reconnect");
    assert_eq!((back.len(), back[0].status.as_str()), (1, "complete"));
    assert_eq!(triggered(&s, "max-plan-attempts"), []);
    assert_eq!(beat(&s, &first).await, "ready");
    quiet(&s).await;
    let states = states(&s, &first.id);
    let want = [
        ("unknown".to_owned(), gone),
        ("running".to_owned(), gone + 5),
    ];
    assert_eq!(states, want);

    // Its time is over for nobody.
    clock.advance(Duration::from_secs(60));
    quiet(&s).await;
    assert_eq!(allocs(&s).len(), 1);
    assert_eq!(now(&s, &first.id).desired_status, "run");
    s.stop().await;
}

// req: SCH-001 (a job that is changed in place while the client is away reaches the
// allocation once it is back, with one note of the return)
#[tokio::test]
async fn a_job_changed_meanwhile_reaches_the_allocation() {
    let (s, clock, first) = running(replacing(false)).await;
    miss(&s, &first).await;
    quiet(&s).await;
    let changed = Job {
        priority: 60,
        ..replacing(false)
    };
    register(&s, changed, "changed").await;
    quiet(&s).await;
    assert_eq!(now(&s, &first.id).job.unwrap().version, 0);

    clock.advance(Duration::from_secs(5));
    let back = clock.now().as_second();
    beat(&s, &first).await;
    quiet(&s).await;
    report(&s, &first, "running").await;
    quiet(&s).await;
    let first = now(&s, &first.id);
    let job = first.job.as_ref().unwrap();
    assert_eq!((job.version, job.priority), (1, 60));
    assert_eq!(first.alloc_modify_index, first.modify_index);
    let want = [
        ("unknown".to_owned(), back - 5),
        ("running".to_owned(), back),
    ];
    assert_eq!(states(&s, &first.id), want);
    assert_eq!(allocs(&s).len(), 1);
    s.stop().await;
}

// req: SCH-001 (each absence has its own time, also if no plan has noted the return
// between them: here the allocation waits for a canary to be promoted)
#[tokio::test]
async fn a_second_absence_has_its_own_time() {
    let (s, clock, first) = running(replacing(false)).await;
    let mut newer = replacing(false);
    let group = &mut newer.task_groups.as_mut().unwrap()[0];
    group.update = Some(Box::new(UpdateStrategy {
        max_parallel: 1,
        canary: 1,
        ..Default::default()
    }));
    group.tasks.as_mut().unwrap()[0].user = "x".into();
    register(&s, newer, "newer").await;
    until("the canary", || allocs(&s).len() == 2).await;
    quiet(&s).await;

    let gone = clock.now().as_second();
    miss(&s, &first).await;
    quiet(&s).await;
    clock.advance(Duration::from_secs(5));
    beat(&s, &first).await;
    report(&s, &first, "running").await;
    quiet(&s).await;
    assert_eq!(states(&s, &first.id), [("unknown".to_owned(), gone)]);
    assert_eq!(beat(&s, &first).await, "ready");

    clock.advance(Duration::from_secs(45));
    miss(&s, &first).await;
    quiet(&s).await;
    clock.advance(Duration::from_secs(20));
    quiet(&s).await;
    // Whatever evaluates the job meanwhile.
    let write = Write::Evaluate {
        namespace: "default".into(),
        job_id: "cf".into(),
        eval_id: "meanwhile".into(),
        force_reschedule: false,
    };
    s.log.write(write).await.unwrap();
    quiet(&s).await;
    let away = now(&s, &first.id);
    let how = (&*away.desired_status, &*away.client_status);
    assert_eq!(how, ("run", "unknown"));
    let want = [gone, gone + 50].map(|at| ("unknown".to_owned(), at));
    assert_eq!(states(&s, &first.id), want);
    clock.advance(Duration::from_secs(40));
    until("lost", || now(&s, &first.id).client_status == "lost").await;
    s.stop().await;
}

// req: SCH-001 (as recorded, `back-original`: the field names the replacement's
// evaluation, and that one is canceled though it is complete; the replacement is
// stopped. One that is stopped has no states)
#[tokio::test]
async fn a_replacement_runs_until_the_first_is_back() {
    let (s, clock, first) = running(job()).await;
    miss(&s, &first).await;
    quiet(&s).await;
    let later = triggered(&s, "alloc-reschedule").remove(0);
    assert_eq!(now(&s, &first.id).followup_eval_id, later.id);
    assert_eq!(allocs(&s).len(), 1);
    clock.advance(Duration::from_secs(10));
    until("replaced", || allocs(&s).len() == 2).await;
    quiet(&s).await;
    let second = now(&s, &now(&s, &first.id).next_allocation);
    assert_eq!(second.reschedule_tracker.unwrap().events.unwrap().len(), 1);

    beat(&s, &first).await;
    quiet(&s).await;
    report(&s, &first, "running").await;
    quiet(&s).await;
    assert_eq!(s.state().eval(&later.id).unwrap().status, "canceled");
    assert_eq!(now(&s, &first.id).desired_status, "run");
    let second = now(&s, &second.id);
    assert_eq!(second.desired_status, "stop");
    s.stop().await;
}

// req: SCH-001 (the end of `lost_after` is the allocation's: it is lost and replaced
// while its node is only disconnected, and has no states any more)
#[tokio::test]
async fn the_end_of_its_time_is_the_allocations_own() {
    let (s, clock, first) = running(replacing(false)).await;
    miss(&s, &first).await;
    quiet(&s).await;
    clock.advance(Duration::from_secs(59));
    quiet(&s).await;
    assert_eq!(now(&s, &first.id).desired_status, "run");
    clock.advance(Duration::from_secs(1));
    until("replaced", || allocs(&s).len() == 2).await;
    quiet(&s).await;
    let lost = now(&s, &first.id);
    assert_eq!(
        (&*lost.desired_status, &*lost.client_status),
        ("stop", "lost")
    );
    assert_eq!(lost.alloc_states, None);
    assert_eq!(
        s.state().node(&first.node_id).unwrap().status,
        "disconnected"
    );
    // Nobody waits for it: the next missed heartbeat ends it.
    miss(&s, &first).await;
    assert_eq!(s.state().node(&first.node_id).unwrap().status, "down");
    s.stop().await;
}

// req: SCH-001, RFT-002 (the time is in the state: a new leader ends it when the old
// one would have)
#[tokio::test]
async fn a_new_leader_keeps_the_time() {
    let (s, clock, first) = running(replacing(false)).await;
    miss(&s, &first).await;
    quiet(&s).await;
    clock.advance(Duration::from_secs(30));
    s.lead.send_replace(None);
    until("revoked", || !s.handle.read(Leader::is_leader)).await;
    s.lead.send_replace(Some(2));
    until("leading", || s.handle.read(Leader::is_leader)).await;
    clock.advance(Duration::from_secs(29));
    quiet(&s).await;
    assert_eq!(allocs(&s).len(), 1);
    clock.advance(Duration::from_secs(1));
    until("replaced", || allocs(&s).len() == 2).await;
    s.stop().await;
}

// req: SCH-001 (its time ends as it comes back: one runs in the end, whichever of the
// two writes is first)
#[tokio::test]
async fn one_runs_if_the_time_ends_as_it_returns() {
    for report_first in [true, false] {
        let (s, clock, first) = running(replacing(false)).await;
        miss(&s, &first).await;
        quiet(&s).await;
        clock.advance(Duration::from_secs(59));
        beat(&s, &first).await;
        quiet(&s).await;
        if report_first {
            report(&s, &first, "running").await;
            clock.advance(Duration::from_secs(1));
        } else {
            clock.advance(Duration::from_secs(1));
            report(&s, &first, "running").await;
        }
        quiet(&s).await;
        let live = allocs(&s);
        let live = live.iter().filter(|a| a.desired_status == "run").count();
        assert_eq!(live, 1, "{report_first}");
        assert_eq!(beat(&s, &first).await, "ready");
        s.stop().await;
    }
}

// req: SCH-001 (ronin's own, by the rule for one that is back: an allocation that
// failed while its client was away waits for the delay of its failure, not for the end
// of `lost_after` that its `FollowupEvalID` named)
#[tokio::test]
async fn one_that_is_back_as_failed_waits_for_its_delay() {
    let (s, clock, first) = running(replacing(false)).await;
    miss(&s, &first).await;
    quiet(&s).await;
    let end = now(&s, &first.id).followup_eval_id;
    assert_eq!(s.state().eval(&end).unwrap().status, "pending");
    clock.advance(Duration::from_secs(5));
    beat(&s, &first).await;
    quiet(&s).await;
    let state = TaskState {
        state: "dead".into(),
        failed: true,
        finished_at: GoTime::from_unix(clock.now().as_second(), 0),
        ..Default::default()
    };
    let write = Write::ClientUpdates {
        node_id: first.node_id.clone(),
        updates: vec![ClientUpdate {
            id: first.id.clone(),
            client_status: "failed".into(),
            task_states: Some(IndexMap::from([("t".to_owned(), Some(state))])),
            ..Default::default()
        }],
        seed: "fails".into(),
        derived: true,
        progress: true,
        away: true,
    };
    s.log.write(write).await.unwrap();
    quiet(&s).await;
    assert_eq!(s.state().eval(&end).unwrap().status, "canceled");
    let later = triggered(&s, "alloc-reschedule").remove(0);
    assert_eq!(now(&s, &first.id).followup_eval_id, later.id);
    assert_eq!(allocs(&s).len(), 1);
    clock.advance(Duration::from_secs(9));
    quiet(&s).await;
    assert_eq!(allocs(&s).len(), 1);
    clock.advance(Duration::from_secs(1));
    until("replaced", || allocs(&s).len() == 2).await;
    s.stop().await;
}

/// `job` with a second group `q`, as `change` makes it.
fn with_q(mut job: Job, change: impl Fn(&mut TaskGroup)) -> Job {
    let groups = job.task_groups.as_mut().unwrap();
    let mut q = groups[0].clone();
    q.name = "q".into();
    change(&mut q);
    groups.push(q);
    job
}

// req: SCH-001 (two that wait for the same end of their time, of which the second names
// its replacement: the first is back and cancels nothing that the second still needs)
#[tokio::test]
async fn one_that_is_back_leaves_another_its_end() {
    let clock = FakeClock::default();
    let mut store = StateStore::new();
    let mut txn = store.txn(1).unwrap();
    txn.upsert_node(node("n1"));
    txn.commit();
    let s = stack::start_from(store, Arc::new(clock.clone()), |sink| sink).await;
    let job = with_q(replacing(false), |q| {
        q.disconnect.as_mut().unwrap().replace = Some(true);
    });
    register(&s, job, "registered").await;
    until("placed", || allocs(&s).len() == 2).await;
    quiet(&s).await;
    let of = |group: &str| {
        let mut all = allocs(&s).into_iter();
        all.find(|a| a.task_group == group).unwrap()
    };
    let (p, q) = (of("g"), of("q"));
    for a in [&p, &q] {
        report(&s, a, "running").await;
    }
    let other = Write::UpsertNode(Box::new(node("n2")));
    s.log.write(other).await.unwrap();
    miss(&s, &p).await;
    quiet(&s).await;
    assert_eq!(now(&s, &q.id).client_status, "unknown");
    let end = now(&s, &p.id).followup_eval_id;
    assert_ne!(now(&s, &q.id).followup_eval_id, end);
    beat(&s, &p).await;
    report(&s, &p, "running").await;
    quiet(&s).await;
    assert_eq!(s.state().eval(&end).unwrap().status, "pending");
    clock.advance(Duration::from_secs(60));
    until("lost", || now(&s, &q.id).client_status == "lost").await;
    assert_eq!(now(&s, &p.id).desired_status, "run");
    s.stop().await;
}

// req: SCH-001 (ronin's own: a replacement with the shortest delay that finds no room
// comes as soon as there is some, not with the end of `lost_after`; and the one that is
// away does not say that there was no place, which is for one that failed)
#[tokio::test]
async fn a_replacement_without_room_comes_once_there_is_some() {
    let mut short = job();
    let group = &mut short.task_groups.as_mut().unwrap()[0];
    group.reschedule_policy.as_mut().unwrap().delay = SECOND;
    let (s, clock, first) = running(short).await;
    // Another job takes the room on the other node.
    let mut other = job();
    other.id = "other".into();
    let task = &mut other.task_groups.as_mut().unwrap()[0].tasks;
    let task = &mut task.as_mut().unwrap()[0];
    task.resources.as_mut().unwrap().cpu = 980;
    register(&s, other, "other").await;
    let others = || {
        let state = s.state();
        let mut others = state.allocs_by_job("default", "other");
        others.next().map(|a| a.as_ref().clone())
    };
    until("the other", || others().is_some()).await;
    miss(&s, &first).await;
    quiet(&s).await;
    clock.advance(Duration::from_secs(1));
    until("blocked", || s.evals_with("blocked").len() == 1).await;
    assert_eq!(allocs(&s).len(), 1);
    assert_eq!(now(&s, &first.id).reschedule_tracker, None);
    let write = Write::Deregister {
        namespace: "default".into(),
        job_id: "other".into(),
        purge: false,
        eval_id: "stopped".into(),
    };
    s.log.write(write).await.unwrap();
    quiet(&s).await;
    report(&s, &others().unwrap(), "complete").await;
    until("replaced", || allocs(&s).len() == 2).await;
    s.stop().await;
}

// req: spec 05 §3 (ronin's own: no plan has called the allocation `unknown`, as the one
// that placed it came late, or its evaluation failed. The next missed heartbeat asks
// again, and the node does not stay `disconnected` for ever)
#[tokio::test]
async fn an_allocation_that_no_plan_marked_ends_too() {
    let clock = FakeClock::default();
    let mut store = StateStore::new();
    let mut txn = store.txn(1).unwrap();
    txn.upsert_node(Node {
        status: "disconnected".into(),
        ..node("n1")
    });
    txn.upsert_node(node("n2"));
    let job = replacing(false);
    txn.upsert_job(job.clone());
    let first = Allocation {
        id: "late".into(),
        name: "cf.g[0]".into(),
        namespace: "default".into(),
        job_id: "cf".into(),
        task_group: "g".into(),
        node_id: "n1".into(),
        desired_status: "run".into(),
        client_status: "pending".into(),
        job: Some(Arc::new(job)),
        create_index: 1,
        ..Default::default()
    };
    txn.upsert_alloc(first.clone());
    txn.commit();
    let s = stack::start_from(store, Arc::new(clock.clone()), |sink| sink).await;
    let status = || s.state().node("n1").unwrap().status.clone();
    for _ in 0..2 {
        miss(&s, &first).await;
        quiet(&s).await;
        assert_eq!(status(), "disconnected");
        assert_eq!(now(&s, "late").client_status, "unknown");
        assert_eq!(triggered(&s, "node-update").len(), 1);
    }
    clock.advance(Duration::from_secs(60));
    until("replaced", || allocs(&s).len() == 2).await;
    miss(&s, &first).await;
    assert_eq!(status(), "down");
    s.stop().await;
}

/// The stack with one node and the allocation there of a `system` job of `dc1`.
async fn system() -> (Stack, FakeClock, Allocation) {
    let job = Job {
        r#type: "system".into(),
        datacenters: Some(vec!["dc1".into()]),
        ..job()
    };
    let clock = FakeClock::default();
    let mut store = StateStore::new();
    let mut txn = store.txn(1).unwrap();
    txn.upsert_node(node("n1"));
    txn.commit();
    let s = stack::start_from(store, Arc::new(clock.clone()), |sink| sink).await;
    register(&s, job, "registered").await;
    until("placed", || allocs(&s).len() == 1).await;
    quiet(&s).await;
    let first = allocs(&s).remove(0);
    (s, clock, first)
}

// req: spec 05 §3 (the same for a `system` job whose node has moved to another
// datacenter since)
#[tokio::test]
async fn a_node_does_not_wait_for_a_system_job_that_it_left() {
    let (s, clock, first) = system().await;
    let moved = Node {
        datacenter: "dc2".into(),
        ..node("n1")
    };
    s.log
        .write(Write::UpsertNode(Box::new(moved)))
        .await
        .unwrap();
    miss(&s, &first).await;
    quiet(&s).await;
    assert_eq!(s.state().node("n1").unwrap().status, "disconnected");
    assert_eq!(now(&s, &first.id).client_status, "unknown");
    clock.advance(Duration::from_secs(60));
    miss(&s, &first).await;
    assert_eq!(s.state().node("n1").unwrap().status, "down");
    until("lost", || now(&s, &first.id).client_status == "lost").await;
    assert_eq!(allocs(&s).len(), 1);
    s.stop().await;
}

// req: spec 05 §3 (ronin's own: the same if the node comes back in the other datacenter,
// with a client that never reports the allocation: it ends with its time, though no job
// takes the node and the node stays `ready`)
#[tokio::test]
async fn an_allocation_ends_that_a_node_left_behind_when_it_moved() {
    let (s, clock, first) = system().await;
    miss(&s, &first).await;
    quiet(&s).await;
    assert_eq!(now(&s, &first.id).client_status, "unknown");
    let moved = Node {
        datacenter: "dc2".into(),
        ..Node::clone(s.state().node(&first.node_id).unwrap())
    };
    s.log
        .write(Write::UpsertNode(Box::new(moved)))
        .await
        .unwrap();
    assert_eq!(beat(&s, &first).await, "initializing");
    let other = Allocation {
        id: "another".into(),
        ..first.clone()
    };
    report(&s, &other, "running").await;
    assert_eq!(beat(&s, &first).await, "ready");
    quiet(&s).await;
    assert_eq!(now(&s, &first.id).client_status, "unknown");
    clock.advance(Duration::from_secs(60));
    until("lost", || now(&s, &first.id).client_status == "lost").await;
    assert_eq!(s.state().node(&first.node_id).unwrap().status, "ready");
    s.stop().await;
}

// req: SCH-001 (no busy loop: a client that goes and comes again and again makes three
// evaluations for each change of its node, and two for each absence; one whose time
// is over makes none any more)
#[tokio::test]
async fn a_flapping_client_makes_few_evaluations() {
    let (s, clock, first) = running(replacing(false)).await;
    let before = s.state().evals().count();
    for round in 1..=2 {
        miss(&s, &first).await;
        quiet(&s).await;
        clock.advance(Duration::from_secs(1));
        beat(&s, &first).await;
        quiet(&s).await;
        report(&s, &first, "running").await;
        quiet(&s).await;
        assert_eq!(beat(&s, &first).await, "ready");
        quiet(&s).await;
        assert_eq!(s.state().evals().count(), before + round * 5);
    }
    // It goes and comes without a report: its time counts from when it went first.
    miss(&s, &first).await;
    quiet(&s).await;
    for _ in 0..2 {
        clock.advance(Duration::from_secs(30));
        assert_eq!(beat(&s, &first).await, "initializing");
        quiet(&s).await;
        miss(&s, &first).await;
        quiet(&s).await;
    }
    until("replaced", || allocs(&s).len() == 2).await;
    quiet(&s).await;
    let ended = s.state().evals().count();
    for _ in 0..2 {
        clock.advance(Duration::from_secs(1));
        miss(&s, &first).await;
        beat(&s, &first).await;
        quiet(&s).await;
    }
    assert_eq!(s.state().evals().count(), ended);
    assert_eq!(allocs(&s).len(), 2);
    s.stop().await;
}
