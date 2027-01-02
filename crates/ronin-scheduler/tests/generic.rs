//! The generic scheduler: one evaluation of a `service` or `batch` job,
//! end to end (SCH-001, SCH-004, SCH-006, SCH-007).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names,
    clippy::assert_is_empty
)] // test-only

use std::sync::Arc;

use indexmap::IndexMap;
use ronin_scheduler::constraint::Matcher;
use ronin_scheduler::generic::{EvalInput, Unsupported, process};
use ronin_scheduler::plan::{EvalStatus, FollowUp, Outcome, Plan, stop_description};
use ronin_scheduler::reconcile::{Later, StopReason};
use ronin_scheduler::score::Algorithm;
use ronin_scheduler::select::{Preemption, SchedulerParams};
use ronin_scheduler::testing::{MemView, Seeded};
use ronin_structs::go::GoTime;
use ronin_structs::{
    AllocatedCpuResources, AllocatedResources, AllocatedTaskResources, Allocation, Deployment,
    DeploymentState, DisconnectStrategy, DriverInfo, Evaluation, Job, Node, NodeCpuResources,
    NodeDiskResources, NodeMemoryResources, NodeResources, Resources, Task, TaskGroup, TaskState,
    UpdateStrategy,
};

const S: i64 = 1_000_000_000;
const NOW: i64 = 1_000_000 * S;

fn node(id: &str) -> Node {
    Node {
        id: id.into(),
        name: id.into(),
        status: "ready".into(),
        scheduling_eligibility: "eligible".into(),
        node_pool: "default".into(),
        datacenter: "dc1".into(),
        node_class: "std".into(),
        computed_class: "v1:std".into(),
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

fn group(name: &str, count: i64, cpu: i64) -> TaskGroup {
    TaskGroup {
        name: name.into(),
        count,
        tasks: Some(vec![Task {
            name: "t".into(),
            driver: "docker".into(),
            resources: Some(Box::new(Resources {
                cpu,
                memory_mb: 64,
                ..Default::default()
            })),
            ..Default::default()
        }]),
        ..Default::default()
    }
}

fn job(groups: Vec<TaskGroup>) -> Job {
    Job {
        id: "web".into(),
        namespace: "default".into(),
        r#type: "service".into(),
        version: 1,
        priority: 50,
        datacenters: Some(vec!["dc1".into()]),
        task_groups: Some(groups),
        ..Default::default()
    }
}

fn eval(kind: &str) -> Evaluation {
    Evaluation {
        id: "e1".into(),
        namespace: "default".into(),
        job_id: "web".into(),
        r#type: kind.into(),
        priority: 50,
        ..Default::default()
    }
}

fn params() -> SchedulerParams {
    SchedulerParams {
        algorithm: Algorithm::Binpack,
        oversubscription: false,
        node_limit: 100,
        preemption: Preemption::default(),
        max_steps: u64::MAX,
    }
}

/// A running allocation `web.g[index]` of `j` holding `cpu` MHz on `node`.
fn alloc(id: &str, index: usize, j: &Job, node: &str, cpu: i64) -> Allocation {
    Allocation {
        id: id.into(),
        name: format!("web.g[{index}]"),
        namespace: "default".into(),
        job_id: "web".into(),
        task_group: "g".into(),
        node_id: node.into(),
        desired_status: "run".into(),
        client_status: "running".into(),
        job: Some(Arc::new(j.clone())),
        allocated_resources: Some(Box::new(AllocatedResources {
            tasks: Some(IndexMap::from([(
                "t".to_string(),
                Some(AllocatedTaskResources {
                    cpu: AllocatedCpuResources {
                        cpu_shares: cpu,
                        ..Default::default()
                    },
                    ..Default::default()
                }),
            )])),
            ..Default::default()
        })),
        ..Default::default()
    }
}

fn nodes(n: usize) -> MemView {
    let mut v = MemView::new("global");
    for i in 0..n {
        v = v.with_node(node(&format!("n{i}")));
    }
    v
}

fn run(
    v: &MemView,
    e: &Evaluation,
    j: Option<&Job>,
    d: Option<&Deployment>,
    seed: u64,
) -> Result<(Plan, Outcome), Unsupported> {
    let input = EvalInput {
        eval: e,
        job: j,
        deployment: d,
        params: params(),
        now: NOW,
    };
    process(v, &input, &Seeded::new(seed), &mut Matcher::default())
}

fn ok(v: &MemView, j: Option<&Job>) -> (Plan, Outcome) {
    run(v, &eval("service"), j, None, 1).unwrap()
}

fn stops(p: &Plan) -> Vec<(&str, &str, StopReason)> {
    p.stop
        .iter()
        .map(|s| (s.alloc_id.as_str(), s.node_id.as_str(), s.reason))
        .collect()
}

// req: SCH-001 (a new service job is placed; the evaluation completes)
#[test]
fn a_new_service_job_is_placed_and_complete() {
    let v = nodes(3);
    let j = job(vec![group("g", 3, 100)]);
    let (p, o) = ok(&v, Some(&j));
    let names: Vec<&str> = p.place.iter().map(|a| a.place.name.as_str()).collect();
    assert_eq!(names, ["web.g[0]", "web.g[1]", "web.g[2]"]);
    assert!(p.place.iter().all(|a| !a.in_deployment));
    assert_eq!(p.eval_id, "e1");
    assert_eq!(p.priority, 50);
    assert_eq!(p.job_version, Some(1));
    assert!(!p.all_at_once);
    assert!(p.stop.is_empty() && p.annotations.is_none());
    assert_eq!(o.status, EvalStatus::Complete);
    assert_eq!(o.status_description, "");
    assert!(o.failed_tg_allocs.is_empty());
    assert_eq!(o.queued, IndexMap::from([("g".to_string(), 0)]));
    assert!(o.blocked.is_none());
    assert!(o.followups.is_empty());
    // all_at_once is carried; an empty evaluation type means service.
    let mut k = j.clone();
    k.all_at_once = true;
    let (p, _) = run(&v, &eval(""), Some(&k), None, 1).unwrap();
    assert!(p.all_at_once);
}

// req: SCH-001 (a stopped or purged job only stops)
#[test]
fn a_stopped_job_plans_only_stops() {
    let mut j = job(vec![group("g", 2, 100)]);
    let v = nodes(2)
        .with_alloc(alloc("a0", 0, &j, "n0", 100))
        .with_alloc(alloc("a1", 1, &j, "n1", 100));
    j.stop = true;
    let (p, o) = ok(&v, Some(&j));
    assert_eq!(
        stops(&p),
        [
            ("a0", "n0", StopReason::JobStopped),
            ("a1", "n1", StopReason::JobStopped)
        ]
    );
    assert_eq!(
        p.stop[0].description,
        stop_description(StopReason::JobStopped)
    );
    assert!(p.place.is_empty());
    assert_eq!(o.queued, IndexMap::from([("g".to_string(), 0)]));
    // Purged, with a running deployment: stop, cancel, place nothing.
    let d = Deployment {
        id: "d1".into(),
        job_version: 1,
        status: "running".into(),
        ..Default::default()
    };
    let (p, o) = run(&v, &eval("service"), None, Some(&d), 1).unwrap();
    assert_eq!(stops(&p).len(), 2);
    assert_eq!(p.cancel_deployment.as_deref(), Some("d1"));
    assert_eq!(p.job_version, None);
    assert!(p.place.is_empty() && o.queued.is_empty());
    assert_eq!(o.status, EvalStatus::Complete);
}

// req: SCH-001 (failed placements: FailedTGAllocs, QueuedAllocations, blocked data)
#[test]
fn failed_placements_block_with_class_eligibility() {
    let v = nodes(2);
    let j = job(vec![group("ok", 1, 100), group("big", 3, 5000)]);
    let (p, o) = ok(&v, Some(&j));
    assert_eq!(p.place.len(), 1);
    assert_eq!(p.place[0].place.group, "ok");
    assert_eq!(o.status, EvalStatus::Complete);
    assert_eq!(o.failed_tg_allocs.keys().collect::<Vec<_>>(), ["big"]);
    assert_eq!(o.failed_tg_allocs["big"].coalesced_failures, 2);
    assert_eq!(
        o.queued,
        IndexMap::from([("ok".to_string(), 0), ("big".to_string(), 3)])
    );
    let blocked = o.blocked.unwrap();
    assert_eq!(
        blocked.class_eligibility,
        IndexMap::from([("v1:std".to_string(), true)])
    );
    assert!(!blocked.escaped_computed_class);
}

// req: SCH-001 (a destructive update reuses the capacity it frees)
#[test]
fn destructive_updates_reuse_freed_capacity() {
    let old = job(vec![group("g", 1, 800)]);
    let v = nodes(1).with_alloc(alloc("a0", 0, &old, "n0", 800));
    let mut new = old.clone();
    new.version = 2;
    new.task_groups.as_mut().unwrap()[0].tasks.as_mut().unwrap()[0].config = Some(IndexMap::new());
    let (p, o) = ok(&v, Some(&new));
    assert_eq!(stops(&p), [("a0", "n0", StopReason::Destructive)]);
    assert_eq!(p.place.len(), 1);
    assert_eq!(p.place[0].placement.node_id, "n0");
    assert!(o.failed_tg_allocs.is_empty());
}

fn failed(id: &str, index: usize, j: &Job, failed_at: i64) -> Allocation {
    let mut a = alloc(id, index, j, "n0", 100);
    a.client_status = "failed".into();
    a.task_states = Some(IndexMap::from([(
        "t".to_owned(),
        Some(TaskState {
            state: "dead".into(),
            failed: true,
            finished_at: GoTime::from_unix(failed_at / S, 0),
            ..Default::default()
        }),
    )]));
    a
}

// req: SCH-001 (delayed reschedules become follow-up evaluations, plan Q21)
#[test]
fn delayed_reschedules_become_followups() {
    let j = job(vec![group("g", 3, 100)]);
    // Service default: 30s delay.
    let v = nodes(1)
        .with_alloc(failed("late", 0, &j, NOW - 5 * S))
        .with_alloc(failed("early", 1, &j, NOW - 20 * S))
        .with_alloc(failed("early2", 2, &j, NOW - 20 * S));
    let (p, o) = ok(&v, Some(&j));
    assert!(p.place.is_empty());
    assert_eq!(
        o.followups,
        [
            FollowUp {
                at: NOW + 10 * S,
                reason: Later::Reschedule,
                alloc_ids: vec!["early".into(), "early2".into()],
            },
            FollowUp {
                at: NOW + 25 * S,
                reason: Later::Reschedule,
                alloc_ids: vec!["late".into()],
            },
        ]
    );
    // Not yet placed: queued until the follow-up runs.
    assert_eq!(o.queued["g"], 0);
}

// req: SCH-001 (ronin's own: what is due within the second after the first waits for
// the same evaluation, so that many failures make few)
#[test]
fn failures_close_together_share_a_followup() {
    let j = job(vec![group("g", 103, 1)]);
    let at = |i: i64| {
        let mut a = failed(&format!("a{i:03}"), usize::try_from(i).unwrap(), &j, NOW);
        a.task_states = None;
        a.modify_time = NOW + i * S / 100;
        a
    };
    // The last but one is due just within the second, the last one just beyond.
    let mut beyond = at(102);
    beyond.modify_time = NOW + S + 1;
    let v = (0..=100).rev().fold(nodes(1), |v, i| v.with_alloc(at(i)));
    let (_, o) = ok(&v.with_alloc(beyond), Some(&j));
    let waits: Vec<_> = o
        .followups
        .iter()
        .map(|f| (f.at, f.alloc_ids.len()))
        .collect();
    assert_eq!(waits, [(NOW + 30 * S, 101), (NOW + 31 * S + 1, 1)]);
}

// req: SCH-001 (ronin's own: each that is away waits for its own time, as it is lost at
// that time and no moment before)
#[test]
fn absences_close_together_have_a_followup_each() {
    let waited = |name: &str, lost_after: i64| TaskGroup {
        disconnect: Some(Box::new(DisconnectStrategy {
            lost_after,
            replace: Some(false),
            ..Default::default()
        })),
        ..group(name, 1, 100)
    };
    let j = job(vec![waited("g", 60 * S), waited("h", 60 * S + S / 2)]);
    let gone = Node {
        status: "disconnected".into(),
        ..node("n0")
    };
    let away = |client_status: &str| {
        let a = Allocation {
            client_status: client_status.into(),
            followup_eval_id: "end".into(),
            modify_time: NOW,
            ..alloc("a", 0, &j, "n0", 100)
        };
        let b = Allocation {
            id: "b".into(),
            name: "web.h[0]".into(),
            task_group: "h".into(),
            ..a.clone()
        };
        let v = MemView::new("global").with_node(gone.clone());
        v.with_alloc(a).with_alloc(b)
    };
    let (p, o) = ok(&away("running"), Some(&j));
    assert_eq!(p.disconnect, ["a", "b"]);
    let waits = |at, id: &str| FollowUp {
        at,
        reason: Later::Disconnect,
        alloc_ids: vec![id.into()],
    };
    let want = [waits(NOW + 60 * S, "a"), waits(NOW + 60 * S + S / 2, "b")];
    assert_eq!(o.followups, want);
    for (f, lost) in o.followups.iter().zip([&["a"][..], &["a", "b"]]) {
        let e = eval("service");
        let input = EvalInput {
            eval: &e,
            job: Some(&j),
            deployment: None,
            params: params(),
            now: f.at,
        };
        let v = away("unknown");
        let (p, _) = process(&v, &input, &Seeded::new(1), &mut Matcher::default()).unwrap();
        let want: Vec<_> = lost
            .iter()
            .map(|id| (*id, "n0", StopReason::Lost))
            .collect();
        assert_eq!(stops(&p), want);
    }
}

// req: SCH-001 (as recorded: a failed allocation whose replacement finds no place
// keeps running and says so)
#[test]
fn a_replacement_without_a_place_is_named() {
    let j = job(vec![group("g", 2, 100)]);
    let due = |i: usize| failed(&format!("due{i}"), i, &j, NOW - 60 * S);
    let v = nodes(0).with_alloc(due(0)).with_alloc(due(1));
    let (p, _) = ok(&v, Some(&j));
    assert_eq!(p.no_place, ["due0", "due1"]);
    assert!(p.stop.is_empty() && p.place.is_empty() && !p.is_empty());
    // One node has room for one of them.
    let j = job(vec![group("g", 2, 600)]);
    let v = nodes(1).with_alloc(due(0)).with_alloc(due(1));
    let (p, _) = ok(&v, Some(&j));
    assert_eq!((p.no_place.len(), p.place.len()), (1, 1));
    // What is missing, and was not rescheduled, is not named.
    let (p, _) = ok(&nodes(0), Some(&j));
    assert!(p.no_place.is_empty() && p.is_empty());
}

// req: SCH-006 (job plan annotations: DesiredTGUpdates)
#[test]
fn plan_annotations_only_when_asked() {
    let v = nodes(2);
    let j = job(vec![group("g", 2, 100)]);
    let mut e = eval("service");
    e.annotate_plan = true;
    let (p, _) = run(&v, &e, Some(&j), None, 1).unwrap();
    let updates = p.annotations.unwrap().desired_tg_updates.unwrap();
    assert_eq!(updates["g"].as_ref().unwrap().place, 2);
    let (p, _) = ok(&v, Some(&j));
    assert!(p.annotations.is_none());
}

// req: SCH-001 (job types without a scheduler)
#[test]
fn unknown_job_types_are_unsupported() {
    let v = nodes(1);
    let mut j = job(vec![group("g", 1, 100)]);
    j.r#type = "foo".into();
    assert_eq!(
        run(&v, &eval("service"), Some(&j), None, 1),
        Err(Unsupported::JobType("foo".into()))
    );
    // Without a job the evaluation's type decides.
    assert_eq!(
        run(&v, &eval("bar"), None, None, 1),
        Err(Unsupported::JobType("bar".into()))
    );
    for kind in ["batch", "system", "sysbatch"] {
        assert!(run(&v, &eval(kind), None, None, 1).is_ok(), "{kind}");
    }
}

// req: SCH-004 (the same seed gives the same plan)
#[test]
fn same_seed_same_plan() {
    let v = nodes(10);
    let j = job(vec![group("g", 5, 100), group("h", 3, 300)]);
    let e = eval("service");
    let a = run(&v, &e, Some(&j), None, 7).unwrap();
    let b = run(&v, &e, Some(&j), None, 7).unwrap();
    assert_eq!(a, b);
    let spread = |p: &Plan| -> Vec<String> {
        p.place
            .iter()
            .map(|a| a.placement.node_id.clone())
            .collect()
    };
    let others: Vec<Vec<String>> = (8..12)
        .map(|s| spread(&run(&v, &e, Some(&j), None, s).unwrap().0))
        .collect();
    assert!(others.iter().any(|o| *o != spread(&a.0)));
}

// req: SCH-001 (batch: completed allocations are done, not replaced)
#[test]
fn batch_jobs_do_not_replace_completed_allocations() {
    let mut j = job(vec![group("g", 2, 100)]);
    j.r#type = "batch".into();
    let mut done = alloc("done", 0, &j, "n0", 100);
    done.client_status = "complete".into();
    let v = nodes(2)
        .with_alloc(done)
        .with_alloc(alloc("b", 1, &j, "n1", 100));
    let (p, o) = run(&v, &eval("batch"), Some(&j), None, 1).unwrap();
    assert!(p.is_empty());
    assert_eq!(o.queued["g"], 0);
}

fn rolling(old: &Job, canary: i64) -> Job {
    let mut j = old.clone();
    j.version = 2;
    let g = &mut j.task_groups.as_mut().unwrap()[0];
    g.tasks.as_mut().unwrap()[0].config = Some(IndexMap::new());
    g.update = Some(Box::new(UpdateStrategy {
        max_parallel: 1,
        canary,
        ..Default::default()
    }));
    j
}

// req: SCH-001 (placements of a deployment's groups are tracked by it)
#[test]
fn placements_join_the_deployment() {
    let old = job(vec![group("g", 2, 100)]);
    let v = nodes(2)
        .with_alloc(alloc("a0", 0, &old, "n0", 100))
        .with_alloc(alloc("a1", 1, &old, "n1", 100));
    // A new deployment for the canary.
    let new = rolling(&old, 1);
    let (p, _) = ok(&v, Some(&new));
    assert!(p.deployment.is_some());
    assert_eq!(p.place.len(), 1);
    assert!(p.place[0].place.canary && p.place[0].in_deployment);
    // The running deployment of the version tracks the next ones.
    let d = Deployment {
        id: "d2".into(),
        job_version: 2,
        status: "running".into(),
        task_groups: Some(IndexMap::from([(
            "g".to_string(),
            Some(DeploymentState {
                promoted: true,
                desired_canaries: 0,
                desired_total: 2,
                ..Default::default()
            }),
        )])),
        ..Default::default()
    };
    let new = rolling(&old, 0);
    let (p, _) = run(&v, &eval("service"), Some(&new), Some(&d), 1).unwrap();
    assert!(p.deployment.is_none());
    assert!(!p.place.is_empty());
    assert!(p.place.iter().all(|a| a.in_deployment));
    // A deployment of an older version is canceled; the new one tracks.
    let older = Deployment {
        job_version: 1,
        ..d.clone()
    };
    let (p, _) = run(&v, &eval("service"), Some(&new), Some(&older), 1).unwrap();
    assert_eq!(p.cancel_deployment.as_deref(), Some("d2"));
    assert!(p.deployment.is_some());
    assert!(p.place.iter().all(|a| a.in_deployment));
    // Without an update strategy no deployment is created: the active
    // deployment of the version decides.
    let mut plain = job(vec![group("g", 3, 100)]);
    plain.version = 2;
    let v = nodes(2)
        .with_alloc(alloc("b0", 0, &plain, "n0", 100))
        .with_alloc(alloc("b1", 1, &plain, "n1", 100));
    let tracked = |status: &str| -> Vec<bool> {
        let d = Deployment {
            status: status.into(),
            ..d.clone()
        };
        let (p, _) = run(&v, &eval("service"), Some(&plain), Some(&d), 1).unwrap();
        assert!(p.deployment.is_none() && p.cancel_deployment.is_none());
        p.place.iter().map(|a| a.in_deployment).collect()
    };
    assert_eq!(tracked("running"), [true]);
    assert_eq!(tracked("successful"), [false]);
    // A group the deployment does not track.
    let mut other = plain.clone();
    other.task_groups.as_mut().unwrap()[0].name = "x".into();
    let (p, _) = run(&v, &eval("service"), Some(&other), Some(&d), 1).unwrap();
    assert!(p.place.iter().all(|a| !a.in_deployment));
}

// req: SCH-001 (a replacement that cannot be placed leaves the old allocation running)
#[test]
fn an_unplaceable_destructive_update_keeps_the_old_allocations() {
    let old = job(vec![group("g", 2, 400)]);
    let v = nodes(1)
        .with_alloc(alloc("a0", 0, &old, "n0", 400))
        .with_alloc(alloc("a1", 1, &old, "n0", 400));
    let mut new = job(vec![group("g", 2, 900)]);
    new.version = 2;
    let (p, o) = ok(&v, Some(&new));
    assert!(p.stop.is_empty(), "{:?}", stops(&p));
    assert!(p.place.is_empty());
    assert_eq!(o.failed_tg_allocs["g"].coalesced_failures, 1);
    assert_eq!(o.queued["g"], 2);
    assert!(o.blocked.is_some());
}

// req: SCH-001 (freed capacity goes to the replacement first)
#[test]
fn replacements_are_placed_before_new_allocations() {
    let old = job(vec![group("g", 1, 800)]);
    let v = nodes(1).with_alloc(alloc("a0", 0, &old, "n0", 800));
    let mut new = job(vec![group("g", 2, 800)]);
    new.version = 2;
    new.task_groups.as_mut().unwrap()[0].tasks.as_mut().unwrap()[0].config = Some(IndexMap::new());
    let (p, o) = ok(&v, Some(&new));
    assert_eq!(stops(&p), [("a0", "n0", StopReason::Destructive)]);
    let placed: Vec<(&str, Option<&str>)> = p
        .place
        .iter()
        .map(|a| (a.place.name.as_str(), a.place.previous.as_deref()))
        .collect();
    assert_eq!(placed, [("web.g[0]", Some("a0"))]);
    assert_eq!(o.queued["g"], 1);
}

// req: SCH-001 (as recorded, `allocs.json`, `drains`: a drained allocation stops
// also if no other node takes its replacement)
#[test]
fn a_migration_without_a_place_stops_the_allocation() {
    let j = job(vec![group("g", 1, 400)]);
    let mut draining = node("n0");
    draining.scheduling_eligibility = "ineligible".into();
    let mut a0 = alloc("a0", 0, &j, "n0", 400);
    a0.desired_transition.migrate = Some(true);
    let mut hog = alloc("hog", 0, &j, "n1", 1000);
    hog.job_id = "other".into();
    let v = MemView::new("global")
        .with_node(draining)
        .with_node(node("n1"))
        .with_alloc(a0.clone())
        .with_alloc(hog);
    let (p, o) = ok(&v, Some(&j));
    assert_eq!(stops(&p), [("a0", "n0", StopReason::Migrate)]);
    assert!(p.place.is_empty());
    assert_eq!(o.queued["g"], 1);
    assert!(o.blocked.is_some());
    // With room elsewhere it moves.
    let v = MemView::new("global")
        .with_node(node("n0"))
        .with_node(node("n1"))
        .with_alloc(a0);
    let mut v = v;
    std::sync::Arc::make_mut(&mut v.nodes[0]).scheduling_eligibility = "ineligible".into();
    let (p, _) = ok(&v, Some(&j));
    assert_eq!(stops(&p), [("a0", "n0", StopReason::Migrate)]);
    assert_eq!(p.place[0].placement.node_id, "n1");
}

// req: SCH-001 (a lost allocation stops even when its replacement cannot be placed)
#[test]
fn lost_allocations_stop_without_a_replacement() {
    let j = job(vec![group("g", 1, 2000)]);
    let mut down = node("n0");
    down.status = "down".into();
    let v = MemView::new("global")
        .with_node(down)
        .with_alloc(alloc("a0", 0, &j, "n0", 400));
    let (p, o) = ok(&v, Some(&j));
    assert_eq!(stops(&p), [("a0", "n0", StopReason::Lost)]);
    assert!(p.stop[0].lost);
    assert!(p.place.is_empty());
    assert_eq!(o.queued["g"], 1);
}

// req: SCH-006 (job plan: preemptions), SCH-003
#[test]
fn a_preempting_plan_is_annotated() {
    let low_job = Job {
        id: "low".into(),
        namespace: "default".into(),
        r#type: "batch".into(),
        priority: 10,
        version: 3,
        ..Default::default()
    };
    let victim = Allocation {
        id: "victim".into(),
        name: "low.g[0]".into(),
        job_id: "low".into(),
        job: Some(Arc::new(low_job)),
        create_index: 7,
        ..alloc("victim", 0, &job(vec![]), "n0", 1000)
    };
    let v = nodes(1).with_alloc(victim);
    let j = Job {
        priority: 50,
        ..job(vec![group("g", 1, 500)])
    };
    let mut e = eval("service");
    e.annotate_plan = true;
    let input = EvalInput {
        eval: &e,
        job: Some(&j),
        deployment: None,
        params: SchedulerParams {
            preemption: Preemption {
                service: true,
                ..Preemption::default()
            },
            ..params()
        },
        now: NOW,
    };
    let (p, _) = process(&v, &input, &Seeded::new(1), &mut Matcher::default()).unwrap();
    assert_eq!(p.place.len(), 1);
    assert_eq!(p.place[0].placement.preempted, ["victim"]);
    let a = p.annotations.unwrap();
    assert_eq!(
        a.desired_tg_updates.unwrap()["g"]
            .as_ref()
            .unwrap()
            .preemptions,
        1
    );
    let stubs = a.preempted_allocs.unwrap();
    assert_eq!(stubs.len(), 1);
    let s = &stubs[0];
    assert_eq!(
        (
            s.id.as_str(),
            s.name.as_str(),
            s.job_id.as_str(),
            s.job_type.as_str(),
            s.job_version,
            s.node_id.as_str(),
            s.node_name.as_str(),
            s.create_index,
        ),
        ("victim", "low.g[0]", "low", "batch", 3, "n0", "n0", 7)
    );
    assert_eq!(s.desired_status, "run");
    // Without annotations nothing else changes.
    e.annotate_plan = false;
    let (p, _) = process(
        &v,
        &input_with(&e, &j),
        &Seeded::new(1),
        &mut Matcher::default(),
    )
    .unwrap();
    assert!(p.annotations.is_none());
    assert_eq!(p.place[0].placement.preempted, ["victim"]);
}

fn input_with<'a>(e: &'a Evaluation, j: &'a Job) -> EvalInput<'a> {
    EvalInput {
        eval: e,
        job: Some(j),
        deployment: None,
        params: SchedulerParams {
            preemption: Preemption {
                service: true,
                ..Preemption::default()
            },
            ..params()
        },
        now: NOW,
    }
}

/// The recorded job `cf` (`fixtures/api/scenarios/events.toml`): one
/// group `g` of one task, in the pool `empty`, which has no nodes.
fn cf() -> Job {
    Job {
        id: "cf".into(),
        node_pool: "empty".into(),
        datacenters: Some(vec!["*".into()]),
        ..job(vec![group("g", 1, 50)])
    }
}

/// `events.json`'s blocked evaluation of `cf` (index 3).
fn recorded_blocked() -> serde_json::Value {
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../fixtures/api/recorded/events.json"
    );
    let d: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let step = d["steps"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["name"] == "from-register")
        .unwrap();
    step["response"]["body"]["stream"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|f| f["Events"].as_array().into_iter().flatten())
        .map(|e| &e["Payload"]["Evaluation"])
        .find(|e| e["Status"] == "blocked")
        .unwrap()
        .clone()
}

// req: SCH-001 (a failed placement's metric as recorded: the job's pool,
// `NodesAvailable` empty, not null, `ScoreMetaData` null, every count 0;
// the dev agent's node in `default` is not a candidate; `events.json`,
// index 3)
#[test]
fn failed_placement_metric_serializes_as_recorded() {
    let v = nodes(1);
    let j = cf();
    let mut e = eval("service");
    e.job_id = "cf".into();
    let (p, o) = run(&v, &e, Some(&j), None, 1).unwrap();
    assert!(p.place.is_empty());
    let mut got = serde_json::to_value(&o.failed_tg_allocs["g"]).unwrap();
    let mut want = recorded_blocked()["FailedTGAllocs"]["g"].clone();
    for m in [&mut got, &mut want] {
        m.as_object_mut().unwrap().remove("AllocationTime");
    }
    assert_eq!(got, want);
    // The job's pool when it names none: `default`; a node that was ranked
    // gives `ScoreMetaData`.
    let mut j = job(vec![group("g", 1, 50), group("h", 1, 5000)]);
    j.node_pool = String::new();
    let (_, o) = ok(&v, Some(&j));
    let h = &o.failed_tg_allocs["h"];
    assert_eq!(h.node_pool, "default");
    assert_eq!(
        h.nodes_available,
        Some(IndexMap::from([("dc1".to_string(), 1)]))
    );
    assert_eq!((h.nodes_evaluated, h.nodes_in_pool), (1, 1));
    assert_eq!(h.score_meta_data, None);
    let (p, _) = ok(&v, Some(&job(vec![group("g", 1, 50)])));
    assert_eq!(p.place[0].metric.score_meta_data.as_ref().unwrap().len(), 1);
    assert_eq!(p.place[0].metric.node_pool, "default");
}

// req: SCH-006 (every run's outcome carries its annotations, asked for or
// not: the groups' counts and no preempted allocations; a stopped job's
// groups all zero, a purged job none; `events.json`, indexes 5, 30, 32)
#[test]
fn the_outcome_carries_the_annotations() {
    let v = nodes(1);
    let j = cf();
    let (p, o) = ok(&v, Some(&j));
    assert!(p.annotations.is_none());
    let updates = o.annotations.desired_tg_updates.as_ref().unwrap();
    assert_eq!(updates.keys().collect::<Vec<_>>(), ["g"]);
    assert_eq!(
        serde_json::to_value(&o.annotations).unwrap(),
        serde_json::json!({
            "DesiredTGUpdates": {"g": {
                "Canary": 0, "DestructiveUpdate": 0, "Disconnect": 0, "Ignore": 0,
                "InPlaceUpdate": 0, "Migrate": 0, "Place": 1, "Preemptions": 0,
                "Reconnect": 0, "RescheduleLater": 0, "RescheduleNow": 0, "Stop": 0
            }},
            "PreemptedAllocs": null
        })
    );
    // Asked for, the plan's are the same.
    let mut e = eval("service");
    e.annotate_plan = true;
    let (p, o) = run(&v, &e, Some(&j), None, 1).unwrap();
    assert_eq!(p.annotations.as_ref(), Some(&o.annotations));
    // Stopped: the group, all zero.
    let mut stopped = cf();
    stopped.stop = true;
    let (_, o) = ok(&v, Some(&stopped));
    let g = o.annotations.desired_tg_updates.as_ref().unwrap()["g"]
        .clone()
        .unwrap();
    assert_eq!(g, ronin_structs::DesiredUpdates::default());
    assert_eq!(o.queued, IndexMap::from([("g".to_string(), 0)]));
    // Purged: no group.
    let (_, o) = ok(&v, None);
    assert_eq!(o.annotations.desired_tg_updates, Some(IndexMap::new()));
    assert_eq!(o.annotations.preempted_allocs, None);
}

// req: SCH-001 (as recorded, `allocs.json`, `again-service` and `again-batch`: a
// failed allocation stops once its replacement is placed, and not before)
#[test]
fn a_failed_allocation_stops_with_its_replacement() {
    for kind in ["service", "batch"] {
        let mut j = job(vec![group("g", 1, 400)]);
        j.r#type = kind.into();
        let mut a0 = alloc("a0", 0, &j, "n0", 400);
        a0.client_status = "failed".into();
        let (p, _) = ok(&nodes(1).with_alloc(a0.clone()), Some(&j));
        assert_eq!(stops(&p), [("a0", "n0", StopReason::Failed)], "{kind}");
        assert!(!p.stop[0].lost);
        assert_eq!(p.place[0].place.previous.as_deref(), Some("a0"));
        // No room for the replacement.
        let mut hog = alloc("hog", 0, &j, "n0", 1000);
        hog.job_id = "other".into();
        let v = nodes(1).with_alloc(a0).with_alloc(hog);
        let (p, o) = ok(&v, Some(&j));
        assert!(p.stop.is_empty(), "{kind}: {:?}", stops(&p));
        assert!(o.blocked.is_some());
    }
}

// req: SCH-001 (what comes back after a loss that found no room is placed
// without a new deployment, as after a drain: recorded `returns`)
#[test]
fn a_lost_allocation_comes_back_without_a_deployment() {
    let mut j = job(vec![group("g", 2, 800)]);
    j.task_groups.as_mut().unwrap()[0].update = Some(Box::new(UpdateStrategy {
        max_parallel: 1,
        ..Default::default()
    }));
    let d = Deployment {
        id: "d1".into(),
        job_version: j.version,
        status: "successful".into(),
        task_groups: Some(IndexMap::from([(
            "g".to_string(),
            Some(DeploymentState::default()),
        )])),
        ..Default::default()
    };
    let mut lost = alloc("a0", 0, &j, "n0", 800);
    let stays = alloc("a1", 1, &j, "n1", 800);
    let mut down = nodes(2);
    std::sync::Arc::make_mut(&mut down.nodes[0]).status = "down".into();
    let v = down.with_alloc(lost.clone()).with_alloc(stays.clone());
    let (p, o) = run(&v, &eval("service"), Some(&j), Some(&d), 1).unwrap();
    assert_eq!(stops(&p), [("a0", "n0", StopReason::Lost)]);
    assert!(p.place.is_empty() && p.deployment.is_none() && o.blocked.is_some());
    // Its node is back.
    lost.desired_status = "stop".into();
    lost.client_status = "lost".into();
    let v = nodes(2).with_alloc(lost).with_alloc(stays);
    let (p, _) = run(&v, &eval("service"), Some(&j), Some(&d), 1).unwrap();
    assert_eq!(p.place.len(), 1);
    assert_eq!(p.place[0].place.previous, None);
    assert!(p.deployment.is_none() && !p.place[0].in_deployment);
}
