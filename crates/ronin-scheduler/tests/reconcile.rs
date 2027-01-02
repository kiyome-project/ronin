//! The job reconciler (SCH-001): what must happen to a job's allocations.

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
use ronin_scheduler::reconcile::{Later, Reconciled, StopReason, reconcile};
use ronin_scheduler::steps::Steps;
use ronin_scheduler::testing::MemView;
use ronin_structs::go::GoTime;
use ronin_structs::{
    AllocDeploymentStatus, AllocMetric, Allocation, Deployment, DeploymentState, DesiredUpdates,
    DisconnectStrategy, Evaluation, Job, Node, NodeScoreMeta, RescheduleEvent, ReschedulePolicy,
    RescheduleTracker, Task, TaskGroup, TaskState, UpdateStrategy,
};

const S: i64 = 1_000_000_000;
const NOW: i64 = 1_000_000 * S;

fn job(count: i64) -> Job {
    Job {
        id: "web".into(),
        namespace: "default".into(),
        r#type: "service".into(),
        version: 1,
        task_groups: Some(vec![TaskGroup {
            name: "g".into(),
            count,
            tasks: Some(vec![Task {
                name: "t".into(),
                driver: "docker".into(),
                ..Default::default()
            }]),
            ..Default::default()
        }]),
        ..Default::default()
    }
}

fn group(j: &mut Job) -> &mut TaskGroup {
    &mut j.task_groups.as_mut().unwrap()[0]
}

/// A running allocation `web.g[index]` of `version` on `node`.
fn alloc(id: &str, index: usize, version: u64, node: &str) -> Allocation {
    let mut j = job(1);
    j.version = version;
    if version != 1 {
        // Older versions ran a different image: a destructive change.
        group(&mut j).tasks.as_mut().unwrap()[0].driver = format!("v{version}");
    }
    Allocation {
        id: id.into(),
        name: format!("web.g[{index}]"),
        namespace: "default".into(),
        job_id: "web".into(),
        task_group: "g".into(),
        node_id: node.into(),
        desired_status: "run".into(),
        client_status: "running".into(),
        job: Some(Arc::new(j)),
        ..Default::default()
    }
}

fn node(id: &str, status: &str) -> Node {
    Node {
        id: id.into(),
        status: status.into(),
        ..Default::default()
    }
}

fn cluster(allocs: Vec<Allocation>) -> MemView {
    let mut v = MemView::new("global")
        .with_node(node("n1", "ready"))
        .with_node(node("down", "down"))
        .with_node(node("disc", "disconnected"));
    for a in allocs {
        v = v.with_alloc(a);
    }
    v
}

fn eval(job_id: &str) -> Evaluation {
    Evaluation {
        id: "running".into(),
        namespace: "default".into(),
        job_id: job_id.into(),
        ..Default::default()
    }
}

/// Reconciles `j`, whose own version the allocations of that version have.
fn run(v: &MemView, j: Option<&Job>, d: Option<&Deployment>) -> Reconciled {
    let mut v = v.clone();
    for a in &mut v.allocs {
        let own = j.filter(|j| a.job.as_ref().is_some_and(|own| own.version == j.version));
        if let Some(own) = own {
            Arc::make_mut(a).job = Some(Arc::new(own.clone()));
        }
    }
    reconcile(&v, j, &eval("web"), d, NOW, &mut Steps::default())
}

fn desired(r: &Reconciled) -> &DesiredUpdates {
    &r.desired["g"]
}

fn places(r: &Reconciled) -> Vec<(String, Option<String>, bool, bool)> {
    r.place
        .iter()
        .map(|p| (p.name.clone(), p.previous.clone(), p.canary, p.reschedule))
        .collect()
}

fn stops(r: &Reconciled) -> Vec<(String, StopReason, bool)> {
    r.stop
        .iter()
        .map(|s| (s.alloc_id.clone(), s.reason, s.lost))
        .collect()
}

fn name(i: usize) -> String {
    format!("web.g[{i}]")
}

fn deployment(version: u64, status: &str, state: DeploymentState) -> Deployment {
    let mut groups = IndexMap::new();
    groups.insert("g".to_owned(), Some(state));
    Deployment {
        id: "d1".into(),
        job_id: "web".into(),
        namespace: "default".into(),
        job_version: version,
        status: status.into(),
        task_groups: Some(groups),
        ..Default::default()
    }
}

// req: SCH-001 (a new job places count allocations)
#[test]
fn a_new_job_places_count_allocations() {
    let j = job(3);
    let r = run(&cluster(vec![]), Some(&j), None);
    assert_eq!(
        places(&r),
        vec![
            (name(0), None, false, false),
            (name(1), None, false, false),
            (name(2), None, false, false),
        ]
    );
    assert!(r.place.iter().all(|p| p.group == "g"));
    assert_eq!(
        r.place.iter().map(|p| p.index).collect::<Vec<_>>(),
        [0, 1, 2]
    );
    assert!(r.stop.is_empty());
    assert!(r.deployment.is_none(), "no update block, no deployment");
    assert_eq!(
        *desired(&r),
        DesiredUpdates {
            place: 3,
            ..Default::default()
        }
    );
    // With an update block, the placements are tracked by a deployment.
    let mut k = job(2);
    group(&mut k).update = Some(Box::new(UpdateStrategy {
        max_parallel: 1,
        canary: 0,
        auto_promote: true,
        auto_revert: true,
        progress_deadline: 600 * S,
        ..Default::default()
    }));
    let r = run(&cluster(vec![]), Some(&k), None);
    let d = r.deployment.expect("deployment");
    let state = &d.groups["g"];
    assert_eq!(state.desired_total, 2);
    assert!(state.auto_revert);
    assert!(state.auto_promote);
    assert_eq!(state.progress_deadline, 600 * S);
    // A batch job never gets one.
    k.r#type = "batch".into();
    assert!(run(&cluster(vec![]), Some(&k), None).deployment.is_none());
}

// req: SCH-001 (job stop and purge stop every live allocation)
#[test]
fn a_stopped_or_purged_job_stops_everything() {
    let mut done = alloc("c", 2, 1, "n1");
    done.client_status = "complete".into();
    let v = cluster(vec![alloc("a", 0, 1, "n1"), alloc("b", 1, 1, "n1"), done]);
    let d = deployment(1, "running", DeploymentState::default());
    let mut j = job(3);
    j.stop = true;
    for r in [run(&v, Some(&j), Some(&d)), run(&v, None, Some(&d))] {
        assert_eq!(
            stops(&r),
            vec![
                ("a".into(), StopReason::JobStopped, false),
                ("b".into(), StopReason::JobStopped, false),
            ]
        );
        assert!(r.place.is_empty());
        assert!(r.deployment.is_none());
        assert_eq!(r.cancel_deployment.as_deref(), Some("d1"));
        assert_eq!(desired(&r).stop, 2);
    }
    // A finished deployment is not canceled.
    let finished = deployment(1, "successful", DeploymentState::default());
    assert_eq!(run(&v, None, Some(&finished)).cancel_deployment, None);
}

// req: SCH-001 (scale up fills gaps; scale down stops the highest indexes)
#[test]
fn scaling_up_fills_gaps_and_down_stops_the_highest() {
    let v = cluster(vec![
        alloc("a", 0, 1, "n1"),
        alloc("b", 2, 1, "n1"),
        alloc("c", 5, 1, "n1"),
    ]);
    let r = run(&v, Some(&job(5)), None);
    let names: Vec<_> = places(&r).into_iter().map(|p| p.0).collect();
    assert_eq!(names, [name(1), name(3)]);
    assert_eq!(desired(&r).place, 2);
    assert_eq!(desired(&r).ignore, 3);

    let r = run(&v, Some(&job(1)), None);
    assert_eq!(
        stops(&r),
        vec![
            ("c".into(), StopReason::Shrink, false),
            ("b".into(), StopReason::Shrink, false),
        ]
    );
    assert_eq!(desired(&r).stop, 2);
    assert_eq!(desired(&r).ignore, 1);

    // count = 0 stops all, places nothing, creates no deployment.
    let mut zero = job(0);
    group(&mut zero).update = Some(Box::new(UpdateStrategy {
        max_parallel: 1,
        ..Default::default()
    }));
    let r = run(&v, Some(&zero), None);
    assert_eq!(r.stop.len(), 3);
    assert!(r.place.is_empty());
    assert!(r.deployment.is_none());
}

// req: SCH-001 (two live allocations with one name: count is by allocation)
#[test]
fn duplicate_names_count_as_two() {
    let v = cluster(vec![
        alloc("a", 0, 1, "n1"),
        alloc("b", 1, 1, "n1"),
        alloc("dup", 1, 1, "n1"),
    ]);
    let r = run(&v, Some(&job(2)), None);
    assert!(r.place.is_empty());
    assert_eq!(r.stop.len(), 1);
    assert_eq!(r.stop[0].reason, StopReason::Shrink);
    assert_ne!(r.stop[0].alloc_id, "a");
}

// req: SCH-001 (lost allocations are replaced without a reschedule attempt)
#[test]
fn lost_allocations_are_replaced_without_an_attempt() {
    let mut gone = alloc("gone", 2, 1, "vanished");
    gone.client_status = "running".into();
    let v = cluster(vec![alloc("a", 0, 1, "n1"), alloc("b", 1, 1, "down"), gone]);
    let r = run(&v, Some(&job(3)), None);
    assert_eq!(
        stops(&r),
        vec![
            ("b".into(), StopReason::Lost, true),
            ("gone".into(), StopReason::Lost, true),
        ]
    );
    assert_eq!(
        places(&r),
        vec![
            (name(1), Some("b".into()), false, false),
            (name(2), Some("gone".into()), false, false),
        ]
    );
    assert_eq!(desired(&r).stop, 2);
    assert_eq!(desired(&r).place, 2);
    // Shrinking at the same time: the lost one is stopped, not replaced.
    let r = run(&v, Some(&job(1)), None);
    assert!(r.place.is_empty());
    assert_eq!(r.stop.len(), 2);
}

fn with_lost_after(mut j: Job, replace: Option<bool>, reconcile: &str) -> Job {
    group(&mut j).disconnect = Some(Box::new(DisconnectStrategy {
        lost_after: 60 * S,
        replace,
        reconcile: reconcile.into(),
        ..Default::default()
    }));
    j
}

// req: SCH-001 (disconnected allocations go unknown and get a replacement later)
#[test]
fn disconnected_allocations_go_unknown_and_get_a_replacement_later() {
    let v = cluster(vec![alloc("a", 0, 1, "n1"), alloc("b", 1, 1, "disc")]);
    let j = with_lost_after(job(2), None, "");
    let r = run(&v, Some(&j), None);
    assert_eq!(r.disconnect, ["b"]);
    assert!(r.stop.is_empty());
    // After the delay of its `reschedule`, 30 s (`away.rs` has the rest).
    assert!(r.place.is_empty());
    assert_eq!(r.delayed[1].at, NOW + 30 * S);
    assert_eq!(desired(&r).disconnect, 1);
    // replace = false: no replacement, the allocation still counts.
    let j = with_lost_after(job(2), Some(false), "");
    let r = run(&v, Some(&j), None);
    assert_eq!(r.disconnect, ["b"]);
    assert!(r.place.is_empty());
    // Without lost_after the allocation is lost.
    let r = run(&v, Some(&job(2)), None);
    assert_eq!(stops(&r), vec![("b".into(), StopReason::Lost, true)]);
    // Already unknown and waiting: nothing more to do.
    let mut waiting = alloc("b", 1, 1, "disc");
    waiting.client_status = "unknown".into();
    waiting.modify_time = NOW;
    let mut repl = alloc("r", 1, 1, "n1");
    repl.previous_allocation = "b".into();
    let v = cluster(vec![alloc("a", 0, 1, "n1"), waiting, repl]);
    let j = with_lost_after(job(2), None, "");
    let r = run(&v, Some(&j), None);
    assert!(r.place.is_empty() && r.stop.is_empty() && r.disconnect.is_empty());
}

fn scored(mut a: Allocation, score: f64) -> Allocation {
    a.metrics = Some(Box::new(AllocMetric {
        score_meta_data: Some(vec![NodeScoreMeta {
            node_id: a.node_id.clone(),
            norm_score: score,
            ..Default::default()
        }]),
        ..Default::default()
    }));
    a
}

// req: SCH-001 (reconnects keep one of each pair)
#[test]
fn reconnects_keep_one_of_each_pair() {
    let mut original = scored(alloc("o", 1, 1, "n1"), 0.9);
    original.client_status = "unknown".into();
    original.modify_time = NOW;
    let mut replacement = scored(alloc("r", 1, 1, "n1"), 0.5);
    replacement.previous_allocation = "o".into();
    let v = cluster(vec![alloc("a", 0, 1, "n1"), original, replacement]);
    // best_score: the original scored higher.
    let j = with_lost_after(job(2), None, "best_score");
    let r = run(&v, Some(&j), None);
    assert!(r.reconnect.is_empty());
    assert_eq!(
        stops(&r),
        vec![("r".into(), StopReason::ReconnectLoser, false)]
    );
    assert!(r.place.is_empty());
    assert_eq!(desired(&r).ignore, 2);
    assert_eq!(desired(&r).stop, 1);
    // keep_replacement: the original stops.
    let j = with_lost_after(job(2), None, "keep_replacement");
    let r = run(&v, Some(&j), None);
    assert!(r.reconnect.is_empty());
    assert_eq!(
        stops(&r),
        vec![("o".into(), StopReason::ReconnectReplaced, false)]
    );
    assert!(r.place.is_empty());
    // No replacement was placed: the original simply reconnects.
    let mut alone = alloc("o", 1, 1, "n1");
    alone.client_status = "unknown".into();
    alone.modify_time = NOW;
    let v = cluster(vec![alloc("a", 0, 1, "n1"), alone]);
    let r = run(&v, Some(&j), None);
    assert!(r.reconnect.is_empty());
    assert!(r.stop.is_empty() && r.place.is_empty());
}

// req: SCH-001 (migrations stop and replace)
#[test]
fn migrations_stop_and_replace() {
    let mut m = alloc("m", 1, 1, "n1");
    m.desired_transition.migrate = Some(true);
    let v = cluster(vec![alloc("a", 0, 1, "n1"), m]);
    let r = run(&v, Some(&job(2)), None);
    assert_eq!(stops(&r), vec![("m".into(), StopReason::Migrate, false)]);
    assert_eq!(places(&r), vec![(name(1), Some("m".into()), false, false)]);
    assert_eq!(desired(&r).migrate, 1);
    assert_eq!(desired(&r).place, 0);
    assert_eq!(desired(&r).stop, 0);
}

fn failed(id: &str, index: usize, failed_at: i64) -> Allocation {
    let mut a = alloc(id, index, 1, "n1");
    a.client_status = "failed".into();
    let mut states = IndexMap::new();
    states.insert(
        "t".to_owned(),
        Some(TaskState {
            state: "dead".into(),
            failed: true,
            finished_at: GoTime::from_unix(failed_at / S, 0),
            ..Default::default()
        }),
    );
    a.task_states = Some(states);
    a
}

// req: SCH-001 (failures reschedule now, later, or not at all)
#[test]
fn failures_reschedule_now_or_later_or_never() {
    let v = cluster(vec![
        failed("now", 0, NOW - 60 * S),
        failed("later", 1, NOW - 10 * S),
    ]);
    // Service default: 30s delay.
    let r = run(&v, Some(&job(2)), None);
    assert_eq!(places(&r), vec![(name(0), Some("now".into()), false, true)]);
    assert_eq!(r.delayed.len(), 1);
    assert_eq!(r.delayed[0].alloc_id, "later");
    assert_eq!(r.delayed[0].at, NOW + 20 * S);
    assert_eq!(r.delayed[0].reason, Later::Reschedule);
    assert_eq!(stops(&r), vec![("now".into(), StopReason::Failed, false)]);
    assert_eq!(desired(&r).reschedule_now, 1);
    assert_eq!(desired(&r).reschedule_later, 1);
    // As recorded, one that waits counts as ignored too.
    assert_eq!(desired(&r).ignore, 1);
    // A disabled policy: never, and no replacement for count either.
    let mut j = job(2);
    group(&mut j).reschedule_policy = Some(Box::new(ReschedulePolicy::default()));
    let r = run(&v, Some(&j), None);
    assert!(r.place.is_empty() && r.delayed.is_empty());
    assert_eq!(desired(&r).ignore, 2);
    // One that is marked and still runs is stopped and replaced at once.
    let mut stopped = alloc("s", 0, 1, "n1");
    stopped.modify_time = NOW;
    stopped.desired_transition.reschedule = Some(true);
    let v = cluster(vec![stopped]);
    let r = run(&v, Some(&job(1)), None);
    assert_eq!(stops(&r), vec![("s".into(), StopReason::Reschedule, false)]);
    assert_eq!(places(&r), vec![(name(0), Some("s".into()), false, true)]);
    // With rescheduling disabled it still stops, and is not replaced.
    let mut k = job(1);
    group(&mut k).reschedule_policy = Some(Box::new(ReschedulePolicy::default()));
    let r = run(&v, Some(&k), None);
    assert_eq!(stops(&r), vec![("s".into(), StopReason::Reschedule, false)]);
    assert!(r.place.is_empty());
}

fn in_place_job() -> Job {
    let mut j = job(2);
    j.version = 2;
    group(&mut j).meta = Some(IndexMap::from([("k".into(), "v".into())]));
    j
}

// req: SCH-001 (in-place updates touch every allocation at once)
#[test]
fn in_place_updates_touch_every_allocation() {
    // Version-1 allocations whose job differs only in group meta.
    let mut a = alloc("a", 0, 1, "n1");
    let mut b = alloc("b", 1, 1, "n1");
    for x in [&mut a, &mut b] {
        Arc::make_mut(x.job.as_mut().unwrap()).version = 1;
    }
    let v = cluster(vec![a, b]);
    let mut j = in_place_job();
    group(&mut j).update = Some(Box::new(UpdateStrategy {
        max_parallel: 1,
        ..Default::default()
    }));
    let r = run(&v, Some(&j), None);
    assert_eq!(r.in_place, ["a", "b"]);
    assert!(r.stop.is_empty() && r.place.is_empty());
    assert_eq!(desired(&r).in_place_update, 2);
    assert!(
        r.deployment.is_none(),
        "in-place updates need no deployment"
    );
}

fn rolling(count: i64, max_parallel: i64, canary: i64) -> Job {
    let mut j = job(count);
    j.version = 2;
    group(&mut j).tasks.as_mut().unwrap()[0].driver = "v2".into();
    group(&mut j).update = Some(Box::new(UpdateStrategy {
        max_parallel,
        canary,
        ..Default::default()
    }));
    j
}

// req: SCH-001 (destructive updates roll max_parallel at a time)
#[test]
fn destructive_updates_roll_with_a_deployment() {
    let v = cluster(
        (0..4)
            .map(|i| alloc(&format!("a{i}"), i, 1, "n1"))
            .collect(),
    );
    let j = rolling(4, 2, 0);
    let r = run(&v, Some(&j), None);
    assert_eq!(
        stops(&r),
        vec![
            ("a0".into(), StopReason::Destructive, false),
            ("a1".into(), StopReason::Destructive, false),
        ]
    );
    assert_eq!(
        places(&r),
        vec![
            (name(0), Some("a0".into()), false, false),
            (name(1), Some("a1".into()), false, false),
        ]
    );
    assert_eq!(desired(&r).destructive_update, 2);
    assert_eq!(desired(&r).ignore, 2);
    let d = r.deployment.expect("deployment");
    assert_eq!(d.groups["g"].desired_total, 4);
    // Next round: two new ones placed but not yet healthy hold the slots.
    let mut allocs: Vec<_> = (2..4)
        .map(|i| alloc(&format!("a{i}"), i, 1, "n1"))
        .collect();
    for i in 0..2 {
        let mut n = alloc(&format!("n{i}"), i, 2, "n1");
        n.job = Some(Arc::new(j.clone()));
        n.deployment_id = "d1".into();
        allocs.push(n);
    }
    let dep = deployment(2, "running", DeploymentState::default());
    let r = run(&cluster(allocs.clone()), Some(&j), Some(&dep));
    assert!(r.stop.is_empty() && r.place.is_empty());
    assert!(r.deployment.is_none(), "the running one tracks it");
    // Once healthy, the rest rolls.
    for a in allocs.iter_mut().filter(|a| a.id.starts_with('n')) {
        a.deployment_status = Some(Box::new(AllocDeploymentStatus {
            healthy: Some(true),
            ..Default::default()
        }));
    }
    let r = run(&cluster(allocs.clone()), Some(&j), Some(&dep));
    assert_eq!(r.stop.len(), 2);
    // One healthy, one not: one slot free.
    allocs[3].deployment_status = None;
    let r = run(&cluster(allocs.clone()), Some(&j), Some(&dep));
    assert_eq!(r.stop.len(), 1);
    // max_parallel = 0: everything at once, no deployment.
    let v = cluster(
        (0..4)
            .map(|i| alloc(&format!("a{i}"), i, 1, "n1"))
            .collect(),
    );
    let r = run(&v, Some(&rolling(4, 0, 0)), None);
    assert_eq!(r.stop.len(), 4);
    assert!(r.deployment.is_none());
    // A failed deployment of this version places nothing more.
    let failed_dep = deployment(2, "failed", DeploymentState::default());
    let r = run(&cluster(allocs), Some(&j), Some(&failed_dep));
    assert!(r.stop.is_empty() && r.place.is_empty());
    assert!(r.deployment.is_none());
}

// req: SCH-001 (a failed deployment of this version places no missing
// allocation either: recorded `backlog` `fd-evaluations`, the watcher's
// evaluation with `Place` 0 and `QueuedAllocations` 0, and `allocs.json`,
// `returns`, `failed` and `failed-three`)
#[test]
fn a_failed_deployment_places_no_missing_allocations() {
    let j = rolling(2, 1, 0);
    let failed_dep = deployment(2, "failed", DeploymentState::default());
    let r = run(&cluster(vec![]), Some(&j), Some(&failed_dep));
    assert!(r.place.is_empty(), "{:?}", places(&r));
    assert_eq!(desired(&r).place, 0);
    assert!(r.deployment.is_none());
    let mut there = alloc("a", 0, 2, "n1");
    there.job = Some(Arc::new(j.clone()));
    let r = run(&cluster(vec![there]), Some(&j), Some(&failed_dep));
    assert_eq!((desired(&r).place, desired(&r).ignore), (0, 1));
    // An older version's failed deployment does not hold the new one back.
    let old_dep = deployment(1, "failed", DeploymentState::default());
    let r = run(&cluster(vec![]), Some(&j), Some(&old_dep));
    assert_eq!(desired(&r).place, 2);
    // Nor does a failed deployment that does not track the group.
    let mut other = deployment(2, "failed", DeploymentState::default());
    other.task_groups = Some(IndexMap::new());
    let r = run(&cluster(vec![]), Some(&j), Some(&other));
    assert_eq!(desired(&r).place, 2);
}

// req: SCH-001 (canaries wait for promotion)
#[test]
fn canaries_wait_for_promotion() {
    let v = cluster(
        (0..3)
            .map(|i| alloc(&format!("a{i}"), i, 1, "n1"))
            .collect(),
    );
    let j = rolling(3, 1, 1);
    let r = run(&v, Some(&j), None);
    assert!(r.stop.is_empty());
    assert_eq!(places(&r), vec![(name(0), None, true, false)]);
    assert_eq!(desired(&r).canary, 1);
    let d = r.deployment.expect("deployment");
    assert_eq!(d.groups["g"].desired_canaries, 1);
    // The canary is placed: nothing more until promotion, and the canary
    // does not count towards count.
    let mut canary = alloc("c", 0, 2, "n1");
    canary.job = Some(Arc::new(j.clone()));
    canary.deployment_id = "d1".into();
    canary.deployment_status = Some(Box::new(AllocDeploymentStatus {
        canary: true,
        healthy: Some(true),
        ..Default::default()
    }));
    let mut allocs: Vec<_> = (0..3)
        .map(|i| alloc(&format!("a{i}"), i, 1, "n1"))
        .collect();
    allocs.push(canary);
    let waiting = deployment(
        2,
        "running",
        DeploymentState {
            desired_canaries: 1,
            placed_canaries: Some(vec!["c".into()]),
            ..Default::default()
        },
    );
    let r = run(&cluster(allocs.clone()), Some(&j), Some(&waiting));
    assert!(r.stop.is_empty() && r.place.is_empty(), "{r:?}");
    // Promoted: the old ones roll, max_parallel at a time, and the extra
    // allocation over count goes.
    let promoted = deployment(
        2,
        "running",
        DeploymentState {
            desired_canaries: 1,
            placed_canaries: Some(vec!["c".into()]),
            promoted: true,
            ..Default::default()
        },
    );
    let r = run(&cluster(allocs.clone()), Some(&j), Some(&promoted));
    // The promotion itself changes the canary: the plan is the same.
    let canary = allocs.last_mut().unwrap();
    canary.deployment_status.as_mut().unwrap().canary = false;
    let normal = run(&cluster(allocs), Some(&j), Some(&promoted));
    assert_eq!(format!("{r:?}"), format!("{normal:?}"));
    assert_eq!(desired(&r).destructive_update, 1);
    assert_eq!(desired(&r).stop, 1);
    // The old allocation sharing the canary's index goes, so the rollout
    // ends with indexes 0..count.
    assert_eq!(
        stops(&r),
        vec![
            ("a0".into(), StopReason::Shrink, false),
            ("a1".into(), StopReason::Destructive, false),
        ]
    );
    assert_eq!(places(&r), vec![(name(1), Some("a1".into()), false, false)]);
}

// req: SCH-001 (a newer job version cancels the old deployment)
#[test]
fn a_newer_version_cancels_the_old_deployment() {
    let v = cluster(
        (0..2)
            .map(|i| alloc(&format!("a{i}"), i, 1, "n1"))
            .collect(),
    );
    let old = deployment(1, "running", DeploymentState::default());
    let r = run(&v, Some(&rolling(2, 1, 0)), Some(&old));
    assert_eq!(r.cancel_deployment.as_deref(), Some("d1"));
    assert!(r.deployment.is_some());
    // The current version's running deployment stays.
    let current = deployment(2, "running", DeploymentState::default());
    let r = run(&v, Some(&rolling(2, 1, 0)), Some(&current));
    assert_eq!(r.cancel_deployment, None);
    assert!(r.deployment.is_none());
}

// req: SCH-001 (batch jobs count completed allocations as done)
#[test]
fn batch_counts_completed_allocations() {
    let mut done = alloc("done", 0, 1, "n1");
    done.client_status = "complete".into();
    let v = cluster(vec![done, alloc("b", 1, 1, "n1")]);
    let mut j = job(2);
    j.r#type = "batch".into();
    let r = run(&v, Some(&j), None);
    assert!(r.place.is_empty());
    // A service job replaces it.
    let r = run(&v, Some(&job(2)), None);
    assert_eq!(places(&r), vec![(name(0), None, false, false)]);
}

// req: SCH-001 (allocations of groups no longer in the job stop)
#[test]
fn removed_groups_stop() {
    let mut other = alloc("x", 0, 1, "n1");
    other.task_group = "old".into();
    let v = cluster(vec![alloc("a", 0, 1, "n1"), other]);
    let r = run(&v, Some(&job(1)), None);
    assert_eq!(stops(&r), vec![("x".into(), StopReason::Shrink, false)]);
    assert_eq!(r.desired["old"].stop, 1);
    assert_eq!(r.desired.keys().collect::<Vec<_>>(), ["g", "old"]);
}

// req: SCH-001 (shrinking drops planned replacements before placing them)
#[test]
fn shrinking_drops_planned_replacements_and_stopped_allocations() {
    // A migrating allocation above count: stopped, not replaced.
    let mut m = alloc("m", 1, 1, "n1");
    m.desired_transition.migrate = Some(true);
    let r = run(
        &cluster(vec![alloc("a", 0, 1, "n1"), m]),
        Some(&job(1)),
        None,
    );
    assert_eq!(stops(&r), vec![("m".into(), StopReason::Migrate, false)]);
    assert_eq!(r.place, vec![]);
    assert_eq!(desired(&r).stop, 1);
    assert_eq!(desired(&r).migrate, 0);
    // A failed allocation that will not be rescheduled is not stopped again.
    let mut no_resched = job(1);
    group(&mut no_resched).reschedule_policy = Some(Box::new(ReschedulePolicy::default()));
    let f = failed("f", 1, NOW);
    let r = run(
        &cluster(vec![alloc("a", 0, 1, "n1"), f]),
        Some(&no_resched),
        None,
    );
    assert_eq!(r.stop, vec![]);
    assert_eq!(r.place, vec![]);
    // A marked allocation is stopped once.
    let mut s = alloc("s", 1, 1, "n1");
    s.desired_transition.reschedule = Some(true);
    let r = run(
        &cluster(vec![alloc("a", 0, 1, "n1"), s]),
        Some(&no_resched),
        None,
    );
    assert_eq!(stops(&r), vec![("s".into(), StopReason::Reschedule, false)]);
    assert_eq!(desired(&r).stop, 1);
}

// req: SCH-001 (a disconnected allocation is replaced once)
#[test]
fn disconnected_allocations_are_replaced_once() {
    let j = with_lost_after(job(2), None, "");
    let mut repl = alloc("r", 1, 1, "n1");
    repl.previous_allocation = "b".into();
    let v = cluster(vec![alloc("a", 0, 1, "n1"), alloc("b", 1, 1, "disc"), repl]);
    let r = run(&v, Some(&j), None);
    assert_eq!(r.disconnect, ["b"]);
    assert_eq!(r.place, vec![]);
    assert_eq!(r.stop, vec![]);
    // Unknown without a replacement (replace = false): it still counts.
    let k = with_lost_after(job(2), Some(false), "");
    let mut waiting = alloc("b", 1, 1, "disc");
    waiting.client_status = "unknown".into();
    waiting.modify_time = NOW;
    let v = cluster(vec![alloc("a", 0, 1, "n1"), waiting]);
    let r = run(&v, Some(&k), None);
    assert_eq!(r.place, vec![]);
    assert_eq!(r.stop, vec![]);
}

// req: SCH-001 (only canaries of the running, unpromoted deployment are extra)
#[test]
fn canaries_outside_a_running_deployment_count() {
    let mut c = alloc("c", 1, 1, "n1");
    c.deployment_id = "old".into();
    c.deployment_status = Some(Box::new(AllocDeploymentStatus {
        canary: true,
        ..Default::default()
    }));
    let v = cluster(vec![alloc("a", 0, 1, "n1"), c]);
    // No deployment at all.
    let r = run(&v, Some(&job(2)), None);
    assert_eq!(r.place, vec![]);
    // A running deployment it does not belong to.
    for status in ["running", "successful"] {
        let d = deployment(1, status, DeploymentState::default());
        let r = run(&v, Some(&job(2)), Some(&d));
        assert!(r.place.is_empty() && r.stop.is_empty(), "{status}");
    }
}

// req: SCH-001 (a replacement that already stopped does not pair)
#[test]
fn stopped_replacements_do_not_pair() {
    let mut original = alloc("o", 1, 1, "n1");
    original.client_status = "unknown".into();
    original.modify_time = NOW;
    let mut gone = alloc("r", 1, 1, "n1");
    gone.previous_allocation = "o".into();
    gone.client_status = "complete".into();
    let v = cluster(vec![alloc("a", 0, 1, "n1"), original, gone]);
    let j = with_lost_after(job(2), None, "keep_replacement");
    let r = run(&v, Some(&j), None);
    assert!(r.reconnect.is_empty());
    assert_eq!(r.stop, vec![]);
    assert_eq!(r.place, vec![]);
}

// req: SCH-001 (at the same index a planned replacement goes first)
#[test]
fn shrinking_prefers_dropping_a_replacement_at_the_same_index() {
    // A running allocation and a lost one, both index 0, count 1.
    let v = cluster(vec![alloc("lost", 0, 1, "down"), alloc("a", 0, 1, "n1")]);
    let r = run(&v, Some(&job(1)), None);
    assert_eq!(stops(&r), vec![("lost".into(), StopReason::Lost, true)]);
    assert_eq!(r.place, vec![]);
}

fn canary_rollout() -> (Job, Vec<Allocation>, Deployment) {
    let j = rolling(3, 1, 1);
    let mut allocs: Vec<_> = (0..3)
        .map(|i| alloc(&format!("a{i}"), i, 1, "n1"))
        .collect();
    let mut c = failed("c", 0, NOW);
    c.job = Some(Arc::new(j.clone()));
    c.deployment_id = "d1".into();
    c.deployment_status = Some(Box::new(AllocDeploymentStatus {
        canary: true,
        ..Default::default()
    }));
    allocs.push(c);
    let d = deployment(
        2,
        "running",
        DeploymentState {
            desired_canaries: 1,
            placed_canaries: Some(vec!["c".into()]),
            ..Default::default()
        },
    );
    (j, allocs, d)
}

// req: SCH-001 (a canary that fails is rescheduled as a canary; old ones stay)
#[test]
fn a_failed_canary_does_not_shrink_old_allocations() {
    let (j, mut allocs, d) = canary_rollout();
    // The watcher of the deployment has not marked it yet.
    let r = run(&cluster(allocs.clone()), Some(&j), Some(&d));
    assert!(r.stop.is_empty() && r.place.is_empty() && r.delayed.is_empty());
    // Marked, it waits for its delay, and then is replaced.
    allocs[3].desired_transition.reschedule = Some(true);
    let r = run(&cluster(allocs.clone()), Some(&j), Some(&d));
    assert!(r.stop.is_empty() && r.place.is_empty());
    assert_eq!(r.delayed[0].at, NOW + 30 * S);
    allocs[3].followup_eval_id = "running".into();
    let r = run(&cluster(allocs), Some(&j), Some(&d));
    assert_eq!(stops(&r), [("c".into(), StopReason::Failed, false)]);
    assert_eq!(places(&r), [(name(0), Some("c".into()), true, true)]);
    // Lost the same way: stopped as lost, replaced as a canary.
    let (j, mut allocs, d) = canary_rollout();
    allocs[3].client_status = "running".into();
    allocs[3].node_id = "down".into();
    let r = run(&cluster(allocs), Some(&j), Some(&d));
    assert_eq!(stops(&r), vec![("c".into(), StopReason::Lost, true)]);
    assert_eq!(places(&r), vec![(name(0), None, true, false)]);
}

// req: SCH-001 (a replaced allocation on a down node is stopped as lost)
#[test]
fn a_replaced_allocation_on_a_down_node_is_stopped_as_lost() {
    let j = with_lost_after(job(1), None, "keep_original");
    let mut original = alloc("o", 0, 1, "down");
    original.client_status = "unknown".into();
    original.modify_time = NOW;
    original.next_allocation = "r".into();
    let mut replacement = alloc("r", 0, 1, "n1");
    replacement.previous_allocation = "o".into();
    let r = run(
        &cluster(vec![original.clone(), replacement.clone()]),
        Some(&j),
        None,
    );
    assert_eq!(stops(&r), vec![("o".into(), StopReason::Lost, true)]);
    assert_eq!(r.place, vec![]);
    // Applied: the original is stopped, and stays out when its node returns.
    original.desired_status = "stop".into();
    original.client_status = "lost".into();
    let mut v = cluster(vec![original, replacement]);
    v.nodes.retain(|n| n.id != "down");
    v = v.with_node(node("down", "ready"));
    let r = run(&v, Some(&j), None);
    assert_eq!(r.stop, vec![]);
    assert_eq!(r.place, vec![]);
    assert_eq!(r.reconnect, Vec::<String>::new());
}

// req: SCH-001 (disconnect.reconcile applies when the client already runs
// the allocation again, and across a chain of replacements)
#[test]
fn reconnects_are_found_by_their_replacements() {
    let mut original = alloc("o", 1, 1, "n1");
    original.client_status = "running".into();
    let mut replacement = alloc("r", 1, 1, "n1");
    replacement.previous_allocation = "o".into();
    let v = cluster(vec![alloc("a", 0, 1, "n1"), replacement, original]);
    let j = with_lost_after(job(2), None, "keep_original");
    let r = run(&v, Some(&j), None);
    assert_eq!(
        stops(&r),
        vec![("r".into(), StopReason::ReconnectLoser, false)]
    );
    assert!(r.reconnect.is_empty());
    // The replacement failed and was itself replaced: the pair is o and r2.
    let mut original = alloc("o", 1, 1, "n1");
    original.client_status = "unknown".into();
    original.modify_time = NOW;
    let mut dead = failed("r", 1, NOW - 3600 * S);
    dead.previous_allocation = "o".into();
    dead.next_allocation = "r2".into();
    let mut r2 = alloc("r2", 1, 1, "n1");
    r2.previous_allocation = "r".into();
    let v = cluster(vec![alloc("a", 0, 1, "n1"), original, dead, r2]);
    let j = with_lost_after(job(2), None, "keep_original");
    let r = run(&v, Some(&j), None);
    assert_eq!(
        stops(&r),
        vec![("r2".into(), StopReason::ReconnectLoser, false)]
    );
    assert!(r.reconnect.is_empty());
    assert_eq!(r.place, vec![]);
}

// req: SCH-001 (replace = true keeps capacity while the node is away)
#[test]
fn a_dead_disconnect_replacement_is_replaced() {
    let mut waiting = alloc("o", 0, 1, "disc");
    waiting.client_status = "unknown".into();
    waiting.modify_time = NOW;
    let mut dead = failed("r", 0, NOW - 3600 * S);
    dead.previous_allocation = "o".into();
    let v = cluster(vec![waiting, dead]);
    let j = with_lost_after(job(1), None, "");
    let r = run(&v, Some(&j), None);
    assert_eq!(places(&r), vec![(name(0), Some("r".into()), false, true)]);
}

// req: SCH-001 (ronin's own: a follow-up evaluation is requested once per failure,
// and again if it is gone, has ended or comes later than the delay is over)
#[test]
fn delayed_reschedules_are_requested_while_nothing_waits() {
    let mut later = failed("later", 0, NOW - 10 * S);
    later.followup_eval_id = "f1".into();
    let due = NOW + 20 * S;
    let followup = |status: &str, at: i64| Evaluation {
        id: "f1".into(),
        status: status.into(),
        wait_until: GoTime::from_unix(at / S, 0),
        ..Default::default()
    };
    for (waits, asked) in [
        (None, 1),
        (Some(followup("pending", due)), 0),
        (Some(followup("pending", due - S)), 0),
        (Some(followup("pending", due + S)), 1),
        (Some(followup("complete", due)), 1),
        (Some(followup("canceled", due)), 1),
    ] {
        let mut v = cluster(vec![later.clone()]);
        v.evals.extend(waits.clone().map(Arc::new));
        let r = run(&v, Some(&job(1)), None);
        assert_eq!(r.delayed.len(), asked, "{waits:?}");
        assert!(r.delayed.iter().all(|d| d.at == due));
        assert_eq!(r.place, vec![]);
    }
}

// req: SCH-001 (one that was due and found no place stays due with a longer delay, but
// not if its policy allows no replacement any more)
#[test]
fn what_found_no_place_stays_due() {
    let mut f = failed("f", 0, NOW - 10 * S);
    f.followup_eval_id = "f1".into();
    let longer = ReschedulePolicy {
        delay: 1_800 * S,
        unlimited: true,
        ..Default::default()
    };
    let attempts = |attempts| ReschedulePolicy {
        attempts,
        interval: 3_600 * S,
        unlimited: false,
        ..longer.clone()
    };
    // It has used one attempt.
    let event = RescheduleEvent {
        reschedule_time: NOW - 60 * S,
        ..Default::default()
    };
    for (last, policy, placed) in [
        ("no placement", longer.clone(), 1),
        ("ok", longer.clone(), 0),
        ("no placement", attempts(2), 1),
        ("no placement", attempts(1), 0),
        ("no placement", ReschedulePolicy::default(), 0),
    ] {
        f.reschedule_tracker = Some(Box::new(RescheduleTracker {
            events: Some(vec![event.clone()]),
            last_reschedule: last.into(),
        }));
        let mut j = job(1);
        group(&mut j).reschedule_policy = Some(Box::new(policy.clone()));
        let r = run(&cluster(vec![f.clone()]), Some(&j), None);
        assert_eq!(r.place.len(), placed, "{last} {policy:?}");
    }
}

fn waiting_canary(id: &str, node: &str, j: &Job) -> Allocation {
    let mut c = alloc(id, 0, 2, node);
    c.job = Some(Arc::new(j.clone()));
    c.deployment_id = "d1".into();
    c.deployment_status = Some(Box::new(AllocDeploymentStatus {
        canary: true,
        ..Default::default()
    }));
    c
}

// req: SCH-001 (canaries never count, whatever state they are in)
#[test]
fn canaries_in_other_states_do_not_count() {
    let j = with_lost_after(rolling(3, 1, 1), None, "");
    let d = deployment(2, "running", DeploymentState::default());
    let old = || -> Vec<Allocation> {
        (0..3)
            .map(|i| alloc(&format!("a{i}"), i, 1, "n1"))
            .collect()
    };
    // Disconnected: marked, and the rollout places another canary.
    let mut allocs = old();
    allocs.push(waiting_canary("c", "disc", &j));
    let r = run(&cluster(allocs), Some(&j), Some(&d));
    assert_eq!(r.disconnect, ["c"]);
    assert_eq!(r.stop, vec![]);
    assert_eq!(places(&r), vec![(name(0), None, true, false)]);
    // Migrating: stopped, and replaced as a canary.
    let mut allocs = old();
    let mut m = waiting_canary("c", "n1", &j);
    m.desired_transition.migrate = Some(true);
    allocs.push(m);
    let r = run(&cluster(allocs), Some(&j), Some(&d));
    assert_eq!(stops(&r), vec![("c".into(), StopReason::Migrate, false)]);
    assert_eq!(desired(&r).stop, 1);
    assert_eq!(places(&r), vec![(name(0), None, true, false)]);
    // Back from a disconnect: reconnects and still is the canary.
    let mut allocs = old();
    let mut back = waiting_canary("c", "n1", &j);
    back.client_status = "unknown".into();
    back.modify_time = NOW;
    allocs.push(back);
    let r = run(&cluster(allocs), Some(&j), Some(&d));
    assert!(r.reconnect.is_empty());
    assert_eq!(r.stop, vec![]);
    assert_eq!(r.place, vec![]);
}

// req: SCH-001 (replace = false: an unknown allocation that was replaced
// anyway does not count twice)
#[test]
fn replaced_unknown_allocations_count_once_without_replace() {
    let k = with_lost_after(job(2), Some(false), "");
    let mut waiting = alloc("b", 1, 1, "disc");
    waiting.client_status = "unknown".into();
    waiting.modify_time = NOW;
    let mut repl = alloc("r", 1, 1, "n1");
    repl.previous_allocation = "b".into();
    let v = cluster(vec![alloc("a", 0, 1, "n1"), waiting, repl]);
    let r = run(&v, Some(&k), None);
    assert_eq!(r.place, vec![]);
    assert_eq!(r.stop, vec![]);
}

// req: SCH-001 (broken replacement chains neither pair nor loop)
#[test]
fn broken_replacement_chains_do_not_pair() {
    let mut o = alloc("o", 0, 1, "n1");
    o.client_status = "unknown".into();
    o.modify_time = NOW;
    let mut r = alloc("r", 1, 1, "n1");
    r.previous_allocation = "p1".into();
    let mut p1 = failed("p1", 1, NOW);
    p1.previous_allocation = "p2".into();
    p1.next_allocation = "r".into();
    let mut p2 = failed("p2", 1, NOW);
    p2.previous_allocation = "p1".into();
    p2.next_allocation = "p1".into();
    let mut x = alloc("x", 2, 1, "n1");
    x.previous_allocation = "missing".into();
    let v = cluster(vec![o, r, p1, p2, x]);
    let j = with_lost_after(job(3), None, "keep_replacement");
    let res = run(&v, Some(&j), None);
    assert!(res.reconnect.is_empty());
    assert_eq!(res.stop, vec![]);
    assert_eq!(res.place, vec![]);
}

// req: SCH-001 (replaced allocations are not replaced again while scaling up)
#[test]
fn replaced_allocations_are_not_replaced_again_when_scaling_up() {
    // Lost on a down node; its replacement runs (no next_allocation).
    let mut lost = alloc("o", 0, 1, "down");
    lost.client_status = "unknown".into();
    lost.modify_time = NOW;
    let mut repl = alloc("r", 0, 1, "n1");
    repl.previous_allocation = "o".into();
    let r = run(&cluster(vec![lost.clone(), repl]), Some(&job(2)), None);
    assert_eq!(stops(&r), vec![("o".into(), StopReason::Lost, true)]);
    assert_eq!(places(&r), vec![(name(1), None, false, false)]);
    // Lost with next_allocation set, its replacement already gone.
    lost.next_allocation = "gone".into();
    let r = run(&cluster(vec![lost]), Some(&job(2)), None);
    assert_eq!(
        places(&r),
        vec![
            (name(1), None, false, false),
            (name(0), Some("o".into()), false, false)
        ]
    );
    // Disconnecting with a running replacement.
    let j = with_lost_after(job(3), None, "");
    let mut repl = alloc("r", 1, 1, "n1");
    repl.previous_allocation = "b".into();
    let v = cluster(vec![alloc("a", 0, 1, "n1"), alloc("b", 1, 1, "disc"), repl]);
    let r = run(&v, Some(&j), None);
    assert_eq!(places(&r), vec![(name(2), None, false, false)]);
    // A lost canary is not replaced as a normal allocation.
    let (j, mut allocs, d) = canary_rollout();
    allocs[3].client_status = "running".into();
    allocs[3].node_id = "down".into();
    let mut bigger = j.clone();
    group(&mut bigger).count = 4;
    let r = run(&cluster(allocs), Some(&bigger), Some(&d));
    assert_eq!(
        places(&r),
        vec![(name(3), None, false, false), (name(0), None, true, false)]
    );
}

// req: SCH-001 (at a shared index: replacement, then older, then current)
#[test]
fn shrinking_at_a_shared_index_follows_the_rank() {
    // A reconnecting allocation and a migrating one share index 0.
    let mut back = alloc("o", 0, 1, "n1");
    back.client_status = "unknown".into();
    back.modify_time = NOW;
    let mut m = alloc("m", 0, 1, "n1");
    m.desired_transition.migrate = Some(true);
    let r = run(&cluster(vec![back, m]), Some(&job(1)), None);
    assert_eq!(stops(&r), vec![("m".into(), StopReason::Migrate, false)]);
    assert_eq!(r.place, vec![]);
    assert!(r.reconnect.is_empty());
    // The promoted canary listed first: the old allocation at its index goes.
    let j = rolling(3, 1, 1);
    let mut c = alloc("c", 0, 2, "n1");
    c.job = Some(Arc::new(j.clone()));
    c.deployment_id = "d1".into();
    c.deployment_status = Some(Box::new(AllocDeploymentStatus {
        canary: true,
        healthy: Some(true),
        ..Default::default()
    }));
    let mut allocs = vec![c];
    allocs.extend((0..3).map(|i| alloc(&format!("a{i}"), i, 1, "n1")));
    let promoted = deployment(
        2,
        "running",
        DeploymentState {
            promoted: true,
            ..Default::default()
        },
    );
    let r = run(&cluster(allocs), Some(&j), Some(&promoted));
    assert_eq!(
        r.stop[0],
        ronin_scheduler::reconcile::Stop {
            alloc_id: "a0".into(),
            reason: StopReason::Shrink,
            lost: false,
        }
    );
}

// req: SCH-001, ARC-6 (node registration plan, Task 4: the time grows with
// the allocations, not with their square, nor with each one's job)
#[test]
fn a_job_with_many_allocations_is_reconciled_quickly() {
    const N: usize = 10_000;
    let begun = std::time::Instant::now();
    // Every allocation is back while its replacement runs.
    let mut pairs = Vec::new();
    for i in 0..N {
        let mut original = alloc(&format!("o{i}"), i, 1, "n1");
        original.client_status = "unknown".into();
        original.modify_time = NOW;
        let mut replacement = alloc(&format!("r{i}"), i, 1, "n1");
        replacement.previous_allocation = format!("o{}", N - 1 - i);
        pairs.extend([original, replacement]);
    }
    let r = run(&cluster(pairs), Some(&job(10)), None);
    assert_eq!(r.stop.len(), 2 * N - 10);
    // An update of a large job.
    let mut old = job(1);
    old.version = 0;
    let task = group(&mut old).tasks.as_ref().unwrap()[0].clone();
    group(&mut old).tasks = Some(vec![task; 1000]);
    let old = Arc::new(old);
    let allocs = (0..N)
        .map(|i| Allocation {
            job: Some(Arc::clone(&old)),
            ..alloc(&format!("a{i}"), i, 1, "n1")
        })
        .collect();
    let r = run(
        &cluster(allocs),
        Some(&job(i64::try_from(N).unwrap())),
        None,
    );
    assert_eq!(desired(&r).destructive_update, N as u64);
    let took = begun.elapsed();
    assert!(took < std::time::Duration::from_secs(10), "{took:?}");
}

// req: SCH-001 (an original that was kept when its node came back still names its
// stopped replacement, as recorded; it is stopped and replaced as any other)
#[test]
fn a_kept_original_is_replaced_again() {
    let mut loser = alloc("r", 0, 1, "n1");
    loser.previous_allocation = "o".into();
    loser.desired_status = "stop".into();
    let with = |change: fn(&mut Allocation)| {
        let mut kept = alloc("o", 0, 1, "n1");
        kept.next_allocation = "r".into();
        change(&mut kept);
        kept
    };
    let marked = with(|o| o.desired_transition.reschedule = Some(true));
    let ended = with(|o| {
        o.task_states = failed("o", 0, NOW - 60 * S).task_states;
        o.client_status = "failed".into();
    });
    let away = with(|o| o.node_id = "down".into());
    for (o, reason, lost) in [
        (marked, StopReason::Reschedule, false),
        (ended, StopReason::Failed, false),
        (away, StopReason::Lost, true),
    ] {
        // The stopped one may have been collected.
        for others in [vec![loser.clone()], vec![]] {
            let allocs = others.into_iter().chain([o.clone()]).collect();
            let r = run(&cluster(allocs), Some(&job(1)), None);
            assert_eq!(stops(&r), vec![("o".into(), reason, lost)]);
            assert_eq!(places(&r), vec![(name(0), Some("o".into()), false, !lost)]);
        }
    }
}

// req: SCH-001 (a failed allocation above the count is not stopped for a
// replacement that it does not get)
#[test]
fn a_failed_allocation_above_the_count_gets_no_stop() {
    let v = cluster(vec![alloc("a", 0, 1, "n1"), failed("f", 1, NOW - 60 * S)]);
    let r = run(&v, Some(&job(1)), None);
    assert_eq!(r.stop, vec![]);
    assert_eq!(r.place, vec![]);
}

fn with_update(mut j: Job, max_parallel: i64, canary: i64) -> Job {
    group(&mut j).update = Some(Box::new(UpdateStrategy {
        max_parallel,
        canary,
        ..Default::default()
    }));
    j
}

// req: SCH-001 (as recorded, `allocs.json`, `drains` and `returns`, `three` and
// `by-two`: what is missing beside others of the version is placed without a
// new deployment, which would wait for the health of all)
#[test]
fn what_is_missing_beside_others_gets_no_deployment() {
    let j = with_update(job(3), 1, 0);
    let there = || vec![alloc("a", 1, 1, "n1"), alloc("b", 2, 1, "n1")];
    // None: the version came by an update in place.
    for status in ["successful", "running", "paused", "cancelled", ""] {
        let d = deployment(1, status, DeploymentState::default());
        let d = (!status.is_empty()).then_some(&d);
        let r = run(&cluster(there()), Some(&j), d);
        assert_eq!(places(&r), [(name(0), None, false, false)], "{status}");
        assert_eq!(r.deployment, None, "{status}");
    }
    // Nor if the others are on the move, as at the deadline of a drain.
    let done = deployment(1, "successful", DeploymentState::default());
    let mut moving = there();
    for a in &mut moving {
        a.desired_transition.migrate = Some(true);
    }
    let r = run(&cluster(moving), Some(&j), Some(&done));
    assert_eq!((desired(&r).migrate, desired(&r).place), (2, 1));
    assert_eq!(r.deployment, None);
    // With none left there is a new one.
    let r = run(&cluster(vec![]), Some(&j), Some(&done));
    assert_eq!(desired(&r).place, 3);
    assert!(r.deployment.is_some());
    // And with a new version, whose count is higher.
    let mut more = with_update(job(3), 1, 0);
    more.version = 2;
    let r = run(&cluster(there()), Some(&more), Some(&done));
    assert_eq!((desired(&r).in_place_update, desired(&r).place), (2, 1));
    assert!(r.deployment.is_some());
}

// req: SCH-001 (as recorded, `allocs.json`, `reverted` and `reverted-late`: a
// failed allocation of an older version is updated at once, whatever its
// reschedule policy says)
#[test]
fn a_failed_allocation_of_an_older_version_is_updated() {
    let old = |at| {
        let mut f = failed("f", 0, at);
        f.job = alloc("", 0, 0, "n1").job;
        cluster(vec![f])
    };
    let mut never = with_update(job(1), 1, 0);
    group(&mut never).reschedule_policy = Some(Box::new(ReschedulePolicy::default()));
    // By the policy of a service the second would wait for 30 s.
    for (j, at) in [(never, NOW - 60 * S), (with_update(job(1), 1, 0), NOW)] {
        let r = run(&old(at), Some(&j), None);
        assert_eq!(stops(&r), [("f".into(), StopReason::Destructive, false)]);
        assert_eq!(places(&r), [(name(0), Some("f".into()), false, false)]);
        let counts = desired(&r);
        assert_eq!((counts.destructive_update, counts.stop), (1, 0));
        assert_eq!((counts.reschedule_now, counts.reschedule_later), (0, 0));
        assert!(r.delayed.is_empty() && r.deployment.is_some());
    }
    // Where no update may start the policy decides.
    let after = NOW - 60 * S;
    let canaries = with_update(job(1), 1, 1);
    let r = run(&old(after), Some(&canaries), None);
    assert_eq!(stops(&r), [("f".into(), StopReason::Failed, false)]);
    let broken = deployment(1, "failed", DeploymentState::default());
    let j = with_update(job(1), 1, 0);
    let r = run(&old(after), Some(&j), Some(&broken));
    assert_eq!(stops(&r), [("f".into(), StopReason::Failed, false)]);
    // And for a version that changes nothing of its task.
    let mut same = failed("f", 0, NOW);
    Arc::make_mut(same.job.as_mut().unwrap()).version = 0;
    let r = run(&cluster(vec![same]), Some(&j), None);
    assert!(r.stop.is_empty());
    assert_eq!(r.delayed.len(), 1);
}

/// A failed allocation of the deployment `d1`, which ended `ago` s ago.
fn failed_in_deployment(ago: i64) -> Allocation {
    let mut f = failed("f", 0, NOW - ago * S);
    f.deployment_id = "d1".into();
    f
}

// req: SCH-001 (as recorded, `allocs.json`, `again`: an allocation that fails while
// its deployment runs waits for the mark of the watcher, and then for its delay)
#[test]
fn a_failure_in_a_running_deployment_waits_for_its_mark() {
    let j = with_update(job(1), 1, 0);
    let of = |f: &Allocation, status: &str| {
        let d = deployment(1, status, DeploymentState::default());
        run(&cluster(vec![f.clone()]), Some(&j), Some(&d))
    };
    let unmarked = failed_in_deployment(60);
    let r = of(&unmarked, "running");
    assert!(r.stop.is_empty() && r.place.is_empty() && r.delayed.is_empty());
    assert_eq!(desired(&r).ignore, 1);
    // The watcher does not look at one that is paused or has ended.
    for status in ["paused", "successful"] {
        assert_eq!(of(&unmarked, status).place.len(), 1, "{status}");
    }
    // Nor at the allocations of another one.
    let mut other = unmarked.clone();
    other.deployment_id = "d0".into();
    assert_eq!(of(&other, "running").place.len(), 1);
    let mut marked = failed_in_deployment(10);
    marked.desired_transition.reschedule = Some(true);
    let r = of(&marked, "running");
    assert!(r.place.is_empty());
    assert_eq!(r.delayed[0].at, NOW + 20 * S);
    let mut forced = failed_in_deployment(10);
    forced.desired_transition.force_reschedule = Some(true);
    assert_eq!(of(&forced, "running").place.len(), 1);
}

// req: SCH-001 (the evaluation that an allocation waited for replaces it, whatever
// the delay is by then)
#[test]
fn the_followup_evaluation_replaces_what_waited_for_it() {
    let mut f = failed("f", 0, NOW - 10 * S);
    for (waits_for, replaced) in [("running", 1), ("other", 0)] {
        f.followup_eval_id = waits_for.into();
        let r = run(&cluster(vec![f.clone()]), Some(&job(1)), None);
        assert_eq!(r.place.len(), replaced, "{waits_for}");
    }
}

// req: SCH-001 (as recorded, `allocs.json`, `again`: `alloc stop` of a failed
// allocation changes nothing)
#[test]
fn a_stop_of_a_failed_allocation_changes_nothing() {
    let mut f = failed("f", 0, NOW - 10 * S);
    let before = run(&cluster(vec![f.clone()]), Some(&job(1)), None);
    assert_eq!(before.delayed.len(), 1);
    f.desired_transition.migrate = Some(true);
    assert_eq!(run(&cluster(vec![f]), Some(&job(1)), None), before);
}

// req: SCH-001 (an update goes no further while one of the new version has failed
// and has no healthy replacement)
#[test]
fn a_failed_allocation_holds_its_place_in_the_rollout() {
    let j = rolling(2, 1, 0);
    let mut f = failed_in_deployment(10);
    f.job = Some(Arc::new(j.clone()));
    f.desired_transition.reschedule = Some(true);
    let d = deployment(2, "running", DeploymentState::default());
    let v = |f: Allocation| cluster(vec![f, alloc("old", 1, 1, "n1")]);
    let r = run(&v(f.clone()), Some(&j), Some(&d));
    assert_eq!(desired(&r).destructive_update, 0);
    // One that was healthy before it failed does not.
    f.deployment_status = Some(Box::new(AllocDeploymentStatus {
        healthy: Some(true),
        ..Default::default()
    }));
    let r = run(&v(f), Some(&j), Some(&d));
    assert_eq!(desired(&r).destructive_update, 1);
}

// req: SCH-001 (as recorded, `allocs.json`: the canaries of a deployment that failed
// or that a newer version ended are stopped, and the old ones stay)
#[test]
fn canaries_of_an_ended_deployment_stop() {
    let canceled = [("c".into(), StopReason::Canceled, false)];
    let (j, mut allocs, mut d) = canary_rollout();
    allocs[3].client_status = "running".into();
    allocs[3].task_states = None;
    let mut newer = j.clone();
    newer.version = 3;
    group(&mut newer).tasks.as_mut().unwrap()[0].driver = "v3".into();
    let r = run(&cluster(allocs.clone()), Some(&newer), Some(&d));
    assert_eq!(stops(&r), canceled);
    assert_eq!(places(&r), [(name(0), None, true, false)]);
    d.status = "failed".into();
    let r = run(&cluster(allocs.clone()), Some(&j), Some(&d));
    assert_eq!(stops(&r), canceled);
    assert!(r.place.is_empty());
    // One that has ended already needs no stop, and is not replaced.
    let mut ended = allocs.clone();
    ended[3] = canary_rollout().1.remove(3);
    let r = run(&cluster(ended), Some(&j), Some(&d));
    assert!(r.stop.is_empty() && r.place.is_empty() && r.delayed.is_empty());
    // A promoted one counts as the others do.
    let state = d.task_groups.as_mut().unwrap()["g"].as_mut().unwrap();
    state.promoted = true;
    let r = run(&cluster(allocs), Some(&j), Some(&d));
    assert_eq!(stops(&r), [("a0".into(), StopReason::Shrink, false)]);
}

// req: SCH-001 (as recorded, `allocs.json`, `again`, `canary-never`: the failed
// allocation of the old version is stopped by the promotion, as it is above the count)
#[test]
fn a_promotion_stops_the_failed_one_of_the_old_version() {
    let j = with_update(job(1), 1, 1);
    let mut old = failed("old", 0, NOW - 60 * S);
    old.job = alloc("", 0, 0, "n1").job;
    let canary = waiting_canary("c", "n1", &j);
    let state = DeploymentState {
        promoted: true,
        ..Default::default()
    };
    let d = deployment(1, "running", state);
    let r = run(&cluster(vec![old, canary]), Some(&j), Some(&d));
    assert_eq!(stops(&r), [("old".into(), StopReason::Shrink, false)]);
    assert!(r.place.is_empty());
}
