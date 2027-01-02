//! The deployment watcher: health, success, failure, progress deadlines,
//! canaries and promotion, auto-revert (spec 05 §3, on a fake clock).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::sync::Arc;
use std::time::Duration;

use indexmap::IndexMap;
use kiyome_core::{Clock, Env, SystemClock};
use kiyome_testkit::{FakeClock, SeededRng, SeqIdGen};
use ronin_server::commit::{Write, apply};
use ronin_server::{
    AllocHealth, DeploymentError, DeploymentUpdate, DeploymentWatcher, DeploymentWrites, Leader,
    LeaderConfig, Promotion,
};
use ronin_state::{Snapshot, StateStore};
use ronin_structs::go::GoTime;
use ronin_structs::{
    AllocDeploymentStatus, Allocation, Deployment, DeploymentState, Evaluation, Job,
    RescheduleEvent, ReschedulePolicy, RescheduleTracker, TaskGroup, TaskState,
};

const MIN: i64 = 60_000_000_000;

/// Unix nanoseconds `mins` after the fake clock's start.
fn at(mins: i64) -> i64 {
    i64::try_from(FakeClock::default().now().as_nanosecond()).unwrap() + mins * MIN
}

fn go(nanos: i64) -> GoTime {
    GoTime::from_unix(
        nanos.div_euclid(1_000_000_000),
        u32::try_from(nanos.rem_euclid(1_000_000_000)).unwrap(),
    )
}

fn group(total: i64) -> DeploymentState {
    DeploymentState {
        desired_total: total,
        progress_deadline: 10 * MIN,
        ..Default::default()
    }
}

fn deployment(groups: Vec<(&str, DeploymentState)>) -> Deployment {
    Deployment {
        id: "d1".into(),
        namespace: "default".into(),
        job_id: "web".into(),
        job_version: 2,
        status: "running".into(),
        modify_index: 20,
        task_groups: Some(
            groups
                .into_iter()
                .map(|(n, s)| (n.to_string(), Some(s)))
                .collect::<IndexMap<_, _>>(),
        ),
        ..Default::default()
    }
}

fn alloc(id: &str, group: &str, healthy: Option<bool>) -> Allocation {
    Allocation {
        id: id.into(),
        namespace: "default".into(),
        job_id: "web".into(),
        task_group: group.into(),
        deployment_id: "d1".into(),
        desired_status: "run".into(),
        client_status: "running".into(),
        create_time: at(0),
        deployment_status: Some(Box::new(AllocDeploymentStatus {
            healthy,
            timestamp: go(at(0)),
            ..Default::default()
        })),
        ..Default::default()
    }
}

/// Healthy since `mins`.
fn healthy_at(id: &str, group: &str, mins: i64) -> Allocation {
    let mut a = alloc(id, group, Some(true));
    a.deployment_status.as_mut().unwrap().timestamp = go(at(mins));
    a
}

fn canary(a: Allocation) -> Allocation {
    let mut a = a;
    a.deployment_status.as_mut().unwrap().canary = true;
    a
}

/// Job `web`: `count` in group `web` (the spec), at `version`.
fn job(version: u64, stable: bool, count: i64) -> Job {
    Job {
        id: "web".into(),
        namespace: "default".into(),
        r#type: "service".into(),
        priority: 60,
        version,
        stable,
        modify_index: version * 10,
        job_modify_index: version * 10,
        task_groups: Some(vec![TaskGroup {
            name: "web".into(),
            count,
            ..Default::default()
        }]),
        ..Default::default()
    }
}

fn state(d: Deployment, allocs: Vec<Allocation>, versions: Vec<Job>) -> Snapshot {
    let mut store = StateStore::new();
    let mut txn = store.txn(30).unwrap();
    for j in versions {
        txn.upsert_job_version(j.clone());
        txn.upsert_job(j);
    }
    txn.upsert_deployment(d);
    for a in allocs {
        txn.upsert_alloc(a);
    }
    txn.commit()
}

fn watcher() -> (DeploymentWatcher, FakeClock) {
    let clock = FakeClock::default();
    let mut w = DeploymentWatcher::new(Arc::new(clock.clone()), Arc::new(SeqIdGen::default()));
    w.set_enabled(true);
    (w, clock)
}

/// The single update the watcher asks for.
fn update(w: &mut DeploymentWatcher, s: &Snapshot) -> Option<DeploymentUpdate> {
    w.update(s);
    let mut updates = w.take().updates;
    assert!(updates.len() <= 1, "{updates:?}");
    updates.pop()
}

// req: spec 05 §3 (deployment watcher: disabled outside leadership)
#[test]
fn a_disabled_watcher_does_nothing() {
    let (mut w, _) = watcher();
    w.set_enabled(false);
    assert!(!w.enabled());
    let s = state(
        deployment(vec![("web", group(1))]),
        vec![alloc("a1", "web", Some(false))],
        vec![job(2, false, 1)],
    );
    w.update(&s);
    assert!(w.take().is_empty());
    assert_eq!(w.next_deadline(), None);
    assert_eq!(w.fail(&s, "d1"), Err(DeploymentError::NotLeader));
}

// req: spec 05 §3 (deployment watcher: health tracking)
#[test]
fn newly_healthy_allocations_ask_the_schedulers_for_the_next_batch() {
    let (mut w, _) = watcher();
    let s = |allocs| {
        state(
            deployment(vec![("web", group(3))]),
            allocs,
            vec![job(2, false, 3)],
        )
    };
    // A deployment seen first without healthy allocations is not
    // evaluated (Q118).
    w.update(&s(vec![alloc("a1", "web", None)]));
    assert_eq!(
        w.take().evals,
        [] as [std::sync::Arc<ronin_structs::Evaluation>; 0]
    );
    w.update(&s(vec![healthy_at("a1", "web", 1)]));
    let evals = w.take().evals;
    assert_eq!(evals.len(), 1);
    let e = &evals[0];
    assert_eq!(
        (
            e.job_id.as_str(),
            e.deployment_id.as_str(),
            e.triggered_by.as_str(),
            e.r#type.as_str(),
            e.priority,
            e.status.as_str(),
        ),
        ("web", "d1", "deployment-watcher", "service", 60, "pending")
    );
    assert!(!e.id.is_empty(), "an evaluation has an ID");
    assert_eq!(e.namespace, "default");
    w.update(&s(vec![healthy_at("a1", "web", 1)]));
    assert_eq!(
        w.take().evals,
        [] as [std::sync::Arc<ronin_structs::Evaluation>; 0]
    );
}

// req: spec 05 §3 (deployment watcher: success marks the version stable)
#[test]
fn a_deployment_succeeds_when_every_group_is_healthy_and_its_version_is_stable() {
    let (mut w, _) = watcher();
    let d = deployment(vec![("web", group(2)), ("api", group(1))]);
    let all = vec![
        healthy_at("a1", "web", 1),
        healthy_at("a2", "web", 1),
        healthy_at("a3", "api", 1),
    ];
    let partial = vec![
        healthy_at("a1", "web", 1),
        alloc("a2", "web", None),
        healthy_at("a3", "api", 1),
    ];
    assert_eq!(update(&mut w, &state(d.clone(), partial, vec![])), None);

    w.update(&state(d.clone(), all.clone(), vec![]));
    let out = w.take();
    assert_eq!(
        out.updates,
        [DeploymentUpdate {
            restarted: vec![],
            id: "d1".into(),
            modify_index: 20,
            status: "successful".into(),
            status_description: "Deployment completed successfully".into(),
            promote: vec![],
            revert_to: None,
            stable: true,
            ..DeploymentUpdate::default()
        }]
    );

    // Not asked again until the deployment changes.
    assert_eq!(update(&mut w, &state(d.clone(), all.clone(), vec![])), None);
    let changed = Deployment {
        modify_index: 21,
        ..d
    };
    assert!(update(&mut w, &state(changed, all, vec![])).is_some());
}

// req: spec 05 §3 (deployment watcher: auto-revert)
#[test]
fn without_a_progress_deadline_an_unhealthy_allocation_fails_and_auto_revert_rolls_back() {
    let unhealthy = vec![alloc("a1", "web", Some(false))];
    let no_deadline = DeploymentState {
        progress_deadline: 0,
        ..group(1)
    };
    let reverting = DeploymentState {
        auto_revert: true,
        ..no_deadline.clone()
    };
    let cases = [
        (
            "no auto-revert",
            no_deadline,
            vec![job(1, true, 5), job(2, false, 1)],
            None,
        ),
        (
            "stable version differs",
            reverting.clone(),
            vec![job(0, true, 3), job(1, true, 5), job(2, false, 1)],
            Some(1),
        ),
        (
            "stable version is the same spec",
            reverting.clone(),
            vec![job(1, true, 1), job(2, false, 1)],
            None,
        ),
        (
            "nothing stable",
            reverting.clone(),
            vec![job(1, false, 5), job(2, false, 1)],
            None,
        ),
        // Only older stable versions count, not the deployment's own or a
        // newer one.
        (
            "only itself and newer stable",
            reverting,
            vec![job(2, true, 1), job(3, true, 7), job(4, false, 9)],
            None,
        ),
    ];
    for (name, g, versions, to) in cases {
        let (mut w, _) = watcher();
        let s = state(deployment(vec![("web", g)]), unhealthy.clone(), versions);
        let u = update(&mut w, &s).unwrap();
        assert_eq!(u.status, "failed", "{name}");
        assert_eq!(u.revert_to, to, "{name}");
        assert_eq!(u.seen_version.is_some(), to.is_some(), "{name}");
        let description = match to {
            Some(v) => {
                format!("Failed due to unhealthy allocations - rolling back to job version {v}")
            }
            None => "Failed due to unhealthy allocations".into(),
        };
        assert_eq!(u.status_description, description, "{name}");
    }
}

// req: spec 05 §3 (deployment watcher: progress deadline)
#[test]
fn a_group_without_progress_fails_at_its_progress_deadline() {
    let (mut w, clock) = watcher();
    let d = deployment(vec![("web", group(2))]);
    let s = || state(d.clone(), vec![alloc("a1", "web", None)], vec![]);
    // Started with the first allocation, at minute 0.
    assert_eq!(update(&mut w, &s()), None);
    assert_eq!(
        w.next_deadline(),
        Some(clock.monotonic() + ronin_server::leader::WALL_CLOCK_RECHECK)
    );
    clock.advance(Duration::from_secs(10 * 60 - 1));
    assert_eq!(update(&mut w, &s()), None);
    assert_eq!(
        w.next_deadline(),
        Some(clock.monotonic() + Duration::from_secs(1))
    );
    clock.advance(Duration::from_secs(1));
    let u = update(&mut w, &s()).unwrap();
    assert_eq!(
        (u.status.as_str(), u.status_description.as_str()),
        ("failed", "Failed due to progress deadline")
    );
}

// req: spec 05 §3 (deployment watcher: progress deadline; a clock that runs,
// unlike the fake one)
#[test]
fn a_passed_progress_deadline_is_seen_by_a_clock_that_runs() {
    let clock: Arc<dyn Clock> = Arc::new(SystemClock::new());
    let env = Env::new(
        Arc::clone(&clock),
        Arc::new(SeededRng::new(7)),
        Arc::new(SeqIdGen::default()),
    );
    let mut l = Leader::new(LeaderConfig::default(), &env);
    let group = DeploymentState {
        progress_deadline: 50_000_000,
        ..group(2)
    };
    let started = Allocation {
        create_time: i64::try_from(clock.now().as_nanosecond()).unwrap(),
        ..alloc("a1", "web", None)
    };
    let s = state(deployment(vec![("web", group)]), vec![started], vec![]);
    l.establish(&s);
    std::thread::sleep(Duration::from_millis(60));
    l.tick_with(&s);
    let writes = l.take_outbox().deployments;
    assert_eq!(writes.updates[0].status, "failed");
}

// req: spec 05 §3 (deployment watcher: progress deadline)
#[test]
fn a_healthy_allocation_or_promotion_restarts_the_progress_deadline() {
    let (mut w, clock) = watcher();
    clock.advance(Duration::from_mins(12));
    // Healthy at minute 5: due at 15.
    let d = deployment(vec![("web", group(2))]);
    let s = state(
        d.clone(),
        vec![healthy_at("a1", "web", 5), alloc("a2", "web", None)],
        vec![],
    );
    assert_eq!(update(&mut w, &s), None);

    // Promoted later: the deadline set then (minute 20) wins.
    let promoted = deployment(vec![(
        "web",
        DeploymentState {
            require_progress_by: go(at(20)),
            ..group(2)
        },
    )]);
    clock.advance(Duration::from_mins(4));
    let s = state(
        promoted,
        vec![healthy_at("a1", "web", 5), alloc("a2", "web", None)],
        vec![],
    );
    assert_eq!(update(&mut w, &s), None);
    clock.advance(Duration::from_mins(4));
    assert!(update(&mut w, &s).is_some());
}

// req: spec 05 §3 (deployment watcher: progress deadline)
#[test]
fn no_progress_deadline_without_one_set_or_without_allocations() {
    let (mut w, clock) = watcher();
    clock.advance(Duration::from_hours(24));
    let none = DeploymentState {
        progress_deadline: 0,
        ..group(2)
    };
    let s = state(
        deployment(vec![("zero", none), ("empty", group(1))]),
        vec![alloc("a1", "zero", None)],
        vec![],
    );
    assert_eq!(update(&mut w, &s), None);
    assert_eq!(w.next_deadline(), None);
}

fn canaries(auto_promote: bool) -> DeploymentState {
    DeploymentState {
        desired_canaries: 1,
        auto_promote,
        ..group(3)
    }
}

// req: spec 05 §3 (deployment watcher: canaries and promotion)
#[test]
fn healthy_canaries_wait_for_promotion_or_are_auto_promoted() {
    let (mut w, clock) = watcher();
    let healthy_canary = vec![canary(healthy_at("c1", "web", 1))];

    // Not healthy yet: nothing.
    let s = state(
        deployment(vec![("web", canaries(false))]),
        vec![canary(alloc("c1", "web", None))],
        vec![],
    );
    assert_eq!(update(&mut w, &s), None);

    // Manual: the description says so, once.
    let s = state(
        deployment(vec![("web", canaries(false))]),
        healthy_canary.clone(),
        vec![],
    );
    let u = update(&mut w, &s).unwrap();
    assert_eq!(
        (u.status.as_str(), u.status_description.as_str()),
        (
            "running",
            "Deployment is running but requires manual promotion"
        )
    );
    let said = Deployment {
        status_description: u.status_description,
        modify_index: 21,
        ..deployment(vec![("web", canaries(false))])
    };
    assert_eq!(
        update(&mut w, &state(said, healthy_canary.clone(), vec![])),
        None
    );

    // Automatic, when every group with canaries wants it.
    let (mut w, _) = watcher();
    let s = state(
        deployment(vec![("web", canaries(true)), ("api", group(1))]),
        healthy_canary.clone(),
        vec![],
    );
    w.update(&s);
    let out = w.take();
    let u = &out.updates[0];
    assert_eq!(
        u.promote,
        [Promotion {
            group: "web".into(),
            require_progress_by: Some(clock.now() + Duration::from_mins(10)),
        }]
    );
    assert!(u.canaries);
    assert_eq!(u.status, "running");
    // The schedulers place the rest once the promotion is in (the first
    // look of a new leader asks too).
    assert_eq!(out.evals.len(), 2);

    let (mut w, _) = watcher();
    let s = state(
        deployment(vec![("web", canaries(true)), ("api", canaries(false))]),
        vec![
            canary(healthy_at("c1", "web", 1)),
            canary(healthy_at("c2", "api", 1)),
        ],
        vec![],
    );
    let u = update(&mut w, &s).unwrap();
    assert!(u.promote.is_empty(), "one group wants manual promotion");
}

// req: spec 05 §3 (deployment watcher: canaries and promotion)
#[test]
fn promoting_by_hand_needs_healthy_canaries() {
    let (mut w, _) = watcher();
    let d = deployment(vec![
        ("web", canaries(false)),
        ("api", canaries(false)),
        ("plain", group(1)),
    ]);
    let s = state(
        d.clone(),
        vec![
            canary(healthy_at("c1", "web", 1)),
            canary(alloc("c2", "api", None)),
            // Healthy, but an old version's allocation, not a canary.
            healthy_at("o1", "api", 1),
        ],
        vec![job(2, false, 3)],
    );
    let web = ["web".to_string()];
    assert_eq!(w.promote(&s, "nope", None), Err(DeploymentError::NotFound));
    assert_eq!(
        w.promote(&s, "d1", None),
        Err(DeploymentError::CanariesNotHealthy("api".into()))
    );
    let u = w.promote(&s, "d1", Some(&web)).unwrap();
    assert_eq!(u.promote[0].group, "web");
    let out = w.take();
    assert_eq!(out.updates, [u]);
    assert_eq!(out.evals.len(), 1);

    let done = state(
        Deployment {
            status: "successful".into(),
            ..d
        },
        vec![],
        vec![],
    );
    assert_eq!(
        w.promote(&done, "d1", None),
        Err(DeploymentError::Terminal { action: "promote" })
    );
}

// req: spec 05 §3 (deployment watcher: auto-revert)
#[test]
fn failing_by_hand_rolls_back_when_the_job_auto_reverts() {
    let reverting = DeploymentState {
        auto_revert: true,
        ..group(1)
    };
    let (mut w, _) = watcher();
    let s = state(
        deployment(vec![("web", reverting)]),
        vec![],
        vec![job(1, true, 5), job(2, false, 1)],
    );
    let u = w.fail(&s, "d1").unwrap();
    assert_eq!(
        (
            u.status.as_str(),
            u.status_description.as_str(),
            u.revert_to
        ),
        (
            "failed",
            "Deployment marked as failed - rolling back to job version 1",
            Some(1)
        )
    );
    let (mut w, _) = watcher();
    let s = state(deployment(vec![("web", group(1))]), vec![], vec![]);
    assert_eq!(
        w.fail(&s, "d1").unwrap().status_description,
        "Deployment marked as failed"
    );
}

// req: spec 05 §3 (deployment watcher: auto-revert: a version that was registered after
// the deployment's, and has no plan yet, is not rolled back; ronin's own)
#[test]
fn no_revert_of_a_newer_version() {
    let reverting = DeploymentState {
        auto_revert: true,
        progress_deadline: 0,
        ..group(1)
    };
    let s = |healthy| {
        state(
            deployment(vec![("web", reverting.clone())]),
            vec![alloc("a1", "web", healthy)],
            vec![job(1, true, 5), job(2, false, 1), job(3, false, 7)],
        )
    };
    let (mut w, _) = watcher();
    let fails = [
        w.fail(&s(None), "d1").unwrap(),
        watcher()
            .0
            .set_alloc_health(&s(None), "d1", &[], &["a1".into()])
            .unwrap()
            .unwrap(),
        update(&mut watcher().0, &s(Some(false))).unwrap(),
    ];
    for u in fails {
        assert_eq!((u.status.as_str(), u.revert_to), ("failed", None));
        assert!(!u.status_description.contains("rolling back"));
    }
}

// req: spec 05 §3 (deployment watcher: auto-revert only to another
// specification: versions differing only in status, description, indexes,
// submit time and tag are the same specification)
#[test]
fn no_revert_to_the_same_specification() {
    let reverting = DeploymentState {
        auto_revert: true,
        ..group(1)
    };
    let stable = Job {
        status: "running".into(),
        status_description: "old".into(),
        create_index: 5,
        submit_time: 1,
        version_tag: Some(Box::default()),
        ..job(1, true, 1)
    };
    let current = Job {
        status: "pending".into(),
        status_description: "new".into(),
        create_index: 7,
        submit_time: 2,
        version_tag: None,
        ..job(2, false, 1)
    };
    let (mut w, _) = watcher();
    let s = state(
        deployment(vec![("web", reverting)]),
        vec![],
        vec![stable, current],
    );
    let u = w.fail(&s, "d1").unwrap();
    assert_eq!(
        (u.status_description.as_str(), u.revert_to),
        ("Deployment marked as failed", None)
    );
}

// req: spec 05 §3 (writes a writer could not write go back to the watcher,
// ahead of what it collected since)
#[test]
fn requeued_writes_come_first() {
    let (mut w, _) = watcher();
    let s = state(
        deployment(vec![("web", group(1))]),
        vec![alloc("a1", "web", None)],
        vec![],
    );
    w.fail(&s, "d1").unwrap();
    let taken = w.take();
    w.pause(&s, "d1", true).unwrap();
    w.requeue(taken.clone());
    let out = w.take();
    assert_eq!(out.updates.len(), 2);
    assert_eq!(out.updates[0], taken.updates[0]);
    assert_eq!(out.updates[1].status, "paused");
    assert_eq!(out.evals, taken.evals);
}

// req: spec 05 §3 (deployment watcher: manual health)
#[test]
fn health_set_by_hand_must_name_the_deployments_allocations() {
    let (mut w, clock) = watcher();
    let other = Allocation {
        deployment_id: "d0".into(),
        ..alloc("x", "web", None)
    };
    let s = state(
        deployment(vec![("web", group(2))]),
        vec![alloc("a1", "web", None), alloc("a2", "web", None), other],
        vec![],
    );
    assert_eq!(
        w.set_alloc_health(&s, "d1", &["a1".into()], &["x".into()]),
        Err(DeploymentError::UnknownAlloc("x".into()))
    );
    assert_eq!(
        w.set_alloc_health(&s, "d1", &["a1".into()], &["a1".into()]),
        Err(DeploymentError::Conflict("a1".into()))
    );
    assert_eq!(w.take().alloc_health, [] as [ronin_server::AllocHealth; 0]);
    assert_eq!(w.set_alloc_health(&s, "d1", &["a1".into()], &[]), Ok(None));
    // Marked unhealthy by hand: the deployment fails, deadline or not.
    let failed = w
        .set_alloc_health(&s, "d1", &[], &["a2".into()])
        .unwrap()
        .unwrap();
    assert_eq!(
        (failed.status.as_str(), failed.status_description.as_str()),
        ("failed", "Failed due to unhealthy allocations")
    );
    let out = w.take();
    assert_eq!(
        out.alloc_health
            .iter()
            .map(|h| (h.alloc_id.as_str(), h.healthy, h.at))
            .collect::<Vec<_>>(),
        [("a1", true, clock.now()), ("a2", false, clock.now())]
    );
    assert_eq!(out.updates, [failed]);
}

// --- the leader ---

// req: spec 05 §3 (deployment watcher: runs on the leader)
#[test]
fn the_leader_watches_deployments_while_it_leads() {
    let clock = FakeClock::default();
    let clock_dyn: Arc<dyn Clock> = Arc::new(clock.clone());
    let env = Env::new(
        clock_dyn,
        Arc::new(SeededRng::new(7)),
        Arc::new(SeqIdGen::default()),
    );
    let mut l = Leader::new(LeaderConfig::default(), &env);
    let s = state(
        deployment(vec![("web", canaries(false))]),
        vec![canary(alloc("c1", "web", None))],
        vec![job(2, false, 3)],
    );
    l.establish(&s);
    assert!(l.deployments().enabled());
    let out = l.take_outbox();
    assert_eq!(out.deployments.evals.len(), 0, "nothing healthy yet (Q118)");

    // The progress deadline runs out through the timers.
    clock.advance(Duration::from_mins(10));
    l.tick_with(&s);
    let out = l.take_outbox();
    assert_eq!(out.deployments.updates[0].status, "failed");

    l.watch_deployments(&s);
    assert_eq!(
        l.take_outbox().deployments.updates,
        [] as [ronin_server::DeploymentUpdate; 0]
    );
    assert!(l.fail_deployment(&s, "d1").is_ok());
    assert_eq!(
        l.promote_deployment(&s, "d1", None),
        Err(DeploymentError::CanariesNotHealthy("web".into()))
    );
    l.set_alloc_health(&s, "d1", &["c1".into()], &[]).unwrap();
    assert_eq!(l.take_outbox().deployments.alloc_health.len(), 1);

    // A route writes what it asked for itself: pausing, then taking the
    // watcher's writes, leaves none for the outbox.
    let u = l.pause_deployment(&s, "d1", true).unwrap();
    assert_eq!(u.status, "paused");
    let taken = l.take_deployment_writes();
    assert_eq!(taken.updates, [u]);
    assert!(l.take_outbox().deployments.is_empty());

    l.revoke();
    assert!(!l.deployments().enabled());
}

// req: spec 05 §3 (deployment watcher: canaries and promotion)
#[test]
fn healthy_canaries_alone_do_not_finish_a_deployment_before_promotion() {
    let (mut w, _) = watcher();
    let one = DeploymentState {
        desired_canaries: 1,
        ..group(1)
    };
    let s = state(
        deployment(vec![("web", one)]),
        vec![canary(healthy_at("c1", "web", 1))],
        vec![],
    );
    let u = update(&mut w, &s).unwrap();
    assert_eq!(u.status, "running");
    assert!(!u.stable);
}

// req: spec 05 §3 (deployment watcher: runs on the leader)
#[test]
fn any_write_makes_the_writes_not_empty() {
    assert!(DeploymentWrites::default().is_empty());
    let now = FakeClock::default().now();
    for w in [
        DeploymentWrites {
            updates: vec![DeploymentUpdate {
                restarted: vec![],
                id: "d".into(),
                modify_index: 1,
                status: "failed".into(),
                status_description: String::new(),
                promote: vec![],
                revert_to: None,
                stable: false,
                ..DeploymentUpdate::default()
            }],
            ..DeploymentWrites::default()
        },
        DeploymentWrites {
            alloc_health: vec![AllocHealth {
                alloc_id: "a".into(),
                healthy: true,
                at: now,
            }],
            ..DeploymentWrites::default()
        },
        DeploymentWrites {
            evals: vec![Arc::new(ronin_structs::Evaluation::default())],
            ..DeploymentWrites::default()
        },
        DeploymentWrites {
            reschedule: marks("d", 1),
            ..DeploymentWrites::default()
        },
    ] {
        assert!(!w.is_empty(), "{w:?}");
    }
}

// req: spec 05 §3 (deployment watcher: progress deadline)
#[test]
fn with_a_progress_deadline_an_unhealthy_allocation_is_replaced_not_fatal() {
    let (mut w, clock) = watcher();
    let d = deployment(vec![("web", group(1))]);
    let replaced = Allocation {
        desired_status: "stop".into(),
        client_status: "complete".into(),
        ..alloc("a1", "web", Some(false))
    };
    let s = state(d.clone(), vec![replaced.clone()], vec![]);
    assert_eq!(update(&mut w, &s), None);
    // Its replacement becomes healthy: success.
    clock.advance(Duration::from_mins(2));
    let s = state(d, vec![replaced, healthy_at("a2", "web", 2)], vec![]);
    assert_eq!(update(&mut w, &s).unwrap().status, "successful");
}

// req: spec 05 §3 (deployment watcher: health tracking)
#[test]
fn stopped_allocations_do_not_count_as_healthy() {
    let (mut w, _) = watcher();
    let stopped = |a: Allocation| Allocation {
        desired_status: "stop".into(),
        client_status: "complete".into(),
        ..a
    };
    let s = state(
        deployment(vec![("web", group(2))]),
        vec![
            healthy_at("a1", "web", 1),
            stopped(healthy_at("a2", "web", 1)),
        ],
        vec![],
    );
    assert_eq!(update(&mut w, &s), None);
    // Desired to stop while its client still runs it, or desired to run
    // after its client finished it: neither counts.
    for (desired, client) in [("stop", "running"), ("run", "complete")] {
        let (mut w, _) = watcher();
        let s = state(
            deployment(vec![("web", group(2))]),
            vec![
                healthy_at("a1", "web", 1),
                Allocation {
                    desired_status: desired.into(),
                    client_status: client.into(),
                    ..healthy_at("a2", "web", 1)
                },
            ],
            vec![],
        );
        assert_eq!(update(&mut w, &s), None, "{desired} {client}");
    }
    // A healthy canary that stopped is no canary to promote.
    let (mut w, _) = watcher();
    let s = state(
        deployment(vec![("api", canaries(true))]),
        vec![stopped(canary(healthy_at("c1", "api", 1)))],
        vec![],
    );
    assert_eq!(update(&mut w, &s), None);
}

// req: spec 05 §3 (deployment watcher: canaries and promotion)
#[test]
fn a_group_waiting_for_manual_promotion_has_no_progress_deadline() {
    let (mut w, clock) = watcher();
    let said = Deployment {
        status_description: "Deployment is running but requires manual promotion".into(),
        ..deployment(vec![("web", canaries(false))])
    };
    let s = state(said, vec![canary(healthy_at("c1", "web", 1))], vec![]);
    clock.advance(Duration::from_hours(5));
    assert_eq!(update(&mut w, &s), None);
    assert_eq!(w.next_deadline(), None);
}

// req: spec 05 §3 (deployment watcher: health tracking)
#[test]
fn a_deployment_without_task_groups_is_left_alone() {
    let (mut w, _) = watcher();
    let empty = Deployment {
        task_groups: None,
        ..deployment(vec![])
    };
    assert_eq!(update(&mut w, &state(empty, vec![], vec![])), None);
    let none = Deployment {
        task_groups: Some([("web".to_string(), None)].into_iter().collect()),
        ..deployment(vec![])
    };
    assert_eq!(update(&mut w, &state(none, vec![], vec![])), None);
}

// req: spec 05 §3 (deployment watcher: canaries and promotion; plan Q69:
// named groups without waiting canaries, or unknown, are passed over)
#[test]
fn named_groups_without_waiting_canaries_are_passed_over() {
    let (mut w, _) = watcher();
    let s = state(
        deployment(vec![("web", canaries(false)), ("plain", group(1))]),
        vec![canary(healthy_at("c1", "web", 1))],
        vec![],
    );
    let u = w
        .promote(
            &s,
            "d1",
            Some(&["web".to_string(), "plain".to_string(), "db".to_string()]),
        )
        .unwrap();
    assert_eq!(
        u.promote
            .iter()
            .map(|p| p.group.as_str())
            .collect::<Vec<_>>(),
        ["web"]
    );
    assert_eq!(
        (u.status.as_str(), u.status_description.as_str()),
        ("running", "Deployment is running")
    );
}

// req: spec 05 §3 (plan Q69, recorded: a promotion of nothing (no groups,
// only unknown ones, no canaries) is no error: an update that changes
// nothing but the index, and an evaluation)
#[test]
fn an_empty_promotion_is_ok() {
    let d = Deployment {
        status_description: "Deployment is running but requires manual promotion".into(),
        ..deployment(vec![("web", canaries(false)), ("plain", group(1))])
    };
    let s = state(d, vec![canary(healthy_at("c1", "web", 1))], vec![]);
    for only in [
        Some(vec!["db".to_string()]),
        Some(vec!["plain".to_string()]),
        Some(vec![]),
    ] {
        let (mut w, _) = watcher();
        let u = w.promote(&s, "d1", only.as_deref()).unwrap();
        assert_eq!(u.promote, [], "{only:?}");
        assert_eq!(
            (u.status.as_str(), u.status_description.as_str()),
            (
                "running",
                "Deployment is running but requires manual promotion"
            )
        );
        assert_eq!(w.take().evals.len(), 1);
    }
    let plain = state(deployment(vec![("plain", group(1))]), vec![], vec![]);
    let (mut w, _) = watcher();
    assert_eq!(w.promote(&plain, "d1", None).unwrap().promote, []);
}

/// The deployment `d1` paused.
fn paused(groups: Vec<(&str, DeploymentState)>) -> Deployment {
    Deployment {
        status: "paused".into(),
        status_description: "Deployment is paused".into(),
        ..deployment(groups)
    }
}

// req: spec 05 §3 (plan Q68, recorded: pause sets paused without an
// evaluation, twice is fine; resume sets running "Deployment is running"
// with an evaluation)
#[test]
fn pause_and_resume() {
    let (mut w, _) = watcher();
    let s = state(
        deployment(vec![("web", group(1))]),
        vec![alloc("a1", "web", None)],
        vec![],
    );
    let u = w.pause(&s, "d1", true).unwrap();
    assert_eq!(
        (u.status.as_str(), u.status_description.as_str()),
        ("paused", "Deployment is paused")
    );
    let out = w.take();
    assert_eq!((out.updates.len(), out.evals.len()), (1, 0));
    let s = state(
        paused(vec![("web", group(1))]),
        vec![alloc("a1", "web", None)],
        vec![],
    );
    assert_eq!(w.pause(&s, "d1", true).unwrap().status, "paused");
    w.take();
    let u = w.pause(&s, "d1", false).unwrap();
    assert_eq!(
        (u.status.as_str(), u.status_description.as_str()),
        ("running", "Deployment is running")
    );
    let out = w.take();
    assert_eq!((out.updates.len(), out.evals.len()), (1, 1));
    assert_eq!(out.evals[0].triggered_by, "deployment-watcher");
}

// req: spec 05 §3 (plan Q68, provisional: a paused deployment does not
// move: auto-promotion, success and its progress deadline wait)
#[test]
fn a_paused_deployment_does_not_move() {
    let (mut w, clock) = watcher();
    let s = state(
        paused(vec![("web", canaries(true)), ("api", group(1))]),
        vec![canary(healthy_at("c1", "web", 1)), alloc("a1", "api", None)],
        vec![],
    );
    clock.advance(Duration::from_mins(60));
    w.update(&s);
    assert_eq!(w.take(), ronin_server::DeploymentWrites::default());
    assert_eq!(w.next_deadline(), None);
}

// req: spec 05 §3 (plan Q68, provisional: resuming restarts each group's
// progress deadline, so a deadline that passed while paused does not fail
// the deployment at once)
#[test]
fn resume_restarts_the_deadline() {
    let (mut w, clock) = watcher();
    clock.advance(Duration::from_mins(60));
    let s = state(
        paused(vec![
            ("web", group(2)),
            (
                "none",
                DeploymentState {
                    progress_deadline: 0,
                    ..group(1)
                },
            ),
        ]),
        vec![alloc("a1", "web", None)],
        vec![],
    );
    let u = w.pause(&s, "d1", false).unwrap();
    let now = clock.now();
    let mut restarted = u.restarted.clone();
    restarted.sort_by(|a, b| a.group.cmp(&b.group));
    assert_eq!(
        restarted,
        [Promotion {
            group: "web".into(),
            require_progress_by: Some(now + Duration::from_mins(10)),
        }]
    );
    assert_eq!(u.promote, [], "resuming promotes nothing");
}

// req: spec 05 §3 (plan Q68, recorded: a promotion while paused is written
// and the deployment stays paused)
#[test]
fn promotion_while_paused_stays_paused() {
    let (mut w, _) = watcher();
    let s = state(
        paused(vec![("web", canaries(false))]),
        vec![canary(healthy_at("c1", "web", 1))],
        vec![],
    );
    let u = w.promote(&s, "d1", None).unwrap();
    assert_eq!(u.promote[0].group, "web");
    assert_eq!(
        (u.status.as_str(), u.status_description.as_str()),
        ("paused", "Deployment is paused")
    );
}

// req: spec 05 §3 (plan Q68, provisional: fail and allocation health work
// on a paused deployment as on a running one)
#[test]
fn fail_and_health_work_while_paused() {
    let (mut w, _) = watcher();
    let s = state(
        paused(vec![("web", group(1))]),
        vec![alloc("a1", "web", None)],
        vec![],
    );
    assert_eq!(w.fail(&s, "d1").unwrap().status, "failed");
    let (mut w, _) = watcher();
    let failed = w
        .set_alloc_health(&s, "d1", &[], &["a1".into()])
        .unwrap()
        .unwrap();
    assert_eq!(failed.status, "failed");
}

// req: spec 05 §3 (recorded: a terminal deployment refuses each action with
// its own text; an unknown allocation is `unknown alloc "<id>"`)
#[test]
fn terminal_deployments_name_the_action() {
    for status in ["successful", "failed", "cancelled"] {
        let (mut w, _) = watcher();
        let s = state(
            Deployment {
                status: status.into(),
                ..deployment(vec![("web", group(1))])
            },
            vec![],
            vec![],
        );
        for (got, text) in [
            (
                w.promote(&s, "d1", None).unwrap_err(),
                "can't promote terminal deployment",
            ),
            (
                w.pause(&s, "d1", true).unwrap_err(),
                "can't pause terminal deployment",
            ),
            (
                w.pause(&s, "d1", false).unwrap_err(),
                "can't pause terminal deployment",
            ),
            (
                w.fail(&s, "d1").unwrap_err(),
                "can't fail terminal deployment",
            ),
        ] {
            assert_eq!(got.to_string(), text, "{status}");
        }
    }
    assert_eq!(
        DeploymentError::UnknownAlloc("x".into()).to_string(),
        r#"unknown alloc "x""#
    );
}

// req: spec 05 §3 (deployment watcher: canaries and promotion)
#[test]
fn each_promoted_group_restarts_its_own_progress_deadline() {
    let (mut w, clock) = watcher();
    let short = DeploymentState {
        progress_deadline: 5 * MIN,
        ..canaries(true)
    };
    let none = DeploymentState {
        progress_deadline: 0,
        ..canaries(true)
    };
    let s = state(
        deployment(vec![("web", canaries(true)), ("api", short), ("db", none)]),
        vec![
            canary(healthy_at("c1", "web", 1)),
            canary(healthy_at("c2", "api", 1)),
            canary(healthy_at("c3", "db", 1)),
        ],
        vec![],
    );
    let mut promoted = update(&mut w, &s).unwrap().promote;
    promoted.sort_by(|a, b| a.group.cmp(&b.group));
    let now = clock.now();
    assert_eq!(
        promoted,
        [
            Promotion {
                group: "api".into(),
                require_progress_by: Some(now + Duration::from_mins(5)),
            },
            Promotion {
                group: "db".into(),
                require_progress_by: None,
            },
            Promotion {
                group: "web".into(),
                require_progress_by: Some(now + Duration::from_mins(10)),
            },
        ]
    );
}

// req: spec 05 §3 (plan Q118, recorded `events` index 4: a deployment new
// to the watcher without healthy allocations is not evaluated)
#[test]
fn a_new_deployment_without_health_is_not_evaluated() {
    let (mut w, _) = watcher();
    let none = state(deployment(vec![("web", group(1))]), vec![], vec![]);
    w.update(&none);
    assert_eq!(w.take().evals, [] as [Arc<ronin_structs::Evaluation>; 0]);
    let unhealthy = state(
        deployment(vec![("web", group(2))]),
        vec![alloc("a1", "web", None), alloc("a2", "web", Some(false))],
        vec![job(2, false, 2)],
    );
    let (mut w, _) = watcher();
    w.update(&unhealthy);
    assert_eq!(w.take().evals, [] as [Arc<ronin_structs::Evaluation>; 0]);
}

// req: spec 05 §3 (plan Q118, provisional: a deployment first seen with a
// healthy allocation, as by a leader taking over, is evaluated; the
// evaluation has no `JobModifyIndex` and leaves its times to the write,
// recorded `events` index 21)
#[test]
fn a_new_deployment_with_health_is_evaluated() {
    let (mut w, _) = watcher();
    let s = state(
        deployment(vec![("web", group(2))]),
        vec![healthy_at("a1", "web", 1), alloc("a2", "web", None)],
        vec![job(2, false, 2)],
    );
    w.update(&s);
    let evals = w.take().evals;
    assert_eq!(evals.len(), 1, "{evals:?}");
    let e = &evals[0];
    assert_eq!(
        (e.deployment_id.as_str(), e.triggered_by.as_str()),
        ("d1", "deployment-watcher")
    );
    assert_eq!(e.job_modify_index, 0);
    assert_eq!((e.create_time, e.modify_time), (0, 0));
    w.update(&s);
    assert_eq!(
        w.take().evals,
        [] as [Arc<ronin_structs::Evaluation>; 0],
        "seen once"
    );
}

// req: spec 05 §3 (recorded `events` index 20: a pause sets each group's
// progress deadline, as a resume does; provisional: from the pause's time)
#[test]
fn a_pause_sets_the_progress_deadline() {
    let (mut w, clock) = watcher();
    let s = state(
        deployment(vec![
            ("web", group(1)),
            (
                "none",
                DeploymentState {
                    progress_deadline: 0,
                    ..group(1)
                },
            ),
        ]),
        vec![],
        vec![],
    );
    let u = w.pause(&s, "d1", true).unwrap();
    assert_eq!(
        u.restarted,
        [Promotion {
            group: "web".into(),
            require_progress_by: Some(clock.now() + Duration::from_mins(10)),
        }]
    );
    assert_eq!(u.promote, []);
}

// --- in parts ---

/// An update of the deployment `id` that promotes `groups` groups.
fn promoting(id: &str, groups: usize) -> DeploymentUpdate {
    DeploymentUpdate {
        id: id.into(),
        modify_index: 1,
        status: "running".into(),
        status_description: String::new(),
        promote: (0..groups)
            .map(|g| Promotion {
                group: g.to_string(),
                require_progress_by: None,
            })
            .collect(),
        restarted: vec![],
        revert_to: None,
        stable: false,
        ..DeploymentUpdate::default()
    }
}

fn eval_of(id: &str, deployment: &str) -> Arc<Evaluation> {
    Arc::new(Evaluation {
        id: id.into(),
        deployment_id: deployment.into(),
        ..Default::default()
    })
}

/// The marks of `n` failed allocations of `deployment`.
fn marks(deployment: &str, n: usize) -> IndexMap<String, Vec<String>> {
    let allocs = (0..n).map(|i| i.to_string()).collect();
    IndexMap::from([(deployment.to_owned(), allocs)])
}

fn reports(n: usize) -> Vec<AllocHealth> {
    let at = FakeClock::default().now();
    let one = |i: usize| AllocHealth {
        alloc_id: i.to_string(),
        healthy: true,
        at,
    };
    (0..n).map(one).collect()
}

// req: spec 05 §3 (deployment watcher: what fits in one write stays in one, so
// a request by hand has one index)
#[test]
fn small_writes_stay_whole() {
    let small = DeploymentWrites {
        updates: vec![promoting("d1", 1), promoting("d2", 1)],
        alloc_health: reports(3),
        reschedule: marks("d2", 2),
        evals: vec![eval_of("e2", "d2"), eval_of("e3", "d3")],
        derived: true,
        progress: true,
    };
    let none = DeploymentWrites {
        derived: true,
        progress: true,
        ..Default::default()
    };
    for writes in [small, none] {
        let asked = DeploymentWrites {
            derived: false,
            progress: false,
            ..writes.clone()
        };
        assert_eq!(asked.parts(), [writes]);
    }
}

// req: spec 05 §3, RFT-002 (deployment watcher: the health goes first, and an
// evaluation with the change that it is for, never before it)
#[test]
fn large_writes_are_split_into_parts() {
    let id = |i: usize| format!("d{i}");
    let mut updates: Vec<_> = (0..600).map(|i| promoting(&id(i), 0)).collect();
    // The same deployment again: its changes and evaluations stay together.
    updates.push(promoting("d0", 2));
    updates.push(promoting("large", 1_500));
    updates.push(DeploymentUpdate {
        promote: vec![],
        restarted: promoting("", 999).promote,
        ..promoting("resumed", 0)
    });
    let mut evals = vec![eval_of("health", "other"), eval_of("again", "d0")];
    evals.push(eval_of("marks", "marked"));
    evals.extend((0..600).map(|i| eval_of(&format!("e{i}"), &id(i))));
    let writes = DeploymentWrites {
        updates,
        alloc_health: reports(10_001),
        reschedule: marks("marked", 1_500),
        evals,
        derived: false,
        progress: false,
    };
    let parts = writes.clone().parts();
    let sizes: Vec<_> = parts
        .iter()
        .map(|p| (p.alloc_health.len(), p.updates.len(), p.evals.len()))
        .collect();
    assert_eq!(
        sizes,
        [
            (5_000, 0, 0),
            (5_000, 0, 0),
            // 2 each, and 4 more for `d0`.
            (1, 499, 499),
            (0, 102, 102),
            (0, 1, 0),
            (0, 1, 0),
            (0, 0, 1),
            (0, 0, 1),
        ]
    );
    assert!(parts.iter().all(|p| p.derived));
    let health: Vec<_> = parts.iter().flat_map(|p| p.alloc_health.clone()).collect();
    assert_eq!(health, writes.alloc_health);
    let first = &parts[2];
    assert_eq!([&first.updates[0].id, &first.updates[1].id], ["d0", "d0"]);
    for part in &parts[2..6] {
        for e in &part.evals {
            assert!(part.updates.iter().any(|u| u.id == e.deployment_id));
        }
    }
    // The marks of a deployment stay with its evaluation.
    assert_eq!(parts[6].evals, [eval_of("marks", "marked")]);
    assert_eq!(parts[6].reschedule, writes.reschedule);
    assert_eq!(parts[7].evals, [eval_of("health", "other")]);
}

// req: spec 05 §3 (deployment watcher: of what is asked by hand all but a
// promotion applies unless the deployment has ended; each names its evaluation)
#[test]
fn only_a_promotion_by_hand_depends_on_the_index() {
    let (mut w, _) = watcher();
    let s = state(
        deployment(vec![("web", canaries(false))]),
        vec![canary(healthy_at("a1", "web", 1))],
        vec![],
    );
    let mut asked = |ask: &dyn Fn(&mut DeploymentWatcher)| {
        w.take();
        ask(&mut w);
        let mut writes = w.take();
        let u = writes.updates.pop().unwrap();
        let evals: Vec<_> = writes.evals.iter().map(|e| e.id.clone()).collect();
        let named: Vec<_> = Some(u.evaluation)
            .filter(|e| !e.is_empty())
            .into_iter()
            .collect();
        assert_eq!(evals, named);
        (u.unless_ended, evals.len())
    };
    let bad = ["a1".to_owned()];
    assert_eq!(asked(&|w| drop(w.promote(&s, "d1", None))), (false, 1));
    assert_eq!(asked(&|w| drop(w.pause(&s, "d1", true))), (true, 0));
    assert_eq!(asked(&|w| drop(w.pause(&s, "d1", false))), (true, 1));
    assert_eq!(asked(&|w| drop(w.fail(&s, "d1"))), (true, 1));
    let mark = |w: &mut DeploymentWatcher| drop(w.set_alloc_health(&s, "d1", &[], &bad));
    assert_eq!(asked(&mark), (true, 1));
}

// req: spec 05 §3, RFT-002 (deployment watcher: while the parts of a large mark by
// hand are written, the watcher leaves the failure to the request, which would else
// be told that the deployment has ended)
#[test]
fn the_watcher_leaves_a_failure_by_hand_to_the_request() {
    let (mut w, _) = watcher();
    let strict = DeploymentState {
        progress_deadline: 0,
        ..group(2)
    };
    let before = state(
        deployment(vec![("web", strict.clone())]),
        vec![alloc("a1", "web", None), alloc("a2", "web", None)],
        vec![],
    );
    let bad = ["a1".to_owned(), "a2".to_owned()];
    w.set_alloc_health(&before, "d1", &[], &bad).unwrap();
    w.take();
    let between = state(
        Deployment {
            modify_index: 31,
            ..deployment(vec![("web", strict)])
        },
        vec![alloc("a1", "web", Some(false)), alloc("a2", "web", None)],
        vec![],
    );
    assert_eq!(update(&mut w, &between), None);
    // A new leader knows of no request.
    let (mut w, _) = watcher();
    assert_eq!(update(&mut w, &between).unwrap().status, "failed");
}

// req: spec 05 §3, RFT-002 (deployment watcher: the log may take only the first
// of the parts. What is left is decided again from the state)
#[test]
fn a_new_watcher_goes_on_after_each_part() {
    const LARGE: usize = 5_001;
    const FAILING: usize = 600;
    let without_deadline = |total| DeploymentState {
        progress_deadline: 0,
        ..group(total)
    };
    let failing = |i: usize| format!("f{i:03}");
    let setup = || {
        let mut store = StateStore::new();
        let mut txn = store.txn(20).unwrap();
        txn.upsert_job(job(2, false, 1));
        txn.upsert_deployment(deployment(vec![("web", group(5_001))]));
        for i in 0..LARGE {
            txn.upsert_alloc(alloc(&format!("a{i:04}"), "web", None));
            txn.upsert_alloc(Allocation {
                deployment_id: "mixed".into(),
                ..alloc(&format!("m{i:04}"), "web", None)
            });
        }
        // Healthy, if the bad one of its allocations is not known.
        txn.upsert_deployment(Deployment {
            id: "mixed".into(),
            ..deployment(vec![("web", without_deadline(5_000))])
        });
        for i in 0..FAILING {
            txn.upsert_deployment(Deployment {
                id: failing(i),
                ..deployment(vec![("web", without_deadline(1))])
            });
            txn.upsert_alloc(Allocation {
                deployment_id: failing(i),
                ..alloc(&format!("x{i:03}"), "web", None)
            });
        }
        txn.commit();
        store
    };
    let write = |store: &mut StateStore, part: DeploymentWrites| {
        let mut txn = store.next_txn();
        apply(&mut txn, Write::Deployments(part), at(1)).unwrap();
        txn.commit()
    };
    let asked = || {
        let (mut w, _) = watcher();
        let s = setup().reader().snapshot();
        let good: Vec<_> = (1..LARGE).map(|i| format!("m{i:04}")).collect();
        w.set_alloc_health(&s, "mixed", &good, &["m0000".into()])
            .unwrap();
        let all: Vec<_> = (0..LARGE).map(|i| format!("a{i:04}")).collect();
        w.set_alloc_health(&s, "d1", &all, &[]).unwrap();
        for i in 0..FAILING {
            let bad = [format!("x{i:03}")];
            w.set_alloc_health(&s, &failing(i), &[], &bad).unwrap();
        }
        w.take().parts()
    };
    let parts = asked();
    let sizes: Vec<_> = parts
        .iter()
        .map(|p| (p.alloc_health.len(), p.updates.len(), p.evals.len()))
        .collect();
    assert_eq!(
        sizes,
        [(5_000, 0, 0), (5_000, 0, 0), (602, 500, 500), (0, 101, 101)]
    );

    for (written, mixed, large, small) in [
        (0, "running", "running", "running"),
        // The bad report of `mixed` is there, and one good one is missing.
        (1, "failed", "running", "running"),
        // Two reports of `d1` are missing, and every other deployment's.
        (2, "failed", "running", "running"),
        (3, "failed", "successful", "failed"),
        (4, "failed", "successful", "failed"),
    ] {
        let mut store = setup();
        for part in parts.iter().take(written) {
            write(&mut store, part.clone());
        }
        let (mut w, _) = watcher();
        let mut s = store.reader().snapshot();
        loop {
            w.update(&s);
            let next = w.take();
            if next.is_empty() {
                break;
            }
            for part in next.parts() {
                s = write(&mut store, part);
            }
        }
        assert_eq!(s.deployment("mixed").unwrap().status, mixed, "{written}");
        assert_eq!(s.deployment("d1").unwrap().status, large, "{written}");
        for i in 0..FAILING {
            let d = s.deployment(&failing(i)).unwrap();
            assert_eq!(d.status, small, "{written}: {i}");
        }
    }
}

/// A failed allocation of group `web`.
fn failed(id: &str, healthy: Option<bool>) -> Allocation {
    Allocation {
        client_status: "failed".into(),
        modify_time: at(0),
        ..alloc(id, "web", healthy)
    }
}

/// Job `web` whose group is replaced at most `attempts` times.
fn limited(version: u64, attempts: i64) -> Job {
    let mut j = job(version, false, 1);
    let policy = ReschedulePolicy {
        attempts,
        interval: 60 * MIN,
        delay: MIN,
        ..Default::default()
    };
    j.task_groups.as_mut().unwrap()[0].reschedule_policy = Some(Box::new(policy));
    j
}

// req: spec 05 §3 (deployment watcher: as recorded, `allocs.json`, `again`: an
// allocation that fails while the deployment runs is marked once, with an evaluation)
#[test]
fn a_failed_allocation_is_marked_once() {
    let (mut w, _) = watcher();
    let s = |allocs| {
        let d = deployment(vec![("web", group(3))]);
        state(d, allocs, vec![job(2, false, 3)])
    };
    let ids = |writes: &DeploymentWrites| writes.reschedule.get("d1").cloned().unwrap_or_default();
    let one = || vec![failed("a1", None), alloc("a2", "web", None)];
    w.update(&s(one()));
    let writes = w.take();
    assert_eq!(ids(&writes), ["a1"]);
    assert_eq!(writes.evals.len(), 1);
    assert_eq!(writes.evals[0].triggered_by, "deployment-watcher");
    assert!(writes.updates.is_empty() && !writes.is_empty());
    // It is not asked for again before it is in the state.
    for _ in 0..2 {
        w.update(&s(one()));
        assert!(w.take().is_empty());
    }
    // A second one is, and one evaluation does for it and for one that is healthy.
    w.update(&s(vec![
        failed("a1", None),
        failed("a2", None),
        healthy_at("a3", "web", 1),
    ]));
    let writes = w.take();
    assert_eq!((ids(&writes), writes.evals.len()), (vec!["a2".into()], 1));
    // Once it is marked nobody asks, a new leader neither.
    let mut marked = failed("a1", None);
    marked.desired_transition.reschedule = Some(true);
    w.set_enabled(true);
    w.update(&s(vec![marked]));
    assert!(w.take().is_empty());
    // A new leader asks for a mark that the old one did not write.
    w.set_enabled(true);
    w.update(&s(one()));
    assert_eq!(ids(&w.take()), ["a1"]);
}

// req: spec 05 §3 (deployment watcher: an allocation that fails just before its
// deployment ends, unseen by the watcher, is evaluated once more)
#[test]
fn a_failure_at_the_end_of_a_deployment_is_evaluated() {
    for (last, evals) in [
        (failed("a1", Some(true)), 1),
        (healthy_at("a1", "web", 1), 0),
    ] {
        let (mut w, _) = watcher();
        let d = deployment(vec![("web", group(1))]);
        let before = vec![healthy_at("a1", "web", 1)];
        w.update(&state(d.clone(), before, vec![job(2, false, 1)]));
        w.take();
        let ended = Deployment {
            status: "successful".into(),
            ..d
        };
        let s = state(ended, vec![last], vec![job(2, false, 1)]);
        w.update(&s);
        let writes = w.take();
        assert_eq!(writes.evals.len(), evals);
        assert!(writes.reschedule.is_empty() && writes.updates.is_empty());
        w.update(&s);
        assert!(w.take().is_empty());
    }
}

// req: spec 05 §3 (deployment watcher: a new leader evaluates once what failed without
// a mark in a deployment that has ended, if nothing waits for it)
#[test]
fn a_new_leader_looks_for_failures_without_a_mark() {
    let waiting = Allocation {
        followup_eval_id: "f1".into(),
        ..failed("a1", Some(true))
    };
    let lost = failed("a1", Some(true));
    for (status, last, evals) in [
        ("successful", lost.clone(), 1),
        ("failed", lost.clone(), 1),
        ("paused", lost, 1),
        ("successful", waiting, 0),
        ("successful", healthy_at("a1", "web", 1), 0),
    ] {
        let (mut w, _) = watcher();
        let ended = Deployment {
            status: status.into(),
            ..deployment(vec![("web", group(1))])
        };
        let s = state(ended, vec![last], vec![job(2, false, 1)]);
        for evals in [evals, 0] {
            w.update(&s);
            assert_eq!(w.take().evals.len(), evals, "{status}");
        }
    }
}

// req: spec 05 §3 (deployment watcher: an allocation whose attempts were used up when
// it failed is not looked at again once the interval is over, also if its client has
// reported it since or has a clock that is ahead)
#[test]
fn a_new_leader_revives_nothing_that_was_given_up() {
    let used = |rescheduled: i64, end: i64, reported: i64| {
        let event = RescheduleEvent {
            reschedule_time: at(rescheduled),
            ..Default::default()
        };
        let task = TaskState {
            finished_at: go(at(end)),
            ..Default::default()
        };
        Allocation {
            modify_time: at(reported),
            task_states: Some(IndexMap::from([("t".to_owned(), Some(task))])),
            reschedule_tracker: Some(Box::new(RescheduleTracker {
                events: Some(vec![event]),
                ..Default::default()
            })),
            ..failed("a1", Some(true))
        }
    };
    // Its one attempt an hour: within the hour before it failed, and before that.
    for (rescheduled, end, reported, evals) in [
        (-5, 0, 70, 0),
        (-5, 70, 0, 0),
        (-65, 0, 70, 1),
        (-65, 70, 0, 1),
    ] {
        let (mut w, clock) = watcher();
        clock.advance(Duration::from_mins(120));
        let ended = Deployment {
            status: "successful".into(),
            ..deployment(vec![("web", group(1))])
        };
        w.update(&state(
            ended,
            vec![used(rescheduled, end, reported)],
            vec![limited(2, 1)],
        ));
        assert_eq!(
            w.take().evals.len(),
            evals,
            "{rescheduled} {end} {reported}"
        );
    }
}

// req: spec 05 §3 (deployment watcher: a write has a limited number of marks, and the
// next one has the rest)
#[test]
fn many_failed_allocations_are_marked_one_write_after_another() {
    let (mut w, _) = watcher();
    let mut allocs: Vec<_> = (0..5_001).map(|i| failed(&format!("a{i}"), None)).collect();
    let d = || deployment(vec![("web", group(5_001))]);
    w.update(&state(d(), allocs.clone(), vec![job(2, false, 5_001)]));
    let first = w.take().reschedule.swap_remove("d1").unwrap();
    assert_eq!(first.len(), 5_000);
    // Not before they are written.
    w.update(&state(d(), allocs.clone(), vec![job(2, false, 5_001)]));
    assert!(w.take().is_empty());
    for a in &mut allocs {
        a.desired_transition.reschedule = first.contains(&a.id).then_some(true);
    }
    w.update(&state(d(), allocs, vec![job(2, false, 5_001)]));
    let rest = w.take().reschedule.swap_remove("d1").unwrap();
    assert_eq!(rest.len(), 1);
    assert!(!first.contains(&rest[0]));
}

// req: spec 05 §3 (deployment watcher: as recorded, `allocs.json`, `again-service`,
// `rolling` and `exits`: the deployment fails with an allocation that is unhealthy and
// not replaced any more)
#[test]
fn a_deployment_fails_with_an_allocation_that_is_given_up() {
    let of = |a: Allocation, j: Job| {
        let (mut w, _) = watcher();
        w.update(&state(
            deployment(vec![("web", group(1))]),
            vec![a],
            vec![j],
        ));
        w.take()
    };
    let bad = || failed("a1", Some(false));
    let writes = of(bad(), limited(2, 0));
    assert_eq!(writes.updates[0].status, "failed");
    let why = &writes.updates[0].status_description;
    assert_eq!(why, "Failed due to unhealthy allocations");
    assert!(writes.reschedule.is_empty());
    // The failure makes an evaluation, which it names (recorded).
    assert_eq!(writes.evals.len(), 1);
    assert_eq!(writes.updates[0].evaluation, writes.evals[0].id);
    // One that is replaced does not fail it.
    let writes = of(bad(), limited(2, 1));
    assert!(writes.updates.is_empty() && !writes.reschedule.is_empty());
    let running = alloc("a1", "web", Some(false));
    let stopped = Allocation {
        desired_status: "stop".into(),
        ..bad()
    };
    let gone = Job {
        stop: true,
        ..limited(2, 0)
    };
    for (a, j) in [
        (failed("a1", None), limited(2, 0)),
        (running, limited(2, 0)),
        (stopped, limited(2, 0)),
        // The job has gone on, or has stopped.
        (bad(), limited(3, 0)),
        (bad(), gone),
    ] {
        assert_eq!(of(a, j).updates, []);
    }
}
