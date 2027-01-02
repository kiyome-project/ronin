//! The node drainer: migrate pacing, batch and system jobs, deadlines,
//! completion (spec 05 §3, on a fake clock).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::sync::Arc;
use std::time::Duration;

use kiyome_core::{Clock, Env, SystemClock};
use kiyome_testkit::{FakeClock, SeededRng, SeqIdGen};
use ronin_server::leader::WALL_CLOCK_RECHECK;
use ronin_server::{DrainWrites, Drainer, Leader, LeaderConfig, TRIGGER_NODE_DRAIN};
use ronin_state::{Snapshot, StateStore};
use ronin_structs::go::GoTime;
use ronin_structs::{
    AllocDeploymentStatus, Allocation, DesiredTransition, DrainStrategy, Job, MigrateStrategy,
    Node, TaskGroup,
};

const HOUR: i64 = 3_600_000_000_000;

fn drainer() -> (Drainer, FakeClock) {
    let clock = FakeClock::default();
    let mut d = Drainer::new(Arc::new(clock.clone()), Arc::new(SeqIdGen::default()));
    d.set_enabled(true);
    (d, clock)
}

/// What `d` asks for, its parts put together again.
fn taken(d: &mut Drainer) -> DrainWrites {
    let mut all = DrainWrites::default();
    for part in d.take() {
        all.migrate.extend(part.migrate);
        all.evals.extend(part.evals);
        all.complete.extend(part.complete);
    }
    all
}

fn go_time(t: jiff::Timestamp) -> GoTime {
    GoTime::from_unix(t.as_second(), u32::try_from(t.subsec_nanosecond()).unwrap())
}

fn strategy(deadline: i64) -> DrainStrategy {
    DrainStrategy {
        deadline,
        ..Default::default()
    }
}

/// A drain started at `clock`'s now with `deadline` nanoseconds.
fn started(clock: &FakeClock, deadline: i64) -> DrainStrategy {
    DrainStrategy {
        deadline,
        started_at: go_time(clock.now()),
        ..Default::default()
    }
}

fn node(id: &str, drain: Option<DrainStrategy>) -> Node {
    Node {
        id: id.into(),
        status: "ready".into(),
        scheduling_eligibility: if drain.is_some() {
            "ineligible".into()
        } else {
            "eligible".into()
        },
        drain_strategy: drain.map(Box::new),
        ..Default::default()
    }
}

fn job(id: &str, kind: &str, max_parallel: Option<i64>) -> Job {
    Job {
        id: id.into(),
        namespace: "default".into(),
        r#type: kind.into(),
        priority: 70,
        modify_index: 3,
        job_modify_index: 3,
        task_groups: Some(vec![TaskGroup {
            name: "g".into(),
            count: 1,
            migrate: max_parallel.map(|n| {
                Box::new(MigrateStrategy {
                    max_parallel: n,
                    ..Default::default()
                })
            }),
            ..Default::default()
        }]),
        ..Default::default()
    }
}

/// One that runs and is healthy.
fn alloc(id: &str, node: &str, job: &Job) -> Allocation {
    Allocation {
        deployment_status: healthy(Some(true)),
        id: id.into(),
        node_id: node.into(),
        namespace: "default".into(),
        job_id: job.id.clone(),
        task_group: "g".into(),
        desired_status: "run".into(),
        client_status: "running".into(),
        job: Some(Arc::new(job.clone())),
        ..Default::default()
    }
}

fn marked(a: Allocation) -> Allocation {
    Allocation {
        desired_transition: DesiredTransition {
            migrate: Some(true),
            ..Default::default()
        },
        ..a
    }
}

fn stopped(a: Allocation) -> Allocation {
    Allocation {
        desired_status: "stop".into(),
        client_status: "complete".into(),
        ..a
    }
}

fn healthy(healthy: Option<bool>) -> Option<Box<AllocDeploymentStatus>> {
    healthy?;
    Some(Box::new(AllocDeploymentStatus {
        healthy,
        ..Default::default()
    }))
}

fn replacement(id: &str, of: &str, node: &str, job: &Job, health: Option<bool>) -> Allocation {
    Allocation {
        previous_allocation: of.into(),
        deployment_status: healthy(health),
        ..alloc(id, node, job)
    }
}

fn state(nodes: Vec<Node>, allocs: Vec<Allocation>, jobs: Vec<Job>) -> Snapshot {
    let mut store = StateStore::new();
    let mut txn = store.txn(10).unwrap();
    for n in nodes {
        txn.upsert_node(n);
    }
    for a in allocs {
        txn.upsert_alloc(a);
    }
    for j in jobs {
        txn.upsert_job(j);
    }
    txn.commit()
}

fn sorted(mut v: Vec<String>) -> Vec<String> {
    v.sort();
    v
}

// req: spec 05 §3 (drainer: disabled outside leadership)
#[test]
fn a_disabled_drainer_writes_nothing() {
    let (mut d, _) = drainer();
    assert!(d.enabled());
    d.set_enabled(false);
    assert!(!d.enabled());
    let web = job("web", "service", None);
    let s = state(
        vec![node("n1", Some(strategy(-1)))],
        vec![alloc("a1", "n1", &web)],
        vec![],
    );
    d.update(&s);
    assert_eq!(d.take(), []);
    assert_eq!(d.next_deadline(), None);
}

// req: spec 05 §3 (drainer: migrate stanza pacing)
#[test]
fn service_allocations_migrate_one_at_a_time_until_the_replacement_is_healthy() {
    let (mut d, _) = drainer();
    let web = job("web", "service", None);
    let n1 = || node("n1", Some(strategy(0)));
    let a = |id| alloc(id, "n1", &web);

    d.update(&state(vec![n1()], vec![a("a1"), a("a2"), a("a3")], vec![]));
    let w = taken(&mut d);
    assert_eq!(w.migrate, ["a1"]);
    assert_eq!(ids(&w.complete), Vec::<String>::new());
    assert_eq!(w.evals.len(), 1);
    let e = &w.evals[0];
    assert_eq!(
        (
            e.job_id.as_str(),
            e.r#type.as_str(),
            e.priority,
            e.triggered_by.as_str(),
            e.status.as_str(),
            e.job_modify_index,
        ),
        ("web", "service", 70, TRIGGER_NODE_DRAIN, "pending", 3)
    );
    assert!(!e.id.is_empty(), "an evaluation has an ID");
    assert_eq!(e.namespace, a("x").namespace);

    // Not asked again while the write is on its way...
    d.update(&state(vec![n1()], vec![a("a1"), a("a2"), a("a3")], vec![]));
    assert_eq!(d.take(), []);
    // ...nor once it is committed and the allocation still runs.
    d.update(&state(
        vec![n1()],
        vec![marked(a("a1")), a("a2"), a("a3")],
        vec![],
    ));
    assert_eq!(d.take(), []);

    // Stopped, but its replacement is not healthy yet.
    let replaced = |healthy| {
        vec![
            stopped(marked(a("a1"))),
            replacement("r1", "a1", "n2", &web, healthy),
            a("a2"),
            a("a3"),
        ]
    };
    d.update(&state(vec![n1()], replaced(None), vec![]));
    assert_eq!(d.take(), []);

    d.update(&state(vec![n1()], replaced(Some(true)), vec![]));
    assert_eq!(taken(&mut d).migrate, ["a2"]);
}

// req: spec 05 §3 (drainer: migrate stanza pacing)
#[test]
fn an_unhealthy_or_lost_replacement_lets_the_drain_go_on() {
    let web = job("web", "service", None);
    let a = |id| alloc(id, "n1", &web);
    for (name, rest) in [
        (
            "unhealthy",
            vec![replacement("r1", "a1", "n2", &web, Some(false))],
        ),
        (
            "failed",
            vec![Allocation {
                client_status: "failed".into(),
                ..replacement("r1", "a1", "n2", &web, None)
            }],
        ),
        (
            "replacement stopping",
            vec![stopping(replacement("r1", "a1", "n2", &web, None))],
        ),
    ] {
        let (mut d, _) = drainer();
        let mut allocs = vec![stopped(marked(a("a1"))), a("a2")];
        allocs.extend(rest);
        d.update(&state(vec![node("n1", Some(strategy(0)))], allocs, vec![]));
        assert_eq!(taken(&mut d).migrate, ["a2"], "{name}");
    }
}

// req: spec 05 §3 (as recorded, `allocs.json`, `drains`: while a replacement finds
// no place the next ones are not marked, until the deadline)
#[test]
fn a_replacement_without_a_place_holds_up_the_others() {
    let sized = |count, max_parallel| {
        let mut j = job("web", "service", Some(max_parallel));
        j.task_groups.as_mut().unwrap()[0].count = count;
        j
    };
    for (count, max_parallel, want) in [
        (3, 1, vec![]),
        // Another may move.
        (3, 2, vec!["a2"]),
        // Nothing is missing of a group that shrank.
        (2, 1, vec!["a2"]),
    ] {
        let web = sized(count, max_parallel);
        let a = |id| alloc(id, "n1", &web);
        let (mut d, clock) = drainer();
        let drain = || Some(started(&clock, 3600 * 1_000_000_000));
        let allocs = vec![stopped(marked(a("a1"))), a("a2"), a("a3")];
        d.update(&state(vec![node("n1", drain())], allocs.clone(), vec![]));
        let migrate: Vec<_> = d.take().into_iter().flat_map(|w| w.migrate).collect();
        assert_eq!(migrate, want, "{count}, {max_parallel}");
        // The deadline passes.
        let over = Some(strategy(-1));
        d.update(&state(vec![node("n1", over)], allocs, vec![]));
        let rest = 2 - want.len();
        assert_eq!(taken(&mut d).migrate.len(), rest);
    }
    // One that still stops counts once.
    let web = sized(3, 2);
    let a = |id| alloc(id, "n1", &web);
    let (mut d, _) = drainer();
    let allocs = vec![stopping(marked(a("a1"))), a("a2"), a("a3")];
    d.update(&state(vec![node("n1", Some(strategy(0)))], allocs, vec![]));
    assert_eq!(taken(&mut d).migrate, ["a2"]);
}

// req: spec 05 §3 (as recorded, `allocs.json`, `returns`, `slow` and `slow-three`:
// while nobody knows the health of an allocation the drain waits for it)
#[test]
fn an_allocation_of_unknown_health_holds_up_the_drain() {
    for count in [1, 3] {
        let mut web = job("web", "service", None);
        web.task_groups.as_mut().unwrap()[0].count = count;
        let all = |health: Option<bool>| {
            let one = |i| Allocation {
                deployment_status: healthy(health),
                ..alloc(&format!("a{i}"), "n1", &web)
            };
            (0..count).map(one).collect::<Vec<_>>()
        };
        let n1 = |deadline| vec![node("n1", Some(strategy(deadline)))];
        let (mut d, _) = drainer();
        d.update(&state(n1(0), all(None), vec![]));
        assert_eq!(d.take(), []);
        // One that is reported unhealthy is not waited for (not recorded).
        for health in [true, false] {
            let (mut d, _) = drainer();
            d.update(&state(n1(0), all(Some(health)), vec![]));
            assert_eq!(taken(&mut d).migrate, ["a0"], "{health}");
        }
        // The deadline passes.
        d.update(&state(n1(-1), all(None), vec![]));
        assert_eq!(i64::try_from(taken(&mut d).migrate.len()), Ok(count));
    }
}

// req: spec 05 §3 (drainer: migrate stanza pacing)
#[test]
fn max_parallel_is_shared_by_every_draining_node() {
    let (mut d, _) = drainer();
    let web = job("web", "service", Some(2));
    let api = job("api", "service", Some(5));
    d.update(&state(
        vec![
            node("n1", Some(strategy(0))),
            node("n2", Some(strategy(0))),
            node("n3", None),
        ],
        vec![
            alloc("w1", "n1", &web),
            alloc("w2", "n2", &web),
            alloc("w3", "n1", &web),
            alloc("w4", "n3", &web),
            alloc("x1", "n1", &api),
            alloc("x2", "n2", &api),
        ],
        vec![],
    ));
    let w = taken(&mut d);
    assert_eq!(sorted(w.migrate), ["w1", "w2", "x1", "x2"]);
    // One evaluation per job.
    let mut jobs: Vec<_> = w.evals.iter().map(|e| e.job_id.clone()).collect();
    jobs.sort();
    assert_eq!(jobs, ["api", "web"]);
}

// req: spec 05 §3 (drainer: migrate stanza pacing)
#[test]
fn a_migration_already_in_flight_uses_up_max_parallel() {
    let (mut d, _) = drainer();
    let web = job("web", "service", Some(2));
    // a1 was marked by an earlier leader; r0 replaces an earlier migration.
    // Another group's migration does not count.
    d.update(&state(
        vec![node("n1", Some(strategy(0)))],
        vec![
            Allocation {
                task_group: "other".into(),
                ..marked(alloc("o1", "n1", &web))
            },
            marked(alloc("a1", "n1", &web)),
            stopped(marked(alloc("a0", "n9", &web))),
            replacement("r0", "a0", "n2", &web, None),
            alloc("a2", "n1", &web),
        ],
        vec![],
    ));
    assert_eq!(d.take(), []);
}

// req: spec 05 §3 (drainer: migrate stanza pacing)
#[test]
fn not_positive_max_parallel_and_unknown_groups_migrate_one_at_a_time() {
    for (name, web) in [
        ("zero", job("web", "service", Some(0))),
        ("negative", job("web", "service", Some(-3))),
        (
            "unknown group",
            Job {
                task_groups: Some(vec![]),
                ..job("web", "service", Some(5))
            },
        ),
        (
            "no groups",
            Job {
                task_groups: None,
                ..job("web", "service", Some(5))
            },
        ),
    ] {
        let (mut d, _) = drainer();
        d.update(&state(
            vec![node("n1", Some(strategy(0)))],
            vec![alloc("a1", "n1", &web), alloc("a2", "n1", &web)],
            vec![],
        ));
        assert_eq!(taken(&mut d).migrate.len(), 1, "{name}");
    }
}

// req: spec 05 §3 (drainer: deadline)
#[test]
fn batch_allocations_finish_unless_the_deadline_passes() {
    let (mut d, clock) = drainer();
    let report = job("report", "batch", None);
    let sweep = job("sweep", "sysbatch", None);
    let drain = started(&clock, HOUR);
    let s = || {
        state(
            vec![node("n1", Some(drain.clone()))],
            vec![alloc("b1", "n1", &report), alloc("b2", "n1", &sweep)],
            vec![],
        )
    };
    d.update(&s());
    assert_eq!(d.take(), []);
    // The wall clock is read again after a minute at the latest.
    assert_eq!(
        d.next_deadline(),
        Some(clock.monotonic() + WALL_CLOCK_RECHECK)
    );

    clock.advance(Duration::from_secs(3599));
    d.update(&s());
    assert_eq!(d.take(), []);
    assert_eq!(
        d.next_deadline(),
        Some(clock.monotonic() + Duration::from_secs(1))
    );

    clock.advance(Duration::from_secs(1));
    d.update(&s());
    let w = taken(&mut d);
    assert_eq!(sorted(w.migrate), ["b1", "b2"]);
    assert_eq!(w.evals.len(), 2);
    // A passed deadline is not waited for again.
    assert_eq!(d.next_deadline(), None);
}

// req: spec 05 §3 (drainer: deadline)
#[test]
fn the_deadline_marks_every_remaining_allocation_at_once() {
    let (mut d, clock) = drainer();
    let web = job("web", "service", None);
    let sys = job("agent", "system", None);
    let s = state(
        vec![node(
            "n1",
            Some(DrainStrategy {
                force_deadline: go_time(clock.now()),
                ..strategy(HOUR)
            }),
        )],
        vec![
            alloc("a1", "n1", &web),
            alloc("a2", "n1", &web),
            alloc("s1", "n1", &sys),
        ],
        vec![],
    );
    d.update(&s);
    assert_eq!(sorted(taken(&mut d).migrate), ["a1", "a2", "s1"]);
}

// req: spec 05 §3 (drainer: deadline)
#[test]
fn the_deadline_is_force_deadline_when_set_and_the_earliest_wins() {
    let (mut d, clock) = drainer();
    let report = job("report", "batch", None);
    let later = DrainStrategy {
        force_deadline: go_time(clock.now() + Duration::from_secs(50)),
        ..strategy(HOUR)
    };
    let sooner = DrainStrategy {
        force_deadline: go_time(clock.now() + Duration::from_secs(30)),
        ..strategy(HOUR)
    };
    d.update(&state(
        vec![node("n1", Some(later)), node("n2", Some(sooner))],
        vec![alloc("b1", "n1", &report), alloc("b2", "n2", &report)],
        vec![],
    ));
    assert_eq!(d.take(), []);
    assert_eq!(
        d.next_deadline(),
        Some(clock.monotonic() + Duration::from_secs(30))
    );
}

// req: spec 05 §3 (drainer: deadline)
#[test]
fn force_drains_at_once_and_no_deadline_waits_forever() {
    let report = job("report", "batch", None);
    let (mut d, _) = drainer();
    d.update(&state(
        vec![node("n1", Some(strategy(-1)))],
        vec![alloc("b1", "n1", &report)],
        vec![],
    ));
    assert_eq!(taken(&mut d).migrate, ["b1"]);
    assert_eq!(d.next_deadline(), None);

    let (mut d, clock) = drainer();
    d.update(&state(
        vec![node("n1", Some(strategy(0)))],
        vec![alloc("b1", "n1", &report)],
        vec![],
    ));
    clock.advance(Duration::from_hours(100));
    assert_eq!(d.take(), []);
    assert_eq!(d.next_deadline(), None);
}

// req: spec 05 §3 (drainer: ignore_system_jobs)
#[test]
fn system_allocations_drain_last() {
    let (mut d, _) = drainer();
    let web = job("web", "service", None);
    let report = job("report", "batch", None);
    let sys = job("agent", "system", None);
    let n1 = || node("n1", Some(strategy(0)));

    d.update(&state(
        vec![n1()],
        vec![
            alloc("a1", "n1", &web),
            alloc("b1", "n1", &report),
            alloc("s1", "n1", &sys),
        ],
        vec![],
    ));
    assert_eq!(taken(&mut d).migrate, ["a1"]);

    // The service allocation is gone; the batch one still runs.
    d.update(&state(
        vec![n1()],
        vec![
            stopped(marked(alloc("a1", "n1", &web))),
            alloc("b1", "n1", &report),
            alloc("s1", "n1", &sys),
        ],
        vec![],
    ));
    assert_eq!(d.take(), []);

    d.update(&state(
        vec![n1()],
        vec![
            stopped(marked(alloc("a1", "n1", &web))),
            stopped(alloc("b1", "n1", &report)),
            alloc("s1", "n1", &sys),
            alloc("s2", "n1", &sys),
        ],
        vec![],
    ));
    let w = taken(&mut d);
    assert_eq!(sorted(w.migrate), ["s1", "s2"]);
    assert_eq!(ids(&w.complete), Vec::<String>::new());
}

// req: spec 05 §3 (drainer: ignore_system_jobs)
#[test]
fn ignore_system_jobs_leaves_them_running_and_completes() {
    let (mut d, _) = drainer();
    let sys = job("agent", "system", None);
    d.update(&state(
        vec![node(
            "n1",
            Some(DrainStrategy {
                ignore_system_jobs: true,
                ..strategy(-1)
            }),
        )],
        vec![alloc("s1", "n1", &sys)],
        vec![],
    ));
    let w = taken(&mut d);
    assert_eq!(w.migrate, [] as [std::string::String; 0]);
    assert_eq!(ids(&w.complete), ["n1"]);
}

// req: spec 05 §3 (a drain set again while the completion of the earlier
// one is queued completes too: the stale completion is dropped by its
// write, and the next pass judges the new drain)
#[test]
fn a_new_drain_completes_after_a_stale_completion() {
    let (mut d, clock) = drainer();
    let first = started(&clock, 0);
    d.update(&state(
        vec![node("n1", Some(first.clone()))],
        vec![],
        vec![],
    ));
    let w = taken(&mut d);
    assert_eq!(w.complete.len(), 1);
    assert_eq!(w.complete[0].started_at, first.started_at);
    // A new drain lands before that completion is written.
    clock.advance(std::time::Duration::from_secs(5));
    let second = started(&clock, 0);
    d.update(&state(
        vec![node("n1", Some(second.clone()))],
        vec![],
        vec![],
    ));
    let w = taken(&mut d);
    assert_eq!(
        w.complete.iter().map(|c| c.started_at).collect::<Vec<_>>(),
        [second.started_at],
        "the new drain is judged complete too"
    );
}

// req: spec 05 §3 (drainer: completion)
#[test]
fn a_drain_completes_once_when_nothing_is_left() {
    let (mut d, _) = drainer();
    let web = job("web", "service", None);
    let draining = state(
        vec![node("n1", Some(strategy(0))), node("n2", None)],
        vec![
            stopped(marked(alloc("a1", "n1", &web))),
            Allocation {
                client_status: "lost".into(),
                ..alloc("a2", "n1", &web)
            },
            alloc("a3", "n2", &web),
        ],
        vec![],
    );
    d.update(&draining);
    let w = taken(&mut d);
    assert_eq!(
        w,
        DrainWrites {
            complete: vec![done("n1")],
            ..DrainWrites::default()
        }
    );
    d.update(&draining);
    assert_eq!(d.take(), []);

    // Committed: the node no longer drains. A new drain completes again.
    d.update(&state(vec![node("n1", None)], vec![], vec![]));
    assert_eq!(d.take(), []);
    d.update(&draining);
    assert_eq!(ids(&taken(&mut d).complete), ["n1"]);
}

// req: spec 05 §3 (drainer: migrate stanza pacing)
#[test]
fn allocations_use_the_job_in_the_state_and_jobless_ones_drain_like_services() {
    let (mut d, _) = drainer();
    let report = job("report", "batch", None);
    let gone = job("gone", "service", None);
    d.update(&state(
        vec![node("n1", Some(strategy(0)))],
        vec![
            Allocation {
                job: None,
                ..alloc("b1", "n1", &report)
            },
            Allocation {
                job: None,
                ..alloc("g1", "n1", &gone)
            },
        ],
        vec![report],
    ));
    let w = taken(&mut d);
    // The batch allocation waits (its job is in the state); the jobless one
    // migrates, without an evaluation since there is no job to schedule.
    assert_eq!(w.migrate, ["g1"]);
    assert_eq!(
        w.evals,
        [] as [std::sync::Arc<ronin_structs::Evaluation>; 0]
    );
}

// req: spec 05 §3 (drainer: leader failover)
#[test]
fn a_dropped_write_is_asked_for_again_only_after_a_new_leadership() {
    let (mut d, _) = drainer();
    let web = job("web", "service", None);
    let s = state(
        vec![node("n1", Some(strategy(0)))],
        vec![alloc("a1", "n1", &web)],
        vec![],
    );
    d.update(&s);
    assert_eq!(taken(&mut d).migrate, ["a1"]);
    d.set_enabled(false);
    d.set_enabled(true);
    d.update(&s);
    assert_eq!(taken(&mut d).migrate, ["a1"]);
}

// --- the leader ---

fn leader() -> (Leader, FakeClock) {
    let clock = FakeClock::default();
    let clock_dyn: Arc<dyn Clock> = Arc::new(clock.clone());
    let env = Env::new(
        clock_dyn,
        Arc::new(SeededRng::new(7)),
        Arc::new(SeqIdGen::default()),
    );
    (Leader::new(LeaderConfig::default(), &env), clock)
}

// req: spec 05 §3 (drainer: leader failover)
#[test]
fn the_leader_picks_up_drains_on_establish_and_drops_them_on_revoke() {
    let (mut l, clock) = leader();
    let web = job("web", "service", None);
    let report = job("report", "batch", None);
    let s = state(
        vec![node("n1", Some(started(&clock, HOUR)))],
        vec![alloc("a1", "n1", &web), alloc("b1", "n1", &report)],
        vec![],
    );
    l.establish(&s);
    assert_eq!(l.take_outbox().drain[0].migrate, ["a1"]);
    assert_eq!(
        l.drainer().next_deadline(),
        Some(clock.monotonic() + WALL_CLOCK_RECHECK)
    );

    l.drain(&s);
    assert!(l.take_outbox().is_empty());

    l.revoke();
    assert!(!l.drainer().enabled());
    assert_eq!(l.drainer().next_deadline(), None);
    l.drain(&s);
    assert!(l.take_outbox().is_empty());
}

// req: spec 05 §3 (drainer: deadline)
#[test]
fn the_leaders_next_deadline_includes_the_drain_deadline() {
    let (mut l, clock) = leader();
    let report = job("report", "batch", None);
    // No live node to watch: only the drain has a timer.
    let s = state(
        vec![Node {
            status: "down".into(),
            ..node("n1", Some(started(&clock, HOUR)))
        }],
        vec![alloc("b1", "n1", &report)],
        vec![],
    );
    l.establish(&s);
    assert_eq!(
        l.next_deadline(),
        Some(clock.monotonic() + WALL_CLOCK_RECHECK)
    );
}

// req: spec 05 §3 (drainer: deadline; a clock that runs, unlike the fake one)
#[test]
fn a_passed_deadline_is_seen_by_a_clock_that_runs() {
    let clock: Arc<dyn Clock> = Arc::new(SystemClock::new());
    let env = Env::new(
        Arc::clone(&clock),
        Arc::new(SeededRng::new(7)),
        Arc::new(SeqIdGen::default()),
    );
    let mut l = Leader::new(LeaderConfig::default(), &env);
    let drain = DrainStrategy {
        started_at: go_time(clock.now()),
        ..strategy(50_000_000)
    };
    let report = job("report", "batch", None);
    let s = state(
        vec![node("n1", Some(drain))],
        vec![alloc("b1", "n1", &report)],
        vec![],
    );
    l.establish(&s);
    std::thread::sleep(Duration::from_millis(60));
    l.tick_with(&s);
    assert_eq!(l.take_outbox().drain[0].migrate, ["b1"]);
}

// req: spec 05 §3 (drainer: deadline)
#[test]
fn start_times_out_of_range_clamp_to_the_end_of_time() {
    let report = job("report", "batch", None);
    let s = |started_at| {
        state(
            vec![node(
                "n1",
                Some(DrainStrategy {
                    started_at,
                    ..strategy(HOUR)
                }),
            )],
            vec![alloc("b1", "n1", &report)],
            vec![],
        )
    };
    let (mut d, _) = drainer();
    d.update(&s(GoTime::from_unix(i64::MAX / 2, 0)));
    assert_eq!(d.take(), []);
    assert!(d.next_deadline().is_some());

    let (mut d, _) = drainer();
    d.update(&s(GoTime::from_unix(i64::MIN / 2, 0)));
    assert_eq!(taken(&mut d).migrate, ["b1"]);
}

// req: spec 05 §3 (drainer: migrate stanza pacing)
#[test]
fn max_parallel_counts_each_group_on_its_own() {
    let (mut d, _) = drainer();
    let web = job("web", "service", None);
    d.update(&state(
        vec![node("n1", Some(strategy(0)))],
        vec![
            Allocation {
                task_group: "other".into(),
                ..marked(alloc("o1", "n1", &web))
            },
            alloc("a1", "n1", &web),
        ],
        vec![],
    ));
    assert_eq!(taken(&mut d).migrate, ["a1"]);
}

// req: spec 05 §3 (drainer: leader failover)
#[test]
fn a_committed_mark_is_forgotten_so_a_cleared_one_is_marked_again() {
    let (mut d, _) = drainer();
    let web = job("web", "service", None);
    let n1 = || node("n1", Some(strategy(0)));
    d.update(&state(vec![n1()], vec![alloc("a1", "n1", &web)], vec![]));
    assert_eq!(taken(&mut d).migrate, ["a1"]);
    d.update(&state(
        vec![n1()],
        vec![marked(alloc("a1", "n1", &web))],
        vec![],
    ));
    assert_eq!(d.take(), []);
    // The mark was cleared (say, the drain was cancelled and started again).
    d.update(&state(vec![n1()], vec![alloc("a1", "n1", &web)], vec![]));
    assert_eq!(taken(&mut d).migrate, ["a1"]);
}

/// Told to stop, tasks still shutting down.
fn stopping(a: Allocation) -> Allocation {
    Allocation {
        desired_status: "stop".into(),
        ..a
    }
}

// req: spec 05 §3 (drainer: completion)
#[test]
fn allocations_still_shutting_down_hold_up_system_jobs_and_completion() {
    let (mut d, _) = drainer();
    let web = job("web", "service", None);
    let sys = job("agent", "system", None);
    let n1 = || node("n1", Some(strategy(0)));

    d.update(&state(
        vec![n1()],
        vec![
            stopping(marked(alloc("a1", "n1", &web))),
            alloc("s1", "n1", &sys),
        ],
        vec![],
    ));
    assert_eq!(d.take(), []);

    d.update(&state(
        vec![n1()],
        vec![
            stopped(marked(alloc("a1", "n1", &web))),
            alloc("s1", "n1", &sys),
        ],
        vec![],
    ));
    assert_eq!(taken(&mut d).migrate, ["s1"]);

    d.update(&state(
        vec![n1()],
        vec![
            stopping(marked(alloc("s1", "n1", &sys))),
            stopping(alloc("s2", "n1", &sys)),
        ],
        vec![],
    ));
    assert_eq!(d.take(), []);

    d.update(&state(
        vec![n1()],
        vec![stopped(marked(alloc("s1", "n1", &sys)))],
        vec![],
    ));
    assert_eq!(ids(&taken(&mut d).complete), ["n1"]);
}

// req: spec 05 §3 (drainer: migrate stanza pacing)
#[test]
fn a_marked_allocation_shutting_down_is_still_in_flight() {
    let (mut d, _) = drainer();
    let web = job("web", "service", None);
    let n1 = || node("n1", Some(strategy(0)));
    // a0 was stopped by the scheduler for another reason: not marked,
    // though it comes first.
    let allocs = |a1: Allocation| {
        vec![
            a1,
            alloc("a2", "n1", &web),
            stopping(alloc("a0", "n1", &web)),
        ]
    };
    d.update(&state(
        vec![n1()],
        allocs(stopping(marked(alloc("a1", "n1", &web)))),
        vec![],
    ));
    assert_eq!(d.take(), []);
    d.update(&state(
        vec![n1()],
        allocs(stopped(marked(alloc("a1", "n1", &web)))),
        vec![],
    ));
    assert_eq!(taken(&mut d).migrate, ["a2"]);
}

// req: spec 05 §3 (drainer: migrate stanza pacing)
#[test]
fn the_current_job_sets_the_evaluation_and_max_parallel() {
    let (mut d, _) = drainer();
    let old = job("web", "service", Some(1));
    // The evaluation names the job's JobModifyIndex, as every other
    // evaluation does (recorded: evaluate's), not its ModifyIndex.
    let current = Job {
        priority: 80,
        modify_index: 12,
        job_modify_index: 9,
        ..job("web", "service", Some(2))
    };
    d.update(&state(
        vec![node("n1", Some(strategy(0)))],
        vec![alloc("a1", "n1", &old), alloc("a2", "n1", &old)],
        vec![current],
    ));
    let w = taken(&mut d);
    assert_eq!(sorted(w.migrate), ["a1", "a2"]);
    assert_eq!((w.evals[0].priority, w.evals[0].job_modify_index), (80, 9));
}

// req: spec 05 §3 (drainer: migrate stanza pacing)
#[test]
fn forced_marks_count_against_max_parallel_in_the_same_pass() {
    let (mut d, _) = drainer();
    let web = job("web", "service", None);
    d.update(&state(
        vec![
            node("n1", Some(strategy(-1))),
            node("n2", Some(strategy(0))),
        ],
        vec![alloc("w1", "n1", &web), alloc("w2", "n2", &web)],
        vec![],
    ));
    assert_eq!(taken(&mut d).migrate, ["w1"]);
}

// req: spec 05 §3 (drainer: deadline)
#[test]
fn force_and_no_deadline_ignore_force_deadline() {
    let report = job("report", "batch", None);
    let (mut d, clock) = drainer();
    let at = |secs: i64| {
        go_time(
            clock
                .now()
                .checked_add(jiff::SignedDuration::from_secs(secs))
                .unwrap(),
        )
    };
    let s = |strategy| {
        state(
            vec![node("n1", Some(strategy))],
            vec![alloc("b1", "n1", &report)],
            vec![],
        )
    };
    d.update(&s(DrainStrategy {
        force_deadline: at(3600),
        ..strategy(-1)
    }));
    assert_eq!(taken(&mut d).migrate, ["b1"]);

    let (mut d, _) = drainer();
    d.update(&s(DrainStrategy {
        force_deadline: at(-3600),
        ..strategy(0)
    }));
    assert_eq!(d.take(), []);
    assert_eq!(d.next_deadline(), None);
}

// req: spec 05 §3 (drainer: leader failover)
#[test]
fn establishing_again_asks_for_unconfirmed_writes_again() {
    let (mut l, _) = leader();
    let web = job("web", "service", None);
    let s = state(
        vec![node("n1", Some(strategy(0)))],
        vec![alloc("a1", "n1", &web)],
        vec![],
    );
    l.establish(&s);
    assert_eq!(l.take_outbox().drain[0].migrate, ["a1"]);
    l.establish(&s);
    assert_eq!(l.take_outbox().drain[0].migrate, ["a1"]);
}

/// A completion of the drain of `id` that started at the zero time.
fn done(id: &str) -> ronin_server::DrainCompletion {
    ronin_server::DrainCompletion {
        node_id: id.into(),
        started_at: ronin_structs::go::GoTime::default(),
        deadline_reached: false,
    }
}

/// The nodes of `completions`.
fn ids(completions: &[ronin_server::DrainCompletion]) -> Vec<String> {
    completions.iter().map(|c| c.node_id.clone()).collect()
}

// req: spec 05 §3, RFT-002 (drainer: a large drain goes in several writes, each
// right by itself: the marks of a job with an evaluation of it in each, and the
// completed drains after all marks)
#[test]
fn a_large_drain_is_taken_in_parts() {
    const PART: usize = 5_000;
    let (mut d, _) = drainer();
    // More at once than a part has: the parts do not change how many migrate.
    let paced = job("b", "service", Some(6_000));
    let (few, gone) = (job("a", "service", Some(9)), job("c", "service", Some(9)));
    let mut allocs = Vec::new();
    for i in 0..6_010 {
        // The jobs take turns, on two nodes.
        let on = ["n1", "n2"][i % 2];
        allocs.push(alloc(&format!("b{i:04}"), on, &paced));
        if i < 3 {
            allocs.push(alloc(&format!("a{i}"), on, &few));
            let gone = alloc(&format!("c{i}"), on, &gone);
            allocs.push(Allocation { job: None, ..gone });
        }
    }
    let mut nodes = vec![node("n1", Some(strategy(0))), node("n2", Some(strategy(0)))];
    nodes.extend((0..501).map(|i| node(&format!("empty{i}"), Some(strategy(0)))));
    let s = state(nodes, allocs, vec![]);
    d.update(&s);
    let parts = d.take();

    let marks: Vec<usize> = parts.iter().map(|p| p.migrate.len()).collect();
    // `c` has no job any more, so one of its allocations moves at a time.
    assert_eq!(marks, [PART, 3 + 6_000 + 1 - PART, 0, 0]);
    let jobs = |i: usize| -> Vec<&str> {
        let evals = parts[i].evals.iter();
        evals.map(|e| e.job_id.as_str()).collect()
    };
    assert_eq!([jobs(0), jobs(1)], [vec!["a", "b"], vec!["b"]]);
    assert_ne!(parts[0].evals[1].id, parts[1].evals[0].id, "one each");
    assert!(parts[0].migrate[..3].iter().all(|id| id.starts_with('a')));
    assert!(parts[1].migrate.last().unwrap().starts_with('c'));
    let mut all: Vec<_> = parts.iter().flat_map(|p| &p.migrate).collect();
    all.sort();
    all.dedup();
    assert_eq!(all.len(), 6_004, "each mark once");
    let complete: Vec<usize> = parts.iter().map(|p| p.complete.len()).collect();
    assert_eq!(complete, [0, 0, 500, 1]);

    // All of them are on their way, whatever part they are in.
    d.update(&s);
    assert_eq!(d.take(), []);

    // Only the first part was written: a new leader's drainer asks for the
    // rest, with an evaluation of the job that was cut.
    let first: std::collections::HashSet<_> = parts[0].migrate.iter().collect();
    let written = s.allocs().map(|a| {
        let a = a.as_ref().clone();
        if first.contains(&a.id) { marked(a) } else { a }
    });
    let nodes = s.nodes().map(|n| n.as_ref().clone()).collect();
    let (mut next, _) = drainer();
    next.update(&state(nodes, written.collect(), vec![]));
    let rest = next.take();
    assert_eq!(rest[0].migrate, parts[1].migrate);
    assert_eq!(rest[0].evals[0].job_id, "b");
}
