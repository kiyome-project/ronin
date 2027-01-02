//! A node that is away for a while, and what becomes of its allocations
//! (SCH-001; recorded: `docs/protocol/scheduler.md`, "When an allocation ends or
//! its node is away").

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)] // test-only

use std::sync::Arc;

use indexmap::IndexMap;
use ronin_scheduler::constraint::Matcher;
use ronin_scheduler::reconcile::{Delayed, Later, Reconciled, StopReason, reconcile};
use ronin_scheduler::steps::Steps;
use ronin_scheduler::system::reconcile_system;
use ronin_scheduler::testing::MemView;
use ronin_structs::go::GoTime;
use ronin_structs::{
    AllocDeploymentStatus, AllocState, Allocation, Deployment, DisconnectStrategy, Evaluation, Job,
    Node, RescheduleEvent, ReschedulePolicy, RescheduleTracker, Task, TaskGroup, TaskState,
    UpdateStrategy,
};

const S: i64 = 1_000_000_000;
const NOW: i64 = 1_000_000 * S;
/// `lost_after` of [`group`].
const LOST_AFTER: i64 = 60 * S;
/// The delay of its `reschedule`.
const DELAY: i64 = 5 * S;

fn time(at: i64) -> GoTime {
    GoTime::from_unix(at.div_euclid(S), u32::try_from(at.rem_euclid(S)).unwrap())
}

fn group(name: &str) -> TaskGroup {
    TaskGroup {
        name: name.into(),
        count: 1,
        disconnect: Some(Box::new(DisconnectStrategy {
            lost_after: LOST_AFTER,
            ..Default::default()
        })),
        reschedule_policy: Some(Box::new(ReschedulePolicy {
            delay: DELAY,
            delay_function: "constant".into(),
            max_delay: DELAY,
            unlimited: true,
            ..Default::default()
        })),
        tasks: Some(vec![Task {
            name: "t".into(),
            driver: "docker".into(),
            ..Default::default()
        }]),
        ..Default::default()
    }
}

fn job(kind: &str, groups: Vec<TaskGroup>) -> Job {
    Job {
        id: "web".into(),
        namespace: "default".into(),
        r#type: kind.into(),
        version: 1,
        task_groups: Some(groups),
        ..Default::default()
    }
}

/// `j` with its first `n` groups.
fn with_groups(j: &Job, n: usize) -> Job {
    let mut j = j.clone();
    j.task_groups.as_mut().unwrap().truncate(n);
    j
}

fn service() -> Job {
    job("service", vec![group("g")])
}

/// `service` with `change` to its group.
fn with(change: impl Fn(&mut TaskGroup)) -> Job {
    let mut j = service();
    change(&mut j.task_groups.as_mut().unwrap()[0]);
    j
}

/// A running allocation of the group `g` of `j`.
fn alloc(id: &str, j: &Job, node: &str) -> Allocation {
    Allocation {
        id: id.into(),
        name: "web.g[0]".into(),
        namespace: "default".into(),
        job_id: "web".into(),
        task_group: "g".into(),
        node_id: node.into(),
        desired_status: "run".into(),
        client_status: "running".into(),
        job: Some(Arc::new(j.clone())),
        ..Default::default()
    }
}

fn state(value: &str, at: i64) -> AllocState {
    AllocState {
        value: value.into(),
        time: time(at),
        ..Default::default()
    }
}

/// `a`, `unknown` since `since`, waiting for the evaluation `follow_up`.
fn unknown(a: Allocation, since: i64, follow_up: &str) -> Allocation {
    Allocation {
        client_status: "unknown".into(),
        alloc_states: Some(vec![state("unknown", since)]),
        followup_eval_id: follow_up.into(),
        ..a
    }
}

fn node(id: &str, status: &str) -> Node {
    Node {
        id: id.into(),
        status: status.into(),
        ..Default::default()
    }
}

/// The allocations on nodes named after their status.
fn cluster(allocs: impl IntoIterator<Item = Allocation>) -> MemView {
    let mut v = MemView::new("global");
    for status in ["ready", "initializing", "disconnected", "down"] {
        v = v.with_node(node(status, status));
    }
    for a in allocs {
        v = v.with_alloc(a);
    }
    v
}

/// An evaluation that waits until `until`.
fn waiting(id: &str, trigger: &str, until: i64) -> Evaluation {
    Evaluation {
        triggered_by: trigger.into(),
        wait_until: time(until),
        ..eval(id)
    }
}

fn eval(id: &str) -> Evaluation {
    Evaluation {
        id: id.into(),
        namespace: "default".into(),
        job_id: "web".into(),
        ..Default::default()
    }
}

fn run_as(v: &MemView, j: &Job, e: &Evaluation, d: Option<&Deployment>, now: i64) -> Reconciled {
    reconcile(v, Some(j), e, d, now, &mut Steps::default())
}

fn run(v: &MemView, j: &Job) -> Reconciled {
    run_as(v, j, &eval("other"), None, NOW)
}

fn delayed(id: &str, at: i64, reason: Later) -> Delayed {
    Delayed {
        alloc_id: id.into(),
        at,
        reason,
    }
}

/// What was placed: the one before it, and whether that is a reschedule.
fn places(r: &Reconciled) -> Vec<(Option<&str>, bool)> {
    let places = r.place.iter();
    places
        .map(|p| (p.previous.as_deref(), p.reschedule))
        .collect()
}

fn stops(r: &Reconciled) -> Vec<(&str, StopReason)> {
    let stops = r.stop.iter();
    stops.map(|s| (s.alloc_id.as_str(), s.reason)).collect()
}

/// That nothing happens.
fn idle(r: &Reconciled) {
    let none = r.place.is_empty() && r.stop.is_empty() && r.delayed.is_empty();
    assert!(none, "{r:?}");
    assert!(r.disconnect.is_empty() && r.reconnect.is_empty(), "{r:?}");
}

// req: SCH-001 (recorded, `back-best`: an allocation whose node is away is
// unknown; its replacement waits for the delay of `reschedule`, and the end of its
// `lost_after` is asked for)
#[test]
fn a_replacement_waits_for_the_delay() {
    let j = service();
    let r = run(&cluster([alloc("a", &j, "disconnected")]), &j);
    assert_eq!(r.disconnect, ["a"]);
    assert_eq!(
        r.delayed,
        [
            delayed("a", NOW + LOST_AFTER, Later::Disconnect),
            delayed("a", NOW + DELAY, Later::Reschedule)
        ]
    );
    assert!(r.place.is_empty() && r.stop.is_empty());
    let d = &r.desired["g"];
    assert_eq!((d.disconnect, d.ignore, d.reschedule_later), (1, 1, 1));
    // However short the delay: no recording has one below 5 s here, and what has no
    // evaluation of its own is not tried again.
    let soon = with(|g| {
        let p = g.reschedule_policy.as_mut().unwrap();
        (p.delay, p.max_delay) = (S, S);
    });
    let r = run(&cluster([alloc("a", &soon, "disconnected")]), &soon);
    assert_eq!(places(&r), []);
    assert_eq!(
        r.delayed,
        [
            delayed("a", NOW + LOST_AFTER, Later::Disconnect),
            delayed("a", NOW + S, Later::Reschedule)
        ]
    );
}

// req: SCH-001 (one that is away and is due to be replaced stops if the group has no
// place for it any more, as any other above the count; the rest stays)
#[test]
fn one_above_the_count_is_stopped_though_it_is_away() {
    let j = service();
    let e = waiting("later", "alloc-reschedule", NOW);
    let a = Allocation {
        name: "web.g[1]".into(),
        ..unknown(alloc("a", &j, "disconnected"), NOW, "later")
    };
    let v = cluster([a, alloc("b", &j, "ready")]).with_eval(e);
    let r = run(&v, &j);
    assert_eq!(stops(&r), [("a", StopReason::Shrink)]);
    assert_eq!(places(&r), []);
    assert_eq!(r.desired["g"].stop, 1);
}

// req: SCH-001 (recorded, `likes-1`: the replacement comes with its own
// evaluation, and has a tracker. Another one places it too once the time is over:
// one that waited for room, or if its own is gone)
#[test]
fn a_replacement_comes_once_its_time_is_over() {
    let j = service();
    let due = NOW + DELAY;
    let e = waiting("later", "alloc-reschedule", due);
    let a = unknown(alloc("a", &j, "disconnected"), NOW, "later");
    let v = cluster([a.clone()]).with_eval(e.clone());
    let early = run(&v, &j);
    idle(&early);
    assert_eq!(early.desired["g"].ignore, 1);
    // Its own one, also on a server whose clock is behind.
    let r = run_as(&v, &j, &e, None, due - S);
    assert_eq!(places(&r), [(Some("a"), true)]);
    assert_eq!(r.desired["g"].place, 1);
    assert!(r.stop.is_empty() && r.disconnect.is_empty());
    let r = run_as(&v, &j, &eval("blocked"), None, due);
    assert_eq!(places(&r), [(Some("a"), true)]);
    // Collected meanwhile.
    let r = run(&cluster([a.clone()]), &j);
    assert_eq!(places(&r), [(Some("a"), true)]);
    // But not where nothing is to replace it: that was the end of its time.
    let alone = with(|g| g.disconnect.as_mut().unwrap().replace = Some(false));
    let b = unknown(alloc("a", &alone, "disconnected"), NOW, "deleted");
    idle(&run(&cluster([b]), &alone));
    // Only once: its replacement holds the place.
    let mut replacement = alloc("r", &j, "ready");
    replacement.previous_allocation = "a".into();
    let v = cluster([a, replacement]).with_eval(e.clone());
    idle(&run_as(&v, &j, &e, None, due));
}

// req: SCH-001 (recorded, `back-early`, `back-healthy`, `open-*`, `healthy-*`: none
// if a deployment ran when the node went, also not after that one has ended)
#[test]
fn a_deployment_that_ran_means_no_replacement() {
    let j = service();
    let timeout = [delayed("a", NOW + LOST_AFTER, Later::Disconnect)];
    let deployment = |status: &str, version| Deployment {
        id: "d".into(),
        job_id: "web".into(),
        job_version: version,
        status: status.into(),
        ..Default::default()
    };
    let v = cluster([alloc("a", &j, "disconnected")]);
    for (status, version, held) in [
        ("running", 1, true),
        ("successful", 1, false),
        ("failed", 1, false),
        ("running", 0, false),
    ] {
        let d = deployment(status, version);
        let r = run_as(&v, &j, &eval("other"), Some(&d), NOW);
        assert_eq!(r.delayed.len(), if held { 1 } else { 2 }, "{status}");
        assert_eq!(r.delayed[..1], timeout, "{status}");
        assert!(r.place.is_empty(), "{status}");
    }
    let a = unknown(alloc("a", &j, "disconnected"), NOW, "timeout");
    let e = waiting("timeout", "max-disconnect-timeout", NOW + LOST_AFTER);
    let v = cluster([a]).with_eval(e);
    for status in ["running", "successful", "failed"] {
        let d = deployment(status, 1);
        idle(&run_as(&v, &j, &eval("other"), Some(&d), NOW + 30 * S));
    }
}

// req: SCH-001 (ronin's own, from the docs of `disconnect`: the replacement obeys
// the `reschedule` block; recorded, `back-alone`: none with `replace = false`)
#[test]
fn a_group_may_not_replace_it() {
    let used_up = |g: &mut TaskGroup| {
        let p = g.reschedule_policy.as_mut().unwrap();
        (p.unlimited, p.attempts, p.interval) = (false, 1, 3600 * S);
    };
    let never = |g: &mut TaskGroup| g.reschedule_policy.as_mut().unwrap().unlimited = false;
    let alone = |g: &mut TaskGroup| g.disconnect.as_mut().unwrap().replace = Some(false);
    for j in [with(used_up), with(never), with(alone)] {
        let mut a = alloc("a", &j, "disconnected");
        a.reschedule_tracker = Some(Box::new(RescheduleTracker {
            events: Some(vec![RescheduleEvent {
                reschedule_time: NOW - S,
                delay: DELAY,
                ..Default::default()
            }]),
            ..Default::default()
        }));
        let r = run(&cluster([a]), &j);
        assert_eq!(r.disconnect, ["a"]);
        assert_eq!(
            r.delayed,
            [delayed("a", NOW + LOST_AFTER, Later::Disconnect)]
        );
        assert_eq!(r.place.len(), 0);
        let d = &r.desired["g"];
        assert_eq!((d.disconnect, d.ignore, d.reschedule_later), (1, 1, 0));
    }
}

// req: SCH-001 (each allocation has the time of its own group, and one without is
// lost at once; recorded as separate jobs, `back-short`, `batch-plain`)
#[test]
fn each_group_has_its_own_time() {
    let mut short = group("short");
    short.disconnect.as_mut().unwrap().lost_after = 10 * S;
    let mut none = group("none");
    none.disconnect = None;
    let j = job("service", vec![group("g"), short, none]);
    let of = |name: &str| Allocation {
        id: name.into(),
        name: format!("web.{name}[0]"),
        task_group: name.into(),
        ..alloc("", &j, "disconnected")
    };
    let r = run(&cluster([of("g"), of("short"), of("none")]), &j);
    assert_eq!(r.disconnect, ["g", "short"]);
    assert_eq!(stops(&r), [("none", StopReason::Lost)]);
    assert_eq!(places(&r), [(Some("none"), false)]);
    let times = r.delayed.iter().filter(|d| d.reason == Later::Disconnect);
    let times: Vec<_> = times.map(|d| (d.alloc_id.as_str(), d.at)).collect();
    assert_eq!(times, [("g", NOW + LOST_AFTER), ("short", NOW + 10 * S)]);
    // The short one is over: the other waits on, and asks for nothing again.
    let j = with_groups(&j, 2);
    let e = waiting("short-timeout", "max-disconnect-timeout", NOW + 10 * S);
    let long = waiting("timeout", "max-disconnect-timeout", NOW + LOST_AFTER);
    let v = cluster([
        unknown(of("g"), NOW, "timeout"),
        unknown(of("short"), NOW, "short-timeout"),
    ]);
    let v = v.with_eval(e.clone()).with_eval(long);
    // The clock of this server is behind: the evaluation says that it is time.
    let r = run_as(&v, &j, &e, None, NOW + 9 * S);
    assert_eq!(stops(&r), [("short", StopReason::Lost)]);
    assert!(r.stop[0].lost);
    assert_eq!(places(&r), [(Some("short"), false)]);
    assert_eq!(r.delayed.len(), 0);
}

// req: SCH-001 (recorded, `late-alone`, `late-replace`: lost when its time is over,
// and replaced without a tracker unless it is already; whatever its node does by
// then)
#[test]
fn it_is_lost_when_its_time_is_over() {
    let j = with(|g| g.disconnect.as_mut().unwrap().replace = Some(false));
    let over = NOW + LOST_AFTER;
    let e = waiting("timeout", "max-disconnect-timeout", over);
    for node in ["disconnected", "initializing", "ready"] {
        let a = unknown(alloc("a", &j, node), NOW, "timeout");
        let v = cluster([a.clone()]).with_eval(e.clone());
        let r = run_as(&v, &j, &e, None, over);
        assert_eq!(stops(&r), [("a", StopReason::Lost)], "{node}");
        assert_eq!(places(&r), [(Some("a"), false)], "{node}");
        let mut replacement = alloc("r", &j, "ready");
        replacement.previous_allocation = "a".into();
        let r = run_as(&cluster([a, replacement]), &j, &e, None, over);
        assert_eq!(stops(&r), [("a", StopReason::Lost)], "{node}");
        assert!(r.place.is_empty(), "{node}");
    }
    // Its client was back before: nothing is lost.
    let mut back = alloc("a", &j, "ready");
    back.alloc_states = Some(vec![state("unknown", NOW), state("running", NOW + S)]);
    idle(&run_as(&cluster([back.clone()]), &j, &e, None, over));
    // Away again: its time counts from then.
    let states = back.alloc_states.as_mut().unwrap();
    states.push(state("unknown", NOW + 30 * S));
    back.client_status = "unknown".into();
    back.followup_eval_id = "timeout-2".into();
    back.node_id = "disconnected".into();
    let v = cluster([back]).with_eval(waiting(
        "timeout-2",
        "max-disconnect-timeout",
        over + 30 * S,
    ));
    idle(&run_as(&v, &j, &e, None, over));
}

// req: SCH-001 (recorded, `batch-waits`, `batch-plain`: a batch job waits for the
// delay too, and then places nothing until the allocation is lost)
#[test]
fn a_batch_job_is_replaced_only_when_it_is_lost() {
    let j = job("batch", vec![group("g")]);
    let r = run(&cluster([alloc("a", &j, "disconnected")]), &j);
    assert_eq!(r.disconnect, ["a"]);
    assert_eq!(r.delayed.len(), 2);
    let e = waiting("later", "alloc-reschedule", NOW + DELAY);
    let a = unknown(alloc("a", &j, "disconnected"), NOW, "later");
    let v = cluster([a]).with_eval(e.clone());
    let r = run_as(&v, &j, &e, None, NOW + DELAY);
    idle(&r);
    assert_eq!(r.desired["g"].ignore, 1);
    let r = run_as(&v, &j, &eval("other"), None, NOW + LOST_AFTER);
    assert_eq!(stops(&r), [("a", StopReason::Lost)]);
    assert_eq!(places(&r), [(Some("a"), false)]);
}

// req: SCH-001 (one that an earlier build called unknown has no state and no
// evaluation: its time counts from when it was written, and is asked for)
#[test]
fn one_that_was_unknown_before_the_upgrade_has_an_end() {
    let j = service();
    let mut a = alloc("a", &j, "disconnected");
    a.client_status = "unknown".into();
    a.modify_time = NOW - 20 * S;
    let v = cluster([a]);
    let r = run(&v, &j);
    assert_eq!(r.delayed, [delayed("a", NOW + 40 * S, Later::Disconnect)]);
    assert!(r.place.is_empty() && r.stop.is_empty());
    let r = run_as(&v, &j, &eval("other"), None, NOW + 40 * S);
    assert_eq!(stops(&r), [("a", StopReason::Lost)]);
    // So does that of one whose last state is another.
    let mut a = unknown(alloc("a", &j, "disconnected"), NOW - 30 * S, "");
    a.alloc_states.as_mut().unwrap().push(state("running", NOW));
    a.modify_time = NOW - 20 * S;
    let r = run(&cluster([a]), &j);
    assert_eq!(r.delayed, [delayed("a", NOW + 40 * S, Later::Disconnect)]);
}

// req: SCH-001 (recorded, `old-word`: `max_client_disconnect` does nothing, also in
// a job that is in the state with it)
#[test]
fn the_old_word_does_nothing() {
    let j = with(|g| {
        g.disconnect = None;
        g.max_client_disconnect = Some(LOST_AFTER);
    });
    let r = run(&cluster([alloc("a", &j, "disconnected")]), &j);
    assert_eq!(stops(&r), [("a", StopReason::Lost)]);
    assert!(r.disconnect.is_empty() && r.delayed.is_empty());
}

// req: SCH-001 (recorded, `back-*`: the pair is settled as soon as the node is
// `initializing`, before the client has said anything; what it says is written
// then)
#[test]
fn a_pair_is_settled_before_the_client_reports() {
    for (strategy, stopped) in [
        ("keep_original", ("r", StopReason::ReconnectLoser)),
        ("keep_replacement", ("a", StopReason::ReconnectReplaced)),
    ] {
        let j = with(|g| g.disconnect.as_mut().unwrap().reconcile = strategy.into());
        for node in ["initializing", "ready"] {
            let a = unknown(alloc("a", &j, node), NOW, "later");
            let mut r = alloc("r", &j, "ready");
            r.previous_allocation = "a".into();
            let r = run(&cluster([a, r]), &j);
            assert_eq!(stops(&r), [stopped], "{strategy}, {node}");
            assert!(r.reconnect.is_empty() && r.place.is_empty());
        }
    }
    let j = service();
    let mut a = unknown(alloc("a", &j, "initializing"), NOW, "later");
    let r = run(&cluster([a.clone()]), &j);
    idle(&r);
    assert_eq!(r.desired["g"].ignore, 1);
    // Reported: the plan says that it is back, once.
    a.client_status = "running".into();
    let r = run(&cluster([a.clone()]), &j);
    assert_eq!(r.reconnect, ["a"]);
    let d = &r.desired["g"];
    assert_eq!((d.ignore, d.reconnect), (1, 1));
    assert!(r.place.is_empty() && r.stop.is_empty());
    let states = a.alloc_states.as_mut().unwrap();
    states.push(state("running", NOW));
    idle(&run(&cluster([a]), &j));
}

// req: SCH-001 (ronin's own: an unknown allocation does not hold up another version
// of its job; one that changes nothing for it does not touch it)
#[test]
fn another_version_replaces_one_that_is_unknown() {
    let old = service();
    let e = waiting("timeout", "max-disconnect-timeout", NOW + LOST_AFTER);
    let a = unknown(alloc("a", &old, "disconnected"), NOW, "timeout");
    let v = cluster([a]).with_eval(e);
    let mut new = with(|g| g.tasks.as_mut().unwrap()[0].driver = "exec".into());
    new.version = 2;
    let r = run(&v, &new);
    assert_eq!(stops(&r), [("a", StopReason::Destructive)]);
    assert_eq!(places(&r), [(Some("a"), false)]);
    let mut same = with(|g| g.count = 1);
    same.version = 2;
    idle(&run(&v, &same));
    // Nor does one whose deployment has failed: it replaces nothing any more.
    let d = Deployment {
        id: "d".into(),
        job_id: "web".into(),
        job_version: 2,
        status: "failed".into(),
        ..Default::default()
    };
    new.update.max_parallel = 1;
    idle(&run_as(&v, &new, &eval("other"), Some(&d), NOW));
}

// req: SCH-001 (recorded, `chain-*`: P is unknown, its replacement R fails. R is
// rescheduled as any other, and P, which it replaces, is not replaced again)
#[test]
fn a_replacement_that_fails_is_rescheduled() {
    let j = with(|g| {
        let p = g.reschedule_policy.as_mut().unwrap();
        (p.unlimited, p.attempts, p.interval) = (false, 1, 3600 * S);
    });
    let mut p = unknown(alloc("p", &j, "disconnected"), NOW - 30 * S, "later");
    p.next_allocation = "r".into();
    let mut r = alloc("r", &j, "ready");
    r.previous_allocation = "p".into();
    r.client_status = "failed".into();
    r.task_states = Some(IndexMap::from([(
        "t".to_owned(),
        Some(TaskState {
            finished_at: time(NOW - 10 * S),
            ..Default::default()
        }),
    )]));
    let e = waiting("later", "alloc-reschedule", NOW - 25 * S);
    let v = cluster([p.clone(), r.clone()]).with_eval(e.clone());
    let res = run(&v, &j);
    assert_eq!(stops(&res), [("r", StopReason::Failed)]);
    assert_eq!(places(&res), [(Some("r"), true)]);
    // It is given up: P still is not replaced a second time.
    r.reschedule_tracker = Some(Box::new(RescheduleTracker {
        events: Some(vec![RescheduleEvent {
            reschedule_time: NOW - 20 * S,
            ..Default::default()
        }]),
        ..Default::default()
    }));
    idle(&run(&cluster([p, r]).with_eval(e), &j));
}

// req: SCH-001 (recorded that one of the pair is left: the one that lives, if the
// replacement has failed for good)
#[test]
fn one_that_is_back_goes_before_a_replacement_that_failed() {
    let j = with(|g| g.reschedule_policy.as_mut().unwrap().unlimited = false);
    for client in ["unknown", "running"] {
        let mut p = unknown(alloc("p", &j, "ready"), NOW, "");
        p.client_status = client.into();
        p.next_allocation = "r".into();
        let mut r = alloc("r", &j, "ready");
        r.previous_allocation = "p".into();
        r.client_status = "failed".into();
        for allocs in [[p.clone(), r.clone()], [r, p]] {
            let res = run(&cluster(allocs), &j);
            assert!(res.stop.is_empty() && res.place.is_empty(), "{client}");
        }
    }
}

// req: SCH-001 (a canary that is unknown stays one, and its client's report is
// noted; recorded is none)
#[test]
fn a_canary_is_back_too() {
    let mut j = with(|g| {
        g.update = Some(Box::new(UpdateStrategy {
            max_parallel: 1,
            canary: 1,
            ..Default::default()
        }));
    });
    j.version = 2;
    let d = Deployment {
        id: "d".into(),
        job_version: 2,
        status: "running".into(),
        ..Default::default()
    };
    let mut old = service();
    old.task_groups.as_mut().unwrap()[0].tasks.as_mut().unwrap()[0].driver = "exec".into();
    for (on, client, back) in [
        ("disconnected", "unknown", false),
        ("ready", "unknown", false),
        ("ready", "running", true),
    ] {
        let mut c = unknown(alloc("c", &j, on), NOW, "timeout");
        c.client_status = client.into();
        c.deployment_id = "d".into();
        c.deployment_status = Some(Box::new(AllocDeploymentStatus {
            canary: true,
            ..Default::default()
        }));
        let v = cluster([alloc("a", &old, "ready"), c]);
        let r = run_as(&v, &j, &eval("other"), Some(&d), NOW);
        assert_eq!(r.reconnect.len(), usize::from(back), "{on}, {client}");
        assert!(r.stop.is_empty() && r.place.is_empty() && r.delayed.is_empty());
    }
}

// req: SCH-001 (one that is back and of an older version is replaced, without a note
// of its return)
#[test]
fn one_that_is_back_is_updated() {
    for kind in ["service", "system"] {
        let mut old = of_type(kind, true);
        old.version = 0;
        let new = {
            let mut j = of_type(kind, true);
            j.task_groups.as_mut().unwrap()[0].tasks.as_mut().unwrap()[0].user = "x".into();
            j
        };
        let mut a = unknown(alloc("a", &old, "n"), NOW, "");
        a.client_status = "running".into();
        let v = one_node("ready", a);
        let r = if kind == "system" {
            run_system(&v, &new, NOW)
        } else {
            run(&v, &new)
        };
        assert_eq!(stops(&r), [("a", StopReason::Destructive)], "{kind}");
        assert!(r.reconnect.is_empty(), "{kind}");
    }
}

fn run_system(v: &MemView, j: &Job, now: i64) -> Reconciled {
    run_system_as(v, j, &eval("other"), now)
}

fn run_system_as(v: &MemView, j: &Job, e: &Evaluation, now: i64) -> Reconciled {
    let sysbatch = j.r#type == "sysbatch";
    reconcile_system(v, Some(j), e, sysbatch, now, &mut Matcher::default())
}

/// The one node `n` with `status`, which any job may use.
fn one_node(status: &str, a: Allocation) -> MemView {
    let n = Node {
        scheduling_eligibility: "eligible".into(),
        drivers: Some(IndexMap::from([(
            "docker".into(),
            Some(ronin_structs::DriverInfo {
                detected: true,
                healthy: true,
                ..Default::default()
            }),
        )])),
        datacenter: "dc1".into(),
        node_pool: "default".into(),
        ..node("n", status)
    };
    MemView::new("global").with_node(n).with_alloc(a)
}

fn of_type(kind: &str, lost_after: bool) -> Job {
    let mut g = group("g");
    if !lost_after {
        g.disconnect = None;
    }
    let mut j = job(kind, vec![g]);
    j.datacenters = Some(vec!["*".into()]);
    j.node_pool = "default".into();
    j
}

// req: SCH-001 (recorded, `system-plain`, `system-waits`: unknown with `disconnect`
// and without, and nothing waits. Without it is lost once its node is
// `initializing`, and placed anew, with a link, once that is `ready`)
#[test]
fn a_system_job_waits_for_its_node() {
    for lost_after in [true, false] {
        let j = of_type("system", lost_after);
        let r = run_system(&one_node("disconnected", alloc("a", &j, "n")), &j, NOW);
        assert_eq!(r.disconnect, ["a"]);
        assert!(r.stop.is_empty() && r.place.is_empty() && r.delayed.is_empty());
        let a = unknown(alloc("a", &j, "n"), NOW, "");
        idle(&run_system(&one_node("disconnected", a.clone()), &j, NOW));
        let r = run_system(&one_node("initializing", a.clone()), &j, NOW);
        if lost_after {
            idle(&r);
            let mut back = a.clone();
            back.client_status = "running".into();
            let r = run_system(&one_node("initializing", back), &j, NOW);
            assert_eq!(r.reconnect, ["a"]);
            assert!(r.stop.is_empty() && r.place.is_empty());
        } else {
            assert_eq!(stops(&r), [("a", StopReason::Lost)]);
            assert_eq!(r.place.len(), 0);
        }
        // Its node was made ready at once: both in one go.
        let r = run_system(&one_node("ready", a.clone()), &j, NOW + LOST_AFTER);
        assert_eq!(stops(&r), [("a", StopReason::Lost)]);
        assert_eq!(places(&r), [(Some("a"), false)]);
    }
    let j = of_type("system", false);
    let mut lost = alloc("a", &j, "n");
    lost.desired_status = "stop".into();
    lost.desired_description = "alloc is lost since its node is down".into();
    lost.client_status = "complete".into();
    let r = run_system(&one_node("ready", lost.clone()), &j, NOW);
    assert_eq!(places(&r), [(Some("a"), false)]);
    // One that was stopped for another reason is not replaced.
    lost.desired_description = "alloc not needed due to job update".into();
    let r = run_system(&one_node("ready", lost), &j, NOW);
    assert_eq!(places(&r), [(None, false)]);
}

// req: SCH-001 (ronin's own: its node is `ready` and its client says nothing of it. Then
// its end is asked for, once)
#[test]
fn a_system_job_does_not_wait_for_a_silent_client() {
    let j = of_type("system", true);
    let since = NOW - 20 * S;
    let a = unknown(alloc("a", &j, "n"), since, "");
    let r = run_system(&one_node("ready", a.clone()), &j, NOW);
    assert_eq!(
        r.delayed,
        [delayed("a", since + LOST_AFTER, Later::Disconnect)]
    );
    assert!(r.stop.is_empty() && r.place.is_empty());
    let v = one_node("ready", unknown(a, since, "end"));
    idle(&run_system(&v, &j, NOW));
    // The evaluation that ends it does so also on a server whose clock is behind.
    let end = since + LOST_AFTER;
    let e = waiting("end", "max-disconnect-timeout", end);
    let r = run_system_as(&v, &j, &e, end - S);
    assert_eq!(stops(&r), [("a", StopReason::Lost)]);
    idle(&run_system(&v, &j, end - S));
}

// req: SCH-001 (recorded, `sysbatch-plain`, `sysbatch-waits`: nothing happens)
#[test]
fn a_sysbatch_job_runs_on() {
    for lost_after in [true, false] {
        let j = of_type("sysbatch", lost_after);
        for status in ["disconnected", "initializing", "ready"] {
            idle(&run_system(&one_node(status, alloc("a", &j, "n")), &j, NOW));
        }
    }
}
