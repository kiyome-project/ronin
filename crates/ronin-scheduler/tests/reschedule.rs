//! The reschedule policy (SCH-001: reschedule with delayed follow-ups).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::time::Duration;

use indexmap::IndexMap;
use ronin_scheduler::reschedule::{DelayFunction, Policy, Reschedule, decide, has_attempt};
use ronin_structs::go::GoTime;
use ronin_structs::{
    Allocation, RescheduleEvent, ReschedulePolicy, RescheduleTracker, TaskGroup, TaskState,
};

const S: i64 = 1_000_000_000;
const NOW: i64 = 1_000_000 * S;

fn group(policy: Option<ReschedulePolicy>) -> TaskGroup {
    TaskGroup {
        name: "g".into(),
        reschedule_policy: policy.map(Box::new),
        ..Default::default()
    }
}

fn policy(function: &str, delay_s: i64, max_s: i64) -> Policy {
    Policy::of(
        &group(Some(ReschedulePolicy {
            attempts: 0,
            unlimited: true,
            delay: delay_s * S,
            delay_function: function.into(),
            max_delay: max_s * S,
            interval: 0,
        })),
        "service",
    )
    .unwrap()
}

/// A failed allocation that failed at `failed_at` and was rescheduled at
/// the times in `events`.
fn failed(failed_at: i64, events: &[i64]) -> Allocation {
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
    Allocation {
        client_status: "failed".into(),
        desired_status: "run".into(),
        modify_time: 1,
        task_states: Some(states),
        reschedule_tracker: (!events.is_empty()).then(|| {
            Box::new(RescheduleTracker {
                events: Some(
                    events
                        .iter()
                        .map(|t| RescheduleEvent {
                            reschedule_time: *t,
                            ..Default::default()
                        })
                        .collect(),
                ),
                ..Default::default()
            })
        }),
        ..Default::default()
    }
}

/// The same with events that have these delays (in seconds).
fn delayed(delays: &[i64]) -> Allocation {
    let mut a = failed(NOW, &vec![NOW - S; delays.len()]);
    if let Some(t) = a.reschedule_tracker.as_mut() {
        for (e, delay) in t.events.iter_mut().flatten().zip(delays) {
            e.delay = delay * S;
        }
    }
    a
}

/// The delays (in seconds) before the first `n` replacements, each of which takes
/// over the events of the one before.
fn delays(p: &Policy, n: usize) -> Vec<i64> {
    let mut a = failed(NOW, &[]);
    let mut out = Vec::new();
    for _ in 0..n {
        let delay = i64::try_from(p.delay_of(&a).as_secs()).unwrap();
        out.push(delay);
        let mut events = p.events_of(&a, NOW);
        events.push(RescheduleEvent {
            reschedule_time: NOW,
            delay: delay * S,
            ..Default::default()
        });
        a.reschedule_tracker = Some(Box::new(RescheduleTracker {
            events: Some(events),
            ..Default::default()
        }));
    }
    out
}

// req: SCH-001 (documented reschedule defaults per job type)
#[test]
fn defaults_follow_the_job_type() {
    let service = Policy::of(&group(None), "service").unwrap();
    assert_eq!(
        service,
        Policy {
            attempts: 0,
            interval: Duration::ZERO,
            delay: Duration::from_secs(30),
            function: DelayFunction::Exponential,
            max_delay: Duration::from_secs(3600),
            unlimited: true,
        }
    );
    assert_eq!(Policy::of(&group(None), "").unwrap(), service);
    let batch = Policy::of(&group(None), "batch").unwrap();
    assert_eq!(
        batch,
        Policy {
            attempts: 1,
            interval: Duration::from_hours(24),
            delay: Duration::from_secs(5),
            function: DelayFunction::Constant,
            max_delay: Duration::from_secs(3600),
            unlimited: false,
        }
    );
    // A group's own block wins over the default.
    let own = Policy::of(
        &group(Some(ReschedulePolicy {
            attempts: 3,
            interval: 600 * S,
            delay: 10 * S,
            delay_function: "fibonacci".into(),
            max_delay: 100 * S,
            unlimited: false,
        })),
        "batch",
    )
    .unwrap();
    assert_eq!(own.attempts, 3);
    assert_eq!(own.interval, Duration::from_secs(600));
    assert_eq!(own.function, DelayFunction::Fibonacci);
    assert_eq!(own.max_delay, Duration::from_secs(100));
}

// req: SCH-001 (system jobs and disabled policies do not reschedule)
#[test]
fn system_and_disabled_never_reschedule() {
    assert_eq!(Policy::of(&group(None), "system"), None);
    assert_eq!(Policy::of(&group(None), "sysbatch"), None);
    let disabled = group(Some(ReschedulePolicy {
        attempts: 0,
        unlimited: false,
        ..Default::default()
    }));
    assert_eq!(Policy::of(&disabled, "service"), None);
    // Negative durations read as zero, and so as the least; unknown functions as constant.
    let odd = Policy::of(
        &group(Some(ReschedulePolicy {
            attempts: 1,
            delay: -5,
            delay_function: "linear".into(),
            ..Default::default()
        })),
        "service",
    )
    .unwrap();
    assert_eq!(odd.delay, Duration::from_secs(1));
    assert_eq!(odd.function, DelayFunction::Constant);
}

// req: SCH-001 (delay functions: constant, exponential, fibonacci, max_delay)
#[test]
fn delays_grow_per_function() {
    assert_eq!(delays(&policy("constant", 5, 3600), 4), [5; 4]);
    let exp = policy("exponential", 30, 3600);
    let grown = [30, 60, 120, 240, 480, 960, 1920, 3600, 3600];
    assert_eq!(delays(&exp, 9), grown);
    let fib = policy("fibonacci", 5, 30);
    assert_eq!(delays(&fib, 8), [5, 5, 10, 15, 25, 30, 30, 30]);
    // The largest delay there can be does not overflow.
    let max = policy("exponential", 1, i64::MAX / S);
    let last = delayed(&[i64::MAX / S - 1]);
    assert_eq!(max.delay_of(&last), max.max_delay);
}

// req: SCH-001 (a stored delay below 1 s, which no job may have any more, counts as 1 s;
// with attempts and a shorter interval, or none, the job is never rescheduled)
#[test]
fn a_stored_delay_is_at_least_a_second() {
    assert_eq!(delays(&policy("exponential", 0, 5), 5), [1, 2, 4, 5, 5]);
    assert_eq!(delays(&policy("fibonacci", 0, 5), 5), [1, 1, 2, 3, 5]);
    assert_eq!(delays(&policy("constant", 0, 0), 2), [1, 1]);
    for (delay, interval, want) in [
        (0, 0, Reschedule::Never),
        (S, 0, Reschedule::Never),
        (0, S / 2, Reschedule::Never),
        (S, S / 2, Reschedule::Never),
        (0, S, Reschedule::Now),
    ] {
        let limited = ReschedulePolicy {
            attempts: 3,
            delay,
            interval,
            delay_function: "constant".into(),
            ..Default::default()
        };
        let p = Policy::of(&group(Some(limited)), "service").unwrap();
        let got = decide(&failed(NOW, &[]), &p, NOW);
        assert_eq!(got, want, "{delay} in {interval}");
    }
}

// req: SCH-001 (the delay comes from those of the last events, not from their
// number, as recorded: runs `exponential-drops` and `fibonacci-drops`)
#[test]
fn a_delay_follows_from_the_last_ones() {
    let secs = |p: &Policy, events: &[i64]| p.delay_of(&delayed(events)).as_secs();
    let exp = policy("exponential", 2, 3600);
    assert_eq!(secs(&exp, &[8, 16]), 32);
    assert_eq!(secs(&exp, &[16]), 32);
    let fib = policy("fibonacci", 3, 3600);
    assert_eq!(secs(&fib, &[9, 15]), 24);
    assert_eq!(secs(&fib, &[3, 3]), 6);
    // With one event left, and after one that started again.
    assert_eq!(secs(&fib, &[24]), 3);
    assert_eq!(secs(&fib, &[24, 3]), 3);
    // The policy may have changed since.
    assert_eq!(secs(&exp, &[0]), 2);
}

// req: SCH-001 (delays start again after one that ran for `max_delay`, as recorded:
// runs `capped`, `capped-6` and `capped-10`)
#[test]
fn delays_start_again_after_a_long_run() {
    let ran = |last: i64, secs: i64| {
        let mut a = delayed(&[4, last]);
        for s in a.task_states.iter_mut().flat_map(|m| m.values_mut()) {
            let s = s.as_mut().unwrap();
            s.started_at = GoTime::from_unix(NOW / S - secs, 0);
        }
        a
    };
    let p = policy("exponential", 1, 8);
    let secs = |a: &Allocation| p.delay_of(a).as_secs();
    assert_eq!(secs(&ran(8, 10)), 1);
    assert_eq!(secs(&ran(8, 8)), 1);
    assert_eq!(secs(&ran(8, 6)), 8);
    // The delay was not the longest yet.
    assert_eq!(secs(&ran(4, 10)), 8);
    // Nobody knows how long it ran.
    assert_eq!(secs(&delayed(&[4, 8])), 8);
    // From the first start to the last end of its tasks.
    let mut two = ran(8, 6);
    let task = TaskState {
        started_at: GoTime::from_unix(NOW / S - 10, 0),
        finished_at: GoTime::from_unix(NOW / S - 5, 0),
        ..Default::default()
    };
    let states = two.task_states.as_mut().unwrap();
    states.insert("first".into(), Some(task));
    assert_eq!(secs(&two), 1);
    // Fibonacci takes `delay` twice again: 1, 1, 2, 3.
    let fib = policy("fibonacci", 1, 8);
    assert_eq!(fib.delay_of(&ran(8, 10)).as_secs(), 1);
    assert_eq!(fib.delay_of(&delayed(&[8, 1])).as_secs(), 1);
    assert_eq!(fib.delay_of(&delayed(&[8, 1, 1])).as_secs(), 2);
    assert_eq!(fib.delay_of(&delayed(&[8, 1, 1, 2])).as_secs(), 3);
}

// req: SCH-001 (a tracker has 6 events, or with `attempts` those of the interval,
// as recorded: runs `constant`, `spaced` and `counted`)
#[test]
fn a_replacement_takes_over_the_last_events() {
    let times = |p: &Policy, a: &Allocation| -> Vec<i64> {
        let events = p.events_of(a, NOW);
        events
            .iter()
            .map(|e| (NOW - e.reschedule_time) / S)
            .collect()
    };
    let p = policy("constant", 5, 3600);
    let seven = [700, 600, 500, 400, 300, 200, 100].map(|ago| NOW - ago * S);
    // With its own one it has 6.
    assert_eq!(times(&p, &failed(NOW, &seven)), [500, 400, 300, 200, 100]);
    assert_eq!(times(&p, &failed(NOW, &seven[5..])), [200, 100]);
    assert_eq!(times(&p, &failed(NOW, &[])), [0; 0]);
    let counted = Policy {
        attempts: 9,
        interval: Duration::from_secs(700),
        unlimited: false,
        ..p
    };
    let recent = [600, 500, 400, 300, 200, 100];
    assert_eq!(times(&counted, &failed(NOW, &seven)), recent);
}

// req: SCH-001 (with `attempts`, a delay longer than the interval ends it, as
// recorded; that an equal one does not is ronin's own)
#[test]
fn a_delay_longer_than_the_interval_never_comes() {
    let limited = |interval, unlimited| Policy {
        attempts: 3,
        interval: Duration::from_secs(interval),
        unlimited,
        ..policy("constant", 30, 3600)
    };
    let later = Reschedule::Later(NOW + 30 * S);
    let a = failed(NOW, &[]);
    assert_eq!(decide(&a, &limited(29, false), NOW), Reschedule::Never);
    assert_eq!(decide(&a, &limited(30, false), NOW), later);
    assert_eq!(decide(&a, &limited(29, true), NOW), later);
}

// req: SCH-001 (attempts count only inside the interval)
#[test]
fn attempts_count_only_inside_the_interval() {
    let p = Policy {
        attempts: 2,
        interval: Duration::from_secs(600),
        delay: Duration::ZERO,
        function: DelayFunction::Constant,
        max_delay: Duration::ZERO,
        unlimited: false,
    };
    // Two attempts inside the last 10 minutes: no more.
    let a = failed(NOW, &[NOW - 100 * S, NOW - 200 * S]);
    assert_eq!(decide(&a, &p, NOW), Reschedule::Never);
    // One of them before the interval: one attempt left.
    let b = failed(NOW, &[NOW - 700 * S, NOW - 200 * S]);
    assert_eq!(decide(&b, &p, NOW), Reschedule::Now);
    // Exactly at the interval's start no longer counts.
    let c = failed(NOW, &[NOW - 600 * S, NOW - 200 * S]);
    assert_eq!(decide(&c, &p, NOW), Reschedule::Now);
}

// req: SCH-001 (unlimited ignores attempts)
#[test]
fn unlimited_ignores_attempts() {
    let p = Policy {
        attempts: 1,
        interval: Duration::from_secs(600),
        delay: Duration::ZERO,
        function: DelayFunction::Constant,
        max_delay: Duration::ZERO,
        unlimited: true,
    };
    let a = failed(NOW, &[NOW - 1, NOW - 2, NOW - 3]);
    assert_eq!(decide(&a, &p, NOW), Reschedule::Now);
}

// req: SCH-001 (the last second of a delay is not waited for, as recorded)
#[test]
fn a_delay_of_one_second_is_none() {
    let a = failed(NOW, &[]);
    assert_eq!(decide(&a, &policy("constant", 1, 8), NOW), Reschedule::Now);
    let two = decide(&a, &policy("constant", 2, 8), NOW);
    assert_eq!(two, Reschedule::Later(NOW + 2 * S));
}

// req: SCH-001 (due reschedules happen now, others get a follow-up time)
#[test]
fn due_reschedules_are_now_and_others_later() {
    let p = policy("constant", 30, 3600);
    // Failed 10s ago: due in 20s.
    assert_eq!(
        decide(&failed(NOW - 10 * S, &[]), &p, NOW),
        Reschedule::Later(NOW + 20 * S)
    );
    // Failed exactly 30s ago: due now.
    assert_eq!(decide(&failed(NOW - 30 * S, &[]), &p, NOW), Reschedule::Now);
    // Failed a minute ago: overdue.
    assert_eq!(decide(&failed(NOW - 60 * S, &[]), &p, NOW), Reschedule::Now);
    // The latest task finish is the failure time.
    let mut two = failed(NOW - 60 * S, &[]);
    two.task_states.as_mut().unwrap().insert(
        "u".into(),
        Some(TaskState {
            finished_at: GoTime::from_unix((NOW - 10 * S) / S, 0),
            ..Default::default()
        }),
    );
    two.task_states.as_mut().unwrap().insert("v".into(), None);
    assert_eq!(decide(&two, &p, NOW), Reschedule::Later(NOW + 20 * S));
    // No finished task: the allocation's modify time.
    let mut none = failed(NOW, &[]);
    none.task_states = None;
    none.modify_time = NOW - 10 * S;
    assert_eq!(decide(&none, &p, NOW), Reschedule::Later(NOW + 20 * S));
    let mut unfinished = failed(NOW, &[]);
    unfinished.task_states.as_mut().unwrap()["t"] = Some(TaskState::default());
    unfinished.modify_time = NOW - 40 * S;
    assert_eq!(decide(&unfinished, &p, NOW), Reschedule::Now);
}

// req: SCH-001 (-force-reschedule places at once; the mark of the deployment
// watcher and `alloc stop` change nothing for one that failed, as recorded)
#[test]
fn only_force_reschedule_skips_delay_and_limit() {
    let p = Policy {
        attempts: 1,
        interval: Duration::from_secs(600),
        unlimited: false,
        ..policy("constant", 300, 3600)
    };
    let mut used = failed(NOW, &[NOW - S]);
    let mut first = failed(NOW, &[]);
    for a in [&mut used, &mut first] {
        a.desired_transition.reschedule = Some(true);
        a.desired_transition.migrate = Some(true);
    }
    assert_eq!(decide(&used, &p, NOW), Reschedule::Never);
    let later = Reschedule::Later(NOW + 300 * S);
    assert_eq!(decide(&first, &p, NOW), later);
    first.desired_transition.force_reschedule = Some(false);
    assert_eq!(decide(&first, &p, NOW), later);
    for a in [&mut used, &mut first] {
        a.desired_transition.force_reschedule = Some(true);
        assert_eq!(decide(a, &p, NOW), Reschedule::Now);
    }
}

// req: SCH-001, RFT-002 (what the apply of a client's report asks: whether an attempt is
// left or -force-reschedule needs none; not how long the delay is)
#[test]
fn a_report_asks_for_the_attempts_only() {
    let p = Policy {
        attempts: 1,
        interval: Duration::from_secs(600),
        unlimited: false,
        ..policy("constant", 900, 3600)
    };
    let first = failed(NOW, &[]);
    assert!(has_attempt(&first, &p, NOW));
    assert_eq!(decide(&first, &p, NOW), Reschedule::Never);
    let mut used = failed(NOW, &[NOW - S]);
    assert!(!has_attempt(&used, &p, NOW));
    used.desired_transition.force_reschedule = Some(true);
    assert!(has_attempt(&used, &p, NOW));
}
