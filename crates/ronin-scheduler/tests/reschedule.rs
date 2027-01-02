//! The reschedule policy (SCH-001: reschedule with delayed follow-ups).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::time::Duration;

use indexmap::IndexMap;
use ronin_scheduler::reschedule::{DelayFunction, Policy, Reschedule, decide};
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

fn delay_after(p: &Policy, n: usize) -> Duration {
    // n earlier events, failure at NOW, so the decision is due at NOW + delay.
    let events: Vec<i64> = (0..n)
        .map(|i| NOW - 1000 * S + i64::try_from(i).unwrap())
        .collect();
    match decide(&failed(NOW, &events), p, NOW) {
        Reschedule::Later(at) => Duration::from_nanos(u64::try_from(at - NOW).unwrap()),
        other => panic!("{other:?}"),
    }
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
    // Negative durations read as zero; unknown functions as constant.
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
    assert_eq!(odd.delay, Duration::ZERO);
    assert_eq!(odd.function, DelayFunction::Constant);
}

// req: SCH-001 (delay functions: constant, exponential, fibonacci, max_delay)
#[test]
fn delays_grow_per_function() {
    let constant = policy("constant", 5, 3600);
    for n in 0..4 {
        assert_eq!(delay_after(&constant, n), Duration::from_secs(5));
    }
    let exp = policy("exponential", 30, 3600);
    let got: Vec<u64> = (0..9).map(|n| delay_after(&exp, n).as_secs()).collect();
    assert_eq!(got, [30, 60, 120, 240, 480, 960, 1920, 3600, 3600]);
    // Many events do not overflow.
    assert_eq!(delay_after(&exp, 200), Duration::from_secs(3600));
    let fib = policy("fibonacci", 5, 30);
    let got: Vec<u64> = (0..8).map(|n| delay_after(&fib, n).as_secs()).collect();
    assert_eq!(got, [5, 5, 10, 15, 25, 30, 30, 30]);
    assert_eq!(delay_after(&fib, 200), Duration::from_secs(30));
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

// req: SCH-001 (-force-reschedule and alloc stop place at once)
#[test]
fn force_reschedule_skips_delay_and_limit() {
    let p = Policy {
        attempts: 1,
        interval: Duration::from_secs(600),
        delay: Duration::from_secs(300),
        function: DelayFunction::Constant,
        max_delay: Duration::ZERO,
        unlimited: false,
    };
    let mut a = failed(NOW, &[NOW - S]);
    assert_eq!(decide(&a, &p, NOW), Reschedule::Never);
    a.desired_transition.force_reschedule = Some(true);
    assert_eq!(decide(&a, &p, NOW), Reschedule::Now);
    // `alloc stop` (transition reschedule) replaces at once, within limits.
    let mut b = failed(NOW, &[]);
    b.client_status = "running".into();
    b.desired_transition.reschedule = Some(true);
    assert_eq!(decide(&b, &p, NOW), Reschedule::Now);
}
