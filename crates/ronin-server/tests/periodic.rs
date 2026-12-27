//! The periodic dispatcher: cron specs, time zones and DST, overlap,
//! forced launches (spec 05 §3, on a fake clock).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::sync::Arc;
use std::time::Duration;

use jiff::Timestamp;
use kiyome_core::{Clock, Env};
use kiyome_testkit::{FakeClock, SeededRng, SeqIdGen};
use ronin_server::dispatch::{MAX_CHILDREN, room_within};
use ronin_server::leader::WALL_CLOCK_RECHECK;
use ronin_server::{ForceError, Leader, LeaderConfig, PeriodicDispatcher, Schedule, ScheduleError};
use ronin_state::{Snapshot, StateStore};
use ronin_structs::{Job, JobChildrenSummary, JobSummary, ParameterizedJobConfig, PeriodicConfig};

fn ts(s: &str) -> Timestamp {
    s.parse().unwrap()
}

fn cron(spec: &str) -> PeriodicConfig {
    PeriodicConfig {
        enabled: true,
        spec: spec.into(),
        spec_type: "cron".into(),
        ..Default::default()
    }
}

fn schedule(config: &PeriodicConfig) -> Schedule {
    Schedule::parse(config).unwrap()
}

/// The next `n` launches after `from`.
fn launches(s: &Schedule, from: &str, n: usize) -> Vec<String> {
    let mut at = ts(from);
    (0..n)
        .map(|_| {
            at = s.next_after(at).unwrap();
            at.to_string()
        })
        .collect()
}

// req: spec 05 §3 (periodic: cron)
#[test]
fn specs_parse_or_say_why_not() {
    let err = |c: PeriodicConfig| Schedule::parse(&c).unwrap_err();
    assert_eq!(err(cron("")), ScheduleError::NoSpec);
    assert_eq!(
        err(PeriodicConfig {
            specs: Some(vec![]),
            ..cron("")
        }),
        ScheduleError::NoSpec
    );
    assert_eq!(
        err(PeriodicConfig {
            spec_type: "test".into(),
            ..cron("@daily")
        }),
        ScheduleError::SpecType("test".into())
    );
    assert!(matches!(
        err(cron("not a cron")),
        ScheduleError::Cron { spec, .. } if spec == "not a cron"
    ));
    assert!(matches!(
        err(PeriodicConfig {
            specs: Some(vec!["@daily".into(), "61 * * * *".into()]),
            ..cron("")
        }),
        ScheduleError::Cron { spec, .. } if spec == "61 * * * *"
    ));
    assert_eq!(
        err(PeriodicConfig {
            time_zone: "Mars/Olympus".into(),
            ..cron("@daily")
        }),
        ScheduleError::TimeZone("Mars/Olympus".into())
    );
    // An empty spec type means cron.
    Schedule::parse(&PeriodicConfig {
        spec_type: String::new(),
        ..cron("@daily")
    })
    .unwrap();
}

// req: spec 05 §3 (periodic: cron)
#[test]
fn five_and_six_field_and_predefined_specs_run_in_utc_by_default() {
    let from = "2026-01-01T00:00:00Z";
    assert_eq!(
        launches(&schedule(&cron("30 3 * * *")), from, 2),
        ["2026-01-01T03:30:00Z", "2026-01-02T03:30:00Z"]
    );
    assert_eq!(
        launches(&schedule(&cron("*/15 * * * * *")), from, 3),
        [
            "2026-01-01T00:00:15Z",
            "2026-01-01T00:00:30Z",
            "2026-01-01T00:00:45Z"
        ]
    );
    assert_eq!(
        launches(&schedule(&cron("@daily")), from, 1),
        ["2026-01-02T00:00:00Z"]
    );
    // Strictly after: a launch exactly at `from` is not next.
    assert_eq!(
        launches(&schedule(&cron("0 0 * * *")), from, 1),
        ["2026-01-02T00:00:00Z"]
    );
}

// req: spec 05 §3 (periodic: crons)
#[test]
fn several_specs_launch_at_the_earliest_match_and_specs_win_over_spec() {
    let s = schedule(&PeriodicConfig {
        specs: Some(vec!["0 10 * * *".into(), "0 4 * * *".into()]),
        ..cron("@yearly")
    });
    assert_eq!(
        launches(&s, "2026-01-01T00:00:00Z", 3),
        [
            "2026-01-01T04:00:00Z",
            "2026-01-01T10:00:00Z",
            "2026-01-02T04:00:00Z"
        ]
    );
}

fn new_york(spec: &str) -> Schedule {
    schedule(&PeriodicConfig {
        time_zone: "America/New_York".into(),
        ..cron(spec)
    })
}

// req: spec 05 §3 (periodic: time_zone)
#[test]
fn specs_follow_the_time_zone() {
    // 03:00 EST is 08:00 UTC; 03:00 EDT is 07:00 UTC.
    assert_eq!(
        launches(&new_york("0 3 * * *"), "2026-01-01T00:00:00Z", 1),
        ["2026-01-01T08:00:00Z"]
    );
    assert_eq!(
        launches(&new_york("0 3 * * *"), "2026-06-01T00:00:00Z", 1),
        ["2026-06-01T07:00:00Z"]
    );
}

// req: spec 05 §3 (periodic: DST skips the skipped hour)
#[test]
fn springing_forward_skips_times_in_the_skipped_hour() {
    // 2026-03-08 02:00 EST jumps to 03:00 EDT: 02:30 does not exist.
    assert_eq!(
        launches(&new_york("30 2 * * *"), "2026-03-07T12:00:00Z", 2),
        [
            "2026-03-09T06:30:00Z", // Mar 9 02:30 EDT; Mar 8 is skipped
            "2026-03-10T06:30:00Z",
        ]
    );
    // Every half hour: 01:30 EST is followed by 03:00 EDT.
    assert_eq!(
        launches(&new_york("*/30 * * * *"), "2026-03-08T06:00:00Z", 2),
        ["2026-03-08T06:30:00Z", "2026-03-08T07:00:00Z"]
    );
}

// req: spec 05 §3 (periodic: DST runs the repeated hour twice)
#[test]
fn falling_back_runs_times_in_the_repeated_hour_twice() {
    // 2026-11-01 02:00 EDT falls back to 01:00 EST: 01:30 happens twice.
    assert_eq!(
        launches(&new_york("30 1 * * *"), "2026-11-01T04:00:00Z", 3),
        [
            "2026-11-01T05:30:00Z", // 01:30 EDT
            "2026-11-01T06:30:00Z", // 01:30 EST
            "2026-11-02T06:30:00Z",
        ]
    );
    assert_eq!(
        launches(&new_york("*/30 * * * *"), "2026-11-01T04:45:00Z", 5),
        [
            "2026-11-01T05:00:00Z", // 01:00 EDT
            "2026-11-01T05:30:00Z", // 01:30 EDT
            "2026-11-01T06:00:00Z", // 01:00 EST
            "2026-11-01T06:30:00Z", // 01:30 EST
            "2026-11-01T07:00:00Z", // 02:00 EST
        ]
    );
}

// req: spec 05 §3 (periodic: cron)
#[test]
fn a_spec_that_never_matches_has_no_next_launch() {
    assert_eq!(
        schedule(&cron("0 0 30 2 *")).next_after(ts("2026-01-01T00:00:00Z")),
        None
    );
}

// --- the dispatcher ---

fn job(id: &str, periodic: Option<PeriodicConfig>) -> Job {
    Job {
        id: id.into(),
        name: id.into(),
        namespace: "default".into(),
        r#type: "batch".into(),
        priority: 50,
        status: "running".into(),
        create_index: 4,
        modify_index: 5,
        job_modify_index: 5,
        version: 2,
        periodic: periodic.map(Box::new),
        ..Default::default()
    }
}

/// Launches every hour on the hour.
fn hourly(id: &str) -> Job {
    job(id, Some(cron("0 * * * *")))
}

fn child(parent: &str, at: &str, status: &str) -> Job {
    Job {
        id: format!("{parent}/periodic-{}", ts(at).as_second()),
        parent_id: parent.into(),
        status: status.into(),
        ..job("x", None)
    }
}

fn state(jobs: Vec<Job>) -> Snapshot {
    let mut store = StateStore::new();
    let mut txn = store.txn(10).unwrap();
    for j in jobs {
        txn.upsert_job(j);
    }
    txn.commit()
}

fn dispatcher() -> (PeriodicDispatcher, FakeClock) {
    let clock = FakeClock::default(); // 2026-01-01T00:00:00Z
    let mut d = PeriodicDispatcher::new(Arc::new(clock.clone()));
    d.set_enabled(true);
    (d, clock)
}

fn ids(d: &mut PeriodicDispatcher) -> Vec<String> {
    d.take().into_iter().map(|l| l.child.id.clone()).collect()
}

// req: spec 05 §3 (periodic: disabled outside leadership)
#[test]
fn a_disabled_dispatcher_tracks_and_launches_nothing() {
    let (mut d, clock) = dispatcher();
    d.set_enabled(false);
    assert!(!d.enabled());
    d.upsert(Arc::new(hourly("p")));
    assert_eq!(d.tracked(), 0);
    clock.advance(Duration::from_secs(3600));
    d.tick(&state(vec![]));
    assert_eq!(d.take(), [] as [ronin_server::Launch; 0]);
    assert_eq!(
        d.force(&state(vec![hourly("p")]), "default", "p"),
        Err(ForceError::NotLeader)
    );

    // Disabling drops what was tracked and collected.
    d.set_enabled(true);
    d.upsert(Arc::new(hourly("p")));
    d.force(&state(vec![hourly("p")]), "default", "p").unwrap();
    d.set_enabled(false);
    assert_eq!(d.tracked(), 0);
    assert_eq!(d.take(), [] as [ronin_server::Launch; 0]);
    assert_eq!(d.next_deadline(), None);
}

// req: spec 05 §3 (periodic: which jobs launch)
#[test]
fn only_enabled_running_batch_parents_with_a_valid_spec_are_tracked() {
    let (mut d, _) = dispatcher();
    let untracked = [
        job("plain", None),
        Job {
            r#type: "service".into(),
            ..hourly("service")
        },
        job(
            "disabled",
            Some(PeriodicConfig {
                enabled: false,
                ..cron("0 * * * *")
            }),
        ),
        Job {
            stop: true,
            ..hourly("stopped")
        },
        Job {
            parent_id: "p".into(),
            ..hourly("p/periodic-1")
        },
        Job {
            parameterized_job: Some(Box::new(ParameterizedJobConfig::default())),
            ..hourly("parameterized")
        },
        job("bad", Some(cron("nope"))),
    ];
    for j in untracked {
        let id = j.id.clone();
        d.upsert(Arc::new(j));
        assert_eq!(d.tracked(), 0, "{id}");
    }
    d.upsert(Arc::new(hourly("batch")));
    d.upsert(Arc::new(Job {
        r#type: "sysbatch".into(),
        ..hourly("sysbatch")
    }));
    assert_eq!(d.tracked(), 2);
    assert_eq!(
        d.next_launch("default", "batch"),
        Some(ts("2026-01-01T01:00:00Z"))
    );
    assert_eq!(d.next_launch("default", "plain"), None);

    // Updated to something that does not launch: no longer tracked.
    d.upsert(Arc::new(Job {
        stop: true,
        ..hourly("batch")
    }));
    assert_eq!(d.tracked(), 1);
    d.remove("default", "sysbatch");
    assert_eq!(d.tracked(), 0);
    assert_eq!(d.next_deadline(), None);
}

// req: spec 05 §3 (periodic: launches)
#[test]
fn a_due_job_launches_a_child_derived_from_it() {
    let (mut d, clock) = dispatcher();
    let parent = hourly("report");
    d.upsert(Arc::new(parent.clone()));
    // The wall clock is read again after a minute at the latest.
    assert_eq!(
        d.next_deadline(),
        Some(clock.monotonic() + WALL_CLOCK_RECHECK)
    );
    clock.advance(Duration::from_secs(3570));
    assert_eq!(
        d.next_deadline(),
        Some(clock.monotonic() + Duration::from_secs(30))
    );

    clock.advance(Duration::from_secs(29));
    d.tick(&state(vec![]));
    assert_eq!(d.take(), [] as [ronin_server::Launch; 0]);

    clock.advance(Duration::from_secs(1));
    // Due: now.
    assert_eq!(d.next_deadline(), Some(clock.monotonic()));
    d.tick(&state(vec![]));
    let launched = d.take();
    assert_eq!(launched.len(), 1);
    let l = &launched[0];
    assert_eq!(l.launch_time, ts("2026-01-01T01:00:00Z"));
    assert!(!l.forced);
    let id = format!("report/periodic-{}", ts("2026-01-01T01:00:00Z").as_second());
    assert_eq!(
        *l.child,
        Job {
            id: id.clone(),
            name: id,
            parent_id: "report".into(),
            periodic: None,
            status: "pending".into(),
            create_index: 0,
            modify_index: 0,
            job_modify_index: 0,
            version: 0,
            ..parent
        }
    );
    assert_eq!(
        d.next_launch("default", "report"),
        Some(ts("2026-01-01T02:00:00Z"))
    );
}

// req: spec 05 §3 (periodic: launches)
#[test]
fn missed_launches_are_not_caught_up() {
    let (mut d, clock) = dispatcher();
    d.upsert(Arc::new(hourly("report")));
    // The leader was busy for three and a half hours.
    clock.advance(Duration::from_mins(210));
    d.tick(&state(vec![]));
    let launched = d.take();
    assert_eq!(launched.len(), 1);
    assert_eq!(launched[0].launch_time, ts("2026-01-01T01:00:00Z"));
    assert_eq!(
        d.next_launch("default", "report"),
        Some(ts("2026-01-01T04:00:00Z"))
    );
}

// req: spec 05 §3 (periodic: prohibit_overlap)
#[test]
fn prohibit_overlap_skips_a_launch_while_a_child_is_not_dead() {
    let no_overlap = || {
        job(
            "report",
            Some(PeriodicConfig {
                prohibit_overlap: true,
                ..cron("0 * * * *")
            }),
        )
    };
    let earlier = "2025-12-31T23:00:00Z";
    for (name, parent, children, launches) in [
        (
            "running",
            no_overlap(),
            vec![child("report", earlier, "running")],
            0,
        ),
        (
            "pending",
            no_overlap(),
            vec![child("report", earlier, "pending")],
            0,
        ),
        (
            "dead",
            no_overlap(),
            vec![child("report", earlier, "dead")],
            1,
        ),
        (
            "another parent's",
            no_overlap(),
            vec![Job {
                parent_id: "other".into(),
                ..child("report", earlier, "running")
            }],
            1,
        ),
        (
            "overlap allowed",
            hourly("report"),
            vec![child("report", earlier, "running")],
            1,
        ),
    ] {
        let (mut d, clock) = dispatcher();
        d.upsert(Arc::new(parent.clone()));
        clock.advance(Duration::from_secs(3600));
        let mut jobs = children;
        jobs.push(parent);
        d.tick(&state(jobs));
        assert_eq!(d.take().len(), launches, "{name}");
        // Skipped, not delayed: the next launch is the next hour.
        assert_eq!(
            d.next_launch("default", "report"),
            Some(ts("2026-01-01T02:00:00Z")),
            "{name}"
        );
    }
}

// req: spec 05 §3 (periodic: launches)
#[test]
fn removed_or_rescheduled_jobs_launch_once_at_their_new_time() {
    let (mut d, clock) = dispatcher();
    d.upsert(Arc::new(hourly("a")));
    d.upsert(Arc::new(hourly("b")));
    d.remove("default", "b");
    d.remove("default", "never-tracked");
    // Re-registered with another spec: only the new time counts.
    d.upsert(Arc::new(job("a", Some(cron("30 * * * *")))));
    clock.advance(Duration::from_secs(3600));
    d.tick(&state(vec![]));
    assert_eq!(
        ids(&mut d),
        [format!(
            "a/periodic-{}",
            ts("2026-01-01T00:30:00Z").as_second()
        )]
    );
}

// req: spec 05 §3 (periodic: force launch)
#[test]
fn force_launches_now_even_when_it_overlaps() {
    let (mut d, clock) = dispatcher();
    clock.advance(Duration::from_millis(1500));
    let parent = job(
        "report",
        Some(PeriodicConfig {
            prohibit_overlap: true,
            ..cron("0 * * * *")
        }),
    );
    let s = state(vec![
        parent,
        child("report", "2025-12-31T23:00:00Z", "running"),
    ]);
    let launch = d.force(&s, "default", "report").unwrap();
    assert_eq!(
        launch.child.id,
        format!("report/periodic-{}", clock.now().as_second())
    );
    assert!(launch.forced);
    assert_eq!(launch.launch_time, clock.now());
    assert_eq!(
        d.take(),
        [] as [ronin_server::Launch; 0],
        "the caller writes it"
    );
}

// req: spec 05 §3 (periodic: a forced launch is returned, not queued; it
// still counts as on its way)
#[test]
fn a_forced_launch_is_not_queued() {
    let (mut d, _) = dispatcher();
    let s = state(vec![hourly("p")]);
    let launch = d.force(&s, "default", "p").unwrap();
    assert_eq!(launch.child.parent_id, "p");
    assert_eq!(d.take(), [] as [ronin_server::Launch; 0]);
    assert!(matches!(
        d.force(&s, "default", "p"),
        Err(ForceError::Exists(id)) if id == launch.child.id
    ));
}

// req: spec 05 §3 (periodic: force launch)
#[test]
fn force_refuses_what_cannot_launch() {
    let (mut d, _) = dispatcher();
    let s = state(vec![
        job("plain", None),
        job(
            "disabled",
            Some(PeriodicConfig {
                enabled: false,
                ..cron("0 * * * *")
            }),
        ),
        Job {
            stop: true,
            ..hourly("stopped")
        },
        hourly("taken"),
        child("taken", "2026-01-01T00:00:00Z", "dead"),
        hourly("twice"),
    ]);
    let force = |d: &mut PeriodicDispatcher, id| d.force(&s, "default", id);
    assert_eq!(force(&mut d, "missing"), Err(ForceError::NotFound));
    assert_eq!(force(&mut d, "plain"), Err(ForceError::NotPeriodic));
    assert_eq!(force(&mut d, "disabled"), Err(ForceError::Disabled));
    assert_eq!(force(&mut d, "stopped"), Err(ForceError::Stopped));
    let taken = format!("taken/periodic-{}", ts("2026-01-01T00:00:00Z").as_second());
    assert_eq!(force(&mut d, "taken"), Err(ForceError::Exists(taken)));
    // Twice in the same second: the second would replace the first. The
    // same ID in another namespace is another job.
    force(&mut d, "twice").unwrap();
    // The whole state: both namespaces' jobs.
    let other = state(vec![
        hourly("twice"),
        Job {
            namespace: "other".into(),
            ..hourly("twice")
        },
    ]);
    d.force(&other, "other", "twice").unwrap();
    assert!(matches!(force(&mut d, "twice"), Err(ForceError::Exists(_))));
    assert_eq!(d.take().len(), 0, "forced launches are not queued");
}

// req: spec 05 §3 (periodic: launches)
#[test]
fn a_job_whose_spec_never_matches_is_tracked_but_never_due() {
    let (mut d, _) = dispatcher();
    d.upsert(Arc::new(job("never", Some(cron("0 0 30 2 *")))));
    assert_eq!(d.tracked(), 1);
    assert_eq!(d.next_launch("default", "never"), None);
    assert_eq!(d.next_deadline(), None);
    d.remove("default", "never");
    assert_eq!(d.tracked(), 0);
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

// req: spec 05 §3 (periodic: leader failover)
#[test]
fn the_leader_launches_periodic_jobs_while_it_leads() {
    let (mut l, clock) = leader();
    let s = state(vec![hourly("a"), job("plain", None)]);
    l.job_committed(hourly("ignored-follower"), 99);
    l.establish(&s);
    assert!(l.periodic().enabled());
    assert_eq!(l.periodic().tracked(), 1);
    assert_eq!(
        l.next_deadline(),
        Some(clock.monotonic() + WALL_CLOCK_RECHECK)
    );

    // Already in the established state: ignored. Later commits count.
    l.job_committed(hourly("old"), 10);
    l.job_committed(hourly("b"), 11);
    assert_eq!(l.periodic().tracked(), 2);
    // A removal already in the established state is ignored too.
    l.job_removed("default", "a", 10);
    assert_eq!(l.periodic().tracked(), 2);
    l.job_removed("default", "a", 12);
    assert_eq!(l.periodic().tracked(), 1);

    clock.advance(Duration::from_secs(3600));
    l.tick_with(&s);
    let out = l.take_outbox();
    assert!(!out.is_empty());
    assert_eq!(out.launches.len(), 1);
    assert_eq!(out.launches[0].child.parent_id, "b");

    let launch = l.force_periodic(&s, "default", "a").unwrap();
    assert_eq!(launch.child.parent_id, "a");
    assert_eq!(l.take_outbox().launches.len(), 0, "the caller writes it");

    l.revoke();
    assert_eq!(l.periodic().tracked(), 0);
    assert_eq!(
        l.force_periodic(&s, "default", "a"),
        Err(ForceError::NotLeader)
    );
}

// --- property: the search agrees with brute force across DST ---

const ZONES: [&str; 6] = [
    "UTC",
    "America/New_York",
    "Europe/Berlin",
    "Australia/Lord_Howe", // 30-minute DST shift
    "Asia/Kathmandu",      // +05:45, no DST
    "Antarctica/Troll",    // two-hour DST shift
];
const SPECS: [&str; 6] = [
    "*/30 * * * *",
    "30 1 * * *",
    "30 2 * * *",
    "15 2,3 * * *",
    "*/7 * * * *",
    "0 3 * * 0,3",
];
/// 2026 DST transitions of the zones above (UTC).
const TRANSITIONS: [&str; 6] = [
    "2026-03-08T07:00:00Z",
    "2026-11-01T06:00:00Z",
    "2026-03-29T01:00:00Z",
    "2026-10-25T01:00:00Z",
    "2026-04-04T15:00:00Z",
    "2026-10-03T15:30:00Z",
];

proptest::proptest! {
    // req: spec 05 §3 (periodic: property tests across DST)
    #[test]
    fn the_next_launch_is_the_first_minute_whose_wall_clock_matches(
        zone in 0..ZONES.len(),
        spec in 0..SPECS.len(),
        near in 0..TRANSITIONS.len(),
        offset_min in -720i64..720,
    ) {
        let tz = jiff::tz::TimeZone::get(ZONES[zone]).unwrap();
        let s = schedule(&PeriodicConfig {
            time_zone: ZONES[zone].into(),
            ..cron(SPECS[spec])
        });
        let matcher = croner::parser::CronParser::new().parse(SPECS[spec]).unwrap();
        let matches = |t: Timestamp| {
            let wall = tz.to_datetime(t).to_zoned(jiff::tz::TimeZone::UTC).unwrap();
            matcher.is_time_matching(&wall).unwrap()
        };
        let mut after = ts(TRANSITIONS[near])
            .checked_add(jiff::SignedDuration::from_mins(offset_min))
            .unwrap();
        // A chain of launches, as the dispatcher makes them: each search
        // starts at a match, which is what a fold makes tricky.
        for _ in 0..3 {
            let next = s.next_after(after).unwrap();
            proptest::prop_assert!(next > after);
            proptest::prop_assert!(matches(next), "{next} does not match");
            // Every whole minute strictly between does not match.
            let mut t = after.round(jiff::Unit::Minute).unwrap();
            while t <= after {
                t = t.checked_add(jiff::SignedDuration::from_mins(1)).unwrap();
            }
            while t < next {
                proptest::prop_assert!(!matches(t), "{t} matches before {next}");
                t = t.checked_add(jiff::SignedDuration::from_mins(1)).unwrap();
            }
            after = next;
        }
    }
}

// req: spec 05 §3 (periodic: cron)
#[test]
fn a_sub_second_start_never_returns_a_time_at_or_before_it() {
    for zone in ["UTC", "America/New_York"] {
        let every_second = schedule(&PeriodicConfig {
            time_zone: zone.into(),
            ..cron("* * * * * *")
        });
        assert_eq!(
            every_second.next_after(ts("2026-01-01T09:59:59.5Z")),
            Some(ts("2026-01-01T10:00:00Z")),
            "{zone}"
        );
        let hourly = schedule(&PeriodicConfig {
            time_zone: zone.into(),
            ..cron("0 * * * *")
        });
        assert_eq!(
            hourly.next_after(ts("2026-01-01T10:00:00.5Z")),
            Some(ts("2026-01-01T11:00:00Z")),
            "{zone}"
        );
    }
}

// req: spec 05 §3 (periodic: launches)
#[test]
fn an_unchanged_schedule_keeps_a_launch_that_is_due() {
    let (mut d, clock) = dispatcher();
    d.upsert(Arc::new(hourly("report")));
    clock.advance(Duration::from_secs(3600));
    // Updated (not its schedule) just before the timer fired.
    d.upsert(Arc::new(Job {
        priority: 90,
        ..hourly("report")
    }));
    d.tick(&state(vec![]));
    let launched = d.take();
    assert_eq!(launched.len(), 1);
    assert_eq!(launched[0].child.priority, 90);
}

// req: spec 05 §3 (periodic: prohibit_overlap)
#[test]
fn a_launch_on_its_way_counts_as_running() {
    let (mut d, clock) = dispatcher();
    let parent = job(
        "report",
        Some(PeriodicConfig {
            prohibit_overlap: true,
            ..cron("* * * * *")
        }),
    );
    d.upsert(Arc::new(parent.clone()));
    clock.advance(Duration::from_secs(60));
    d.tick(&state(vec![parent.clone()]));
    let first = d.take();
    assert_eq!(first.len(), 1);

    // Not committed yet: the next minute is skipped.
    clock.advance(Duration::from_secs(60));
    d.tick(&state(vec![parent.clone()]));
    assert_eq!(d.take().len(), 0);

    // Committed and dead: the next minute launches.
    let done = Job {
        status: "dead".into(),
        ..(*first[0].child).clone()
    };
    clock.advance(Duration::from_secs(60));
    d.tick(&state(vec![parent.clone(), done]));
    assert_eq!(d.take().len(), 1);

    // A forced launch on its way counts too.
    let (mut d, clock) = dispatcher();
    d.upsert(Arc::new(parent.clone()));
    d.force(&state(vec![parent.clone()]), "default", "report")
        .unwrap();
    clock.advance(Duration::from_secs(60));
    d.tick(&state(vec![parent]));
    assert_eq!(d.take().len(), 0, "the tick skips while it is on its way");
}

// req: spec 05 §3 (periodic: force launch)
#[test]
fn a_launch_forced_in_the_same_second_is_not_launched_again() {
    let (mut d, clock) = dispatcher();
    let parent = hourly("report");
    d.upsert(Arc::new(parent.clone()));
    clock.advance(Duration::from_secs(3600));
    d.force(&state(vec![parent.clone()]), "default", "report")
        .unwrap();
    d.tick(&state(vec![parent.clone()]));
    assert_eq!(d.take().len(), 0, "not again by the tick");

    // Already committed: still not launched again.
    let (mut d, clock) = dispatcher();
    d.upsert(Arc::new(parent.clone()));
    clock.advance(Duration::from_secs(3600));
    let forced = child("report", "2026-01-01T01:00:00Z", "running");
    d.tick(&state(vec![parent, forced]));
    assert_eq!(d.take().len(), 0);
}

// req: spec 05 §3 (periodic: force launch)
#[test]
fn force_refuses_jobs_that_cannot_be_periodic_parents() {
    let (mut d, _) = dispatcher();
    let s = state(vec![
        Job {
            r#type: "service".into(),
            ..hourly("service")
        },
        Job {
            parameterized_job: Some(Box::new(ParameterizedJobConfig::default())),
            ..hourly("parameterized")
        },
        Job {
            parent_id: "p".into(),
            ..hourly("p/periodic-1")
        },
    ]);
    for id in ["service", "parameterized", "p/periodic-1"] {
        assert_eq!(
            d.force(&s, "default", id),
            Err(ForceError::NotPeriodic),
            "{id}"
        );
    }
}

// req: spec 05 §3 (periodic: leader failover)
#[test]
fn a_new_leader_does_not_catch_up_launches_missed_before_it() {
    let (mut l, clock) = leader();
    let s = state(vec![hourly("report")]);
    clock.advance(Duration::from_mins(190));
    l.establish(&s);
    l.tick_with(&s);
    assert_eq!(l.take_outbox().launches.len(), 0);
    assert_eq!(
        l.periodic().next_launch("default", "report"),
        Some(ts("2026-01-01T04:00:00Z"))
    );
}

// req: spec 05 §3 (periodic: prohibit_overlap)
#[test]
fn a_launch_on_its_way_in_another_namespace_does_not_count() {
    let (mut d, clock) = dispatcher();
    let parent = job(
        "report",
        Some(PeriodicConfig {
            prohibit_overlap: true,
            ..cron("0 * * * *")
        }),
    );
    let other = Job {
        namespace: "other".into(),
        ..parent.clone()
    };
    d.upsert(Arc::new(parent.clone()));
    // The whole state: both namespaces' parents.
    let both = state(vec![parent, other]);
    d.force(&both, "other", "report").unwrap();
    clock.advance(Duration::from_secs(3600));
    d.tick(&both);
    let launched = d.take();
    assert_eq!(launched.len(), 1, "the forced one is the caller's to write");
    assert_eq!(launched[0].child.namespace, "default");
}

// req: spec 05 §3 (periodic: leader failover)
#[test]
fn a_follower_ignores_job_removals() {
    let (mut l, _) = leader();
    l.job_removed("default", "a", 99);
    l.establish(&state(vec![hourly("a")]));
    assert_eq!(l.periodic().tracked(), 1);
}

// req: spec 05 §3 (periodic: a forced launch whose write failed is
// abandoned, so it no longer counts as on its way)
#[test]
fn an_abandoned_launch_is_forgotten() {
    let (mut d, _) = dispatcher();
    let s = state(vec![hourly("p")]);
    let launch = d.force(&s, "default", "p").unwrap();
    assert!(matches!(
        d.force(&s, "default", "p"),
        Err(ForceError::Exists(_))
    ));
    d.abandon(&launch);
    assert!(d.force(&s, "default", "p").is_ok());
}

// req: spec 05 §3 (periodic: launches on their way for a parent that was
// stopped or purged are forgotten)
#[test]
fn launches_of_stopped_or_gone_parents_are_forgotten() {
    for gone in [
        state(vec![Job {
            stop: true,
            ..hourly("p")
        }]),
        state(vec![]),
    ] {
        let (mut d, _) = dispatcher();
        let alive = state(vec![hourly("p")]);
        d.force(&alive, "default", "p").unwrap();
        // The parent stops (or goes) before the launch is written.
        assert!(d.force(&gone, "default", "p").is_err());
        assert!(
            d.force(&alive, "default", "p").is_ok(),
            "no longer on its way"
        );
    }
}

/// A state with `parent`, whose summary counts `short` children fewer than the
/// most there is room for.
fn nearly_full(parent: &Job, short: u64) -> Snapshot {
    let none = state(vec![]);
    let size = room_within(&none, parent, 1, 0).unwrap_err().size;
    let mut store = StateStore::new();
    let mut txn = store.txn(10).unwrap();
    txn.upsert_job(parent.clone());
    txn.upsert_job_summary(JobSummary {
        job_id: parent.id.clone(),
        namespace: parent.namespace.clone(),
        children: Some(Box::new(JobChildrenSummary {
            pending: i64::try_from(MAX_CHILDREN / size - short).unwrap(),
            ..Default::default()
        })),
        ..Default::default()
    });
    txn.commit()
}

// req: API-003 (request limits plan Q5: a launch without room is skipped, said
// once until the job launches again; the schedule goes on)
#[test]
fn a_launch_without_room_is_skipped_and_said_once() {
    let (mut l, clock) = leader();
    let p = hourly("report");
    let full = nearly_full(&p, 0);
    l.establish(&full);
    let hour = |l: &mut Leader, s: &Snapshot| {
        clock.advance(Duration::from_secs(3600));
        l.tick_with(s);
        (l.take_outbox().launches.len(), l.take_notices())
    };
    let (launched, said) = hour(&mut l, &full);
    assert_eq!((launched, said.len()), (0, 1), "{said:?}");
    let why = room_within(&full, &p, 0, MAX_CHILDREN).unwrap_err();
    assert_eq!(
        said[0],
        format!("periodic: job \"report\" in namespace \"default\" is not launched: {why}")
    );
    assert_eq!(hour(&mut l, &full), (0, vec![]), "said once");
    // Another schedule changes nothing about it.
    let twice = job("report", Some(cron("0,30 * * * *")));
    let full = nearly_full(&twice, 0);
    l.job_committed(twice.clone(), 11);
    assert_eq!(hour(&mut l, &full), (0, vec![]), "said once");

    // A child died: the next launch goes out, and counts at once.
    let one = nearly_full(&twice, 1);
    assert_eq!(hour(&mut l, &one), (1, vec![]));
    let (launched, said) = hour(&mut l, &one);
    assert_eq!(
        (launched, said.len()),
        (0, 1),
        "one is on its way: {said:?}"
    );

    // So does a new leader, which says it again.
    l.establish(&full);
    assert_eq!(l.take_notices(), [] as [String; 0]);
    let (launched, said) = hour(&mut l, &full);
    assert_eq!((launched, said.len()), (0, 1), "{said:?}");
}

// req: API-003 (request limits plan Q5: what a leader that is gone had to say
// is dropped with it)
#[test]
fn a_disabled_dispatcher_has_nothing_to_say() {
    let (mut d, clock) = dispatcher();
    let p = hourly("report");
    d.upsert(Arc::new(p.clone()));
    clock.advance(Duration::from_secs(3600));
    d.tick(&nearly_full(&p, 0));
    d.set_enabled(false);
    assert_eq!(d.take_notices(), [] as [String; 0]);
}

// req: API-003 (request limits plan Q5: a job that prohibits overlap waits for
// its child, as before, and nothing is said about its room)
#[test]
fn overlap_is_looked_at_before_the_room() {
    let (mut d, clock) = dispatcher();
    let p = job(
        "report",
        Some(PeriodicConfig {
            prohibit_overlap: true,
            ..cron("0 * * * *")
        }),
    );
    d.upsert(Arc::new(p.clone()));
    let mut store = StateStore::new();
    let mut txn = store.txn(10).unwrap();
    txn.upsert_job(child("report", "2025-12-31T23:00:00Z", "running"));
    txn.upsert_job_summary(
        nearly_full(&p, 0)
            .job_summary("default", "report")
            .unwrap()
            .as_ref()
            .clone(),
    );
    clock.advance(Duration::from_secs(3600));
    d.tick(&txn.commit());
    assert_eq!(ids(&mut d), [] as [String; 0]);
    assert_eq!(d.take_notices(), [] as [String; 0]);
}

// req: API-003 (request limits plan Q5: a forced launch without room is
// refused; one with room lets a later skip be said again)
#[test]
fn a_forced_launch_without_room_is_refused() {
    let (mut d, clock) = dispatcher();
    let p = hourly("report");
    d.upsert(Arc::new(p.clone()));
    clock.advance(Duration::from_secs(3600));
    let full = nearly_full(&p, 0);
    d.tick(&full);
    assert_eq!(d.take_notices().len(), 1);
    let why = room_within(&full, &p, 0, MAX_CHILDREN).unwrap_err();
    assert_eq!(
        d.force(&full, "default", "report"),
        Err(ForceError::Full(why.clone()))
    );
    assert_eq!(ForceError::Full(why.clone()).to_string(), why.to_string());

    let one = nearly_full(&p, 1);
    let launch = d.force(&one, "default", "report").unwrap();
    clock.advance(Duration::from_secs(1));
    assert!(
        matches!(d.force(&one, "default", "report"), Err(ForceError::Full(_))),
        "one is on its way"
    );
    d.abandon(&launch);
    assert!(d.force(&one, "default", "report").is_ok());
    clock.advance(Duration::from_secs(3600));
    d.tick(&full);
    assert_eq!(d.take_notices().len(), 1, "launched since");
}

// req: spec 05 §3, API-003 (a launch counts as on its way until its child is
// committed or its parent stopped or gone, also when no timer ran between that
// and the child's removal or the parent's return; another schedule keeps it)
#[test]
fn a_launch_does_not_count_after_its_commit() {
    type Step<'a> = &'a dyn Fn(&mut Leader, &Job);
    let p = job(
        "report",
        Some(PeriodicConfig {
            prohibit_overlap: true,
            ..cron("0 * * * *")
        }),
    );
    let stopped = Job {
        stop: true,
        ..p.clone()
    };
    let later = job(
        "report",
        Some(PeriodicConfig {
            prohibit_overlap: true,
            ..cron("30 * * * *")
        }),
    );
    let s = state(vec![p.clone()]);
    let cases: [(&str, Step<'_>, usize); 4] = [
        (
            "the child came and went",
            &|l, child| {
                l.job_committed(child.clone(), 11);
                l.job_removed("default", &child.id, 12);
            },
            1,
        ),
        (
            "the parent was stopped and is back",
            &|l, _| {
                l.job_committed(stopped.clone(), 11);
                l.job_committed(p.clone(), 12);
            },
            1,
        ),
        (
            "the parent was removed and is back",
            &|l, _| {
                l.job_removed("default", "report", 11);
                l.job_committed(p.clone(), 12);
            },
            1,
        ),
        (
            "the schedule changed",
            &|l, _| l.job_committed(later.clone(), 11),
            0,
        ),
    ];
    for (what, step, launches) in cases {
        let (mut l, clock) = leader();
        l.establish(&s);
        let forced = l.force_periodic(&s, "default", "report").unwrap();
        step(&mut l, &forced.child);
        clock.advance(Duration::from_secs(3600));
        l.tick_with(&s);
        assert_eq!(l.take_outbox().launches.len(), launches, "{what}");
    }
}
