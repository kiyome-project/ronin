//! Job validation (JS-004; recorded scenarios `jobs.toml`, step
//! `register-invalid`, `validation.toml` and `group_names.toml`).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::assert_is_empty
)] // test-only

use ronin_jobspec::canonical::canonicalize;
use ronin_jobspec::validate::{Problem, multierror, multierror_texts, validate, warnings};
use serde_json::{Value, json};

/// The job-level items' texts.
fn problems(raw: &Value) -> Vec<String> {
    validate(&canonicalize(raw, "global").unwrap())
        .iter()
        .map(Problem::text)
        .collect()
}

/// The multierror text of `raw`'s problems.
fn refusal(raw: &Value) -> String {
    multierror(&validate(&canonicalize(raw, "global").unwrap()))
}

/// The recording of the scenario `name`.
fn recording(name: &str) -> Value {
    let path = format!(
        "{}/../../fixtures/api/recorded/{name}.json",
        env!("CARGO_MANIFEST_DIR")
    );
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

// req: JS-004 (the recorded invalid job: only its missing groups)
#[test]
fn a_job_without_groups_is_invalid() {
    let raw = json!({"ID": "fixture-invalid", "Type": "service", "TaskGroups": []});
    assert_eq!(problems(&raw), ["Missing job task groups"]);
    assert_eq!(problems(&json!({"ID": "x"})), ["Missing job task groups"]);
}

fn valid() -> Value {
    json!({"ID": "v", "Type": "batch", "TaskGroups": [{"Name": "g", "Tasks": [{"Name": "t", "Driver": "raw_exec"}]}]})
}

// req: JS-004 (a job type no scheduler runs, quoted as Go does; recorded
// `job-limits` `order-type-validate`)
#[test]
fn an_unknown_type_is_invalid() {
    let mut raw = valid();
    raw["Type"] = json!("cron");
    assert_eq!(problems(&raw), ["Invalid job type: \"cron\""]);
    raw["Type"] = json!("a\"\n");
    assert_eq!(problems(&raw), [r#"Invalid job type: "a\"\n""#]);
}

// req: JS-004 (a valid job has no problems)
#[test]
fn a_valid_job_has_no_errors() {
    assert!(problems(&valid()).is_empty());
    for kind in ["service", "system", "sysbatch"] {
        let mut raw = valid();
        raw["Type"] = json!(kind);
        assert!(problems(&raw).is_empty(), "{kind}");
    }
}

/// `valid` of the type `kind` with the `reschedule` block `policy`.
fn rescheduling(kind: &str, policy: &Value) -> Value {
    let mut raw = valid();
    raw["Type"] = json!(kind);
    raw["TaskGroups"][0]["ReschedulePolicy"] = policy.clone();
    raw
}

const SECOND: i64 = 1_000_000_000;

// req: JS-004 (what a `reschedule` block may say, with the recorded texts)
#[test]
fn a_reschedule_block_is_checked_as_recorded() {
    let path = "/../../fixtures/wire/rpc/nomad-2.0.7/allocs.json";
    let path = format!("{}{path}", env!("CARGO_MANIFEST_DIR"));
    let all: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
    let recorded = all["runs"]["again"]["refused"].as_object().unwrap();
    for (flags, want) in recorded {
        // What `again.nomad.hcl` makes of these variables.
        let var = |name: &str, default: &str| {
            let mut all = flags.split(' ').filter_map(|f| f.split_once('='));
            let found = all.find(|(n, _)| *n == name);
            found.map_or(default, |(_, v)| v).to_owned()
        };
        let time = |name, default| {
            let seconds = var(name, default);
            seconds.trim_end_matches('s').parse::<i64>().unwrap() * SECOND
        };
        let attempts: i64 = var("attempts", "0").parse().unwrap();
        let policy = json!({
            "Attempts": attempts,
            "Interval": if attempts > 0 { time("interval", "3600s") } else { 0 },
            "Delay": time("delay", "5s"),
            "DelayFunction": var("function", "constant"),
            "MaxDelay": time("max_delay", "3600s"),
            "Unlimited": attempts == 0,
        });
        let refusal = refusal(&rescheduling("service", &policy));
        let got: Vec<&str> = refusal.split_whitespace().collect();
        let got = got.join(" ");
        if want == "taken" {
            assert_eq!(got, "0 errors occurred:", "{flags}");
        } else {
            assert!(want.as_str().unwrap().contains(&got), "{flags}: {got}");
        }
    }
    assert_eq!(recorded.len(), 7);
}

// req: JS-004 (a block that reschedules nothing may say anything, and so may one of a job
// that is not rescheduled; the bounds themselves are allowed; of a growing delay no sum
// is checked, which was not recorded)
#[test]
fn a_reschedule_block_that_is_taken() {
    let block = |attempts: i64, interval: i64, delay: i64, function: &str, max: i64| {
        json!({"Attempts": attempts, "Interval": interval * SECOND, "Delay": delay * SECOND,
            "DelayFunction": function, "MaxDelay": max * SECOND, "Unlimited": false})
    };
    for (kind, policy) in [
        ("service", json!({"Attempts": 0, "Unlimited": false})),
        ("service", block(0, 0, 0, "", 0)),
        ("system", block(1, 0, 0, "constant", 0)),
        ("sysbatch", block(1, 0, 0, "constant", 0)),
        ("batch", block(3, 15, 5, "constant", 0)),
        ("batch", block(1, 15, 5, "exponential", 5)),
        ("batch", block(9, 15, 5, "fibonacci", 5)),
        ("service", json!({"Unlimited": true})),
        ("batch", json!({"Attempts": 2})),
    ] {
        let got = problems(&rescheduling(kind, &policy));
        assert_eq!(got, [""; 0], "{kind}: {policy}");
    }
    // Each on its own, and what does not fit only if the rest is right.
    let got = problems(&rescheduling("batch", &block(9, 1, 0, "fibonacci", -1)));
    let want = "Interval cannot be less than 15s (got 1s)\n\t* Delay cannot be less than 1s \
                (got 0s)\n\t* Max Delay cannot be less than Delay 0s (got -1s)";
    assert!(got[0].contains(want), "{got:?}");
    assert!(got[0].contains("3 errors occurred"));
    let got = problems(&rescheduling("batch", &block(4, 15, 5, "constant", 0)));
    assert!(got[0].contains("make 3 attempts in 15s with initial delay 5s"));
    assert!(got[0].contains("at least 20s to accommodate 4 attempts"));
}

// req: JS-004 (problems are reported together)
#[test]
fn problems_are_listed_together() {
    assert_eq!(
        problems(&json!({"Type": "cron"})),
        [
            "Missing job ID",
            "Missing job task groups",
            "Invalid job type: \"cron\"",
        ]
    );
}

fn warned(raw: &Value) -> Vec<String> {
    warnings(&canonicalize(raw, "global").unwrap())
}

// req: JS-004 (a task with services and no shutdown_delay is warned about,
// as recorded: `search` step `runner`)
#[test]
fn a_task_service_without_a_shutdown_delay_warns() {
    let mut raw = valid();
    raw["TaskGroups"][0]["Tasks"][0]["Services"] = json!([{"Name": "svc", "Provider": "nomad"}]);
    assert_eq!(
        warned(&raw),
        ["task \"t\" in group \"g\" defines services, but has no shutdown_delay set"]
    );
    // A shutdown delay silences it.
    raw["TaskGroups"][0]["Tasks"][0]["ShutdownDelay"] = json!(5_000_000_000_i64);
    assert!(warned(&raw).is_empty());
}

// req: JS-004 (an explicit task `ShutdownDelay` of 0 counts as unset:
// observed on the 2.0.7 reference, docs/protocol/http-api.md "Search")
#[test]
fn a_zero_task_shutdown_delay_warns() {
    let mut raw = valid();
    raw["TaskGroups"][0]["Tasks"][0]["Services"] = json!([{"Name": "svc", "Provider": "nomad"}]);
    raw["TaskGroups"][0]["Tasks"][0]["ShutdownDelay"] = json!(0);
    assert_eq!(
        warned(&raw),
        ["task \"t\" in group \"g\" defines services, but has no shutdown_delay set"]
    );
}

const GROUP_ITEM: &str = "group \"g\" defines services, but neither the group nor any of its tasks have shutdown_delay set";

fn group_service() -> Value {
    let mut raw = valid();
    raw["TaskGroups"][0]["Services"] = json!([{"Name": "svc", "Provider": "nomad"}]);
    raw
}

// req: JS-004 (a group with services and an unset or zero group
// `ShutdownDelay` warns: observed on the 2.0.7 reference,
// docs/protocol/http-api.md "Search")
#[test]
fn a_group_service_without_a_shutdown_delay_warns() {
    let mut raw = group_service();
    assert_eq!(warned(&raw), [GROUP_ITEM]);
    raw["TaskGroups"][0]["ShutdownDelay"] = json!(0);
    assert_eq!(warned(&raw), [GROUP_ITEM]);
}

// req: JS-004 (a group `ShutdownDelay` above 0 silences the group item:
// observed with 1s on the 2.0.7 reference)
#[test]
fn a_group_shutdown_delay_silences_the_group_item() {
    let mut raw = group_service();
    raw["TaskGroups"][0]["ShutdownDelay"] = json!(1_000_000_000_i64);
    assert!(warned(&raw).is_empty());
}

// req: JS-004 (a task's `ShutdownDelay` silences the group item:
// provisional, plan Q142, read from the item's wording)
#[test]
fn a_task_shutdown_delay_silences_the_group_item() {
    let mut raw = group_service();
    raw["TaskGroups"][0]["Tasks"] = json!([
        {"Name": "t", "Driver": "raw_exec"},
        {"Name": "u", "Driver": "raw_exec", "ShutdownDelay": 1_000_000_000_i64},
    ]);
    assert!(warned(&raw).is_empty());
}

// req: JS-004 (task and group services: the task items first, then the
// group item; observed on the 2.0.7 reference)
#[test]
fn the_task_items_come_before_the_group_item() {
    let mut raw = group_service();
    raw["TaskGroups"][0]["Tasks"][0]["Services"] = json!([{"Name": "ts", "Provider": "nomad"}]);
    assert_eq!(
        warned(&raw),
        [
            "task \"t\" in group \"g\" defines services, but has no shutdown_delay set",
            GROUP_ITEM,
        ]
    );
}

// req: JS-004 (no services or an empty list of them: no warning)
#[test]
fn other_jobs_get_no_warning() {
    assert!(warned(&valid()).is_empty());
    let mut raw = valid();
    raw["TaskGroups"][0]["Tasks"][0]["Services"] = json!([]);
    assert!(warned(&raw).is_empty());
    let mut raw = valid();
    raw["TaskGroups"][0]["Services"] = json!([]);
    assert!(warned(&raw).is_empty());
    assert!(warned(&json!({"ID": "x"})).is_empty());
}

// req: JS-004 (each task is warned about in job order)
#[test]
fn warnings_follow_the_tasks() {
    let svc = json!([{"Name": "svc", "Provider": "nomad"}]);
    let raw = json!({"ID": "v", "Type": "service", "TaskGroups": [
        {"Name": "a", "Tasks": [{"Name": "x", "Services": svc}, {"Name": "y"}]},
        {"Name": "b", "Tasks": [{"Name": "z", "Services": svc}]},
    ]});
    assert_eq!(
        warned(&raw),
        [
            "task \"x\" in group \"a\" defines services, but has no shutdown_delay set",
            "task \"z\" in group \"b\" defines services, but has no shutdown_delay set",
        ]
    );
}

// req: JS-004 (every refusal of the `validation` recording, byte for byte:
// steps `no-driver`, `count-negative`, `no-driver-delay`, `two-groups`,
// `duplicate-task`, `priority-count`, `group-delay`, `no-groups`,
// `task-delay`, `two-bad-tasks`, `count-and-task`, `plan-no-driver`;
// plan Q143)
#[test]
fn validation_errors_nest() {
    let recording = recording("validation");
    let mut seen = 0;
    for step in recording["steps"].as_array().unwrap() {
        let Some(want) = step["response"]["body"]["raw"].as_str() else {
            continue;
        };
        let name = step["name"].as_str().unwrap();
        assert_eq!(refusal(&step["request"]["body"]["Job"]), want, "{name}");
        seen += 1;
    }
    assert_eq!(seen, 12);
}

/// A driver-run task named `name`.
fn task(name: &str) -> Value {
    json!({"Name": name, "Driver": "raw_exec"})
}

// req: JS-004 (a job with an error at every level and two groups: each
// problem once, groups in job order, a group's own errors before its
// tasks'; the job's own before and after its groups' as recorded for one
// group, `job-limits` `order-*`; plan Q143)
#[test]
fn every_level_nests_in_order() {
    let raw = json!({"ID": "deep", "Type": "service", "Priority": 1000, "TaskGroups": [
        {"Name": "a", "Count": -1, "Tasks": [{"Name": "x"}, task("y")]},
        {"Name": "b", "ShutdownDelay": -1, "Tasks": [
            task("z"),
            {"Name": "z", "ShutdownDelay": -1},
        ]},
    ]});
    assert_eq!(
        refusal(&raw),
        "4 errors occurred:\n\t* ShutdownDelay must be a positive value\n\t* \
         Task group a validation failed: 2 errors occurred:\n\t* \
         Task group count can't be negative\n\t* Task x validation failed: 1 error occurred:\n\t* \
         Missing task driver\n\n\n\n\n\t* Task group b validation failed: 2 errors occurred:\n\t* \
         Task 2 redefines 'z' from task 1\n\t* Task z validation failed: 2 errors occurred:\n\t* \
         Missing task driver\n\t* ShutdownDelay must be a positive value\n\n\n\n\n\t* \
         job priority must be between [1, 100]\n\n"
    );
}

// req: JS-004 (two task groups of one name, byte for byte as recorded at
// plan and register, `group_names`: `two`, and `order`, where the groups
// have every other kind of item too)
#[test]
fn a_group_of_a_name_already_taken_is_refused() {
    let recording = recording("group_names");
    let mut seen = 0;
    for step in recording["steps"].as_array().unwrap() {
        let Some(want) = step["response"]["body"]["raw"].as_str() else {
            continue;
        };
        let name = step["name"].as_str().unwrap();
        assert_eq!(refusal(&step["request"]["body"]["Job"]), want, "{name}");
        seen += 1;
    }
    assert_eq!(seen, 4);
}

// req: JS-004 (every item of a job over two groups: each group's delay and
// `system` count, then the group items; recorded `group_names` `order-*`)
#[test]
fn delays_and_system_counts_come_before_the_group_items() {
    let group = |name: &str| json!({"Name": name, "Count": 2, "ShutdownDelay": -1, "Tasks": [{"Name": "t"}]});
    let mut raw = json!({"ID": "s", "Type": "system", "Priority": 1000,
        "TaskGroups": [group("a"), group("b")]});
    let delay = "ShutdownDelay must be a positive value";
    let count =
        |g| format!("Job task group {g} has count 2. Count cannot exceed 1 with system scheduler");
    let got = problems(&raw);
    assert_eq!(got.len(), 7);
    assert_eq!(got[..4], [delay, &count("a"), delay, &count("b")]);
    assert!(got[4].starts_with("Task group a validation failed"));
    assert!(got[5].starts_with("Task group b validation failed"));
    assert_eq!(got[6], "job priority must be between [1, 100]");
    // One allocation for each node is the most a group may ask for; the rule
    // is that of `system` alone.
    for (kind, count, items) in [("system", 1, 5), ("system", 0, 5), ("sysbatch", 2, 5)] {
        raw["Type"] = json!(kind);
        for g in 0..2 {
            raw["TaskGroups"][g]["Count"] = json!(count);
        }
        assert_eq!(problems(&raw).len(), items, "{kind} {count}");
    }
}

// req: JS-004 (a negative task `ShutdownDelay` is the nested task item, a
// negative group one the job-level text; recorded `task-delay`,
// `group-delay`; plan Q144)
#[test]
fn negative_shutdown_delays_are_refused() {
    let mut raw = valid();
    raw["TaskGroups"][0]["Tasks"][0]["ShutdownDelay"] = json!(-1);
    assert_eq!(
        validate(&canonicalize(&raw, "global").unwrap()),
        [Problem::Group {
            name: "g".into(),
            problems: vec![Problem::Task {
                name: "t".into(),
                problems: vec![Problem::Text(
                    "ShutdownDelay must be a positive value".into()
                )],
            }],
        }]
    );
    let mut raw = valid();
    raw["TaskGroups"][0]["ShutdownDelay"] = json!(-1);
    assert_eq!(problems(&raw), ["ShutdownDelay must be a positive value"]);
    // Zero and positive delays are fine.
    for delay in [0, 1] {
        let mut raw = valid();
        raw["TaskGroups"][0]["ShutdownDelay"] = json!(delay);
        raw["TaskGroups"][0]["Tasks"][0]["ShutdownDelay"] = json!(delay);
        assert!(problems(&raw).is_empty(), "{delay}");
    }
}

// req: JS-004 (the rules the `validation` recording shows, at their
// bounds: `count-negative`, `priority-count`, `duplicate-task`, `no-driver`)
#[test]
fn the_recorded_rules_hold_at_their_bounds() {
    for (priority, ok) in [(1, true), (100, true), (101, false), (-1, false)] {
        let mut raw = valid();
        raw["Priority"] = json!(priority);
        let want: &[&str] = if ok {
            &[]
        } else {
            &["job priority must be between [1, 100]"]
        };
        assert_eq!(problems(&raw), want, "{priority}");
    }
    let mut raw = valid();
    raw["TaskGroups"][0]["Count"] = json!(0);
    assert!(problems(&raw).is_empty());
    // A third task of the same name names the first.
    let mut raw = valid();
    raw["TaskGroups"][0]["Tasks"] = json!([task("t"), task("u"), task("t"), task("u")]);
    assert_eq!(
        problems(&raw),
        ["Task group g validation failed: 2 errors occurred:\n\t* \
          Task 3 redefines 't' from task 1\n\t* Task 4 redefines 'u' from task 2\n\n"]
    );
}

// req: JS-004 (an item's text: a plain item is itself, a nested one its
// prefix and its list's frame)
#[test]
fn an_item_prints_its_nested_frame() {
    assert_eq!(Problem::Text("x".into()).text(), "x");
    let task = Problem::Task {
        name: "t".into(),
        problems: vec![Problem::Text("x".into()), Problem::Text("y".into())],
    };
    assert_eq!(
        task.text(),
        "Task t validation failed: 2 errors occurred:\n\t* x\n\t* y\n\n"
    );
    let group = Problem::Group {
        name: "g".into(),
        problems: vec![task],
    };
    assert_eq!(
        multierror(&[group]),
        "1 error occurred:\n\t* Task group g validation failed: 1 error occurred:\n\t* \
         Task t validation failed: 2 errors occurred:\n\t* x\n\t* y\n\n\n\n\n\n"
    );
}

// req: API-003 (refusals that are not job validation print plain texts in
// the same frame: the recorded node pool, namespace and variables texts)
#[test]
fn plain_texts_print_in_the_frame() {
    assert_eq!(
        multierror_texts(&["a".into()]),
        "1 error occurred:\n\t* a\n\n"
    );
    assert_eq!(
        multierror_texts(&["a".into(), "b".into()]),
        "2 errors occurred:\n\t* a\n\t* b\n\n"
    );
}
