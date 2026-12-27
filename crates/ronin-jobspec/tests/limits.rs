//! The limits on a submitted job (request limits plan, Q1 to Q3).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use ronin_jobspec::canonical::canonicalize;
use ronin_jobspec::limits::{
    MAX_COPIES, MAX_GROUPS, MAX_NAME, MAX_PATTERNS, MAX_TASKS, check_count, check_job, check_shape,
    check_total,
};
use ronin_jobspec::validate::Problem;
use serde_json::{Value, json};

/// `n` times `item`.
fn times(n: usize, item: &Value) -> Value {
    Value::Array(vec![item.clone(); n])
}

fn refused(raw: &Value) -> String {
    check_shape(raw).unwrap_err()
}

/// [`check_job`] of the canonicalized `raw`.
fn job(raw: &Value) -> Result<(), String> {
    check_job(&canonicalize(raw, "global").unwrap())
}

// req: JS-004 (Q2: at most 1000 groups)
#[test]
fn a_job_has_at_most_1000_groups() {
    assert_eq!(MAX_GROUPS, 1000);
    let groups = |n| json!({"TaskGroups": times(n, &json!({}))});
    assert_eq!(check_shape(&groups(1000)), Ok(()));
    assert_eq!(
        refused(&groups(1001)),
        "job has 1001 task groups, more than the 1000 this server accepts"
    );
}

// req: JS-004 (Q2: at most 10 000 tasks over all groups)
#[test]
fn a_job_has_at_most_10000_tasks() {
    assert_eq!(MAX_TASKS, 10_000);
    let tasks = |a, b| {
        json!({"TaskGroups": [
            {"Tasks": times(a, &json!({}))},
            {"Tasks": times(b, &json!({}))},
        ]})
    };
    assert_eq!(check_shape(&tasks(9999, 1)), Ok(()));
    assert_eq!(
        refused(&tasks(9999, 2)),
        "job has 10001 tasks, more than the 10000 this server accepts"
    );
}

// req: JS-004 (Q2: at most 1024 bytes for the job's ID, name and namespace and
// for a group's and a task's name; the text does not repeat the name)
#[test]
fn a_name_has_at_most_1024_bytes() {
    assert_eq!(MAX_NAME, 1024);
    let named = |id: &str, name: &str, ns: &str, group: &str, task: &str| {
        job(
            &json!({"ID": id, "Name": name, "Namespace": ns, "TaskGroups": [
                {"Name": "g"}, {"Name": group, "Tasks": [{"Name": "t"}, {"Name": task}]},
            ]}),
        )
    };
    let (most, over) = ("é".repeat(512), "x".repeat(1025));
    assert_eq!(named(&most, &most, &most, &most, &most), Ok(()));
    for (what, got) in [
        ("job's ID", named(&over, "j", "n", "g", "t")),
        ("job's name", named("j", &over, "n", "g", "t")),
        ("job's namespace", named("j", "j", &over, "g", "t")),
        ("task group's name", named("j", "j", "n", &over, "t")),
        ("task's name", named("j", "j", "n", "g", &over)),
    ] {
        assert_eq!(
            got,
            Err(format!(
                "a {what} has 1025 bytes, more than the 1024 this server accepts"
            ))
        );
    }
}

/// The bytes that a refusal for copies names.
fn copies(raw: &Value) -> usize {
    let text = refused(raw);
    let n = text
        .strip_prefix("job has ")
        .and_then(|t| {
            t.strip_suffix(
                " bytes in the copies of its Update and RestartPolicy blocks, more than the \
                 16777216 this server accepts",
            )
        })
        .unwrap_or_else(|| panic!("{text}"));
    n.parse().unwrap()
}

// req: JS-004 (Q2: at most 16 MiB of copies: the job's `Update` for each
// group, and each group's `RestartPolicy` for each of its tasks)
#[test]
fn a_job_has_at_most_16_mib_of_copies() {
    assert_eq!(MAX_COPIES, 16 << 20);
    let update = |bytes: usize| {
        json!({
            "Update": {"HealthCheck": "x".repeat(bytes)},
            "TaskGroups": times(1000, &json!({})),
        })
    };
    assert_eq!(check_shape(&update(1000)), Ok(()));
    assert!(copies(&update(160_000)) > 160_000_000);
    // 32 for each of the two values, 640 for the object, 11 for the name.
    let most = (16 << 20) / 1000 - 715;
    assert_eq!(check_shape(&update(most)), Ok(()));
    assert_eq!(copies(&update(most + 1)), (most + 716) * 1000);

    let restart = |bytes: usize| {
        let group = json!({
            "RestartPolicy": {"Mode": "x".repeat(bytes)},
            "Tasks": times(1024, &json!({})),
        });
        json!({"TaskGroups": times(2, &group)})
    };
    let most = 8192 - 708;
    assert_eq!(check_shape(&restart(most)), Ok(()));
    assert_eq!(copies(&restart(most + 1)), (16 << 20) + 2048);
    // Both together: half of it each.
    let mut both = restart(most);
    both["Update"] = json!({});
    assert_eq!(copies(&both), (16 << 20) + 64);
}

// req: JS-004 (Q2: what counts is the memory of a copy, not its JSON: 4 KB of
// `{"a":0}` in a list take 340 KB)
#[test]
fn copies_count_what_they_take_in_memory() {
    let raw = |n| {
        json!({
            "Update": {"x": times(n, &json!({"a": 0}))},
            "TaskGroups": times(1000, &json!({})),
        })
    };
    assert_eq!(check_shape(&raw(20)), Ok(()));
    assert_eq!(copies(&raw(500)), (32 + 640 + 1 + 32 + 500 * 705) * 1000);
}

// req: JS-004 (Q2 leaves room for honest jobs: 10 000 tasks in 1000 groups with
// every field of both blocks set, and 100 groups of 50 tasks with 10 KB of
// driver configuration each)
#[test]
fn honest_large_jobs_pass() {
    let task = json!({"Name": "t", "Driver": "docker", "Config": {"image": "x".repeat(10_000)}});
    let policy = json!({"Attempts": 2, "Delay": 15_000_000_000_i64,
        "Interval": 1_800_000_000_000_i64, "Mode": "delay", "RenderTemplates": false});
    let update = json!({"AutoPromote": false, "AutoRevert": true, "Canary": 1,
        "HealthCheck": "task_states", "HealthyDeadline": 300_000_000_000_i64, "MaxParallel": 2,
        "MinHealthyTime": 10_000_000_000_i64, "ProgressDeadline": 600_000_000_000_i64,
        "Stagger": 30_000_000_000_i64});
    let raw = |groups, tasks, task: &Value| {
        let group = json!({"Name": "g", "RestartPolicy": policy, "Tasks": times(tasks, task)});
        json!({"ID": "j", "Update": update, "TaskGroups": times(groups, &group)})
    };
    assert_eq!(check_shape(&raw(1000, 10, &json!({"Name": "t"}))), Ok(()));
    let large = raw(100, 50, &task);
    assert_eq!(check_shape(&large), Ok(()));
    assert_eq!(job(&large), Ok(()));
}

// req: JS-004 (Q2: at most 100 different patterns that the scheduler compiles,
// wherever they stand; other operands and equal patterns do not count)
#[test]
fn a_job_has_at_most_100_patterns() {
    assert_eq!(MAX_PATTERNS, 100);
    let rules = |kind: &str, from: usize, n: usize| {
        let rule = |i| json!({"LTarget": "${attr.a}", "Operand": kind, "RTarget": format!("p{i}")});
        Value::Array((from..from + n).map(rule).collect())
    };
    // 16 patterns in each of the first six places, 4 in the last.
    let mut raw = json!({
        "Constraints": rules("regexp", 0, 16),
        "Affinities": rules("regexp", 16, 16),
        "TaskGroups": [{"Name": "a"}, {
            "Name": "g",
            "Constraints": rules("regexp", 32, 16),
            "Affinities": rules("regexp", 48, 16),
            "Tasks": [{"Name": "a"}, {
                "Name": "t",
                "Constraints": rules("regexp", 64, 16),
                "Affinities": rules("regexp", 80, 16),
                "Resources": {"Devices": [{"Name": "a"}, {
                    "Name": "d",
                    "Constraints": rules("regexp", 96, 4),
                    // The scheduler does not read these.
                    "Affinities": rules("regexp", 200, 50),
                }]},
            }],
        }],
    });
    assert_eq!(job(&raw), Ok(()));
    raw["TaskGroups"][0]["Constraints"] = rules("=", 300, 200);
    raw["TaskGroups"][0]["Affinities"] = rules("regexp", 0, 100);
    assert_eq!(job(&raw), Ok(()));
    for place in [
        "/Constraints/0",
        "/Affinities/0",
        "/TaskGroups/1/Constraints/0",
        "/TaskGroups/1/Affinities/0",
        "/TaskGroups/1/Tasks/1/Constraints/0",
        "/TaskGroups/1/Tasks/1/Affinities/0",
        "/TaskGroups/1/Tasks/1/Resources/Devices/1/Constraints/0",
    ] {
        let mut one_more = raw.clone();
        one_more.pointer_mut(place).unwrap()["RTarget"] = json!("another");
        assert_eq!(
            job(&one_more),
            Err(
                "job has 101 different regexp patterns, more than the 100 this server accepts"
                    .to_owned()
            ),
            "{place}"
        );
    }
}

// req: JS-004 (`null` and wrong types pass: the decoder answers for them as
// before)
#[test]
fn the_decoder_answers_for_wrong_types() {
    let wrong = [
        json!(null),
        json!(5),
        json!("x".repeat(20 << 20)),
        json!(true),
    ];
    let mut raws = wrong.to_vec();
    for key in ["TaskGroups", "Update", "ID", "Constraints"] {
        raws.extend(wrong.iter().map(|w| json!({key: w, "Name": "j"})));
        raws.push(json!({key: {}}));
    }
    for w in &wrong {
        raws.push(json!({"TaskGroups": [w, {"Tasks": w, "RestartPolicy": w}, {"Tasks": [w]}]}));
    }
    // Too long, but copied nowhere.
    raws.push(json!({"Update": wrong[2], "TaskGroups": times(1000, &json!({}))}));
    for raw in raws {
        assert_eq!(check_shape(&raw), Ok(()));
    }
}

// req: JS-004 (an array where an object belongs is refused: the decoder takes
// its items for the fields in their order, so the limits would not see them)
#[test]
fn an_array_is_no_object() {
    for raw in [
        json!([]),
        json!({"TaskGroups": [{}, []]}),
        json!({"TaskGroups": [{}, {"Tasks": [{}, []]}]}),
    ] {
        assert_eq!(
            refused(&raw),
            "a job, a task group or a task is an array, not an object",
            "{raw}"
        );
    }
}

// req: JS-004 (Q1: the recorded text; 0 is no limit; the sum saturates; a
// negative count, refused elsewhere, takes nothing off)
#[test]
fn the_total_count_has_a_limit() {
    let counts = |counts: &[i64]| {
        let groups: Vec<Value> = counts.iter().map(|c| json!({"Count": c})).collect();
        canonicalize(&json!({"TaskGroups": groups}), "global").unwrap()
    };
    assert_eq!(check_count(&counts(&[25_000, 25_000]), 50_000), None);
    assert_eq!(
        check_count(&counts(&[25_000, 25_001]), 50_000),
        Some(Problem::Text(
            "total count was greater than configured job_max_count: 50001 > 50000".into()
        ))
    );
    assert_eq!(check_count(&counts(&[50_001]), 0), None);
    assert!(check_total([50_001, -1].into_iter(), 50_000).is_some());
    let text = check_total([i64::MAX; 3].into_iter(), 1).unwrap();
    assert!(text.ends_with(&format!(": {} > 1", u64::MAX)), "{text}");
}
