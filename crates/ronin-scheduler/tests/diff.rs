//! The `job plan` diff (SCH-006; scheduler plan Q55–Q60; recorded fixture
//! `plan-scale-up` in `fixtures/api/recorded/jobs.json`).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::assert_is_empty
)] // test-only

use ronin_scheduler::diff::{
    DIFF_ADDED, DIFF_DELETED, DIFF_EDITED, DIFF_NONE, diff_fields, diff_type,
};
use ronin_structs::object_text::ObjectText;
use ronin_structs::{FieldDiff, ObjectDiff, Task};
use serde_json::{Value, json};

fn field(kind: &str, name: &str, old: &str, new: &str) -> FieldDiff {
    FieldDiff {
        r#type: kind.into(),
        name: name.into(),
        old: old.into(),
        new: new.into(),
        annotations: None,
    }
}

fn fields_of(old: &Value, new: &Value) -> Vec<FieldDiff> {
    let (fields, objects) = diff_fields(Some(old), Some(new), &[]);
    assert!(objects.is_empty(), "{objects:?}");
    fields
}

/// The fields of `o`, read from its text.
fn fields_in(o: &ObjectText) -> Vec<FieldDiff> {
    let o: ObjectDiff = serde_json::from_str(o.json()).unwrap();
    o.fields.unwrap()
}

// req: SCH-006 (diff values render as text)
#[test]
fn scalars_render_as_text() {
    assert_eq!(
        fields_of(&json!({"Count": 1}), &json!({"Count": 2})),
        [field(DIFF_EDITED, "Count", "1", "2")]
    );
    assert_eq!(
        fields_of(
            &json!({"AllAtOnce": false, "Driver": "docker", "KillTimeout": 1}),
            &json!({"AllAtOnce": true, "Driver": "exec", "KillTimeout": 5_000_000_000_i64})
        ),
        [
            field(DIFF_EDITED, "AllAtOnce", "false", "true"),
            field(DIFF_EDITED, "Driver", "docker", "exec"),
            field(DIFF_EDITED, "KillTimeout", "1", "5000000000"),
        ]
    );
}

// req: SCH-006 (absent, null and empty values are the same)
#[test]
fn absent_and_empty_are_the_same() {
    assert!(fields_of(&json!({"User": ""}), &json!({"User": null})).is_empty());
    assert!(fields_of(&json!({}), &json!({"User": "", "Meta": {}, "Tags": []})).is_empty());
    assert_eq!(
        diff_fields(
            Some(&json!({"Update": null})),
            Some(&json!({"Update": {}})),
            &[]
        ),
        (vec![], vec![])
    );
    assert_eq!(
        fields_of(&json!({"Driver": ""}), &json!({"Driver": "docker"})),
        [field(DIFF_ADDED, "Driver", "", "docker")]
    );
    assert_eq!(
        fields_of(&json!({"Driver": "docker"}), &json!({})),
        [field(DIFF_DELETED, "Driver", "docker", "")]
    );
    assert_eq!(
        fields_of(&json!({"Count": 0}), &json!({"Count": 1})),
        [field(DIFF_EDITED, "Count", "0", "1")]
    );
    assert_eq!(
        fields_of(&json!({}), &json!({"Count": 0})),
        [field(DIFF_ADDED, "Count", "", "0")]
    );
}

// req: SCH-006 (unchanged fields are not listed)
#[test]
fn unchanged_fields_are_left_out() {
    let v = json!({"Count": 1, "Name": "g", "Update": {"MaxParallel": 1}, "Datacenters": ["a"]});
    assert_eq!(diff_fields(Some(&v), Some(&v), &[]), (vec![], vec![]));
}

// req: SCH-006 (nested blocks are objects)
#[test]
fn nested_objects_are_objects() {
    let (fields, objects) = diff_fields(
        Some(&json!({"Update": {"MaxParallel": 1, "Stagger": 5}})),
        Some(&json!({"Update": {"MaxParallel": 2, "Stagger": 5}})),
        &[],
    );
    assert!(fields.is_empty());
    assert_eq!(
        objects,
        [ObjectDiff {
            r#type: DIFF_EDITED.into(),
            name: "Update".into(),
            fields: Some(vec![field(DIFF_EDITED, "MaxParallel", "1", "2")]),
            objects: None,
        }
        .into()]
    );
    let (_, objects) = diff_fields(
        Some(&json!({})),
        Some(&json!({"Resources": {"CPU": 50, "Cores": 0, "NUMA": null, "Inner": {"A": "b"}}})),
        &[],
    );
    assert_eq!(
        objects,
        [ObjectDiff {
            r#type: DIFF_ADDED.into(),
            name: "Resources".into(),
            fields: Some(vec![
                field(DIFF_ADDED, "CPU", "", "50"),
                field(DIFF_ADDED, "Cores", "", "0"),
            ]),
            objects: Some(vec![
                ObjectDiff {
                    r#type: DIFF_ADDED.into(),
                    name: "Inner".into(),
                    fields: Some(vec![field(DIFF_ADDED, "A", "", "b")]),
                    objects: None,
                }
                .into()
            ]),
        }
        .into()]
    );
    let (_, objects) = diff_fields(Some(&json!({"Update": {"MaxParallel": 1}})), None, &[]);
    assert_eq!(objects[0].r#type, DIFF_DELETED);
    assert_eq!(
        fields_in(&objects[0]),
        vec![field(DIFF_DELETED, "MaxParallel", "1", "")]
    );
}

// req: SCH-006 (string maps flatten into fields)
#[test]
fn string_maps_flatten() {
    assert_eq!(
        fields_of(
            &json!({"Env": null, "Meta": {"a": "1", "b": "2"}}),
            &json!({"Env": {"foo": "bar"}, "Meta": {"a": "1", "b": "3"}})
        ),
        [
            field(DIFF_ADDED, "Env[foo]", "", "bar"),
            field(DIFF_EDITED, "Meta[b]", "2", "3"),
        ]
    );
    assert_eq!(
        fields_of(&json!({"Env": {"foo": "bar"}}), &json!({"Env": null})),
        [field(DIFF_DELETED, "Env[foo]", "bar", "")]
    );
}

// req: SCH-006 (lists inside a block flatten by index)
#[test]
fn config_arrays_flatten_by_index() {
    let (fields, objects) = diff_fields(
        Some(&json!({"Config": {"command": "/bin/sh", "args": ["-c", "sleep 1"]}})),
        Some(&json!({"Config": {"command": "/bin/sh", "args": ["-c", "sleep 2", "x"]}})),
        &[],
    );
    assert!(fields.is_empty());
    assert_eq!(
        objects,
        [ObjectDiff {
            r#type: DIFF_EDITED.into(),
            name: "Config".into(),
            fields: Some(vec![
                field(DIFF_EDITED, "args[1]", "sleep 1", "sleep 2"),
                field(DIFF_ADDED, "args[2]", "", "x"),
            ]),
            objects: None,
        }
        .into()]
    );
}

// req: SCH-006 (top-level lists of values compare as sets)
#[test]
fn scalar_lists_are_sets() {
    let (fields, objects) = diff_fields(
        Some(&json!({"Datacenters": ["a", "c"]})),
        Some(&json!({"Datacenters": ["b", "a"]})),
        &[],
    );
    assert!(fields.is_empty());
    assert_eq!(
        objects,
        [ObjectDiff {
            r#type: DIFF_EDITED.into(),
            name: "Datacenters".into(),
            fields: Some(vec![
                field(DIFF_ADDED, "Datacenters", "", "b"),
                field(DIFF_DELETED, "Datacenters", "c", ""),
            ]),
            objects: None,
        }
        .into()]
    );
    let (_, objects) = diff_fields(Some(&json!({})), Some(&json!({"Datacenters": ["*"]})), &[]);
    assert_eq!(objects[0].r#type, DIFF_ADDED);
    let (_, objects) = diff_fields(Some(&json!({"Datacenters": ["*"]})), Some(&json!({})), &[]);
    assert_eq!(objects[0].r#type, DIFF_DELETED);
}

// req: SCH-006 (lists of blocks match by equality, named in the singular)
#[test]
fn object_lists_match_by_equality() {
    let c = |r: &str| json!({"LTarget": "${attr.kernel.name}", "Operand": "=", "RTarget": r});
    let (fields, objects) = diff_fields(
        Some(&json!({"Constraints": [c("linux"), c("same")], "Affinities": [c("x")]})),
        Some(&json!({"Constraints": [c("same"), c("darwin")], "Affinities": null})),
        &[],
    );
    assert!(fields.is_empty());
    let summary: Vec<(&str, &str, String)> = objects
        .iter()
        .map(|o| {
            let fields = fields_in(o);
            let rt = fields.iter().find(|f| f.name == "RTarget").unwrap();
            (
                o.name.as_str(),
                o.r#type.as_str(),
                format!("{}>{}", rt.old, rt.new),
            )
        })
        .collect();
    assert_eq!(
        summary,
        [
            ("Affinity", DIFF_DELETED, "x>".to_string()),
            ("Constraint", DIFF_ADDED, ">darwin".to_string()),
            ("Constraint", DIFF_DELETED, "linux>".to_string()),
        ]
    );
    for name in [
        ("Services", "Service"),
        ("Spreads", "Spread"),
        ("ScalingPolicies", "ScalingPolicy"),
        ("Volumes", "Volume"),
    ] {
        let (_, objects) = diff_fields(Some(&json!({})), Some(&json!({name.0: [{"A": "b"}]})), &[]);
        assert_eq!(objects[0].name, name.1);
    }
}

// req: SCH-006 (equal elements match one to one, wherever they stand and
// however often: what is left over on a side is deleted or added)
#[test]
fn repeated_objects_match_one_to_one() {
    // A step of a linear congruential generator.
    let mut seed = 7_u64;
    let mut next = |n: u64| {
        seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
        (seed >> 33) % n
    };
    for _ in 0..200 {
        let mut list = || -> Vec<u64> { (0..next(12)).map(|_| next(4)).collect() };
        let (old, new) = (list(), list());
        let json =
            |l: &[u64]| -> Value { l.iter().map(|v| json!({"A": v, "B": {"C": [v]}})).collect() };
        let (_, objects) = diff_fields(
            Some(&json!({"Items": json(&old)})),
            Some(&json!({"Items": json(&new)})),
            &[],
        );
        let mut want = Vec::new();
        for v in 0..4 {
            let count = |l: &[u64]| l.iter().filter(|x| **x == v).count();
            let (o, n) = (count(&old), count(&new));
            let v = v.to_string();
            want.extend(vec![
                (DIFF_ADDED, String::new(), v.clone());
                n.saturating_sub(o)
            ]);
            want.extend(vec![(DIFF_DELETED, v, String::new()); o.saturating_sub(n)]);
        }
        want.sort();
        let got: Vec<(&str, String, String)> = objects
            .iter()
            .map(|o| {
                let f = &fields_in(o)[0];
                (o.r#type.as_str(), f.old.clone(), f.new.clone())
            })
            .collect();
        assert_eq!(got, want, "{old:?} {new:?}");
    }
}

// req: SCH-006 (keys the caller excludes are not compared)
#[test]
fn skipped_keys_are_ignored() {
    let (fields, objects) = diff_fields(
        Some(&json!({"Version": 1, "Tasks": [{"A": "b"}], "Count": 1})),
        Some(&json!({"Version": 2, "Tasks": null, "Count": 1})),
        &["Version", "Tasks"],
    );
    assert!(fields.is_empty() && objects.is_empty());
}

// req: SCH-006 (a block is edited when anything in it changed)
#[test]
fn diff_type_follows_the_contents() {
    assert_eq!(diff_type(&[], &[]), DIFF_NONE);
    assert_eq!(
        diff_type(&[field(DIFF_ADDED, "A", "", "b")], &[]),
        DIFF_EDITED
    );
    let o = ObjectDiff {
        r#type: DIFF_ADDED.into(),
        name: "A".into(),
        fields: None,
        objects: None,
    };
    assert_eq!(diff_type(&[], &[o.into()]), DIFF_EDITED);
}

mod jobs {
    /// `n` items, each `item` of its number.
    fn many<T>(n: usize, item: impl Fn(usize) -> T) -> Vec<T> {
        (0..n).map(item).collect()
    }

    // req: SCH-006, RFT-002 (request limits plan, Task 2: a registration diffs
    // its job while its entry is applied, so no list may cost the square of its
    // length; a job over the limits may be in the log already)
    #[test]
    fn long_lists_are_quick() {
        use ronin_structs::{Constraint, Job, Task, TaskGroup};
        const N: usize = 100_000;
        let same = |_| Constraint::default();
        let other = |from: usize| {
            move |i: usize| Constraint {
                r_target: (from + i).to_string(),
                ..Constraint::default()
            }
        };
        let constraints = |constraints| Job {
            constraints: Some(constraints),
            ..Job::default()
        };
        let datacenters = |from: usize| Job {
            datacenters: Some(many(N, |i| (from + i).to_string())),
            ..Job::default()
        };
        let group = |i: usize| TaskGroup {
            name: i.to_string(),
            ..TaskGroup::default()
        };
        let task = |i: usize| Task {
            name: i.to_string(),
            ..Task::default()
        };
        let tasks = || Job {
            task_groups: Some(vec![TaskGroup {
                tasks: Some(many(N, task)),
                ..TaskGroup::default()
            }]),
            ..Job::default()
        };
        let groups = || Job {
            task_groups: Some(many(N, group)),
            ..Job::default()
        };
        for (what, old, new, kind) in [
            (
                "equal",
                constraints(many(N, same)),
                constraints(many(N, same)),
                DIFF_NONE,
            ),
            (
                "different",
                constraints(many(N, other(0))),
                constraints(many(N, other(N))),
                DIFF_EDITED,
            ),
            ("scalars", datacenters(0), datacenters(N), DIFF_EDITED),
            ("groups", groups(), groups(), DIFF_NONE),
            ("tasks", tasks(), tasks(), DIFF_NONE),
        ] {
            let started = std::time::Instant::now();
            let d = job_diff(Some(&old), &new, None);
            let took = started.elapsed();
            assert_eq!(d.r#type, kind, "{what}");
            assert!(took.as_secs() < 20, "{what}: {took:?}");
        }
    }

    use indexmap::IndexMap;
    use ronin_scheduler::diff::{
        DIFF_ADDED, DIFF_DELETED, DIFF_EDITED, DIFF_NONE, REGISTRATION_FIELDS, job_diff,
        job_diff_within, same_job,
    };
    use ronin_structs::{DesiredUpdates, Job, JobDiff, Resources, Task, TaskGroup};
    use serde_json::{Value, json};

    fn task(name: &str, command: &str) -> Task {
        Task {
            name: name.into(),
            driver: "raw_exec".into(),
            config: Some(IndexMap::from([(
                "command".to_string(),
                kiyome_codec::Value::str(command),
            )])),
            resources: Some(Box::new(Resources {
                cpu: 50,
                memory_mb: 32,
                ..Default::default()
            })),
            ..Default::default()
        }
    }

    /// A job whose task has this `Config`.
    fn with_config(config: Value) -> Job {
        let task = Task {
            config: serde_json::from_value(config).unwrap(),
            ..task("t", "")
        };
        with_groups(Some(vec![group("g", 1, Some(vec![task]))]))
    }

    /// `value` in `levels` objects.
    fn deep(levels: usize, value: Value) -> Value {
        (0..levels).fold(value, |inside, _| json!({"d": inside}))
    }

    // req: SCH-006, API-002 (request limits plan, "Done when": what a diff takes
    // is counted while it is made, whatever its shape: no less than its JSON and a
    // copy of it)
    #[test]
    fn a_diff_has_room_for_twice_its_json() {
        let items = |item: Value| Value::Array(vec![item; 2000]);
        let long = "k".repeat(500);
        let odd = "\u{1}\"\\".repeat(20);
        for (what, old, new) in [
            (
                "fields",
                json!({"l": items(json!(0))}),
                json!({"m": items(json!(0))}),
            ),
            (
                "objects",
                json!({"l": items(json!({"a": 0}))}),
                json!({"l": items(json!({"b": 0}))}),
            ),
            (
                "empty objects",
                json!({"l": items(json!({"a": {}}))}),
                json!({}),
            ),
            (
                "long names",
                json!({&long: items(json!(0))}),
                json!({&long: items(json!({}))}),
            ),
            ("escaped", json!({&odd: items(json!(&odd))}), json!({})),
            (
                "deep",
                deep(50, items(json!({"a": 0}))),
                deep(50, items(json!({"b": 0}))),
            ),
        ] {
            let (old, new) = (with_config(old), with_config(new));
            let diff = job_diff(Some(&old), &new, None);
            let json = serde_json::to_string(&diff).unwrap();
            assert!(json.len() > 100_000, "{what}");
            assert!(
                job_diff_within(Some(&old), &new, None, usize::MAX) == Some(diff),
                "{what}"
            );
            // The job, its group and its task have some 400 bytes of their own.
            let twice = 2 * (json.len() - 400);
            assert!(
                job_diff_within(Some(&old), &new, None, twice).is_none(),
                "{what}"
            );
            assert!(
                job_diff_within(Some(&old), &new, None, 12 * twice).is_some(),
                "{what}"
            );
        }
    }

    // req: SCH-006 (whether two jobs are the same is what their diff says)
    #[test]
    fn a_job_is_the_same_when_its_diff_is_none() {
        let of = |v: Value| serde_json::from_value::<Job>(v).unwrap();
        let (a, b) = (json!([{"a": 0}, {"b": 0}]), json!([{"b": 0}, {"a": 0}]));
        for (what, old, new, same) in [
            (
                "the version",
                json!({"Version": 1}),
                json!({"Version": 2}),
                true,
            ),
            (
                "a field",
                json!({"Priority": 1}),
                json!({"Priority": 2}),
                false,
            ),
            (
                "a set",
                json!({"Datacenters": ["a", "b"]}),
                json!({"Datacenters": ["b", "a"]}),
                true,
            ),
            (
                "a group",
                json!({}),
                json!({"TaskGroups": [{"Name": "g"}]}),
                false,
            ),
            ("no group", json!({"TaskGroups": []}), json!({}), true),
        ] {
            let (old, new) = (of(old), of(new));
            assert_eq!(same_job(&old, &new), same, "{what}");
            let diff = job_diff(Some(&old), &new, None);
            assert_eq!(diff.r#type == DIFF_NONE, same, "{what}");
        }
        for (what, old, new, same) in [
            ("the order of a list", a.clone(), b.clone(), true),
            ("an item", a.clone(), json!([{"a": 0}]), false),
            ("an empty value", json!({"a": null}), json!({"a": ""}), true),
            (
                "an object with nothing in it",
                json!({}),
                json!({"a": null}),
                false,
            ),
            ("deep, the order", deep(50, a.clone()), deep(50, b), true),
            ("deep, an item", deep(50, a), deep(50, json!([])), false),
        ] {
            let of = |v| with_config(json!({"l": v}));
            let (old, new) = (of(old), of(new));
            assert_eq!(same_job(&old, &new), same, "{what}");
            let diff = job_diff(Some(&old), &new, None);
            assert_eq!(diff.r#type == DIFF_NONE, same, "{what}");
        }
    }

    // req: SCH-006, RFT-002 (request limits plan, "Done when": a registration
    // compares its job with the stored one while its entry is applied, so the
    // depth of a job must not multiply its size)
    #[test]
    fn deep_jobs_are_compared_quickly() {
        let of = |c: &str| with_config(deep(90, json!({c.repeat(1000): vec![0; 100_000]})));
        let (old, new) = (of("k"), of("l"));
        let started = std::time::Instant::now();
        assert!(!same_job(&old, &new));
        let took = started.elapsed();
        assert!(took.as_secs() < 10, "{took:?}");
    }

    // req: SCH-006, RFT-002 (the same: a name is not copied for each item under
    // it that is as it was: that is 4 TB here)
    #[test]
    fn an_unchanged_list_is_compared_quickly() {
        let old = with_config(json!({"k".repeat(8_000_000): vec![0; 500_000]}));
        let started = std::time::Instant::now();
        assert!(same_job(&old, &old));
        let took = started.elapsed();
        assert!(took.as_secs() < 15, "{took:?}");
    }

    // req: SCH-006, API-002 (the same: what is counted for a field and for an
    // object: the struct and its texts, as the allocator rounds them, and twice
    // its JSON)
    #[test]
    fn a_diff_counts_its_fields_and_objects() {
        let field = size_of::<ronin_structs::FieldDiff>() + 32;
        let priority = |priority| Job { priority, ..job(1) };
        // `Priority` and its two values.
        let edited = field + 3 * 32 + 2 * (66 + 8 + 1 + 2);
        // The object `Config`, with one field that JSON writes with 9 bytes.
        let config = field + 32 + 2 * (66 + 6);
        let added = field + 32 + (40 + 24) + 2 * (66 + 9 + 40);
        for (what, old, new, bytes) in [
            ("a field", priority(1), priority(22), edited),
            (
                "an object",
                with_config(json!({})),
                with_config(json!({"a\"\u{1}": "x".repeat(40)})),
                config + added,
            ),
        ] {
            let within = |bytes| job_diff_within(Some(&old), &new, None, bytes);
            assert!(within(bytes).is_some(), "{what}");
            assert!(within(bytes - 1).is_none(), "{what}");
        }
    }

    // req: SCH-006, API-002 (the same: a diff that would be 3000 times one long
    // name is given up at once)
    #[test]
    fn a_diff_without_room_is_given_up() {
        let list = json!({"k".repeat(1_000_000): vec![0; 3000]});
        let started = std::time::Instant::now();
        let diff = job_diff_within(
            Some(&with_config(json!({}))),
            &with_config(list),
            None,
            50_000_000,
        );
        assert!(diff.is_none());
        assert!(started.elapsed().as_secs() < 5, "{:?}", started.elapsed());
    }

    fn group(name: &str, count: i64, tasks: Option<Vec<Task>>) -> TaskGroup {
        TaskGroup {
            name: name.into(),
            count,
            tasks,
            ..Default::default()
        }
    }

    /// The fixture's job (`fixture-jobs`) with group `g` at `count`.
    fn job(count: i64) -> Job {
        Job {
            id: "fixture-jobs".into(),
            name: "fixture-jobs".into(),
            namespace: "default".into(),
            r#type: "service".into(),
            priority: 50,
            datacenters: Some(vec!["*".into()]),
            task_groups: Some(vec![group("g", count, Some(vec![task("t", "/bin/sh")]))]),
            ..Default::default()
        }
    }

    fn with_groups(groups: Option<Vec<TaskGroup>>) -> Job {
        Job {
            task_groups: groups,
            ..job(1)
        }
    }

    fn updates(group: &str, u: DesiredUpdates) -> IndexMap<String, Option<DesiredUpdates>> {
        IndexMap::from([(group.to_string(), Some(u))])
    }

    fn recorded_diff() -> Value {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../fixtures/api/recorded/jobs.json"
        );
        let all: Value = serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
        all["steps"]
            .as_array()
            .unwrap()
            .iter()
            .find(|s| s["name"] == "plan-scale-up")
            .unwrap()["response"]["body"]["Diff"]
            .clone()
    }

    /// A task's name, type and annotations.
    type TaskSummary = (String, String, Option<Vec<String>>);

    /// Each group's name, type and tasks.
    fn types(d: &JobDiff) -> Vec<(String, String, Vec<TaskSummary>)> {
        d.task_groups
            .iter()
            .flatten()
            .map(|g| {
                (
                    g.name.clone(),
                    g.r#type.clone(),
                    g.tasks
                        .iter()
                        .flatten()
                        .map(|t| (t.name.clone(), t.r#type.clone(), t.annotations.clone()))
                        .collect(),
                )
            })
            .collect()
    }

    // req: SCH-006 (the diff matches the recorded plan)
    #[test]
    fn the_recorded_scale_up() {
        let u = updates(
            "g",
            DesiredUpdates {
                place: 1,
                in_place_update: 1,
                ..Default::default()
            },
        );
        let d = job_diff(Some(&job(1)), &job(2), Some(&u));
        assert_eq!(serde_json::to_value(&d).unwrap(), recorded_diff());
    }

    // req: SCH-006 (a new job diffs as added)
    #[test]
    fn a_new_job_is_added() {
        let u = updates(
            "g",
            DesiredUpdates {
                place: 3,
                ..Default::default()
            },
        );
        let d = job_diff(None, &job(3), Some(&u));
        assert_eq!(d.r#type, DIFF_ADDED);
        assert_eq!(d.id, "fixture-jobs");
        assert!(
            d.fields
                .iter()
                .flatten()
                .any(|f| f.name == "Type" && f.new == "service")
        );
        assert!(d.objects.iter().flatten().any(|o| o.name == "Datacenters"));
        let g = &d.task_groups.as_ref().unwrap()[0];
        assert_eq!(g.r#type, DIFF_ADDED);
        assert_eq!(g.updates, Some(IndexMap::from([("create".to_string(), 3)])));
        let count = g
            .fields
            .iter()
            .flatten()
            .find(|f| f.name == "Count")
            .unwrap();
        assert_eq!(count.annotations, Some(vec!["forces create".to_string()]));
        let t = &g.tasks.as_ref().unwrap()[0];
        assert_eq!(
            (t.r#type.as_str(), t.annotations.clone()),
            (DIFF_ADDED, Some(vec!["forces create".to_string()]))
        );
        let driver = t
            .fields
            .iter()
            .flatten()
            .find(|f| f.name == "Driver")
            .unwrap();
        assert_eq!(
            (driver.r#type.as_str(), driver.new.as_str()),
            (DIFF_ADDED, "raw_exec")
        );
        assert!(t.fields.iter().flatten().all(|f| f.name != "Name"));
    }

    // req: SCH-006 (an unchanged job lists its groups and tasks as unchanged)
    #[test]
    fn an_unchanged_job_is_none() {
        let mut j = job(1);
        j.task_groups
            .as_mut()
            .unwrap()
            .push(group("empty", 1, None));
        let d = job_diff(Some(&j), &j, None);
        assert_eq!(d.r#type, DIFF_NONE);
        assert_eq!((d.fields.clone(), d.objects.clone()), (None, None));
        assert_eq!(
            types(&d),
            [
                ("empty".into(), DIFF_NONE.into(), vec![]),
                (
                    "g".into(),
                    DIFF_NONE.into(),
                    vec![("t".into(), DIFF_NONE.into(), None)]
                ),
            ]
        );
        let empty = &d.task_groups.as_ref().unwrap()[0];
        assert_eq!((empty.tasks.clone(), empty.updates.clone()), (None, None));
    }

    // req: SCH-006 (fields registration sets are not compared)
    #[test]
    fn registration_fields_are_not_compared() {
        assert_eq!(
            REGISTRATION_FIELDS,
            [
                "Version",
                "CreateIndex",
                "ModifyIndex",
                "JobModifyIndex",
                "Status",
                "StatusDescription",
                "Stable",
                "SubmitTime",
                "VersionTag",
                "NomadTokenID"
            ]
        );
        let stored = Job {
            version: 3,
            create_index: 4,
            modify_index: 5,
            job_modify_index: 5,
            status: "running".into(),
            status_description: "x".into(),
            stable: true,
            submit_time: 7,
            nomad_token_id: "accessor".into(),
            version_tag: Some(Box::default()),
            ..job(1)
        };
        let d = job_diff(Some(&stored), &job(1), None);
        assert_eq!(d.r#type, DIFF_NONE);
        assert_eq!(d.fields, None);
    }

    // req: SCH-006 (the count says what it forces)
    #[test]
    fn count_annotations() {
        let d = job_diff(Some(&job(2)), &job(1), None);
        let g = &d.task_groups.as_ref().unwrap()[0];
        let count = &g.fields.as_ref().unwrap()[0];
        assert_eq!(
            (count.name.as_str(), count.annotations.clone()),
            ("Count", Some(vec!["forces destroy".to_string()]))
        );
        assert_eq!(g.r#type, DIFF_EDITED);
    }

    // req: SCH-006 (a count that stays the same forces nothing)
    #[test]
    fn a_new_group_of_zero_forces_nothing() {
        let mut new = job(1);
        new.task_groups.as_mut().unwrap().push(group("h", 0, None));
        let d = job_diff(Some(&job(1)), &new, None);
        let h = &d.task_groups.as_ref().unwrap()[1];
        let count = h
            .fields
            .iter()
            .flatten()
            .find(|f| f.name == "Count")
            .unwrap();
        assert_eq!((count.new.as_str(), count.annotations.clone()), ("0", None));
    }

    // req: SCH-006 (a task says what its change forces)
    #[test]
    fn task_annotations() {
        let old = with_groups(Some(vec![group(
            "g",
            1,
            Some(vec![task("t", "/bin/sh"), task("gone", "/bin/sh")]),
        )]));
        let new = with_groups(Some(vec![group(
            "g",
            1,
            Some(vec![task("t", "/bin/bash")]),
        )]));
        let d = job_diff(Some(&old), &new, None);
        assert_eq!(d.r#type, DIFF_EDITED);
        assert_eq!(
            types(&d),
            [(
                "g".into(),
                DIFF_EDITED.into(),
                vec![
                    (
                        "gone".into(),
                        DIFF_DELETED.into(),
                        Some(vec!["forces destroy".to_string()])
                    ),
                    (
                        "t".into(),
                        DIFF_EDITED.into(),
                        Some(vec!["forces create/destroy update".to_string()])
                    ),
                ]
            )]
        );
        let t = &d.task_groups.as_ref().unwrap()[0].tasks.as_ref().unwrap()[1];
        let config = &t.objects.as_ref().unwrap()[0];
        assert_eq!(config.name, "Config");
        assert_eq!(super::fields_in(config)[0].new, "/bin/bash");
    }

    // req: SCH-006 (a renamed group is removed and added)
    #[test]
    fn a_renamed_group_is_deleted_and_added() {
        let old = job(2);
        let mut new = job(2);
        new.task_groups.as_mut().unwrap()[0].name = "h".into();
        let u = updates(
            "h",
            DesiredUpdates {
                place: 2,
                ..Default::default()
            },
        );
        let d = job_diff(Some(&old), &new, Some(&u));
        let create = Some(vec!["forces create".to_string()]);
        let destroy = Some(vec!["forces destroy".to_string()]);
        assert_eq!(
            types(&d),
            [
                (
                    "g".into(),
                    DIFF_DELETED.into(),
                    vec![("t".into(), DIFF_DELETED.into(), destroy)]
                ),
                (
                    "h".into(),
                    DIFF_ADDED.into(),
                    vec![("t".into(), DIFF_ADDED.into(), create)]
                ),
            ]
        );
        let groups = d.task_groups.as_ref().unwrap();
        assert_eq!(groups[0].updates, None);
        assert_eq!(
            groups[1].updates,
            Some(IndexMap::from([("create".to_string(), 2)]))
        );
    }

    // req: SCH-006 (missing groups and tasks)
    #[test]
    fn missing_groups_and_tasks_are_null() {
        let d = job_diff(Some(&with_groups(None)), &with_groups(None), None);
        assert_eq!(
            (d.r#type.as_str(), d.task_groups.clone()),
            (DIFF_NONE, None)
        );
        let d = job_diff(
            Some(&with_groups(None)),
            &with_groups(Some(vec![group("g", 1, None)])),
            None,
        );
        assert_eq!(types(&d), [("g".into(), DIFF_ADDED.into(), vec![])]);
        assert_eq!(d.r#type, DIFF_EDITED);
    }

    // req: SCH-006 (Updates list the planned non-zero counts, sorted)
    #[test]
    fn updates_list_non_zero_counts_sorted() {
        let u = updates(
            "g",
            DesiredUpdates {
                canary: 1,
                destructive_update: 3,
                disconnect: 1,
                ignore: 1,
                in_place_update: 2,
                migrate: 4,
                place: 5,
                preemptions: 2,
                reconnect: 1,
                reschedule_later: 1,
                reschedule_now: 1,
                stop: 6,
            },
        );
        let d = job_diff(Some(&job(1)), &job(1), Some(&u));
        let got: Vec<(String, u64)> = d.task_groups.unwrap()[0]
            .updates
            .clone()
            .unwrap()
            .into_iter()
            .collect();
        assert_eq!(
            got,
            [
                ("canary".to_string(), 1),
                ("create".to_string(), 5),
                ("create/destroy update".to_string(), 3),
                ("destroy".to_string(), 6),
                ("ignore".to_string(), 1),
                ("in-place update".to_string(), 2),
                ("migrate".to_string(), 4),
            ]
        );
        let none = updates("g", DesiredUpdates::default());
        let d = job_diff(Some(&job(1)), &job(1), Some(&none));
        assert_eq!(d.task_groups.unwrap()[0].updates, None);
    }
}

// req: SCH-006 (a null map entry is absent)
#[test]
fn null_entries_are_absent() {
    assert_eq!(
        fields_of(&json!({"Meta": {"a": null}}), &json!({"Meta": {"a": "1"}})),
        [field(DIFF_ADDED, "Meta[a]", "", "1")]
    );
}

// req: SCH-006 (a value that changes its kind goes and comes)
#[test]
fn a_changed_kind_is_deleted_and_added() {
    let (fields, objects) = diff_fields(
        Some(&json!({"X": "a"})),
        Some(&json!({"X": {"B": "c"}})),
        &[],
    );
    assert_eq!(fields, [field(DIFF_DELETED, "X", "a", "")]);
    assert_eq!(
        (objects[0].name.as_str(), objects[0].r#type.as_str()),
        ("X", DIFF_ADDED)
    );
}

// req: SCH-006 (same-named objects of one type sort by their contents)
#[test]
fn same_objects_sort_by_contents() {
    let (_, objects) = diff_fields(
        Some(&json!({})),
        Some(&json!({"Constraints": [{"RTarget": "b"}, {"RTarget": "a"}]})),
        &[],
    );
    let targets: Vec<String> = objects
        .iter()
        .map(|o| fields_in(o)[0].new.clone())
        .collect();
    assert_eq!(targets, ["a", "b"]);
}

// req: SCH-006 (a list of empty values is no list)
#[test]
fn empty_values_in_a_list_are_absent() {
    assert_eq!(
        diff_fields(
            Some(&json!({"Datacenters": [""]})),
            Some(&json!({"Datacenters": []})),
            &[]
        ),
        (vec![], vec![])
    );
    let (_, objects) = diff_fields(
        Some(&json!({"Datacenters": ["", "a"]})),
        Some(&json!({"Datacenters": ["b"]})),
        &[],
    );
    assert_eq!(
        fields_in(&objects[0]),
        vec![
            field(DIFF_ADDED, "Datacenters", "", "b"),
            field(DIFF_DELETED, "Datacenters", "a", ""),
        ]
    );
}

// req: SCH-006 (two changed blocks: a stable order, the same on every run)
#[test]
fn changed_blocks_keep_their_order() {
    let c = |r: &str| json!({"LTarget": "${attr.kernel.name}", "Operand": "=", "RTarget": r});
    let old = json!({"Constraints": [c("b"), c("a")]});
    let new = json!({"Constraints": [c("d"), c("c")]});
    let (_, objects) = diff_fields(Some(&old), Some(&new), &[]);
    let summary: Vec<(String, String)> = objects
        .iter()
        .map(|o| {
            let fields = fields_in(o);
            let rt = fields.iter().find(|f| f.name == "RTarget").unwrap();
            (o.r#type.clone(), format!("{}{}", rt.old, rt.new))
        })
        .collect();
    assert_eq!(
        summary,
        [
            (DIFF_ADDED.to_string(), "c".to_string()),
            (DIFF_ADDED.to_string(), "d".to_string()),
            (DIFF_DELETED.to_string(), "a".to_string()),
            (DIFF_DELETED.to_string(), "b".to_string()),
        ]
    );
    for _ in 0..3 {
        assert_eq!(diff_fields(Some(&old), Some(&new), &[]).1, objects);
    }
}

// req: SCH-006 (Q56: an element is equal whatever the order of its members)
#[test]
fn elements_match_in_any_order_of_their_members() {
    let task = |meta: &str| -> Task {
        let services = format!(r#"{{"Name": "s", "Meta": {{{meta}}}}}"#);
        serde_json::from_str(&format!(r#"{{"Services": [{services}]}}"#)).unwrap()
    };
    let (one, other) = (task(r#""a": "1", "b": "2""#), task(r#""b": "2", "a": "1""#));
    assert_ne!(
        serde_json::to_string(&one).unwrap(),
        serde_json::to_string(&other).unwrap()
    );
    assert_eq!(diff_fields(Some(&one), Some(&other), &[]), (vec![], vec![]));
    let (_, objects) = diff_fields(Some(&one), Some(&task(r#""a": "1""#)), &[]);
    assert_eq!(objects.len(), 2);
}

// req: SCH-006 (a job restored from an archive keeps the order of its keys; in
// another order it is no change, also where a value shows as JSON)
#[test]
fn values_shown_as_json_match_in_any_order_of_their_members() {
    let task = |config: &str| -> Task {
        serde_json::from_str(&format!(r#"{{"Config": {config}}}"#)).unwrap()
    };
    for (one, other) in [
        (
            r#"{"l": [[{"b": 1, "a": 2}]]}"#,
            r#"{"l": [[{"a": 2, "b": 1}]]}"#,
        ),
        (
            r#"{"Meta": {"k": {"b": 1, "a": 2}}}"#,
            r#"{"Meta": {"k": {"a": 2, "b": 1}}}"#,
        ),
    ] {
        let (one, other) = (task(one), task(other));
        let texts = [&one, &other].map(|t| serde_json::to_string(t).unwrap());
        assert_ne!(texts[0], texts[1]);
        assert_eq!(diff_fields(Some(&one), Some(&other), &[]), (vec![], vec![]));
        let (_, objects) = diff_fields(None, Some(&one), &[]);
        let fields = fields_in(&objects[0]);
        assert!(fields[0].new.contains(r#"{"a":2,"b":1}"#), "{fields:?}");
    }
}

// req: SCH-006 (a job of the state may nest deeper than a JSON reader goes)
#[test]
fn deep_elements_match_too() {
    let deep = (0..200).fold(json!(1), |v, _| json!({"a": v}));
    let (one, both) = (
        json!({"l": [deep]}),
        json!({"l": [{"b": 2}, deep, {"b": 2}]}),
    );
    let (fields, objects) = diff_fields(Some(&one), Some(&both), &[]);
    assert!(fields.is_empty());
    assert_eq!(objects.len(), 2);
    let deep_too = (0..200).fold(json!(2), |v, _| json!({"a": v}));
    let (_, objects) = diff_fields(Some(&one), Some(&json!({"l": [deep_too]})), &[]);
    assert_eq!(objects.len(), 2, "they differ");
    let (_, objects) = diff_fields(None, Some(&one), &[]);
    let text = serde_json::to_string(&objects).unwrap();
    assert_eq!(text.matches(r#""Name":"a""#).count(), 200);
}

// req: SCH-006 (Q55: a value is its text, not its JSON)
#[test]
fn escaped_text_is_shown_as_it_is() {
    assert_eq!(
        fields_of(
            &json!({}),
            &json!({"Meta": {"a\"b": "c\nd"}, "User": "\u{e9}\\\u{1}"})
        ),
        [
            field(DIFF_ADDED, "Meta[a\"b]", "", "c\nd"),
            field(DIFF_ADDED, "User", "", "\u{e9}\\\u{1}"),
        ]
    );
}
