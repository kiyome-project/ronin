//! `distinct_hosts` and `distinct_property` (public `constraint` block
//! docs).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use indexmap::IndexMap;
use ronin_scheduler::distinct::{Distinct, DistinctViolation, Proposed};
use ronin_scheduler::steps::Steps;
use ronin_scheduler::testing::MemView;
use ronin_structs::{Allocation, Constraint, Job, Node, TaskGroup};

fn node(id: &str, rack: Option<&str>) -> Node {
    Node {
        id: id.into(),
        meta: rack.map(|r| IndexMap::from([("rack".to_string(), r.to_string())])),
        ..Default::default()
    }
}

fn alloc(id: &str, node: &str, group: &str) -> Allocation {
    Allocation {
        id: id.into(),
        node_id: node.into(),
        namespace: "default".into(),
        job_id: "web".into(),
        task_group: group.into(),
        desired_status: "run".into(),
        client_status: "running".into(),
        ..Default::default()
    }
}

fn hosts() -> Constraint {
    Constraint {
        operand: "distinct_hosts".into(),
        r_target: "true".into(),
        ..Default::default()
    }
}

fn property(limit: &str) -> Constraint {
    Constraint {
        l_target: "${meta.rack}".into(),
        operand: "distinct_property".into(),
        r_target: limit.into(),
    }
}

fn group(name: &str, constraints: Vec<Constraint>) -> TaskGroup {
    TaskGroup {
        name: name.into(),
        constraints: Some(constraints),
        ..Default::default()
    }
}

fn job(constraints: Vec<Constraint>) -> Job {
    Job {
        id: "web".into(),
        namespace: "default".into(),
        constraints: Some(constraints),
        ..Default::default()
    }
}

fn view(allocs: Vec<Allocation>) -> MemView {
    let mut v = MemView::new("global")
        .with_node(node("n1", Some("r1")))
        .with_node(node("n2", Some("r1")))
        .with_node(node("n3", Some("r1")))
        .with_node(node("n4", Some("r2")))
        .with_node(node("bare", None));
    for a in allocs {
        v = v.with_alloc(a);
    }
    v
}

fn allows(d: &Distinct, v: &MemView, id: &str) -> Result<(), DistinctViolation> {
    d.allows(v.nodes.iter().find(|n| n.id == id).unwrap(), "global")
}

// req: SCH-002 (feasibility: distinct_hosts)
#[test]
fn distinct_hosts_at_job_level_counts_every_group() {
    let v = view(vec![alloc("a1", "n1", "api")]);
    let d = Distinct::new(
        &v,
        &job(vec![hosts()]),
        &group("web", vec![]),
        &[],
        &mut Steps::default(),
    );
    assert_eq!(allows(&d, &v, "n1"), Err(DistinctViolation::Hosts));
    assert_eq!(allows(&d, &v, "n2"), Ok(()));
}

// req: SCH-002 (feasibility: distinct_hosts)
#[test]
fn distinct_hosts_at_group_level_counts_its_group() {
    let v = view(vec![alloc("a1", "n1", "api"), alloc("a2", "n2", "web")]);
    let d = Distinct::new(
        &v,
        &job(vec![]),
        &group("web", vec![hosts()]),
        &[],
        &mut Steps::default(),
    );
    assert_eq!(allows(&d, &v, "n1"), Ok(()));
    assert_eq!(allows(&d, &v, "n2"), Err(DistinctViolation::Hosts));
    // Without the constraint, anything goes.
    let free = Distinct::new(
        &v,
        &job(vec![]),
        &group("web", vec![]),
        &[],
        &mut Steps::default(),
    );
    assert_eq!(allows(&free, &v, "n2"), Ok(()));
}

// req: SCH-002 (feasibility: distinct_hosts)
#[test]
fn proposed_placements_count() {
    let v = view(vec![]);
    let planned = [Proposed {
        node_id: "n3",
        task_group: "web",
    }];
    let d = Distinct::new(
        &v,
        &job(vec![]),
        &group("web", vec![hosts()]),
        &planned,
        &mut Steps::default(),
    );
    assert_eq!(allows(&d, &v, "n3"), Err(DistinctViolation::Hosts));
    let other = [Proposed {
        node_id: "n3",
        task_group: "api",
    }];
    let d = Distinct::new(
        &v,
        &job(vec![]),
        &group("web", vec![hosts()]),
        &other,
        &mut Steps::default(),
    );
    assert_eq!(allows(&d, &v, "n3"), Ok(()));
}

// req: SCH-002 (feasibility: distinct_property)
#[test]
fn distinct_property_allows_its_count_per_value() {
    let v = view(vec![alloc("a1", "n1", "web")]);
    let planned = [Proposed {
        node_id: "n2",
        task_group: "web",
    }];
    let key = "${meta.rack} distinct_property 2".to_string();
    let d = Distinct::new(
        &v,
        &job(vec![]),
        &group("web", vec![property("2")]),
        &planned,
        &mut Steps::default(),
    );
    assert_eq!(allows(&d, &v, "n3"), Err(DistinctViolation::Property(key)));
    assert_eq!(allows(&d, &v, "n4"), Ok(()));
    // Default count 1, at job level across groups.
    let one = Constraint {
        r_target: String::new(),
        ..property("")
    };
    let v = view(vec![alloc("a1", "n1", "api")]);
    let d = Distinct::new(
        &v,
        &job(vec![one]),
        &group("web", vec![]),
        &[],
        &mut Steps::default(),
    );
    assert!(allows(&d, &v, "n2").is_err());
    assert_eq!(allows(&d, &v, "n4"), Ok(()));
}

// req: SCH-002 (feasibility: distinct_property)
#[test]
fn invalid_counts_refuse_every_node() {
    let v = view(vec![]);
    for limit in ["0", "-1", "many"] {
        let d = Distinct::new(
            &v,
            &job(vec![]),
            &group("web", vec![property(limit)]),
            &[],
            &mut Steps::default(),
        );
        assert!(allows(&d, &v, "n4").is_err(), "{limit}");
    }
}

// req: SCH-002 (feasibility: distinct_hosts, distinct_property)
#[test]
fn stopped_allocations_do_not_count() {
    let stopped = Allocation {
        desired_status: "stop".into(),
        ..alloc("a1", "n1", "web")
    };
    let done = Allocation {
        client_status: "complete".into(),
        ..alloc("a2", "n1", "web")
    };
    let other_job = Allocation {
        job_id: "api".into(),
        ..alloc("a3", "n1", "web")
    };
    let v = view(vec![stopped, done, other_job]);
    let d = Distinct::new(
        &v,
        &job(vec![]),
        &group("web", vec![hosts(), property("1")]),
        &[],
        &mut Steps::default(),
    );
    assert_eq!(allows(&d, &v, "n1"), Ok(()));
}

// req: SCH-002 (feasibility: distinct_property)
#[test]
fn nodes_without_the_property_are_refused() {
    let v = view(vec![]);
    let d = Distinct::new(
        &v,
        &job(vec![]),
        &group("web", vec![property("3")]),
        &[],
        &mut Steps::default(),
    );
    assert!(allows(&d, &v, "bare").is_err());
    assert_eq!(allows(&d, &v, "n1"), Ok(()));
}

// req: SCH-002 (feasibility: distinct_hosts)
#[test]
fn distinct_hosts_false_does_nothing() {
    let v = view(vec![alloc("a1", "n1", "web")]);
    let off = Constraint {
        r_target: "false".into(),
        ..hosts()
    };
    let d = Distinct::new(
        &v,
        &job(vec![]),
        &group("web", vec![off]),
        &[],
        &mut Steps::default(),
    );
    assert_eq!(allows(&d, &v, "n1"), Ok(()));
    // Set without a value: on.
    let bare = Constraint {
        r_target: String::new(),
        ..hosts()
    };
    let d = Distinct::new(
        &v,
        &job(vec![]),
        &group("web", vec![bare]),
        &[],
        &mut Steps::default(),
    );
    assert_eq!(allows(&d, &v, "n1"), Err(DistinctViolation::Hosts));
}

// req: SCH-002 (feasibility: distinct_property)
#[test]
fn allocations_on_unknown_or_propertyless_nodes_count_nothing() {
    let v = view(vec![alloc("a1", "bare", "web"), alloc("a2", "gone", "web")]);
    let d = Distinct::new(
        &v,
        &job(vec![]),
        &group("web", vec![property("1")]),
        &[],
        &mut Steps::default(),
    );
    assert_eq!(allows(&d, &v, "n1"), Ok(()));
}
