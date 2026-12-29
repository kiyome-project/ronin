//! Node filters: readiness, node pool, datacenters, drivers, host volumes
//! (public job, scheduling and volume docs).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use indexmap::IndexMap;
use ronin_scheduler::filters::{
    in_datacenters, in_pool, missing_driver, missing_host_volume, ready,
};
use ronin_scheduler::steps::Steps;
use ronin_structs::{
    ClientHostVolumeConfig, DrainStrategy, DriverInfo, Job, Node, Task, TaskGroup, VolumeRequest,
};

fn node() -> Node {
    Node {
        id: "n1".into(),
        status: "ready".into(),
        scheduling_eligibility: "eligible".into(),
        node_pool: "default".into(),
        ..Default::default()
    }
}

// req: SCH-002 (feasibility: node readiness)
#[test]
fn only_ready_eligible_undrained_nodes_pass() {
    assert!(ready(&node()));
    for n in [
        Node {
            status: "down".into(),
            ..node()
        },
        Node {
            status: "initializing".into(),
            ..node()
        },
        Node {
            scheduling_eligibility: "ineligible".into(),
            ..node()
        },
        Node {
            drain_strategy: Some(Box::new(DrainStrategy::default())),
            ..node()
        },
    ] {
        assert!(!ready(&n), "{n:?}");
    }
}

// req: SCH-002 (feasibility: node pools)
#[test]
fn jobs_default_to_the_default_pool() {
    let job = |pool: &str| Job {
        node_pool: pool.into(),
        ..Default::default()
    };
    let in_prod = Node {
        node_pool: "prod".into(),
        ..node()
    };
    assert!(in_pool(&job(""), &node()));
    assert!(!in_pool(&job(""), &in_prod));
    assert!(in_pool(&job("prod"), &in_prod));
    assert!(!in_pool(&job("prod"), &node()));
}

// req: SCH-004 (the built-in pool all takes every node: fixtures/sched/recorded/pools-and-datacenters.json, step all-dc2; system-mixed.json)
#[test]
fn the_all_pool_takes_every_node() {
    let all = Job {
        node_pool: "all".into(),
        ..Default::default()
    };
    let in_prod = Node {
        node_pool: "prod".into(),
        ..node()
    };
    assert!(in_pool(&all, &node()));
    assert!(in_pool(&all, &in_prod));
}

// req: SCH-002 (feasibility: datacenters, glob)
#[test]
fn datacenter_globs() {
    let p = |v: &[&str]| v.iter().map(ToString::to_string).collect::<Vec<_>>();
    assert!(in_datacenters(&p(&["*"]), "dc1", &mut Steps::default()));
    assert!(in_datacenters(&p(&[]), "dc1", &mut Steps::default()));
    assert!(in_datacenters(&p(&["dc1"]), "dc1", &mut Steps::default()));
    assert!(!in_datacenters(&p(&["dc1"]), "dc10", &mut Steps::default()));
    assert!(in_datacenters(
        &p(&["dc2", "dc1"]),
        "dc1",
        &mut Steps::default()
    ));
    let glob = p(&["us-*-1"]);
    assert!(in_datacenters(&glob, "us-east-1", &mut Steps::default()));
    assert!(in_datacenters(&glob, "us--1", &mut Steps::default()));
    assert!(!in_datacenters(&glob, "us-east-2", &mut Steps::default()));
    assert!(!in_datacenters(&glob, "eu-west-1", &mut Steps::default()));
    assert!(in_datacenters(
        &p(&["*-1"]),
        "us-east-1",
        &mut Steps::default()
    ));
    assert!(in_datacenters(
        &p(&["us*"]),
        "us-east-1",
        &mut Steps::default()
    ));
    // No other metacharacters.
    assert!(!in_datacenters(&p(&["dc?"]), "dc1", &mut Steps::default()));
    assert!(in_datacenters(&p(&["dc?"]), "dc?", &mut Steps::default()));
}

fn group(drivers: &[&str]) -> TaskGroup {
    TaskGroup {
        name: "g".into(),
        tasks: Some(
            drivers
                .iter()
                .enumerate()
                .map(|(i, d)| Task {
                    name: format!("t{i}"),
                    driver: (*d).to_owned(),
                    ..Default::default()
                })
                .collect(),
        ),
        ..Default::default()
    }
}

// req: SCH-002 (feasibility: drivers)
#[test]
fn drivers_must_be_detected_and_healthy() {
    let info = |detected, healthy| {
        Some(DriverInfo {
            detected,
            healthy,
            ..Default::default()
        })
    };
    let n = Node {
        drivers: Some(IndexMap::from([
            ("docker".to_string(), info(true, true)),
            ("exec".to_string(), info(true, false)),
            ("java".to_string(), info(false, true)),
            ("qemu".to_string(), None),
        ])),
        ..node()
    };
    assert_eq!(
        missing_driver(&group(&["docker", "docker"]), &n, &mut Steps::default()),
        None
    );
    for d in ["exec", "java", "qemu", "raw_exec"] {
        assert_eq!(
            missing_driver(&group(&["docker", d]), &n, &mut Steps::default()),
            Some(d.to_owned())
        );
    }
    assert_eq!(
        missing_driver(&group(&["docker"]), &node(), &mut Steps::default()),
        Some("docker".into())
    );
    assert_eq!(
        missing_driver(&TaskGroup::default(), &node(), &mut Steps::default()),
        None
    );
}

// req: SCH-002 (feasibility: host volumes)
#[test]
fn host_volumes_must_exist_and_be_writable_when_needed() {
    let vol = |source: &str, read_only: bool| {
        Some(VolumeRequest {
            r#type: "host".into(),
            source: source.into(),
            read_only,
            ..Default::default()
        })
    };
    let with = |volumes: Vec<(&str, Option<VolumeRequest>)>| TaskGroup {
        volumes: Some(
            volumes
                .into_iter()
                .map(|(k, v)| (k.to_owned(), v))
                .collect(),
        ),
        ..Default::default()
    };
    let config = |read_only| {
        Some(ClientHostVolumeConfig {
            read_only,
            ..Default::default()
        })
    };
    let n = Node {
        host_volumes: Some(IndexMap::from([
            ("data".to_string(), config(false)),
            ("certs".to_string(), config(true)),
        ])),
        ..node()
    };
    assert_eq!(
        missing_host_volume(
            &with(vec![("a", vol("data", false)), ("b", vol("certs", true))]),
            &n,
            &mut Steps::default()
        ),
        None
    );
    assert_eq!(
        missing_host_volume(
            &with(vec![("a", vol("certs", false))]),
            &n,
            &mut Steps::default()
        ),
        Some("certs".into())
    );
    assert_eq!(
        missing_host_volume(
            &with(vec![("a", vol("logs", true))]),
            &n,
            &mut Steps::default()
        ),
        Some("logs".into())
    );
    // One that is there is not looked up once the steps are spent.
    let mut spent = Steps::default();
    spent.limit(0);
    assert_eq!(
        missing_host_volume(&with(vec![("a", vol("data", false))]), &n, &mut spent),
        Some("data".into())
    );
    // Not host volumes: not checked here.
    let csi = Some(VolumeRequest {
        r#type: "csi".into(),
        source: "ebs".into(),
        ..Default::default()
    });
    assert_eq!(
        missing_host_volume(
            &with(vec![("a", csi), ("b", None)]),
            &n,
            &mut Steps::default()
        ),
        None
    );
    assert_eq!(
        missing_host_volume(&TaskGroup::default(), &n, &mut Steps::default()),
        None
    );
}

// req: SCH-002 (feasibility: datacenters, glob)
#[test]
fn glob_parts_do_not_overlap() {
    let p = |v: &str| vec![v.to_owned()];
    assert!(!in_datacenters(&p("a*a"), "a", &mut Steps::default()));
    assert!(in_datacenters(&p("a*a"), "aa", &mut Steps::default()));
    assert!(in_datacenters(
        &p("a*b*c"),
        "a-b-b-c",
        &mut Steps::default()
    ));
    assert!(!in_datacenters(&p("a*b*c"), "a-c-b", &mut Steps::default()));
    // Each part is found after the previous one.
    assert!(!in_datacenters(
        &p("a*b*b*c"),
        "a-b-c",
        &mut Steps::default()
    ));
    assert!(in_datacenters(
        &p("a*b*b*c"),
        "a-b-b-c",
        &mut Steps::default()
    ));
}
