//! In-place versus destructive updates (SCH-001, plan Q12).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use indexmap::IndexMap;
use kiyome_codec::Value;
use ronin_scheduler::update::{Change, change};
use ronin_structs::{
    Constraint, Consul, DisconnectStrategy, EphemeralDisk, Job, MigrateStrategy, NetworkResource,
    ReschedulePolicy, Resources, RestartPolicy, ScalingPolicy, Service, Task, TaskGroup,
    UpdateStrategy,
};

/// A named edit of the job.
type Edit = (&'static str, Box<dyn Fn(&mut Job)>);

fn job() -> Job {
    Job {
        id: "web".into(),
        version: 1,
        datacenters: Some(vec!["dc1".into()]),
        task_groups: Some(vec![TaskGroup {
            name: "g".into(),
            count: 2,
            tasks: Some(vec![Task {
                name: "t".into(),
                driver: "docker".into(),
                resources: Some(Box::new(Resources {
                    cpu: 100,
                    ..Default::default()
                })),
                ..Default::default()
            }]),
            ..Default::default()
        }]),
        ..Default::default()
    }
}

fn next(edit: impl FnOnce(&mut Job)) -> Job {
    let mut j = job();
    j.version = 2;
    edit(&mut j);
    j
}

fn grp(j: &mut Job) -> &mut TaskGroup {
    &mut j.task_groups.as_mut().unwrap()[0]
}

fn task(j: &mut Job) -> &mut Task {
    &mut grp(j).tasks.as_mut().unwrap()[0]
}

// req: SCH-001 (an allocation of the current version needs no update)
#[test]
fn same_version_is_no_change() {
    let old = job();
    assert_eq!(change(&old, &old, "g"), Change::None);
    // The version decides, even if the contents differ.
    let mut same = next(|j| task(j).driver = "exec".into());
    same.version = 1;
    assert_eq!(change(&old, &same, "g"), Change::None);
}

// req: SCH-001 (in-place updates: count, update, meta and similar)
#[test]
fn count_update_and_meta_are_in_place() {
    let old = job();
    let edits: Vec<Edit> = vec![
        ("nothing", Box::new(|_| {})),
        ("count", Box::new(|j| grp(j).count = 5)),
        (
            "max client disconnect, which does nothing",
            Box::new(|j| grp(j).max_client_disconnect = Some(1)),
        ),
        (
            "group update",
            Box::new(|j| {
                grp(j).update = Some(Box::new(UpdateStrategy {
                    max_parallel: 3,
                    ..Default::default()
                }));
            }),
        ),
        (
            "reschedule",
            Box::new(|j| {
                grp(j).reschedule_policy = Some(Box::new(ReschedulePolicy {
                    attempts: 9,
                    ..Default::default()
                }));
            }),
        ),
        (
            "migrate",
            Box::new(|j| {
                grp(j).migrate = Some(Box::new(MigrateStrategy::default()));
            }),
        ),
        (
            "group meta",
            Box::new(|j| grp(j).meta = Some(IndexMap::from([("k".into(), "v".into())]))),
        ),
        (
            "scaling",
            Box::new(|j| grp(j).scaling = Some(Box::new(ScalingPolicy::default()))),
        ),
        (
            "shutdown delay",
            Box::new(|j| grp(j).shutdown_delay = Some(5)),
        ),
        (
            "group services",
            Box::new(|j| {
                grp(j).services = Some(vec![Service {
                    name: "s".into(),
                    ..Default::default()
                }]);
            }),
        ),
        (
            "job meta",
            Box::new(|j| j.meta = Some(IndexMap::from([("k".into(), "v".into())]))),
        ),
        ("job priority", Box::new(|j| j.priority = 80)),
        ("job update", Box::new(|j| j.update.max_parallel = 4)),
    ];
    for (what, edit) in edits {
        let new = next(|j| edit(j));
        assert_eq!(change(&old, &new, "g"), Change::InPlace, "{what}");
    }
}

// req: SCH-001 (destructive updates: tasks, network, placement)
#[test]
fn task_and_placement_changes_are_destructive() {
    let old = job();
    let edits: Vec<Edit> = vec![
        (
            "task config",
            Box::new(|j| {
                task(j).config = Some(IndexMap::new());
            }),
        ),
        (
            "resources",
            Box::new(|j| task(j).resources.as_mut().unwrap().cpu = 200),
        ),
        ("driver", Box::new(|j| task(j).driver = "exec".into())),
        (
            "group network",
            Box::new(|j| {
                grp(j).networks = vec![NetworkResource {
                    mode: "bridge".into(),
                    ..Default::default()
                }]
                .into();
            }),
        ),
        (
            "group constraint",
            Box::new(|j| grp(j).constraints = Some(vec![Constraint::default()])),
        ),
        (
            "job datacenters",
            Box::new(|j| j.datacenters = Some(vec!["dc2".into()])),
        ),
        ("job node pool", Box::new(|j| j.node_pool = "gpu".into())),
        (
            "job constraint",
            Box::new(|j| j.constraints = Some(vec![Constraint::default()])),
        ),
        ("job affinity", Box::new(|j| j.affinities = Some(vec![]))),
        ("job spread", Box::new(|j| j.spreads = Some(vec![]))),
    ];
    for (what, edit) in edits {
        let new = next(|j| edit(j));
        assert_eq!(change(&old, &new, "g"), Change::Destructive, "{what}");
    }
}

// req: SCH-001 (destructive updates: every other setting of the group)
#[test]
fn other_changes_of_the_group_are_destructive() {
    let old = job();
    let edits: Vec<Edit> = vec![
        ("affinities", Box::new(|j| grp(j).affinities = Some(vec![]))),
        (
            "consul",
            Box::new(|j| grp(j).consul = Some(Box::new(Consul::default()))),
        ),
        (
            "disconnect",
            Box::new(|j| grp(j).disconnect = Some(Box::new(DisconnectStrategy::default()))),
        ),
        (
            "ephemeral disk",
            Box::new(|j| grp(j).ephemeral_disk = Some(Box::new(EphemeralDisk::default()))),
        ),
        (
            "volumes per allocation",
            Box::new(|j| grp(j).has_per_alloc_volumes = true),
        ),
        (
            "max run duration",
            Box::new(|j| grp(j).max_run_duration = Value::Int(1)),
        ),
        (
            "prevent reschedule on lost",
            Box::new(|j| grp(j).prevent_reschedule_on_lost = true),
        ),
        (
            "restart",
            Box::new(|j| grp(j).restart_policy = Some(Box::new(RestartPolicy::default()))),
        ),
        ("spreads", Box::new(|j| grp(j).spreads = Some(vec![]))),
        (
            "stop after client disconnect",
            Box::new(|j| grp(j).stop_after_client_disconnect = Some(1)),
        ),
        (
            "volumes",
            Box::new(|j| grp(j).volumes = Some(IndexMap::new())),
        ),
    ];
    for (what, edit) in edits {
        let new = next(|j| edit(j));
        assert_eq!(change(&old, &new, "g"), Change::Destructive, "{what}");
        // The same in both versions is no change.
        let mut old = job();
        edit(&mut old);
        assert_eq!(change(&old, &new, "g"), Change::InPlace, "{what}");
    }
}

// req: SCH-001 (a group the old version lacks is destructive)
#[test]
fn a_new_group_is_destructive() {
    let old = job();
    let new = next(|j| grp(j).name = "h".into());
    assert_eq!(change(&old, &new, "h"), Change::Destructive);
    // A group the new version lacks, too.
    assert_eq!(change(&old, &new, "g"), Change::Destructive);
    let mut empty = job();
    empty.task_groups = None;
    assert_eq!(change(&empty, &next(|_| {}), "g"), Change::Destructive);
}
