//! Job canonicalization (JS-004; recorded scenario `jobs.toml`: the
//! `register` request and the stored job in `versions`; public jobspec
//! docs for other job types).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use ronin_jobspec::canonical::canonicalize;
use ronin_structs::Job;
use serde_json::{Value, json};

const SECOND: i64 = 1_000_000_000;

fn fixtures(path: &str) -> String {
    std::fs::read_to_string(format!(
        "{}/../../fixtures/api/{path}",
        env!("CARGO_MANIFEST_DIR")
    ))
    .unwrap()
}

/// The `Job` of the scenario step `name`'s request body.
fn submitted(name: &str) -> Value {
    let scenario: toml::Value = toml::from_str(&fixtures("scenarios/jobs.toml")).unwrap();
    let step = scenario["step"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["name"].as_str() == Some(name))
        .unwrap();
    let body: Value = serde_json::from_str(step["body"].as_str().unwrap()).unwrap();
    body["Job"].clone()
}

fn job(raw: &Value) -> Job {
    canonicalize(raw, "global").unwrap()
}

/// Keys registration sets itself, left out of the comparison.
const REGISTERED: &[&str] = &[
    "CreateIndex",
    "ModifyIndex",
    "JobModifyIndex",
    "SubmitTime",
    "Status",
    "Version",
    "Stable",
    "NomadTokenID",
];

// req: JS-004 (the recorded job is stored as canonicalized)
#[test]
fn the_recorded_job_canonicalizes_as_stored() {
    let recorded: Value = serde_json::from_str(&fixtures("recorded/jobs.json")).unwrap();
    let versions = recorded["steps"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["name"] == "versions")
        .unwrap();
    let mut stored = versions["response"]["body"]["Versions"][0].clone();
    let mut ours = serde_json::to_value(job(&submitted("register"))).unwrap();
    for key in REGISTERED {
        stored.as_object_mut().unwrap().remove(*key);
        ours.as_object_mut().unwrap().remove(*key);
    }
    assert_eq!(ours, stored);
}

fn batch(kind: &str) -> Value {
    json!({
        "ID": "b", "Name": "b", "Type": kind,
        "TaskGroups": [{"Name": "g", "Tasks": [{"Name": "t", "Driver": "raw_exec"}]}]
    })
}

// req: JS-004 (batch defaults from the restart and reschedule docs)
#[test]
fn batch_defaults() {
    let j = job(&batch("batch"));
    let g = &j.task_groups.as_ref().unwrap()[0];
    let restart = g.restart_policy.as_ref().unwrap();
    assert_eq!(
        (
            restart.attempts,
            restart.delay,
            restart.interval,
            restart.mode.as_str()
        ),
        (3, 15 * SECOND, 24 * 3600 * SECOND, "fail")
    );
    let r = g.reschedule_policy.as_ref().unwrap();
    assert_eq!(
        (
            r.attempts,
            r.interval,
            r.delay,
            r.delay_function.as_str(),
            r.unlimited
        ),
        (1, 24 * 3600 * SECOND, 5 * SECOND, "constant", false)
    );
    assert!(g.update.is_none());
    assert!(g.migrate.is_none());
    let t = &g.tasks.as_ref().unwrap()[0];
    assert_eq!(t.restart_policy.as_ref(), Some(restart));
}

// req: JS-004 (reschedule does not apply to system or sysbatch jobs)
#[test]
fn system_jobs_get_no_reschedule_policy() {
    for kind in ["system", "sysbatch"] {
        let j = job(&batch(kind));
        let g = &j.task_groups.as_ref().unwrap()[0];
        assert!(g.reschedule_policy.is_none(), "{kind}");
        assert!(g.update.is_none(), "{kind}");
    }
    let system = job(&batch("system"));
    let restart = system.task_groups.unwrap()[0]
        .restart_policy
        .clone()
        .unwrap();
    assert_eq!((restart.attempts, restart.interval), (2, 1800 * SECOND));
    let sysbatch = job(&batch("sysbatch"));
    let restart = sysbatch.task_groups.unwrap()[0]
        .restart_policy
        .clone()
        .unwrap();
    assert_eq!(
        (restart.attempts, restart.interval),
        (3, 24 * 3600 * SECOND)
    );
}

// req: JS-004 (values the job sets are kept; only missing keys are filled)
#[test]
fn set_values_are_kept() {
    let j = job(&json!({
        "ID": "s", "Name": "s", "Priority": 70, "Region": "eu",
        "Update": {"MaxParallel": 3},
        "TaskGroups": [{
            "Name": "g",
            "RestartPolicy": {"Attempts": 0},
            "EphemeralDisk": {"SizeMB": 10},
            "Update": {"Canary": 1},
            "Tasks": [{
                "Name": "t", "Driver": "exec", "KillTimeout": SECOND,
                "Resources": {"CPU": 500},
                "LogConfig": {"MaxFiles": 2},
                "Identity": {"Name": "mine"}
            }]
        }]
    }));
    assert_eq!(
        (j.priority, j.region.as_str(), j.r#type.as_str()),
        (70, "eu", "service")
    );
    assert_eq!((j.update.max_parallel, j.update.stagger), (3, 30 * SECOND));
    let g = &j.task_groups.as_ref().unwrap()[0];
    let restart = g.restart_policy.as_ref().unwrap();
    assert_eq!((restart.attempts, restart.delay), (0, 15 * SECOND));
    assert_eq!(g.ephemeral_disk.as_ref().unwrap().size_mb, 10);
    let u = g.update.as_ref().unwrap();
    assert_eq!(
        (u.canary, u.max_parallel, u.health_check.as_str()),
        (1, 3, "checks")
    );
    let t = &g.tasks.as_ref().unwrap()[0];
    assert_eq!(t.kill_timeout, SECOND);
    let res = t.resources.as_ref().unwrap();
    assert_eq!((res.cpu, res.memory_mb), (500, 300));
    let logs = t.log_config.as_ref().unwrap();
    assert_eq!((logs.max_files, logs.max_file_size_mb), (2, 10));
    assert_eq!(t.identity.as_ref().unwrap().name, "mine");
    assert_eq!(t.restart_policy.as_ref().unwrap().attempts, 0);
}

// req: JS-004 (a missing count is 1; an explicit 0 stays)
#[test]
fn a_missing_count_is_one_and_an_explicit_zero_stays() {
    let j = job(&json!({
        "ID": "c", "Name": "c",
        "TaskGroups": [{"Name": "a"}, {"Name": "b", "Count": 0}, {"Name": "c", "Count": null}]
    }));
    let counts: Vec<i64> = j.task_groups.unwrap().iter().map(|g| g.count).collect();
    assert_eq!(counts, [1, 0, 1]);
}

// req: JS-004 (documented resource defaults)
#[test]
fn missing_resources_get_the_documented_defaults() {
    let j = job(&batch("service"));
    let t = &j.task_groups.unwrap()[0].tasks.clone().unwrap()[0];
    let res = t.resources.as_ref().unwrap();
    assert_eq!((res.cpu, res.memory_mb), (100, 300));
}

// req: JS-004 (what is not a job is a decoding error)
#[test]
fn a_non_object_is_an_error() {
    assert!(canonicalize(&json!("job"), "global").is_err());
    // Values of the wrong type are no zeros: they stay, and fail to decode.
    assert!(canonicalize(&json!({"Priority": "high"}), "global").is_err());
    let resources =
        json!({"TaskGroups": [{"Name": "g", "Tasks": [{"Name": "t", "Resources": 5}]}]});
    assert!(canonicalize(&resources, "global").is_err());
    assert!(canonicalize(&json!({"TaskGroups": "x"}), "global").is_err());
    assert!(canonicalize(&json!({"TaskGroups": [{"Tasks": 3}]}), "global").is_err());
    // Blocks that are no objects stay as they are, and fail to decode.
    assert!(
        canonicalize(
            &json!({
                "Update": 5,
                "TaskGroups": [{"Name": "g", "RestartPolicy": 7, "Tasks": [{"Name": "t"}]}]
            }),
            "global"
        )
        .is_err()
    );
}

// req: JS-003 (null is the same as a missing key, as Go clients send it)
#[test]
fn null_values_are_missing() {
    let j = job(&json!({
        "ID": "n", "Name": null, "ParentID": null, "Stop": null, "AllAtOnce": null,
        "TaskGroups": [{
            "Name": "g", "Meta": null,
            "Tasks": [{"Name": "t", "Driver": "exec", "User": null,
                       "Config": {"command": "/bin/true", "args": null}}]
        }]
    }));
    // A missing name takes the ID (Q133).
    assert_eq!((j.name.as_str(), j.stop), ("n", false));
    let t = &j.task_groups.unwrap()[0].tasks.clone().unwrap()[0];
    let config = t.config.as_ref().unwrap();
    assert!(
        config.contains_key("args"),
        "config is the driver's: kept as given"
    );
}

// req: JS-004 (the job update strategy: service and system jobs only)
#[test]
fn only_service_and_system_jobs_get_an_update_strategy() {
    for kind in ["batch", "sysbatch"] {
        assert_eq!(
            job(&batch(kind)).update,
            ronin_structs::UpdateStrategy::default(),
            "{kind}"
        );
    }
    for kind in ["service", "system"] {
        let u = job(&batch(kind)).update;
        assert_eq!((u.max_parallel, u.stagger), (1, 30 * SECOND), "{kind}");
    }
}

// req: JS-004 (a job `Update` with `MaxParallel` 0 gets no `Stagger`,
// one that leaves `MaxParallel` out or sets it gets both defaults; its
// group's update is filled as always: recorded `backlog` `mp0-read`,
// `system` `svc-dead`)
#[test]
fn a_zero_max_parallel_job_update_gets_no_stagger() {
    for kind in ["service", "system"] {
        let mut raw = batch(kind);
        raw["Update"] = json!({"MaxParallel": 0});
        let j = job(&raw);
        assert_eq!((j.update.max_parallel, j.update.stagger), (0, 0), "{kind}");
        raw["Update"] = json!({"MaxParallel": 2});
        let u = job(&raw).update;
        assert_eq!((u.max_parallel, u.stagger), (2, 30 * SECOND), "{kind}");
        raw["Update"] = json!({"Canary": 1});
        let u = job(&raw).update;
        assert_eq!((u.max_parallel, u.stagger), (1, 30 * SECOND), "{kind}");
    }
    let mut raw = batch("service");
    raw["Update"] = json!({"MaxParallel": 0});
    let group = job(&raw).task_groups.unwrap()[0].update.clone().unwrap();
    assert_eq!((group.max_parallel, group.stagger), (0, 30 * SECOND));
}

// req: JS-004 (zeros the docs give defaults for: job priority, datacenters,
// task CPU and memory)
#[test]
fn documented_zeros_fall_back_to_defaults() {
    let j = job(&json!({
        "ID": "z", "Priority": 0, "Datacenters": [],
        "TaskGroups": [{"Name": "g", "Tasks": [
            {"Name": "zero", "Resources": {"CPU": 0, "MemoryMB": 0}},
            {"Name": "cores", "Resources": {"Cores": 2, "CPU": 0}}
        ]}]
    }));
    assert_eq!(j.priority, 50);
    assert_eq!(j.datacenters, Some(vec!["*".to_string()]));
    let tasks = j.task_groups.unwrap()[0].tasks.clone().unwrap();
    let zero = tasks[0].resources.as_ref().unwrap();
    assert_eq!((zero.cpu, zero.memory_mb), (100, 300));
    let cores = tasks[1].resources.as_ref().unwrap();
    assert_eq!(
        (cores.cpu, cores.cores, cores.memory_mb),
        (0, 2, 300),
        "reserved cores replace the CPU share"
    );
}

// req: JS-004 (a job without a region runs in the servers' region)
#[test]
fn the_region_is_the_servers() {
    let raw = json!({"ID": "r", "TaskGroups": [{"Name": "g"}]});
    assert_eq!(canonicalize(&raw, "eu").unwrap().region, "eu");
    let mut set = raw.clone();
    set["Region"] = json!("us");
    assert_eq!(canonicalize(&set, "eu").unwrap().region, "us");
}

// req: JS-004 (an empty periodic time zone is UTC, Q120)
#[test]
fn periodic_time_zone_defaults_to_utc() {
    let mut raw = batch("batch");
    raw["Periodic"] = json!({"Enabled": true, "Spec": "@hourly", "SpecType": "cron"});
    assert_eq!(job(&raw).periodic.unwrap().time_zone, "UTC");
    raw["Periodic"]["TimeZone"] = json!("");
    assert_eq!(job(&raw).periodic.unwrap().time_zone, "UTC");
    assert!(job(&batch("batch")).periodic.is_none());
}

// req: JS-004 (an explicit time zone stays, Q120)
#[test]
fn an_explicit_time_zone_stays() {
    let mut raw = batch("batch");
    raw["Periodic"] = json!({"Enabled": true, "Spec": "@hourly", "TimeZone": "Europe/Zurich"});
    assert_eq!(job(&raw).periodic.unwrap().time_zone, "Europe/Zurich");
}

// req: JS-004 (an empty parameterized payload is optional, Q120)
#[test]
fn parameterized_payload_defaults_to_optional() {
    let mut raw = batch("batch");
    raw["ParameterizedJob"] = json!({});
    assert_eq!(job(&raw).parameterized_job.unwrap().payload, "optional");
    raw["ParameterizedJob"] = json!({"Payload": ""});
    assert_eq!(job(&raw).parameterized_job.unwrap().payload, "optional");
    assert!(job(&batch("batch")).parameterized_job.is_none());
}

// req: JS-004 (an explicit payload rule stays, Q120)
#[test]
fn an_explicit_payload_stays() {
    let mut raw = batch("batch");
    raw["ParameterizedJob"] = json!({"Payload": "required"});
    assert_eq!(job(&raw).parameterized_job.unwrap().payload, "required");
}

// req: JS-004 (a job without a name takes its ID: missing, `null` or
// empty; a given name stays; recorded `backlog` `noname-read`, Q133)
#[test]
fn a_missing_name_takes_the_id() {
    let mut raw = json!({"ID": "noname", "TaskGroups": []});
    assert_eq!(job(&raw).name, "noname");
    for empty in [Value::Null, json!("")] {
        raw["Name"] = empty;
        assert_eq!(job(&raw).name, "noname");
    }
    raw["Name"] = json!("given");
    assert_eq!(job(&raw).name, "given");
    assert_eq!(job(&json!({"Name": ""})).name, "", "no ID: nothing to take");
}

// req: JS-004 (as recorded, `allocs.json`, `old-word`: the server drops
// `max_client_disconnect`, whoever sends it; `disconnect` stays)
#[test]
fn max_client_disconnect_is_dropped() {
    let group = json!({
        "Name": "g",
        "MaxClientDisconnect": 3_600_000_000_000_i64,
        "Disconnect": {"LostAfter": 60_000_000_000_i64},
    });
    let job = job(&json!({"ID": "a", "TaskGroups": [group]}));
    let group = &job.task_groups.unwrap()[0];
    assert_eq!(group.max_client_disconnect, None);
    let lost_after = group.disconnect.as_ref().unwrap().lost_after;
    assert_eq!(lost_after, 60_000_000_000);
}
