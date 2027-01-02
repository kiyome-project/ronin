//! Job canonicalization: the defaults the servers fill into a submitted
//! job (JS-004, the part this milestone needs; jobs HTTP API plan Q5).
//!
//! Defaults are filled into the submitted JSON before it is decoded. A
//! `null` member counts as missing (outside a task's driver `Config`), as
//! Go's decoder leaves a field unset on `null`. A key that is missing gets
//! its default, a block that is missing gets the whole default block, and
//! a value the job sets (an explicit `0` too) stays. The defaults and their sources:
//!
//! - recorded fixture `jobs.toml` (`register`, stored as in `versions`),
//!   for service jobs: the job's namespace, node pool, priority, region,
//!   type and datacenters; the job `Update` (`MaxParallel`, `Stagger`
//!   only; also for system jobs, whose pacing reads it, not for batch
//!   jobs; no `Stagger` when `MaxParallel` is 0, recorded for a service
//!   job, `backlog` `mp0-read`, provisional for system jobs); the group's
//!   count, ephemeral disk, migrate, reschedule,
//!   restart and update blocks; the task's kill timeout, logs, restart
//!   policy (the group's) and workload identity;
//! - public jobspec docs (2.1.x pages): restart and reschedule for batch
//!   jobs (sysbatch restarts as batch, provisional), no reschedule for
//!   system and sysbatch jobs, and task resources (100 MHz, 300 MB).
//!
//! A few zeros fall back to their default too, where the docs say so or
//! give a default a zero cannot mean: a job priority of 0 (docs: "will
//! fallback to `job_default_priority`", 50 by default), empty datacenters
//! (`["*"]`), and a task's CPU (unless it reserves cores, which replace
//! it) and memory. A missing region is the servers' region.
//!
//! Migrate and the group update apply to service jobs only (provisional);
//! a group update starts from the keys the job's `Update` sets.

use ronin_structs::Job;
use serde_json::{Map, Value, json};

const SECOND: i64 = 1_000_000_000;
const MINUTE: i64 = 60 * SECOND;
const HOUR: i64 = 60 * MINUTE;

/// The job in `raw` (its submitted JSON) with the defaults filled in, for
/// servers in `region`.
///
/// # Errors
/// When `raw` does not decode as a job.
pub fn canonicalize(raw: &Value, region: &str) -> Result<Job, serde_json::Error> {
    let mut job = raw.clone();
    strip_nulls(&mut job);
    if let Value::Object(j) = &mut job {
        fill(
            j,
            &json!({
                "Namespace": "default",
                "NodePool": "default",
                "Region": region,
                "Type": "service",
            }),
        );
        fill_name(j);
        fill_zero(j, "Priority", &json!(50));
        fill_zero(j, "Datacenters", &json!(["*"]));
        let job_update = j.get("Update").cloned();
        let kind = j
            .get("Type")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
        if matches!(kind.as_str(), "service" | "system") {
            fill_block(j, "Update", &json!({"MaxParallel": 1}));
            // `MaxParallel` 0 turns updates off: no `Stagger` then
            // (recorded for a service job, `backlog` `mp0-read`;
            // provisional for system jobs, plan Q137).
            if let Some(Value::Object(update)) = j.get_mut("Update")
                && update.get("MaxParallel").and_then(Value::as_i64) != Some(0)
            {
                fill(update, &json!({"Stagger": 30 * SECOND}));
            }
        }
        fill_empty_string(j, "Periodic", "TimeZone", "UTC");
        fill_empty_string(j, "ParameterizedJob", "Payload", "optional");
        for group in objects(j, "TaskGroups") {
            canonical_group(group, &kind, job_update.as_ref());
        }
    }
    let mut job: Job = serde_json::from_value(job)?;
    for group in job.task_groups.iter_mut().flatten() {
        // Dropped without a word (recorded: `docs/protocol/scheduler.md`).
        group.max_client_disconnect = None;
    }
    Ok(job)
}

fn canonical_group(group: &mut Map<String, Value>, kind: &str, job_update: Option<&Value>) {
    fill(group, &json!({"Count": 1}));
    fill_block(group, "EphemeralDisk", &json!({"SizeMB": 300}));
    let batch = matches!(kind, "batch" | "sysbatch");
    fill_block(group, "RestartPolicy", &restart(batch));
    match kind {
        "service" => {
            fill_block(
                group,
                "ReschedulePolicy",
                &json!({
                    "Delay": 30 * SECOND,
                    "DelayFunction": "exponential",
                    "MaxDelay": HOUR,
                    "Unlimited": true,
                }),
            );
            fill_block(
                group,
                "Migrate",
                &json!({
                    "HealthCheck": "checks",
                    "HealthyDeadline": 5 * MINUTE,
                    "MaxParallel": 1,
                    "MinHealthyTime": 10 * SECOND,
                }),
            );
            if let Some(from_job) = job_update {
                fill_block(group, "Update", from_job);
            }
            fill_block(
                group,
                "Update",
                &json!({
                    "HealthCheck": "checks",
                    "HealthyDeadline": 5 * MINUTE,
                    "MaxParallel": 1,
                    "MinHealthyTime": 10 * SECOND,
                    "ProgressDeadline": 10 * MINUTE,
                    "Stagger": 30 * SECOND,
                }),
            );
        }
        "batch" => {
            fill_block(
                group,
                "ReschedulePolicy",
                &json!({
                    "Attempts": 1,
                    "Interval": 24 * HOUR,
                    "Delay": 5 * SECOND,
                    "DelayFunction": "constant",
                    "Unlimited": false,
                }),
            );
        }
        _ => {}
    }
    let group_restart = group.get("RestartPolicy").cloned().unwrap_or(Value::Null);
    for task in objects(group, "Tasks") {
        fill(task, &json!({"KillTimeout": 5 * SECOND}));
        fill_block(
            task,
            "LogConfig",
            &json!({"MaxFiles": 10, "MaxFileSizeMB": 10}),
        );
        fill_block(task, "RestartPolicy", &group_restart);
        fill_block(
            task,
            "Identity",
            &json!({"Audience": ["nomadproject.io"], "Name": "default"}),
        );
        fill_block(task, "Resources", &json!({}));
        if let Some(Value::Object(resources)) = task.get_mut("Resources") {
            if is_zero(resources.get("Cores")) {
                fill_zero(resources, "CPU", &json!(100));
            }
            fill_zero(resources, "MemoryMB", &json!(300));
        }
    }
}

/// The restart policy of batch jobs, or of service and system jobs.
fn restart(batch: bool) -> Value {
    let (attempts, interval) = if batch {
        (3, 24 * HOUR)
    } else {
        (2, 30 * MINUTE)
    };
    json!({"Attempts": attempts, "Delay": 15 * SECOND, "Interval": interval, "Mode": "fail"})
}

/// The objects in the list at `key` of `owner`, if it is a list.
fn objects<'a>(
    owner: &'a mut Map<String, Value>,
    key: &str,
) -> impl Iterator<Item = &'a mut Map<String, Value>> {
    let list = match owner.get_mut(key) {
        Some(Value::Array(list)) => list.as_mut_slice(),
        _ => &mut [],
    };
    list.iter_mut().filter_map(Value::as_object_mut)
}

/// Drops every `null` object member, so it counts as missing, as Go's
/// decoder leaves a field unset on `null`; a task's driver `Config` is the
/// driver's and stays as given.
fn strip_nulls(v: &mut Value) {
    match v {
        Value::Object(m) => {
            m.retain(|_, x| !x.is_null());
            for (key, x) in m.iter_mut() {
                if key != "Config" {
                    strip_nulls(x);
                }
            }
        }
        Value::Array(a) => a.iter_mut().for_each(strip_nulls),
        _ => {}
    }
}

/// Sets `field` of the block `block` to `value` when the block is present
/// and the field is missing, `null` or `""` (Q120).
fn fill_empty_string(target: &mut Map<String, Value>, block: &str, field: &str, value: &str) {
    if let Some(Value::Object(b)) = target.get_mut(block) {
        let empty = matches!(b.get(field), None | Some(Value::Null))
            || b.get(field).and_then(Value::as_str) == Some("");
        if empty {
            b.insert(field.to_owned(), json!(value));
        }
    }
}

/// Sets a missing or empty `Name` of the job `j` to its `ID`, when it has
/// one (recorded `backlog` `noname-read`; jobs HTTP API plan Q133). Nulls
/// are stripped before, so a `null` name is a missing one.
fn fill_name(j: &mut Map<String, Value>) {
    let Some(id) = j.get("ID").filter(|id| id.is_string()).cloned() else {
        return;
    };
    if j.get("Name").is_none_or(|n| n.as_str() == Some("")) {
        j.insert("Name".to_owned(), id);
    }
}

/// Sets `key` of `target` to `default` when it is missing, `0` or `[]`: for
/// the values whose docs say a zero falls back to the default.
fn fill_zero(target: &mut Map<String, Value>, key: &str, default: &Value) {
    if is_zero(target.get(key)) {
        target.insert(key.to_owned(), default.clone());
    }
}

/// Whether `v` is missing, `0` or `[]`.
fn is_zero(v: Option<&Value>) -> bool {
    match v {
        None => true,
        Some(Value::Number(n)) => n.as_f64() == Some(0.0),
        Some(Value::Array(a)) => a.is_empty(),
        Some(_) => false,
    }
}

/// Sets each key of `defaults` that `target` lacks or has as `null`.
fn fill(target: &mut Map<String, Value>, defaults: &Value) {
    let Value::Object(defaults) = defaults else {
        return;
    };
    for (key, value) in defaults {
        let slot = target.entry(key.clone()).or_insert(Value::Null);
        if slot.is_null() {
            slot.clone_from(value);
        }
    }
}

/// Fills the block at `key` of `target` from `defaults`, creating it when
/// it is missing or `null`; a block that is not an object stays.
fn fill_block(target: &mut Map<String, Value>, key: &str, defaults: &Value) {
    let slot = target.entry(key.to_owned()).or_insert(Value::Null);
    if slot.is_null() {
        *slot = Value::Object(Map::new());
    }
    if let Value::Object(block) = slot {
        fill(block, defaults);
    }
}
