//! What a submitted job may grow to (request limits plan, Q1 to Q3).
//!
//! [`check_shape`] reads the submitted JSON before [`canonicalize`] copies
//! anything: a group of `{}` becomes a whole one with its defaults, the job's
//! `Update` is copied into each group, and a group's `RestartPolicy` into each
//! of its tasks. [`check_job`] reads the decoded job, whose names are repeated
//! for each allocation.
//! These limits are ronin's own, for submitted jobs only: a job that is in the
//! state already may be over them.
//!
//! [`check_total`] is Nomad's `job_max_count` (server configuration docs;
//! recorded in `job-limits.toml`).
//!
//! [`canonicalize`]: crate::canonical::canonicalize

use ronin_structs::Job;
use serde_json::Value;

use crate::validate::Problem;

/// The most task groups in a job.
pub const MAX_GROUPS: usize = 1000;
/// The most tasks in a job, over all its groups.
pub const MAX_TASKS: usize = 10_000;
/// The most objects in the lists of a job, its groups and tasks among them, but
/// without the `Config` of its tasks.
pub const MAX_OBJECTS: usize = 100_000;
/// The most bytes in a job's ID, name, namespace and type, and in the name of a
/// group and of a task.
pub const MAX_NAME: usize = 1024;
/// The most bytes that the copies of a job's `Update` and of its groups'
/// `RestartPolicy` may take in memory ([`held`]).
pub const MAX_COPIES: usize = 16 << 20;

/// The most levels of objects and lists inside each other in a job, itself one
/// of them. What answers a job puts at most five levels around it, and a reader
/// of JSON often takes no more than 128, as ronin's own command line does.
pub const MAX_DEPTH: usize = 100;

/// Refuses a job of `what` when it has more than `max` of them.
fn at_most(max: usize, n: usize, what: &str) -> Result<(), String> {
    if n > max {
        return Err(format!(
            "job has {n} {what}, more than the {max} this server accepts"
        ));
    }
    Ok(())
}

/// The items of the list `key` of `owner`; none for anything else.
fn list<'a>(owner: &'a Value, key: &str) -> &'a [Value] {
    match owner.get(key) {
        Some(Value::Array(items)) => items,
        _ => &[],
    }
}

/// How many levels of objects and lists `value` has. JSON of more than 128 is
/// refused before.
fn depth(value: &Value) -> usize {
    let inside = match value {
        Value::Array(items) => items.iter().map(depth).max(),
        Value::Object(members) => members.values().map(depth).max(),
        _ => return 0,
    };
    1 + inside.unwrap_or(0)
}

/// How many objects stand in lists in `value`, at any depth. An array counts as
/// one: the decoder takes its items for the fields of an object.
fn listed(value: &Value) -> usize {
    match value {
        Value::Array(items) => items
            .iter()
            .map(|i| usize::from(i.is_object() || i.is_array()) + listed(i))
            .sum(),
        Value::Object(members) => members.values().map(listed).sum(),
        _ => 0,
    }
}

/// [`listed`] of the members of `owner` but `key`.
fn listed_without(owner: &Value, key: &str) -> usize {
    let members = owner.as_object().into_iter().flatten();
    members
        .filter(|(name, _)| *name != key)
        .map(|(_, value)| listed(value))
        .sum()
}

/// Refuses the submitted job `raw` when it would become too large with its
/// defaults (module docs). A value of another type than the job's passes, for
/// the decoder to refuse. An array does not where an object belongs: the
/// decoder would take its items for the fields in their order, unseen here.
///
/// # Errors
/// What the job has too much of, without a word of its own.
pub fn check_shape(raw: &Value) -> Result<(), String> {
    at_most(MAX_DEPTH, depth(raw), "levels inside each other")?;
    let groups = list(raw, "TaskGroups");
    let tasks = || groups.iter().flat_map(|g| list(g, "Tasks"));
    if raw.is_array() || groups.iter().chain(tasks()).any(Value::is_array) {
        return Err("a job, a task group or a task is an array, not an object".to_owned());
    }
    at_most(MAX_GROUPS, groups.len(), "task groups")?;
    at_most(MAX_TASKS, tasks().count(), "tasks")?;
    let objects = groups.len()
        + tasks().count()
        + listed_without(raw, "TaskGroups")
        + groups
            .iter()
            .map(|g| listed_without(g, "Tasks"))
            .sum::<usize>()
        + tasks().map(|t| listed_without(t, "Config")).sum::<usize>();
    at_most(MAX_OBJECTS, objects, "objects in its lists")?;
    let block = |owner: &Value, key: &str| match owner.get(key) {
        Some(block @ Value::Object(_)) => held(block),
        _ => 0,
    };
    let copies = groups
        .iter()
        .map(|g| block(g, "RestartPolicy").saturating_mul(list(g, "Tasks").len()))
        .fold(
            block(raw, "Update").saturating_mul(groups.len()),
            usize::saturating_add,
        );
    at_most(
        MAX_COPIES,
        copies,
        "bytes in the copies of its Update and RestartPolicy blocks",
    )
}

/// About how many bytes `value` takes in memory: 32 for each value and each
/// name, their text, and 640 for each six members of an object, which is what a
/// node of its tree takes. `{"a":0}` has 7 bytes and takes 700.
fn held(value: &Value) -> usize {
    let inside = match value {
        Value::String(text) => text.len(),
        Value::Array(items) => items.iter().map(held).sum(),
        Value::Object(members) => {
            let names = members.iter().map(|(name, v)| name.len() + held(v));
            members.len().div_ceil(6) * 640 + names.sum::<usize>()
        }
        _ => 0,
    };
    32 + inside
}

/// Refuses `job` when a name of it is too long (module docs).
///
/// # Errors
/// The limit and what is over it, not the name itself.
pub fn check_job(job: &Job) -> Result<(), String> {
    let groups = || job.task_groups.iter().flatten();
    let tasks = || groups().flat_map(|g| g.tasks.iter().flatten());
    let names = [
        ("job's ID", &job.id),
        ("job's name", &job.name),
        ("job's namespace", &job.namespace),
        ("job's type", &job.r#type),
    ]
    .into_iter()
    .chain(groups().map(|g| ("task group's name", &g.name)))
    .chain(tasks().map(|t| ("task's name", &t.name)));
    for (what, name) in names {
        if name.len() > MAX_NAME {
            return Err(format!(
                "a {what} has {} bytes, more than the {MAX_NAME} this server accepts",
                name.len()
            ));
        }
    }
    Ok(())
}

/// The item for a job whose groups' counts are over `job_max_count` together
/// (`max`; 0 for no limit).
#[must_use]
pub fn check_count(job: &Job, max: u64) -> Option<Problem> {
    check_total(job.task_groups.iter().flatten().map(|g| g.count), max).map(Problem::Text)
}

/// The recorded text for `counts` that are over `max` together (0 for no
/// limit); a negative one, refused elsewhere, counts nothing.
pub fn check_total(counts: impl Iterator<Item = i64>, max: u64) -> Option<String> {
    let total = counts
        .map(|c| u64::try_from(c).unwrap_or(0))
        .fold(0, u64::saturating_add);
    (max > 0 && total > max)
        .then(|| format!("total count was greater than configured job_max_count: {total} > {max}"))
}
