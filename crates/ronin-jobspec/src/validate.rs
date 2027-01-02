//! Job validation: the problems that make the servers reject a job
//! (JS-004, the part this milestone needs).
//!
//! Recorded: a job without task groups is `Missing job task groups`
//! (`jobs.toml`, `register-invalid`; that job has no `Name`, and a missing
//! name is not reported); a missing ID, a type no scheduler runs, and a
//! `system` group with a count over 1 (`job-limits.toml`).
//!
//! The problems form a tree, job → groups → tasks, each level printed in
//! Go's multierror frame (recorded in `validation.toml`, plan Q143): a
//! task without a driver or with a negative `ShutdownDelay`; a group with
//! a negative count, two tasks of one name, or a `reschedule` block that says too
//! much (recorded: `docs/protocol/scheduler.md`); a job priority outside
//! [1, 100], two groups of one name (`group_names.toml`), and a group's
//! negative `ShutdownDelay`, at job level.
//!
//! Warnings do not reject a job. Recorded: a task with services and no
//! `ShutdownDelay` (`search` step `runner`). Observed on the 2.0.7
//! reference (docs/protocol/http-api.md "Search"): a `ShutdownDelay` of 0
//! counts as unset; a group with services and no group `ShutdownDelay`
//! warns after its tasks. Provisional (plan Q142): a task's delay
//! silences the group's item, and the order across several groups.

use std::collections::HashMap;
use std::collections::hash_map::Entry;

use ronin_structs::duration::format_go_signed;
use ronin_structs::go::quote;
use ronin_structs::{Job, ReschedulePolicy, Task, TaskGroup};

/// The job types the schedulers run.
const TYPES: &[&str] = &["service", "batch", "system", "sysbatch"];

/// One item of a validation error list: a text, or a group's or a task's
/// own list (plan Q143).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Problem {
    /// A problem of its own.
    Text(String),
    /// The problems of the task group `name`.
    Group {
        /// The group's name.
        name: String,
        /// Its own problems, then its tasks'.
        problems: Vec<Problem>,
    },
    /// The problems of the task `name`.
    Task {
        /// The task's name.
        name: String,
        /// Its problems.
        problems: Vec<Problem>,
    },
}

impl Problem {
    /// The item's text: a group's or a task's carries its prefix and its
    /// list's frame.
    #[must_use]
    pub fn text(&self) -> String {
        match self {
            Self::Text(text) => text.clone(),
            Self::Group { name, problems } => {
                format!(
                    "Task group {name} validation failed: {}",
                    multierror(problems)
                )
            }
            Self::Task { name, problems } => {
                format!("Task {name} validation failed: {}", multierror(problems))
            }
        }
    }
}

/// `problems` as Go's multierror prints them: `1 error occurred:` or
/// `{n} errors occurred:`, `\n\t* {item}` for each item, then `\n\n`
/// (recorded, plan Q143).
#[must_use]
pub fn multierror(problems: &[Problem]) -> String {
    let mut text = if problems.len() == 1 {
        "1 error occurred:".to_owned()
    } else {
        format!("{} errors occurred:", problems.len())
    };
    for problem in problems {
        text.push_str("\n\t* ");
        text.push_str(&problem.text());
    }
    text.push_str("\n\n");
    text
}

/// `errors` in [`multierror`]'s frame, each a plain item: the one entry
/// point for refusals that are not job validation (node pools,
/// namespaces, variables; recorded).
#[must_use]
pub fn multierror_texts(errors: &[String]) -> String {
    let items: Vec<Problem> = errors.iter().cloned().map(Problem::Text).collect();
    multierror(&items)
}

/// A negative task or group `ShutdownDelay` (recorded `task-delay`,
/// `group-delay`; plan Q144).
pub const NEGATIVE_SHUTDOWN_DELAY: &str = "ShutdownDelay must be a positive value";

/// The item for a job of a type `kind` that no scheduler runs (recorded
/// `job-limits` `order-type-validate`).
#[must_use]
pub fn invalid_type(kind: &str) -> Problem {
    Problem::Text(format!("Invalid job type: {}", quote(kind)))
}

/// What is wrong with the canonicalized `job`, in the recorded order
/// (`job-limits` and `group_names`, `order-*`): the ID, the type, for each
/// group its repeated name, its delay and its `system` count, then the groups'
/// items, the priority. The total count comes after it
/// ([`crate::limits::check_count`]). Empty when nothing is wrong.
///
/// Provisional: the ID before missing groups before the type, and that two
/// groups without a name count as groups of one name.
#[must_use]
pub fn validate(job: &Job) -> Vec<Problem> {
    let groups = job.task_groups.as_deref().unwrap_or_default();
    let text = |t: &str| Problem::Text(t.to_owned());
    let mut problems = Vec::new();
    if job.id.is_empty() {
        problems.push(text("Missing job ID"));
    }
    if groups.is_empty() {
        problems.push(text("Missing job task groups"));
    }
    if !TYPES.contains(&job.r#type.as_str()) {
        problems.push(invalid_type(&job.r#type));
    }
    // Not nested under the group, and one group after the other (recorded
    // `group-delay`, `group_names` `order-*`).
    let mut first = HashMap::new();
    for (n, group) in (1..).zip(groups) {
        let TaskGroup { name, count, .. } = group;
        if let Some(m) = first_of_name(&mut first, name, n) {
            problems.push(Problem::Text(format!(
                "Job task group {n} redefines '{name}' from group {m}"
            )));
        }
        if group.shutdown_delay.is_some_and(|d| d < 0) {
            problems.push(text(NEGATIVE_SHUTDOWN_DELAY));
        }
        if job.r#type == "system" && *count > 1 {
            problems.push(Problem::Text(format!(
                "Job task group {name} has count {count}. Count cannot exceed 1 with system \
                 scheduler"
            )));
        }
    }
    problems.extend(groups.iter().filter_map(|g| group_item(g, &job.r#type)));
    if !(1..=100).contains(&job.priority) {
        problems.push(text("job priority must be between [1, 100]"));
    }
    problems
}

/// The number of the first item named `name`, if `first` has one; otherwise
/// item `n` is the first.
fn first_of_name<'a>(
    first: &mut HashMap<&'a str, usize>,
    name: &'a str,
    n: usize,
) -> Option<usize> {
    match first.entry(name) {
        Entry::Occupied(e) => Some(*e.get()),
        Entry::Vacant(e) => {
            e.insert(n);
            None
        }
    }
}

/// The group's item, if anything in it is wrong: its own problems (count,
/// then repeated task names, then the `reschedule` block), then its tasks' items in
/// declaration order (recorded `count-and-task`, `two-bad-tasks`; the place of the
/// block is not).
fn group_item(group: &TaskGroup, kind: &str) -> Option<Problem> {
    let tasks = group.tasks.as_deref().unwrap_or_default();
    let mut problems = Vec::new();
    if group.count < 0 {
        problems.push(Problem::Text(
            "Task group count can't be negative".to_owned(),
        ));
    }
    // Numbered from 1, each repeat naming the first of its name (recorded
    // `duplicate-task`: `Task 2 redefines 'tk' from task 1`).
    let mut first = HashMap::new();
    for (n, task) in (1..).zip(tasks) {
        if let Some(m) = first_of_name(&mut first, &task.name, n) {
            problems.push(Problem::Text(format!(
                "Task {n} redefines '{}' from task {m}",
                task.name
            )));
        }
    }
    // Jobs of the other types are not rescheduled.
    let policy = group.reschedule_policy.as_deref();
    if let Some(policy) = policy.filter(|_| ["service", "batch"].contains(&kind)) {
        problems.extend(reschedule_problems(policy).into_iter().map(Problem::Text));
    }
    problems.extend(tasks.iter().filter_map(task_item));
    (!problems.is_empty()).then(|| Problem::Group {
        name: group.name.clone(),
        problems,
    })
}

/// The least `Delay` and `Interval` of a `reschedule` block, in nanoseconds (recorded).
const MIN_DELAY: i64 = 1_000_000_000;
const MIN_INTERVAL: i64 = 15 * MIN_DELAY;

/// What is wrong with a `reschedule` block (recorded, `allocs.json`, run `again`), if it
/// reschedules at all. The order of several is not recorded, and neither is how the
/// attempts fit into the interval if the delay grows: that is not checked.
fn reschedule_problems(policy: &ReschedulePolicy) -> Vec<String> {
    let ReschedulePolicy {
        attempts,
        interval,
        delay,
        max_delay,
        ..
    } = *policy;
    let limited = !policy.unlimited;
    if limited && attempts <= 0 {
        return Vec::new();
    }
    let less = |what: &str, least: String, got: i64| {
        let got = format_go_signed(got);
        format!("{what} cannot be less than {least} (got {got})")
    };
    let time = format_go_signed;
    let grows = ["exponential", "fibonacci"].contains(&policy.delay_function.as_str());
    let mut problems = Vec::new();
    if limited && interval < MIN_INTERVAL {
        problems.push(less("Interval", time(MIN_INTERVAL), interval));
    }
    if delay < MIN_DELAY {
        problems.push(less("Delay", time(MIN_DELAY), delay));
    }
    if grows && max_delay < delay {
        let least = format!("Delay {}", time(delay));
        problems.push(less("Max Delay", least, max_delay));
    }
    let needed = attempts.saturating_mul(delay);
    if problems.is_empty() && limited && !grows && needed > interval {
        problems.push(format!(
            "Nomad can only make {} attempts in {} with initial delay {} and delay function \
             \"constant\"",
            interval / delay,
            time(interval),
            time(delay)
        ));
        problems.push(format!(
            "Set the interval to at least {} to accommodate {attempts} attempts",
            time(needed)
        ));
    }
    problems
}

/// The task's item, if anything in it is wrong: its driver, then its
/// `ShutdownDelay` (recorded `no-driver-delay`).
fn task_item(task: &Task) -> Option<Problem> {
    let mut problems = Vec::new();
    if task.driver.is_empty() {
        problems.push(Problem::Text("Missing task driver".to_owned()));
    }
    if task.shutdown_delay < 0 {
        problems.push(Problem::Text(NEGATIVE_SHUTDOWN_DELAY.to_owned()));
    }
    (!problems.is_empty()).then(|| Problem::Task {
        name: task.name.clone(),
        problems,
    })
}

/// What the servers warn about in the canonicalized `job`, one item per
/// problem; empty when nothing is. Each group gives its tasks' items in
/// task order, then its own (recorded task text: `search` step `runner`;
/// the group's text and the order observed; plan Q142).
#[must_use]
pub fn warnings(job: &Job) -> Vec<String> {
    let mut items = Vec::new();
    for group in job.task_groups.iter().flatten() {
        let tasks = group.tasks.as_deref().unwrap_or_default();
        for task in tasks {
            if has_services(task.services.as_deref()) && task.shutdown_delay == 0 {
                items.push(format!(
                    "task \"{}\" in group \"{}\" defines services, but has no shutdown_delay set",
                    task.name, group.name
                ));
            }
        }
        let delayed = group.shutdown_delay.unwrap_or(0) != 0
            || tasks.iter().any(|task| task.shutdown_delay != 0);
        if has_services(group.services.as_deref()) && !delayed {
            items.push(format!(
                "group \"{}\" defines services, but neither the group nor any of its tasks \
                 have shutdown_delay set",
                group.name
            ));
        }
    }
    items
}

/// Whether `services` names any.
fn has_services<T>(services: Option<&[T]>) -> bool {
    services.is_some_and(|s| !s.is_empty())
}
