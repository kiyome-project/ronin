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
//! `ShutdownDelay` (`search` step `runner`), and a `reschedule` block without a limit
//! and with a low delay (`job-warnings`). Observed on the 2.0.7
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
    if let Some(policy) = group.reschedule_policy.as_deref() {
        let found = match kind {
            "service" | "batch" => reschedule_problems(policy),
            "system" | "sysbatch" => vec![NO_RESCHEDULE.to_owned()],
            _ => Vec::new(),
        };
        problems.extend(found.into_iter().map(Problem::Text));
    }
    problems.extend(tasks.iter().filter_map(task_item));
    (!problems.is_empty()).then(|| Problem::Group {
        name: group.name.clone(),
        problems,
    })
}

/// A `system` or `sysbatch` job with a `reschedule` block, also an empty one (recorded
/// `empty-system`).
const NO_RESCHEDULE: &str = "System or sysbatch jobs should not have a reschedule policy";

/// The least `Delay` (and `MaxDelay`) and `Interval` of a `reschedule` block, in
/// nanoseconds (recorded).
const MIN_DELAY: i64 = 1_000_000_000;
const MIN_INTERVAL: i64 = 15 * MIN_DELAY;
/// Without a limit, a `Delay` below this gets a warning (recorded `job-warnings`).
const LOW_DELAY: i64 = 5 * MIN_DELAY;

/// What is wrong with a `reschedule` block, if it reschedules at all (recorded in
/// `reschedule.toml` and the run `again` of `allocs.json`).
fn reschedule_problems(policy: &ReschedulePolicy) -> Vec<String> {
    let ReschedulePolicy {
        attempts,
        interval,
        delay,
        max_delay,
        ..
    } = *policy;
    let limited = !policy.unlimited;
    let counted = attempts > 0;
    if limited && !counted {
        return Vec::new();
    }
    let less = |what: &str, least: String, got: i64| {
        let got = format_go_signed(got);
        format!("{what} cannot be less than {least} (got {got})")
    };
    let time = format_go_signed;
    let function = policy.delay_function.as_str();
    let mut problems = Vec::new();
    if counted && interval <= 0 {
        problems.push("Interval must be a non zero value if Attempts > 0".to_owned());
    }
    // Also `Attempts` alone in a `service` job, whose default is `Unlimited`.
    if counted && !limited {
        problems.push(format!(
            "Reschedule Policy with Attempts = {attempts}, Interval = {}, and Unlimited = true \
             is ambiguous",
            time(interval)
        ));
        problems.push("If Attempts >0, Unlimited cannot also be set to true".to_owned());
    }
    let before = problems.len();
    if delay < MIN_DELAY {
        problems.push(less("Delay", time(MIN_DELAY), delay));
    }
    if !["constant", "exponential", "fibonacci"].contains(&function) {
        problems.push(format!(
            "Invalid delay function {}, must be one of [\"constant\" \"exponential\" \"fibonacci\"]",
            quote(function)
        ));
    }
    if function != "constant" {
        if max_delay < MIN_DELAY {
            // The reference names the delay here, not the `max_delay`.
            problems.push(less("Max Delay", time(MIN_DELAY), delay));
        }
        if max_delay < delay {
            let least = format!("Delay {}", time(delay));
            problems.push(less("Max Delay", least, max_delay));
        }
    }
    let delays_are_right = problems.len() == before;
    if limited && interval < MIN_INTERVAL {
        problems.push(less("Interval", time(MIN_INTERVAL), interval));
    }
    if limited && delays_are_right {
        problems.extend(too_many_attempts(policy).into_iter().flatten());
    }
    problems
}

/// What is said if the attempts of a block whose delays are right do not fit into its
/// interval. The time that `n` attempts need is not the sum of their delays, but (recorded)
/// - with `constant`, `n` delays;
/// - with the others the `n`th delay, as long as it is not over `max_delay`. Each attempt
///   after that needs one `max_delay` more: with `exponential` than the last delay before,
///   with `fibonacci` than nothing.
///
/// `exponential` has to need less than the interval, the others not more. `None` if they
/// fit, and also if the time overflows: the reference then says nonsense, and takes some of
/// these blocks.
fn too_many_attempts(policy: &ReschedulePolicy) -> Option<[String; 2]> {
    let ReschedulePolicy {
        attempts,
        interval,
        delay,
        max_delay,
        ..
    } = *policy;
    let function = policy.delay_function.as_str();
    let exponential = function == "exponential";
    let room = interval.max(0) - i64::from(exponential);
    if exponential {
        let doublings = u32::try_from(attempts - 1).ok()?;
        2_i64.checked_pow(doublings)?.checked_mul(delay)?;
    }
    // The attempts that `max_delay` does not hold back, those of them that fit, and the
    // time that the last one needs. An overflow ends this after at most 49 steps.
    let (mut free, mut fit, mut last) = (0, 0, 0);
    let mut next = delay;
    while function != "constant" && free < attempts && next <= max_delay {
        let before = last;
        last = next;
        free += 1;
        fit += i64::from(last <= room);
        if free < attempts {
            next = last.checked_add(if exponential { last } else { before })?;
        }
    }
    let step = if function == "constant" {
        delay
    } else {
        max_delay
    };
    let base = if exponential || free == attempts {
        last
    } else {
        0
    };
    let needed = (attempts - free).checked_mul(step)?.checked_add(base)?;
    if needed <= room {
        return None;
    }
    if fit == free {
        fit += (room - base).max(0) / step;
    }
    let grows = if function == "constant" {
        " and delay function \"constant\"".to_owned()
    } else {
        let ceiling = format_go_signed(max_delay);
        format!(", delay function \"{function}\", and delay ceiling {ceiling}")
    };
    Some([
        format!(
            "Nomad can only make {fit} attempts in {} with initial delay {}{grows}",
            format_go_signed(interval),
            format_go_signed(delay)
        ),
        format!(
            "Set the interval to at least {} to accommodate {attempts} attempts",
            format_go_signed(needed)
        ),
    ])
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
/// problem; empty when nothing is. First those of the `reschedule` blocks (recorded
/// `job-warnings`; for several groups inferred from one). Then each group gives its
/// tasks' items in task order, then its own (recorded task text: `search` step
/// `runner`; the order observed; plan Q142).
#[must_use]
pub fn warnings(job: &Job) -> Vec<String> {
    let mut items = Vec::new();
    let groups = job.task_groups.as_deref().unwrap_or_default();
    if ["service", "batch"].contains(&job.r#type.as_str()) {
        items.extend(groups.iter().filter_map(low_delay));
    }
    for group in groups {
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

/// The warning for a `reschedule` block of `group` without a limit and with a low delay.
fn low_delay(group: &TaskGroup) -> Option<String> {
    let policy = group.reschedule_policy.as_deref()?;
    (policy.unlimited && policy.delay < LOW_DELAY).then(|| {
        format!(
            "Group {} has warnings: 1 error occurred:\n\t* Reschedule policy has unlimited \
             attempts enabled and a low delay; reschedule thrashing possible",
            quote(&group.name)
        )
    })
}

/// Whether `services` names any.
fn has_services<T>(services: Option<&[T]>) -> bool {
    services.is_some_and(|s| !s.is_empty())
}
