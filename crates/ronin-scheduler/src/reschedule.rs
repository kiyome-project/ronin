//! The reschedule policy of a group.
//!
//! From the public `reschedule` block docs: service jobs default to
//! `delay = 30s`, `exponential`, `max_delay = 1h`, unlimited; batch jobs to
//! one attempt in 24h after 5s, `constant`. System and sysbatch jobs do not
//! reschedule, nor does a block with `attempts = 0` and `unlimited = false`.
//!
//! Times are Unix nanoseconds, like the allocation fields they come from.

use std::time::Duration;

use ronin_structs::go::{GoTime, is_go_zero};
use ronin_structs::{Allocation, RescheduleEvent, TaskGroup, TaskState};

use crate::alloc::unix_nanos;

/// The most events that a tracker has without a limit of attempts (recorded).
const KEPT: usize = 6;

/// What may be left of a delay for the replacement to be placed at once, in
/// nanoseconds: recorded is that 1 s is little enough, and 2 s is not.
pub(crate) const SOON: i64 = 1_000_000_000;

/// The least delay: a job with less is refused, but one may be stored that was not.
const MIN_DELAY: Duration = Duration::from_secs(1);

/// `LastReschedule` of an allocation that is due and has no replacement for want
/// of a place (recorded).
pub const NO_PLACEMENT: &str = "no placement";

/// How the delay grows from one reschedule to the next.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DelayFunction {
    /// Always `delay`.
    Constant,
    /// `delay`, doubled after every reschedule.
    Exponential,
    /// The sum of the last two delays, starting `delay, delay`.
    Fibonacci,
}

/// A group's effective reschedule policy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Policy {
    /// Reschedules allowed within `interval`.
    pub attempts: u32,
    /// The window in which `attempts` count, and the longest delay with them.
    pub interval: Duration,
    /// The first delay.
    pub delay: Duration,
    /// How the delay grows.
    pub function: DelayFunction,
    /// The cap for growing delays.
    pub max_delay: Duration,
    /// Reschedule without a limit.
    pub unlimited: bool,
}

impl Policy {
    /// The group's policy, or the documented default for `job_type`;
    /// `None` when the group does not reschedule.
    #[must_use]
    pub fn of(group: &TaskGroup, job_type: &str) -> Option<Self> {
        if matches!(job_type, "system" | "sysbatch") {
            return None;
        }
        let policy = match group.reschedule_policy.as_deref() {
            Some(p) => Self {
                attempts: u32::try_from(p.attempts.max(0)).unwrap_or(u32::MAX),
                interval: nanos(p.interval),
                delay: nanos(p.delay).max(MIN_DELAY),
                function: match p.delay_function.as_str() {
                    "exponential" => DelayFunction::Exponential,
                    "fibonacci" => DelayFunction::Fibonacci,
                    _ => DelayFunction::Constant,
                },
                max_delay: nanos(p.max_delay),
                unlimited: p.unlimited,
            },
            None if job_type == "batch" => Self {
                attempts: 1,
                interval: Duration::from_hours(24),
                delay: Duration::from_secs(5),
                function: DelayFunction::Constant,
                max_delay: Duration::from_secs(3600),
                unlimited: false,
            },
            None => Self {
                attempts: 0,
                interval: Duration::ZERO,
                delay: Duration::from_secs(30),
                function: DelayFunction::Exponential,
                max_delay: Duration::from_secs(3600),
                unlimited: true,
            },
        };
        (policy.unlimited || policy.attempts > 0).then_some(policy)
    }

    /// The delay before `failed` is replaced, from those of the last events in its
    /// tracker, however old they are (recorded: `docs/protocol/scheduler.md`).
    #[must_use]
    pub fn delay_of(&self, failed: &Allocation) -> Duration {
        let mut delays = events(failed).iter().rev().map(|e| nanos(e.delay));
        let Some(last) = delays.next() else {
            return self.delay;
        };
        // Inferred: recorded is that with 8 s one that ran for 6 s does not start
        // again, and one that ran for 10 s does.
        if last >= self.max_delay && ran_for(failed) >= Some(as_nanos(self.max_delay)) {
            return self.delay;
        }
        let next = match self.function {
            DelayFunction::Constant => self.delay,
            DelayFunction::Exponential => last.saturating_mul(2),
            // They only grow: after a longer one they have started again.
            DelayFunction::Fibonacci => delays
                .next()
                .filter(|before| *before <= last)
                .map_or(self.delay, |before| before.saturating_add(last)),
        };
        next.min(self.max_delay).max(self.delay)
    }

    /// The events of `failed` that its replacement at `now` takes over: those
    /// within the interval, or without a limit the newest (recorded).
    #[must_use]
    pub fn events_of(&self, failed: &Allocation, now: i64) -> Vec<RescheduleEvent> {
        let events = events(failed);
        if self.unlimited {
            let old = events.len().saturating_sub(KEPT - 1);
            return events.iter().skip(old).cloned().collect();
        }
        let since = now.saturating_sub(as_nanos(self.interval));
        let recent = events.iter().filter(|e| e.reschedule_time > since);
        recent.cloned().collect()
    }
}

/// What to do with a failed allocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Reschedule {
    /// Place a replacement now.
    Now,
    /// Place a replacement at this time (Unix nanoseconds).
    Later(i64),
    /// Leave it failed.
    Never,
}

/// Whether `policy` has an attempt left for `alloc`, which failed, or
/// `-force-reschedule` asks for none. The apply of a client's report decides by this
/// alone: another rule there would give the entries of old logs another meaning.
#[must_use]
pub fn has_attempt(alloc: &Allocation, policy: &Policy, now: i64) -> bool {
    alloc.desired_transition.force_reschedule == Some(true)
        || policy.unlimited
        || policy.events_of(alloc, now).len()
            < usize::try_from(policy.attempts).unwrap_or(usize::MAX)
}

/// When to replace `alloc`, which failed, under `policy` at `now` (Unix
/// nanoseconds). `-force-reschedule` replaces at once, past the limit; the mark of
/// the deployment watcher (transition `reschedule`) changes nothing here.
#[must_use]
pub fn decide(alloc: &Allocation, policy: &Policy, now: i64) -> Reschedule {
    if alloc.desired_transition.force_reschedule == Some(true) {
        return Reschedule::Now;
    }
    match due(alloc, policy, failed_at(alloc), now) {
        None => Reschedule::Never,
        Some(due) if due <= now.saturating_add(SOON) => Reschedule::Now,
        Some(due) => Reschedule::Later(due),
    }
}

/// When the delay of `alloc` is over that counts from `from`; `None` if `policy`
/// allows no replacement at `now`.
#[must_use]
pub fn due(alloc: &Allocation, policy: &Policy, from: i64, now: i64) -> Option<i64> {
    let delay = policy.delay_of(alloc);
    // A stored interval may be shorter than the least delay too.
    let fits = policy.unlimited || delay <= policy.interval.max(MIN_DELAY);
    let allowed = has_attempt(alloc, policy, now) && fits;
    allowed.then(|| from.saturating_add(as_nanos(delay)))
}

fn events(alloc: &Allocation) -> &[RescheduleEvent] {
    let tracker = alloc.reschedule_tracker.as_deref();
    tracker
        .and_then(|t| t.events.as_deref())
        .unwrap_or_default()
}

/// When `alloc` failed: its latest task finish, else its modify time (Q15).
#[must_use]
pub fn failed_at(alloc: &Allocation) -> i64 {
    let ends = times(alloc, |s| s.finished_at);
    ends.max().unwrap_or(alloc.modify_time)
}

/// From the first start of a task of `alloc` to the last end of one, if its client
/// said both.
fn ran_for(alloc: &Allocation) -> Option<i64> {
    let start = times(alloc, |s| s.started_at).min();
    let end = times(alloc, |s| s.finished_at).max();
    start.zip(end).map(|(start, end)| end.saturating_sub(start))
}

/// The times `of` the tasks of `alloc` that are set, in Unix nanoseconds.
fn times(alloc: &Allocation, of: fn(&TaskState) -> GoTime) -> impl Iterator<Item = i64> {
    let states = alloc.task_states.iter().flat_map(|m| m.values()).flatten();
    let set = states.map(of).filter(|t| !is_go_zero(t));
    set.map(|t| unix_nanos(&t))
}

fn nanos(n: i64) -> Duration {
    Duration::from_nanos(u64::try_from(n).unwrap_or(0))
}

fn as_nanos(d: Duration) -> i64 {
    i64::try_from(d.as_nanos()).unwrap_or(i64::MAX)
}
