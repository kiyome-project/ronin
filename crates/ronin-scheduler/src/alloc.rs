//! Allocation helpers shared by the scheduler.

use ronin_structs::go::GoTime;
use ronin_structs::{Allocation, Job};

/// Client statuses of an allocation that has ended: it runs no more, holds no
/// room, and no plan writes another one over them. `complete` and `failed` are
/// what its client said, and stay. `lost` is what a server said of a node that is
/// away: the client may be back and say otherwise. `unknown` is no end: the
/// allocation may still run.
pub const CLIENT_TERMINAL: [&str; 3] = ["complete", "failed", "lost"];

/// Desired to run and not stopped on its client: it holds resources.
///
/// The apply of log entries uses this: another answer needs a new field of the entry.
#[must_use]
pub fn is_live(alloc: &Allocation) -> bool {
    alloc.desired_status == "run" && !CLIENT_TERMINAL.contains(&alloc.client_status.as_str())
}

/// How long `alloc` is waited for while its node is away, in nanoseconds: a
/// positive `disconnect.lost_after` of its group, in the version of the job that it
/// has, else in `current`. `max_client_disconnect` does nothing (recorded).
///
/// The apply of log entries decides by this and by [`lost_at`]: another rule here would
/// give the entries of old logs another meaning.
#[must_use]
pub fn lost_after(alloc: &Allocation, current: Option<&Job>) -> Option<i64> {
    let job = alloc.job.as_deref().or(current)?;
    let mut groups = job.task_groups.iter().flatten();
    let group = groups.find(|g| g.name == alloc.task_group)?;
    let disconnect = group.disconnect.as_ref()?;
    Some(disconnect.lost_after).filter(|n| *n > 0)
}

/// When `alloc`, which is `unknown`, is lost (Unix nanoseconds): [`lost_after`] its
/// last state says so. One that an earlier build wrote has none, and counts from
/// its `ModifyTime`.
#[must_use]
pub fn lost_at(alloc: &Allocation, current: Option<&Job>) -> Option<i64> {
    let state = alloc.alloc_states.iter().flatten().last();
    let since = state.filter(|s| s.value == "unknown");
    let since = since.map_or(alloc.modify_time, |s| unix_nanos(&s.time));
    lost_after(alloc, current).map(|after| since.saturating_add(after))
}

/// Whether the client of `alloc` has reported it since it was `unknown`, and no
/// plan has said so yet.
#[must_use]
pub fn returned(alloc: &Allocation) -> bool {
    let state = alloc.alloc_states.iter().flatten().last();
    alloc.client_status != "unknown" && state.is_some_and(|s| s.value == "unknown")
}

/// `t` in Unix nanoseconds.
#[must_use]
pub fn unix_nanos(t: &GoTime) -> i64 {
    t.unix_secs()
        .saturating_mul(1_000_000_000)
        .saturating_add(i64::from(t.nsec))
}
