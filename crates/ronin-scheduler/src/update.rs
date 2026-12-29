//! Whether an allocation of an older job version is updated in place or
//! replaced.
//!
//! The docs do not list which changes are destructive (plan Q12). A group
//! is updated in place when only its `count`, `update`, `reschedule`,
//! `migrate`, `scaling`, `meta`, `shutdown_delay` or `services` changed,
//! along with the job's `meta`, `priority`, `update` or other fields that do
//! not affect placement. Any other change to the group or its tasks, or to
//! the job's `datacenters`, `node_pool`, `constraints`, `affinities` or
//! `spreads`, is destructive.

use std::collections::HashMap;
use std::sync::Arc;

use ronin_structs::{Job, TaskGroup};

/// How an allocation of `old` must change to run `new`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Change {
    /// Same version: nothing.
    None,
    /// Update the allocation where it runs.
    InPlace,
    /// Stop it and place a new one.
    Destructive,
}

/// How an allocation of `group` from job version `old` must change to run
/// version `new`.
#[must_use]
pub fn change(old: &Job, new: &Job, group: &str) -> Change {
    if old.version == new.version {
        return Change::None;
    }
    let (Some(old_group), Some(new_group)) = (find(old, group), find(new, group)) else {
        return Change::Destructive;
    };
    let placement_same = old.datacenters == new.datacenters
        && old.node_pool == new.node_pool
        && old.constraints == new.constraints
        && old.affinities == new.affinities
        && old.spreads == new.spreads;
    if placement_same && stripped(old_group) == stripped(new_group) {
        Change::InPlace
    } else {
        Change::Destructive
    }
}

/// [`change`] for the allocations of one group, compared once for each old
/// job that they share.
#[derive(Debug, Default)]
pub(crate) struct Changes(HashMap<*const Job, Change>);

impl Changes {
    pub(crate) fn of(&mut self, old: &Arc<Job>, new: &Job, group: &str) -> Change {
        *self
            .0
            .entry(Arc::as_ptr(old))
            .or_insert_with(|| change(old, new, group))
    }
}

fn find<'a>(job: &'a Job, group: &str) -> Option<&'a TaskGroup> {
    job.task_groups.as_ref()?.iter().find(|g| g.name == group)
}

/// The group without the fields an in-place update may change.
fn stripped(group: &TaskGroup) -> TaskGroup {
    TaskGroup {
        count: 0,
        update: None,
        reschedule_policy: None,
        migrate: None,
        scaling: None,
        meta: None,
        shutdown_delay: None,
        services: None,
        ..group.clone()
    }
}
