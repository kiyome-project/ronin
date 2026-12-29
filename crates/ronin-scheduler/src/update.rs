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
    change_of(old, new, group, || placed_alike(old, new))
}

/// [`change`], where `alike` tells [`placed_alike`].
fn change_of(old: &Job, new: &Job, group: &str, alike: impl FnOnce() -> bool) -> Change {
    if old.version == new.version {
        return Change::None;
    }
    let (Some(old_group), Some(new_group)) = (find(old, group), find(new, group)) else {
        return Change::Destructive;
    };
    if alike() && stripped(old_group) == stripped(new_group) {
        Change::InPlace
    } else {
        Change::Destructive
    }
}

/// Whether both jobs say the same, outside of their groups, about where
/// allocations go.
fn placed_alike(old: &Job, new: &Job) -> bool {
    old.datacenters == new.datacenters
        && old.node_pool == new.node_pool
        && old.constraints == new.constraints
        && old.affinities == new.affinities
        && old.spreads == new.spreads
}

/// [`change`] for the allocations of a job, one group after the other. What is
/// compared is compared once for each old job that they share.
#[derive(Debug, Default)]
pub(crate) struct Changes {
    alike: HashMap<*const Job, bool>,
    /// Of the group at hand.
    group: HashMap<*const Job, Change>,
}

impl Changes {
    /// Goes on with another group.
    pub(crate) fn next_group(&mut self) {
        self.group.clear();
    }

    pub(crate) fn of(&mut self, old: &Arc<Job>, new: &Job, group: &str) -> Change {
        let key = Arc::as_ptr(old);
        let alike = self.alike.entry(key);
        *self.group.entry(key).or_insert_with(|| {
            change_of(old, new, group, || {
                *alike.or_insert_with(|| placed_alike(old, new))
            })
        })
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
