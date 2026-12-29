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

use crate::steps::{Steps, TEXT};

/// Bytes of a job's JSON that are compared in one step: at worst they are small
/// objects, each of whose members is looked up.
const COMPARED: usize = 32;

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
    let find = |g: &&TaskGroup| g.name == group;
    let (a, b) = (
        old.task_groups.iter().flatten().find(find),
        new.task_groups.iter().flatten().find(find),
    );
    match (a, b) {
        (Some(a), Some(b)) if placed_alike(old, new) && runs_alike(a, b) => Change::InPlace,
        _ => Change::Destructive,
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
pub(crate) struct Changes<'a> {
    /// The bytes of the new job as JSON, without its groups.
    outer: usize,
    olds: HashMap<*const Job, Old<'a>>,
    /// Those of the group at hand.
    own: usize,
    group: HashMap<*const Job, Change>,
}

/// An old job.
#[derive(Debug)]
struct Old<'a> {
    groups: HashMap<&'a str, &'a TaskGroup>,
    /// [`placed_alike`], once it is asked for.
    alike: Option<bool>,
}

impl<'a> Changes<'a> {
    /// For a new job that has `outer` bytes as JSON without its groups.
    pub(crate) fn new(outer: usize) -> Self {
        Self {
            outer,
            ..Self::default()
        }
    }

    /// Goes on with another group, which has `own` bytes as JSON.
    pub(crate) fn next_group(&mut self, own: usize) {
        self.group.clear();
        self.own = own;
    }

    /// How an allocation of `group`, the one at hand, must change from `old`
    /// to `new`, as far as `steps` allow.
    pub(crate) fn of(
        &mut self,
        old: &'a Arc<Job>,
        new: &Job,
        group: &TaskGroup,
        steps: &mut Steps,
    ) -> Change {
        if old.version == new.version {
            return Change::None;
        }
        let key = Arc::as_ptr(old);
        if let Some(known) = self.group.get(&key) {
            return *known;
        }
        let known = self.olds.entry(key).or_insert_with(|| {
            let groups = old.task_groups.iter().flatten().rev();
            Old {
                groups: groups
                    .take_while(|g| steps.charge(2 + g.name.len() / TEXT))
                    .map(|g| (g.name.as_str(), g))
                    .collect(),
                alike: None,
            }
        });
        let alike = known.groups.get(group.name.as_str()).is_some_and(|g| {
            *known.alike.get_or_insert_with(|| {
                steps.charge(self.outer / COMPARED) && placed_alike(old, new)
            }) && steps.charge(self.own / COMPARED)
                && runs_alike(g, group)
        });
        let change = if alike {
            Change::InPlace
        } else {
            Change::Destructive
        };
        self.group.insert(key, change);
        change
    }
}

/// Whether both groups say the same but for what an in-place update may change.
fn runs_alike(old: &TaskGroup, new: &TaskGroup) -> bool {
    let TaskGroup {
        affinities,
        constraints,
        consul,
        count: _,
        disconnect,
        ephemeral_disk,
        has_per_alloc_volumes,
        max_client_disconnect,
        max_run_duration,
        meta: _,
        migrate: _,
        name,
        networks,
        prevent_reschedule_on_lost,
        reschedule_policy: _,
        restart_policy,
        scaling: _,
        services: _,
        shutdown_delay: _,
        spreads,
        stop_after_client_disconnect,
        tasks,
        update: _,
        volumes,
    } = old;
    *affinities == new.affinities
        && *constraints == new.constraints
        && *consul == new.consul
        && *disconnect == new.disconnect
        && *ephemeral_disk == new.ephemeral_disk
        && *has_per_alloc_volumes == new.has_per_alloc_volumes
        && *max_client_disconnect == new.max_client_disconnect
        && *max_run_duration == new.max_run_duration
        && *name == new.name
        && *networks == new.networks
        && *prevent_reschedule_on_lost == new.prevent_reschedule_on_lost
        && *restart_policy == new.restart_policy
        && *spreads == new.spreads
        && *stop_after_client_disconnect == new.stop_after_client_disconnect
        && *tasks == new.tasks
        && *volumes == new.volumes
}
