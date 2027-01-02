//! Blocked evaluations (spec 05 §3).
//!
//! A scheduler that cannot place everything creates a blocked evaluation.
//! The leader tracks it here until capacity may have appeared: a node of a
//! class the evaluation could use changed. Then it is released, and the
//! leader puts it back in the [`Broker`](crate::Broker).
//!
//! An evaluation lists the computed node classes it found eligible or
//! ineligible (`ClassEligibility`). A change to a class it marked eligible,
//! or to a class it never saw, releases it; a class it marked ineligible
//! does not. An evaluation that escaped computed classes
//! (`EscapedComputedClass`) depends on more than the class, so any change
//! releases it.
//!
//! No unblock is lost: the tracker remembers the Raft index of the last
//! change per class. An evaluation computed against a state older than a
//! relevant change (`SnapshotIndex`) is released as soon as it is blocked. What
//! changed before this server led it does not know by class: an evaluation from
//! before the last of it is released whatever its classes.
//!
//! An evaluation whose plans were refused too often (`max-plan-attempts`) waits for
//! a time and not for capacity: no change releases it, the leader runs it.
//!
//! Each job has at most one blocked evaluation. A newer one (higher
//! `SnapshotIndex`, or the later one on a tie) replaces the older, which goes
//! to the duplicates list for the leader to cancel.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use ronin_structs::Evaluation;

use crate::eval_writes::TRIGGER_MAX_PLANS;

type JobKey = (String, String);

/// Counts for metrics.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BlockedStats {
    /// Blocked evaluations.
    pub total_blocked: usize,
    /// Of those, the ones that escaped computed classes.
    pub total_escaped: usize,
    /// Older evaluations of a blocked job, waiting to be cancelled.
    pub total_duplicates: usize,
}

/// The blocked evaluations, at most one per job. See the module docs.
#[derive(Debug, Default)]
pub struct BlockedEvals {
    enabled: bool,
    blocked: HashMap<JobKey, Arc<Evaluation>>,
    /// Raft index of the last change per node class.
    class_changed: BTreeMap<String, u64>,
    /// Raft index of the last change to any class.
    any_changed: u64,
    /// Raft index of the last change before this server led.
    changed_before: u64,
    duplicates: Vec<Arc<Evaluation>>,
}

fn job_key(eval: &Evaluation) -> JobKey {
    (eval.namespace.clone(), eval.job_id.clone())
}

/// Whether a change to `class` may let `eval` place more.
fn wants(eval: &Evaluation, class: &str) -> bool {
    if eval.triggered_by == TRIGGER_MAX_PLANS {
        return false;
    }
    eval.escaped_computed_class
        || eval
            .class_eligibility
            .as_ref()
            .and_then(|m| m.get(class))
            .is_none_or(|&eligible| eligible)
}

impl BlockedEvals {
    /// A disabled tracker. The leader enables it on gaining leadership.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Whether the tracker accepts evaluations.
    #[must_use]
    pub fn enabled(&self) -> bool {
        self.enabled
    }

    /// Enables or disables the tracker. Disabling (on losing leadership)
    /// drops everything; the next leader blocks them again from its state.
    pub fn set_enabled(&mut self, enabled: bool) {
        self.enabled = enabled;
        if !enabled {
            *self = Self::default();
        }
    }

    /// Something changed at Raft `index`, before this server led.
    pub fn changed_before(&mut self, index: u64) {
        self.changed_before = index;
    }

    /// Blocks `eval`. Returns it right away, to go back to the broker, if a
    /// class it can use changed after its snapshot; an older blocked
    /// evaluation of its job then goes to the duplicates list. Returns
    /// `None` when it is tracked, replaced by a newer evaluation of its job,
    /// or dropped because the tracker is disabled (the leader blocks it
    /// again from its state when it enables the tracker).
    pub fn block(&mut self, eval: impl Into<Arc<Evaluation>>) -> Option<Arc<Evaluation>> {
        self.block_arc(eval.into())
    }

    fn block_arc(&mut self, eval: Arc<Evaluation>) -> Option<Arc<Evaluation>> {
        if !self.enabled {
            return None;
        }
        let key = job_key(&eval);
        let newer_or_same = |old: &Evaluation| old.snapshot_index <= eval.snapshot_index;
        if self.missed_change(&eval) {
            // It runs now; an older blocked evaluation of its job is stale.
            if self.blocked.get(&key).is_some_and(|old| newer_or_same(old))
                && let Some(old) = self.blocked.remove(&key)
            {
                self.push_duplicate(old, &eval.id);
            }
            return Some(eval);
        }
        match self.blocked.get(&key) {
            Some(old) if !newer_or_same(old) => self.duplicates.push(eval),
            _ => {
                let id = eval.id.clone();
                if let Some(old) = self.blocked.insert(key, eval) {
                    self.push_duplicate(old, &id);
                }
            }
        }
        None
    }

    /// Records `old` as replaced, unless it is the replacing evaluation itself
    /// (the same evaluation blocked again).
    fn push_duplicate(&mut self, old: Arc<Evaluation>, by: &str) {
        if old.id != by {
            self.duplicates.push(old);
        }
    }

    /// Whether something `eval` could use changed after its snapshot.
    fn missed_change(&self, eval: &Evaluation) -> bool {
        let after = |index: u64| index > eval.snapshot_index;
        if eval.triggered_by == TRIGGER_MAX_PLANS {
            return false;
        }
        if after(self.changed_before) {
            return true;
        }
        if eval.escaped_computed_class {
            return after(self.any_changed);
        }
        self.class_changed
            .iter()
            .any(|(class, &index)| after(index) && wants(eval, class))
    }

    /// A node of `class` changed at Raft `index` (registered, became ready
    /// or eligible, or freed capacity). Returns the evaluations to put back
    /// in the broker: those that can use the class and were computed before
    /// `index`.
    pub fn unblock(&mut self, class: &str, index: u64) -> Vec<Arc<Evaluation>> {
        if !self.enabled {
            return Vec::new();
        }
        let last = self.class_changed.entry(class.to_owned()).or_default();
        *last = (*last).max(index);
        self.any_changed = self.any_changed.max(index);

        let keys: Vec<JobKey> = self
            .blocked
            .iter()
            .filter(|(_, e)| index > e.snapshot_index && wants(e, class))
            .map(|(k, _)| k.clone())
            .collect();
        keys.iter().filter_map(|k| self.blocked.remove(k)).collect()
    }

    /// Stops tracking the job's blocked evaluation (the job was
    /// deregistered, or a later evaluation placed it) and returns it.
    pub fn untrack(&mut self, namespace: &str, job_id: &str) -> Option<Arc<Evaluation>> {
        self.blocked
            .remove(&(namespace.to_owned(), job_id.to_owned()))
    }

    /// Drops evaluation `id`, deleted from the state (jobs HTTP API plan
    /// Q128): it is no longer tracked, and not cancelled as a duplicate.
    pub fn forget(&mut self, id: &str) {
        self.blocked.retain(|_, e| e.id != id);
        self.duplicates.retain(|e| e.id != id);
    }

    /// The job's blocked evaluation.
    #[must_use]
    pub fn get(&self, namespace: &str, job_id: &str) -> Option<&Arc<Evaluation>> {
        self.blocked.get(&(namespace.to_owned(), job_id.to_owned()))
    }

    /// Adds `eval`, replaced before it was tracked, to the duplicates the
    /// leader cancels.
    pub fn discard(&mut self, eval: impl Into<Arc<Evaluation>>) {
        self.duplicates.push(eval.into());
    }

    /// Takes the evaluations replaced by a newer one of the same job. The
    /// leader cancels them.
    pub fn take_duplicates(&mut self) -> Vec<Arc<Evaluation>> {
        std::mem::take(&mut self.duplicates)
    }

    /// Counts for metrics.
    #[must_use]
    pub fn stats(&self) -> BlockedStats {
        BlockedStats {
            total_blocked: self.blocked.len(),
            total_escaped: self
                .blocked
                .values()
                .filter(|e| e.escaped_computed_class)
                .count(),
            total_duplicates: self.duplicates.len(),
        }
    }
}
