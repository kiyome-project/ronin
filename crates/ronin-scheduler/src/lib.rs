//! Pure schedulers, reconciler, feasibility and ranking (spec 05 §4).
//!
//! The crate is synchronous and deterministic (SCH-007): no async, no I/O,
//! no clock or randomness except what the caller injects. It reads the
//! cluster through [`view::ClusterView`], because it may not depend on the
//! state store (spec 03 §2).
//!
//! - [`view`]: the read-only view of the cluster.
//! - [`generic`]: running an evaluation, for every job type.
//! - [`interp`]: node variables in constraint targets.
//! - [`names`]: allocation names and indexes.
//! - [`constraint`]: constraint operators.
//! - [`version`]: `version` and `semver` requirements.
//! - [`filters`]: readiness, pool, datacenter, driver and host volume checks.
//! - [`distinct`]: `distinct_hosts` and `distinct_property`.
//! - [`feasible`]: the feasibility phase and its metrics.
//! - [`alloc`]: allocation helpers.
//! - [`capacity`]: node capacity and usage.
//! - [`classify`]: sorting a group's allocations.
//! - [`ask`]: a task group's demand.
//! - [`fit`]: whether the demand fits.
//! - [`overlay`]: the cluster as a plan leaves it.
//! - [`place`]: placing the reconciler's allocations.
//! - [`plan`]: the plan and the evaluation outcome.
//! - [`ports`]: port assignment.
//! - [`devices`]: device assignment.
//! - [`random`]: injected randomness.
//! - [`reconcile`]: the job reconciler.
//! - [`steps`]: the work of an evaluation, counted.
//! - [`system`]: the reconciler of `system` and `sysbatch` jobs.
//! - [`reconnect`]: which allocation of a reconnect pair stays.
//! - [`reschedule`]: the reschedule policy.
//! - [`rollout`]: rollout pacing.
//! - [`score`]: placement scores.
//! - [`select`]: picking a node for an allocation.
//! - [`units`]: quantities with units.
//! - [`update`]: in-place or destructive updates.
//! - [`verify`]: re-checking a node's new allocations.

pub mod alloc;
pub mod ask;
pub mod capacity;
pub mod classify;
pub mod constraint;
pub mod devices;
pub mod diff;
pub mod distinct;
pub mod feasible;
pub mod filters;
pub mod fit;
pub mod generic;
pub mod interp;
pub mod names;
pub mod overlay;
pub mod place;
pub mod plan;
pub mod ports;
pub mod preempt;
pub mod random;
pub mod reconcile;
pub mod reconnect;
pub mod reschedule;
pub mod rollout;
pub mod score;
pub mod select;
pub mod steps;
pub mod system;
pub mod units;
pub mod update;
pub mod verify;
pub mod version;
pub mod view;

#[cfg(any(test, feature = "testing"))]
pub mod testing;
