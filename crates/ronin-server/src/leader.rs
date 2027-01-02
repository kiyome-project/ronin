//! The leader's evaluation pipeline (spec 05 §3, spec 03 §3).
//!
//! [`Leader`] owns the [`Broker`], the [`BlockedEvals`] tracker, the
//! client [`Heartbeats`], the node [`Drainer`], the
//! [`PeriodicDispatcher`], the [`CoreGc`] and the [`DeploymentWatcher`]. They exist only while this server leads:
//!
//! - [`Leader::establish`] enables them and fills them from the committed
//!   state. Pending evaluations go to the broker; blocked evaluations go to
//!   the tracker. Ready and initializing nodes get `failover_heartbeat_ttl`
//!   to heartbeat; disconnected nodes get the longer of that and their
//!   `lost_after` (the new leader does not know when they disconnected, so
//!   it errs late).
//! - [`Leader::revoke`] disables them and drops everything. The next leader
//!   fills its own from its state.
//!
//! While leading, the server reports what the FSM commits, with its Raft
//! index, after the commit is applied to the state store:
//!
//! - [`Leader::eval_committed`] routes an evaluation by its status. Reports
//!   at or below the index [`Leader::establish`] started from are already in
//!   its state and are ignored. A blocked evaluation committed while a
//!   worker holds the evaluation it follows waits for that evaluation to
//!   end: then the one it names in `BlockedEval` is tracked and the others
//!   (from runs given up) are cancelled, so a replaced blocked evaluation
//!   is cancelled after the run's completion. A complete evaluation that
//!   names none cancels all; a failed or cancelled one tracks them (jobs
//!   HTTP API plan Q117);
//! - [`Leader::node_committed`] releases the blocked evaluations a ready,
//!   eligible node may help;
//! - [`Leader::unblock`] does the same for any capacity change of a class;
//! - [`Leader::job_removed`] stops tracking a deregistered job;
//! - [`Leader::eval_removed`] drops a deleted evaluation.
//!
//! Clients heartbeat through [`Leader::node_heartbeat`], which returns their
//! TTL. Timers run in [`Leader::tick`], due by [`Leader::next_deadline`].
//!
//! Workers ack through [`Leader::ack`] and nack through [`Leader::nack`].
//! A blocked evaluation released while a worker still holds it (the worker's
//! own re-block was committed before its ack) is enqueued again after the
//! ack, so the release is not lost.
//!
//! An evaluation that ends while it is in the broker stays there: the
//! scheduler sees its status when it runs and does nothing.
//!
//! Some outcomes need a Raft write: blocked evaluations replaced by a newer
//! one of their job are cancelled, evaluations past the broker's delivery
//! limit are failed, and nodes that missed a heartbeat are marked down or
//! disconnected (see [`crate::heartbeat`]). The leader does not write; it
//! collects them in an [`Outbox`] for the caller to apply.
//!
//! Node drains run in the [`Drainer`]: report state changes with
//! [`Leader::drain`]; its writes go to the outbox too.
//!
//! Periodic jobs launch from the [`PeriodicDispatcher`]: report job
//! changes with [`Leader::job_committed`] and [`Leader::job_removed`];
//! force a launch with [`Leader::force_periodic`], whose caller writes it
//! (and [`Leader::abandon_launch`]es it when the write fails). Its other
//! launches go to the outbox too.
//!
//! Deployments are followed by the [`DeploymentWatcher`]: report state
//! changes with [`Leader::watch_deployments`]; promote, fail and set
//! allocation health through the leader. Its writes go to the outbox too.
//!
//! Terminal objects are garbage collected by [`CoreGc`]; force a
//! collection with [`Leader::force_gc`]. Its deletes go to the outbox too.
//!
//! The timers that need the committed state (drain and progress
//! deadlines, periodic launches, garbage collection) run in
//! [`Leader::tick_with`].
//!
//! Workers submit plans with [`Leader::submit_plan`]; they wait in a
//! [`PlanQueue`] until [`Leader::apply_plans`] checks the next one against
//! the latest state ([`crate::applier`]). One plan is out at a time: its
//! result goes to the outbox with its [`Ticket`], and the next plan is
//! applied only after [`Leader::committed`] reports that ticket's commit
//! (a result with nothing to write resolves at once), or
//! [`Leader::failed`] reports that it could not be committed. A plan or
//! evaluation write is taken only from the evaluation's current delivery
//! (its broker token), and a queued plan whose delivery was given up is
//! dropped, so a late plan of a superseded worker never commits. Evaluation writes
//! from [`Leader::submit_evals`] go to the outbox right away. The
//! submitter collects the commit with [`Leader::plan_outcome`] or
//! [`Leader::eval_outcome`]; [`Leader::is_open`] tells whether a ticket is
//! still on its way. Revoking drops all of it.
//!
//! The leader is synchronous and does no I/O; [`crate::runtime`] runs it.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use std::time::Duration;

use kiyome_core::{Clock, Env};
use ronin_state::{State, Table};
use ronin_structs::go::GoTime;
use ronin_structs::variable::Variable;
use ronin_structs::{Evaluation, Job, Node};

use crate::applier::{PlanQueue, PlanResult, Ticket, apply};
use crate::commit::Write;
use crate::deployments::{DeploymentError, DeploymentUpdate, DeploymentWatcher, DeploymentWrites};
use crate::drainer::{DrainWrites, Drainer};
use crate::eval_writes::{EvalWrites, TRIGGER_MAX_PLANS};
use crate::gc::{CoreGc, GcConfig, GcPlan};
use crate::heartbeat::{Expired, HeartbeatConfig, Heartbeats};
use crate::periodic::{ForceError, Launch, PeriodicDispatcher};
use crate::plan_request::PlanRequest;
use crate::variables::{LockLapse, LockTimers};
use crate::{AckError, BlockedEvals, Broker, BrokerConfig};

/// Evaluation status: waiting for a scheduler.
pub const EVAL_PENDING: &str = "pending";
/// Evaluation status: waiting for capacity.
pub const EVAL_BLOCKED: &str = "blocked";
const NANOS: i64 = 1_000_000_000;
/// How long an evaluation waits that follows one whose plans were refused too often,
/// in nanoseconds: ronin's own, so a job that is always refused makes few plans.
const REFUSED_WAIT: i64 = 30 * NANOS;
/// Evaluation status: its run is done.
pub const EVAL_COMPLETE: &str = "complete";
/// Node status: ready to run work.
pub const NODE_READY: &str = "ready";
/// Node scheduling eligibility: accepts new placements.
pub const NODE_ELIGIBLE: &str = "eligible";
/// Node status: registered, not ready yet.
pub const NODE_INITIALIZING: &str = "initializing";
/// Node status: missed heartbeats, allocations kept for `lost_after`.
pub const NODE_DISCONNECTED: &str = "disconnected";
/// Node status: gone.
pub const NODE_DOWN: &str = "down";

/// The longest a timer set from the wall clock sleeps before the wall
/// clock is read again. A monotonic sleep does not see the wall clock step
/// or the host suspend; a launch or drain deadline is then late by at most
/// this much.
pub const WALL_CLOCK_RECHECK: Duration = Duration::from_secs(60);

/// When to look at wall-clock time `at` again, in monotonic time: when it
/// is due, or after [`WALL_CLOCK_RECHECK`], whichever is sooner. Now if it
/// has passed.
pub(crate) fn wall_deadline(clock: &dyn Clock, at: jiff::Timestamp) -> Duration {
    let left = Duration::try_from(clock.now().duration_until(at)).unwrap_or(Duration::ZERO);
    clock
        .monotonic()
        .saturating_add(left.min(WALL_CLOCK_RECHECK))
}

/// Why the leader does not take a worker's write.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum Refused {
    /// This server does not lead (any more).
    #[error("not the leader")]
    NotLeader,
    /// The worker's delivery of the evaluation is no longer current.
    #[error("the evaluation's delivery is no longer held")]
    Stale,
    /// The write was dropped before its commit.
    #[error("the write was dropped")]
    Dropped,
}

/// The leader's settings.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct LeaderConfig {
    /// The evaluation broker.
    pub broker: BrokerConfig,
    /// Client heartbeats.
    pub heartbeat: HeartbeatConfig,
    /// Garbage collection.
    pub gc: GcConfig,
}

/// Raft writes the leader wants applied.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Outbox {
    /// Blocked evaluations replaced by a newer one of their job. They are
    /// written back as canceled.
    pub cancel: Vec<Arc<Evaluation>>,
    /// Evaluations that reached the broker's delivery limit. They are
    /// written back as failed.
    pub failed: Vec<Arc<Evaluation>>,
    /// Nodes that missed a heartbeat. Each is written as
    /// [`missed_heartbeat`](crate::heartbeat::missed_heartbeat) decides.
    pub expired: Vec<Expired>,
    /// Drain migrations and completed drains, one log entry each (see
    /// [`Drainer::take`]).
    pub drain: Vec<DrainWrites>,
    /// Periodic child jobs to register (see [`crate::periodic`]).
    pub launches: Vec<Launch>,
    /// Objects to delete (see [`crate::gc`]).
    pub gc: GcPlan,
    /// Deployment changes (see [`crate::deployments`]).
    pub deployments: DeploymentWrites,
    /// Variable locks that lapsed (see [`crate::variables`]).
    pub lapses: Vec<LockLapse>,
    /// Applied plans to commit; report each with [`Leader::committed`].
    pub plans: Vec<(Ticket, PlanResult)>,
    /// Evaluation writes; report each with [`Leader::committed`].
    pub evals: Vec<(Ticket, EvalWrites)>,
}

impl Outbox {
    /// Whether there is nothing to write.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.cancel.is_empty()
            && self.failed.is_empty()
            && self.expired.is_empty()
            && self.drain.is_empty()
            && self.launches.is_empty()
            && self.gc.is_empty()
            && self.deployments.is_empty()
            && self.lapses.is_empty()
            && self.plans.is_empty()
            && self.evals.is_empty()
    }
}

/// The leader's broker, blocked-evaluation tracker and heartbeats. See the
/// module docs.
#[derive(Debug)]
pub struct Leader {
    broker: Broker,
    blocked: BlockedEvals,
    heartbeats: Heartbeats,
    drainer: Drainer,
    periodic: PeriodicDispatcher,
    gc: CoreGc,
    deployments: DeploymentWatcher,
    locks: LockTimers,
    clock: Arc<dyn Clock>,
    expired: Vec<Expired>,
    /// Released while unacked in the broker; enqueued again after the ack.
    deferred: BTreeMap<String, Arc<Evaluation>>,
    /// Blocked evaluations committed while a worker held the evaluation
    /// they follow, by its ID: tracked once it ends (Q117).
    held: HashMap<String, Vec<Arc<Evaluation>>>,
    /// Raft index of the state the leader was established from.
    established_at: u64,
    /// Counts [`Leader::establish`] calls: writes taken from the outbox in
    /// an earlier generation are not committed (final review of H16).
    generation: u64,
    plans: PlanQueue,
    /// The applied plan waiting for its commit.
    in_flight: Option<(Ticket, PlanResult)>,
    /// Evaluation writes waiting for their commit.
    evals_in_flight: HashSet<Ticket>,
    outbox_plans: Vec<(Ticket, PlanResult)>,
    outbox_evals: Vec<(Ticket, EvalWrites)>,
    plan_outcomes: HashMap<Ticket, (PlanResult, u64)>,
    eval_outcomes: HashMap<Ticket, u64>,
}

impl Leader {
    /// A leader that does not lead yet.
    #[must_use]
    pub fn new(config: LeaderConfig, env: &Env) -> Self {
        Self {
            broker: Broker::new(
                config.broker,
                Arc::clone(env.clock()),
                Arc::clone(env.ids()),
            ),
            blocked: BlockedEvals::new(),
            heartbeats: Heartbeats::new(
                config.heartbeat,
                Arc::clone(env.clock()),
                Arc::clone(env.rng()),
            ),
            drainer: Drainer::new(Arc::clone(env.clock()), Arc::clone(env.ids())),
            periodic: PeriodicDispatcher::new(Arc::clone(env.clock())),
            gc: CoreGc::new(config.gc, Arc::clone(env.clock())),
            deployments: DeploymentWatcher::new(Arc::clone(env.clock()), Arc::clone(env.ids())),
            locks: LockTimers::default(),
            clock: Arc::clone(env.clock()),
            expired: Vec::new(),
            deferred: BTreeMap::new(),
            held: HashMap::new(),
            established_at: 0,
            generation: 0,
            plans: PlanQueue::default(),
            in_flight: None,
            evals_in_flight: HashSet::new(),
            outbox_plans: Vec::new(),
            outbox_evals: Vec::new(),
            plan_outcomes: HashMap::new(),
            eval_outcomes: HashMap::new(),
        }
    }

    /// Whether this server leads.
    #[must_use]
    pub fn is_leader(&self) -> bool {
        self.broker.enabled()
    }

    /// Starts leading from the committed `state`: enables the broker and
    /// the tracker, and puts every pending and blocked evaluation in them,
    /// the pending ones first, each oldest first (`CreateIndex`, then id). A
    /// blocked one from before the last write to a node or an allocation runs
    /// again: only the leader before knew whether that made room. Calling it while
    /// leading starts over.
    pub fn establish(&mut self, state: &State) {
        self.revoke();
        self.broker.set_enabled(true);
        self.blocked.set_enabled(true);
        let changed = [Table::Nodes, Table::Allocs].map(|t| state.table_index(t));
        let changed = changed.into_iter().max().unwrap_or(0);
        // A save may name a higher index than the state has: what blocks later
        // would be from before it for ever.
        self.blocked.changed_before(changed.min(state.index()));
        self.drainer.set_enabled(true);
        self.periodic.set_enabled(true);
        self.gc.set_enabled(true);
        self.deployments.set_enabled(true);
        self.established_at = state.index();
        self.generation += 1;
        self.restart_timers(state);
        let mut evals: Vec<&Arc<Evaluation>> = state
            .evals()
            .filter(|e| e.status == EVAL_PENDING || e.status == EVAL_BLOCKED)
            .collect();
        evals.sort_by_key(|e| (e.status == EVAL_BLOCKED, e.create_index, &e.id));
        for eval in evals {
            self.route(Arc::clone(eval));
        }
        self.drainer.update(state);
        for job in state.jobs() {
            self.periodic.upsert(Arc::clone(job));
        }
        self.deployments.update(state);
        self.follow_scheduler_config(state);
    }

    /// Starts the timers of what clients keep alive over from the committed
    /// `state`: each node that is not down has the time that an election gives
    /// it, and each lock its whole time. An expiry or a lapse that is not
    /// proposed yet is no longer due; a lock whose lapse is proposed stays
    /// lapsed.
    pub fn restart_timers(&mut self, state: &State) {
        self.locks.reset(state, self.clock.monotonic());
        self.heartbeats.set_enabled(false);
        self.heartbeats.set_enabled(true);
        for node in state.nodes() {
            if node.status != NODE_DOWN {
                self.heartbeats.await_failover(&node.id);
            }
        }
    }

    /// Stops leading: disables the broker, the tracker and the heartbeats,
    /// which drops everything in them, including the outbox.
    pub fn revoke(&mut self) {
        self.broker.set_enabled(false);
        self.blocked.set_enabled(false);
        self.heartbeats.set_enabled(false);
        self.drainer.set_enabled(false);
        self.periodic.set_enabled(false);
        self.gc.set_enabled(false);
        self.deployments.set_enabled(false);
        self.expired.clear();
        self.deferred.clear();
        self.held.clear();
        self.established_at = 0;
        self.plans.clear();
        self.in_flight = None;
        self.evals_in_flight.clear();
        self.outbox_plans.clear();
        self.outbox_evals.clear();
        self.plan_outcomes.clear();
        self.eval_outcomes.clear();
        self.locks = LockTimers::default();
    }

    /// Whether `token` is the current delivery of evaluation `id`.
    fn holds(&self, id: &str, token: &str) -> bool {
        self.broker.outstanding(id) == Some(token)
    }

    /// Queues a worker's plan.
    ///
    /// # Errors
    /// [`Refused::NotLeader`] when not leading; [`Refused::Stale`] when the
    /// plan's delivery token is not its evaluation's current delivery.
    pub fn submit_plan(&mut self, plan: PlanRequest) -> Result<Ticket, Refused> {
        if !self.is_leader() {
            return Err(Refused::NotLeader);
        }
        if !self.holds(&plan.eval_id, &plan.eval_token) {
            return Err(Refused::Stale);
        }
        Ok(self.plans.push(plan))
    }

    /// Sends a worker's evaluation writes to the outbox; `token` is the
    /// delivery of the evaluation they update.
    ///
    /// # Errors
    /// As [`Self::submit_plan`].
    pub fn submit_evals(&mut self, token: &str, writes: EvalWrites) -> Result<Ticket, Refused> {
        if !self.is_leader() {
            return Err(Refused::NotLeader);
        }
        if !writes.eval_id().is_some_and(|id| self.holds(id, token)) {
            return Err(Refused::Stale);
        }
        let ticket = self.plans.ticket();
        self.evals_in_flight.insert(ticket);
        self.outbox_evals.push((ticket, writes));
        Ok(ticket)
    }

    /// Whether [`Self::apply_plans`] has work: a queued plan and none out.
    #[must_use]
    pub fn plans_ready(&self) -> bool {
        self.in_flight.is_none() && !self.plans.is_empty()
    }

    /// Applies queued plans against `state` until one is out for its
    /// commit or none is left.
    pub fn apply_plans(&mut self, state: &State) {
        while self.in_flight.is_none() {
            let Some((ticket, plan)) = self.plans.pop() else {
                return;
            };
            // Its delivery was given up while it waited: dropped.
            if !self.holds(&plan.eval_id, &plan.eval_token) {
                continue;
            }
            let result = apply(state, plan);
            if result.committed.is_empty() {
                self.plan_outcomes.insert(ticket, (result, state.index()));
            } else {
                self.outbox_plans.push((ticket, result.clone()));
                self.in_flight = Some((ticket, result));
            }
        }
    }

    /// Reports that the write of `ticket` was committed at Raft `index`.
    pub fn committed(&mut self, ticket: Ticket, index: u64) {
        match self.in_flight.take() {
            Some((t, result)) if t == ticket => {
                self.plan_outcomes.insert(t, (result, index));
            }
            other => {
                self.in_flight = other;
                if self.evals_in_flight.remove(&ticket) {
                    self.eval_outcomes.insert(ticket, index);
                }
            }
        }
    }

    /// Reports, before [`Self::committed`], what the plan of `ticket` lost when the
    /// servers checked it again in the write at Raft `index`
    /// ([`PlanResult::checked`]): its worker plans again.
    pub fn refused(&mut self, ticket: Ticket, rejected: &[(String, String)], index: u64) {
        let out = self.in_flight.as_mut().filter(|(t, _)| *t == ticket);
        if let Some((_, result)) = out {
            result.rejected = rejected.to_vec();
            result.refresh_index = Some(index);
            if result.committed.all_at_once {
                result.committed = PlanRequest::default();
            }
        }
    }

    /// Reports that the write of `ticket` could not be committed: it is
    /// dropped, and the next plan may go out.
    pub fn failed(&mut self, ticket: Ticket) {
        match self.in_flight.take() {
            Some((t, _)) if t == ticket => {}
            other => {
                self.in_flight = other;
                self.evals_in_flight.remove(&ticket);
            }
        }
    }

    /// Takes a committed plan's result and commit index.
    pub fn plan_outcome(&mut self, ticket: Ticket) -> Option<(PlanResult, u64)> {
        self.plan_outcomes.remove(&ticket)
    }

    /// Takes committed evaluation writes' commit index.
    pub fn eval_outcome(&mut self, ticket: Ticket) -> Option<u64> {
        self.eval_outcomes.remove(&ticket)
    }

    /// Whether `ticket` is queued, out, or committed and not taken yet.
    #[must_use]
    pub fn is_open(&self, ticket: Ticket) -> bool {
        self.plans.contains(ticket)
            || self.in_flight.as_ref().is_some_and(|(t, _)| *t == ticket)
            || self.evals_in_flight.contains(&ticket)
            || self.plan_outcomes.contains_key(&ticket)
            || self.eval_outcomes.contains_key(&ticket)
    }

    /// Routes an evaluation committed at Raft `index`. A pending one goes
    /// to the broker. A blocked one goes to the tracker, or to the broker
    /// right away if it missed a change it can use. Any other status ends
    /// the evaluation; if it was its job's blocked evaluation, it is no
    /// longer tracked.
    ///
    /// Does nothing when not leading, or when `index` is not after the state
    /// the leader was established from (that state already has it).
    pub fn eval_committed(&mut self, eval: impl Into<Arc<Evaluation>>, index: u64) {
        if self.is_leader() && index > self.established_at {
            self.route(eval.into());
        }
    }

    fn route(&mut self, eval: Arc<Evaluation>) {
        match eval.status.as_str() {
            EVAL_PENDING => {
                self.broker.enqueue(eval);
            }
            EVAL_BLOCKED if self.broker.outstanding(&eval.previous_eval).is_some() => {
                // Its run is still going: it waits for the run's end.
                let held = self.held.entry(eval.previous_eval.clone()).or_default();
                held.retain(|h| h.id != eval.id);
                held.push(eval);
            }
            EVAL_BLOCKED => self.block(eval),
            _ => {
                self.deferred.remove(&eval.id);
                if self
                    .blocked
                    .get(&eval.namespace, &eval.job_id)
                    .is_some_and(|b| b.id == eval.id)
                {
                    self.blocked.untrack(&eval.namespace, &eval.job_id);
                }
                self.unhold(&eval.id);
                self.end_run(&eval);
            }
        }
    }

    /// Drops the held blocked evaluation `id`.
    fn unhold(&mut self, id: &str) {
        for held in self.held.values_mut() {
            held.retain(|h| h.id != id);
        }
        self.held.retain(|_, held| !held.is_empty());
    }

    /// The evaluation `id` was deleted (`DELETE /v1/evaluations`, jobs
    /// HTTP API plan Q128): the broker and the tracker drop it, so it is
    /// never delivered or released, and it is not written back as
    /// cancelled or failed. The blocked evaluations held for its run
    /// decide nothing and are tracked, as for a failed run (Q117).
    pub fn eval_removed(&mut self, id: &str) {
        self.broker.forget(id);
        self.blocked.forget(id);
        self.deferred.remove(id);
        self.unhold(id);
        for h in self.held.remove(id).unwrap_or_default() {
            self.block(h);
        }
    }

    /// Tracks a blocked evaluation, or releases it at once if it missed a
    /// change it can use. One whose plans were refused too often also goes to the
    /// broker, where it waits for [`REFUSED_WAIT`].
    fn block(&mut self, eval: Arc<Evaluation>) {
        if let Some(released) = self.blocked.block(Arc::clone(&eval)) {
            self.release(released);
            return;
        }
        let tracked = self.blocked.get(&eval.namespace, &eval.job_id);
        if eval.triggered_by == TRIGGER_MAX_PLANS && tracked.is_some_and(|t| t.id == eval.id) {
            let at = eval.modify_time.saturating_add(REFUSED_WAIT);
            let wait_until = GoTime::from_unix(
                at.div_euclid(NANOS),
                u32::try_from(at.rem_euclid(NANOS)).unwrap_or(0),
            );
            self.broker.enqueue(Evaluation {
                wait_until,
                ..Evaluation::clone(&eval)
            });
        }
    }

    /// `eval` ended: what to do with the blocked evaluations its runs
    /// wrote (Q117).
    ///
    /// - The one it names in `BlockedEval` is tracked, and the others (from
    ///   runs that were given up) are cancelled.
    /// - A complete evaluation that names none placed everything: all are
    ///   stale and cancelled. Its run cancels those it saw in the
    ///   completion's write, so usually none is left.
    /// - A failed or cancelled one decides nothing: all are tracked, in the
    ///   order written, and the tracker keeps the newest.
    fn end_run(&mut self, eval: &Evaluation) {
        let Some(held) = self.held.remove(&eval.id) else {
            return;
        };
        let stale = eval.status == EVAL_COMPLETE || held.iter().any(|h| h.id == eval.blocked_eval);
        for h in held {
            if stale && h.id != eval.blocked_eval {
                self.blocked.discard(h);
            } else {
                self.block(h);
            }
        }
    }

    /// Reports a committed node at Raft `index`. A down node is no longer
    /// watched for heartbeats (unless the report is already in the state
    /// the leader was established from). A ready, eligible node may have room, so the
    /// evaluations blocked on its computed class are released to the
    /// broker. Returns how many.
    pub fn node_committed(&mut self, node: &Node, index: u64) -> usize {
        if node.status == NODE_DOWN && index > self.established_at {
            self.heartbeats.forget(&node.id);
        }
        if node.status == NODE_DISCONNECTED {
            self.heartbeats.disconnected(&node.id);
        }
        if node.status == NODE_READY && node.scheduling_eligibility == NODE_ELIGIBLE {
            self.unblock(&node.computed_class, index)
        } else {
            0
        }
    }

    /// Capacity of computed `class` changed at Raft `index` (for example an
    /// allocation stopped). Releases the evaluations that can use it to the
    /// broker and returns how many.
    pub fn unblock(&mut self, class: &str, index: u64) -> usize {
        let released = self.blocked.unblock(class, index);
        let n = released.len();
        for eval in released {
            self.release(eval);
        }
        n
    }

    /// Puts a released blocked evaluation in the broker. If a worker holds
    /// it unacked, it runs again after the ack; if it is otherwise still in
    /// the broker, it runs anyway.
    fn release(&mut self, eval: Arc<Evaluation>) {
        if self.broker.outstanding(&eval.id).is_some() {
            self.deferred.insert(eval.id.clone(), eval);
        } else {
            self.broker.enqueue(eval);
        }
    }

    /// Acks a delivery (see [`Broker::ack`]). A release deferred while it
    /// was unacked is enqueued now.
    ///
    /// # Errors
    /// As [`Broker::ack`].
    pub fn ack(&mut self, id: &str, token: &str) -> Result<(), AckError> {
        self.broker.ack(id, token)?;
        if let Some(eval) = self.deferred.remove(id) {
            self.broker.enqueue(eval);
        }
        Ok(())
    }

    /// Nacks a delivery (see [`Broker::nack`]). The redelivery sees the
    /// latest state, so a deferred release is dropped.
    ///
    /// # Errors
    /// As [`Broker::nack`].
    pub fn nack(&mut self, id: &str, token: &str) -> Result<(), AckError> {
        self.broker.nack(id, token)?;
        self.deferred.remove(id);
        Ok(())
    }

    /// The node heartbeated or registered. Returns its TTL (`HeartbeatTTL`),
    /// or `None` when not leading.
    pub fn node_heartbeat(&mut self, node_id: &str) -> Option<Duration> {
        self.heartbeats.heartbeat(node_id)
    }

    /// `write` of the outbox as it is right before it goes out: an expiry is
    /// without the nodes that were heard from since, and a lapse without the
    /// locks that are held anew, or without any if this server does not lead;
    /// `None` if that leaves nothing. What it returns counts as proposed.
    #[must_use]
    pub fn still_due(&mut self, mut write: Write) -> Option<Write> {
        let left = match &mut write {
            Write::NodesExpired { expired, .. } => {
                expired.retain(|e| self.heartbeats.waits(e));
                expired.len()
            }
            // The next leader gives each lock its time again.
            Write::LapseLocks(_) if !self.is_leader() => 0,
            Write::LapseLocks(lapses) => {
                self.locks.propose(lapses);
                lapses.len()
            }
            _ => return Some(write),
        };
        (left > 0).then_some(write)
    }

    /// The node was deregistered: it is no longer watched.
    pub fn node_removed(&mut self, node_id: &str) {
        self.heartbeats.forget(node_id);
    }

    /// Runs the broker's and the heartbeats' timers that are due.
    pub fn tick(&mut self) {
        self.broker.tick();
        let expired = self.heartbeats.tick();
        self.expired.extend(expired);
    }

    /// Recomputes the node drains from the committed `state` (see
    /// [`Drainer::update`]). Call it after commits that change nodes or
    /// allocations; [`crate::runtime`] calls it at drain deadlines.
    pub fn drain(&mut self, state: &State) {
        self.drainer.update(state);
    }

    /// Runs [`Leader::tick`], then the timers that need the committed
    /// `state`: a drain or progress deadline that passed recomputes the
    /// drains or deployments, due periodic jobs launch, and due garbage
    /// collections run.
    pub fn tick_with(&mut self, state: &State) {
        self.tick();
        // A passed deadline is answered as now, so the clock is read after it: a time
        // read before is always earlier, and nothing would ever be due.
        let drains = self.drainer.next_deadline();
        let deployments = self.deployments.next_deadline();
        let now = self.clock.monotonic();
        if drains.is_some_and(|d| d <= now) {
            self.drainer.update(state);
        }
        if deployments.is_some_and(|d| d <= now) {
            self.deployments.update(state);
        }
        self.periodic.tick(state);
        self.gc.tick(state);
        self.locks.tick(now);
    }

    /// When [`Leader::tick_with`] next has work, in monotonic clock time.
    #[must_use]
    pub fn next_deadline(&self) -> Option<Duration> {
        [
            self.broker.next_deadline(),
            self.heartbeats.next_deadline(),
            self.drainer.next_deadline(),
            self.periodic.next_deadline(),
            self.gc.next_deadline(),
            self.deployments.next_deadline(),
            self.locks.next_deadline(),
        ]
        .into_iter()
        .flatten()
        .min()
    }

    /// Reports a job committed at Raft `index`: a periodic one is
    /// (re)scheduled, any other is no longer launched. Ignored when not
    /// leading or when the state the leader was established from has it.
    pub fn job_committed(&mut self, job: impl Into<Arc<Job>>, index: u64) {
        if self.is_leader() && index > self.established_at {
            self.periodic.upsert(job.into());
        }
    }

    /// The job was deregistered at Raft `index`: its blocked evaluation,
    /// if any, is no longer tracked, and it no longer launches. Ignored when
    /// not leading or when the state the leader was established from has
    /// it (a later re-registration may be tracked).
    pub fn job_removed(&mut self, namespace: &str, job_id: &str, index: u64) {
        if self.is_leader() && index > self.established_at {
            self.blocked.untrack(namespace, job_id);
            self.periodic.remove(namespace, job_id);
        }
    }

    /// Launches the periodic job now (`job periodic force`); see
    /// [`PeriodicDispatcher::force`]. The caller writes the launch.
    ///
    /// # Errors
    /// See [`ForceError`].
    pub fn force_periodic(
        &mut self,
        state: &State,
        namespace: &str,
        job_id: &str,
    ) -> Result<Launch, ForceError> {
        self.periodic.force(state, namespace, job_id)
    }

    /// Forgets a forced launch whose write failed; see
    /// [`PeriodicDispatcher::abandon`].
    pub fn abandon_launch(&mut self, launch: &Launch) {
        self.periodic.abandon(launch);
    }

    /// Takes the periodic dispatcher's lines for the operator; see
    /// [`PeriodicDispatcher::take_notices`].
    pub fn take_notices(&mut self) -> Vec<String> {
        self.periodic.take_notices()
    }

    /// The leader's generation: it moves on every [`Leader::establish`],
    /// a restore's included.
    #[must_use]
    pub fn generation(&self) -> u64 {
        self.generation
    }

    /// Takes the writes for the log, with the generation they belong to.
    pub fn take_outbox_of_generation(&mut self) -> (Outbox, u64) {
        (self.take_outbox(), self.generation)
    }

    /// Takes the Raft writes collected so far.
    pub fn take_outbox(&mut self) -> Outbox {
        let failed = self.broker.take_failed();
        for eval in &failed {
            self.deferred.remove(&eval.id);
        }
        Outbox {
            cancel: self.blocked.take_duplicates(),
            failed,
            expired: std::mem::take(&mut self.expired),
            drain: self.drainer.take(),
            launches: self.periodic.take(),
            gc: self.gc.take(),
            deployments: self.deployments.take(),
            lapses: self.locks.take(),
            plans: std::mem::take(&mut self.outbox_plans),
            evals: std::mem::take(&mut self.outbox_evals),
        }
    }

    /// The plans waiting to be applied.
    #[must_use]
    pub fn plans_queued(&self) -> usize {
        self.plans.len()
    }

    /// The broker, for dequeues and timers. Ack and nack through the leader.
    pub fn broker_mut(&mut self) -> &mut Broker {
        &mut self.broker
    }

    /// The broker.
    #[must_use]
    pub fn broker(&self) -> &Broker {
        &self.broker
    }

    /// The blocked-evaluation tracker.
    #[must_use]
    pub fn blocked(&self) -> &BlockedEvals {
        &self.blocked
    }

    /// The heartbeat timers.
    #[must_use]
    pub fn heartbeats(&self) -> &Heartbeats {
        &self.heartbeats
    }

    /// The node drainer.
    #[must_use]
    pub fn drainer(&self) -> &Drainer {
        &self.drainer
    }

    /// The periodic dispatcher.
    #[must_use]
    pub fn periodic(&self) -> &PeriodicDispatcher {
        &self.periodic
    }

    /// The garbage collector.
    #[must_use]
    pub fn gc(&self) -> &CoreGc {
        &self.gc
    }

    /// The deployment watcher.
    #[must_use]
    pub fn deployments(&self) -> &DeploymentWatcher {
        &self.deployments
    }

    /// Recomputes the running deployments from the committed `state` (see
    /// [`DeploymentWatcher::update`]). Call it after commits that change
    /// deployments or allocations.
    pub fn watch_deployments(&mut self, state: &State) {
        self.deployments.update(state);
    }

    /// Pauses or resumes the broker as the committed scheduler
    /// configuration's `PauseEvalBroker` says (plan Q96).
    fn follow_scheduler_config(&mut self, state: &State) {
        let paused = state
            .scheduler_config()
            .is_some_and(|c| c.pause_eval_broker);
        self.broker.set_paused(paused);
    }

    /// Reports a variable committed: its lock's lapse starts now, or is
    /// forgotten when it has none (plan Q90).
    pub fn variable_committed(&mut self, v: &Variable) {
        if self.is_leader() {
            self.locks.committed(v, self.clock.monotonic());
        }
    }

    /// Renews the lock `id` of a variable; false when it is not held or
    /// lapsed already (plan Q90).
    pub fn renew_lock(&mut self, namespace: &str, path: &str, id: &str) -> bool {
        let now = self.clock.monotonic();
        self.locks.renew(namespace, path, id, now)
    }

    /// Looks at what a commit left in `state`: the deployment watcher and
    /// the drainer move on it at once, not only at their next deadline
    /// (plan Q76). The local log calls it after every commit.
    pub fn state_committed(&mut self, state: &State) {
        self.deployments.update(state);
        self.drainer.update(state);
        self.follow_scheduler_config(state);
    }

    /// Promotes a deployment's canaries (`deployment promote`); see
    /// [`DeploymentWatcher::promote`].
    ///
    /// # Errors
    /// See [`DeploymentError`].
    pub fn promote_deployment(
        &mut self,
        state: &State,
        id: &str,
        groups: Option<&[String]>,
    ) -> Result<DeploymentUpdate, DeploymentError> {
        self.deployments.promote(state, id, groups)
    }

    /// Pauses or resumes a deployment (`deployment pause`); see
    /// [`DeploymentWatcher::pause`].
    ///
    /// # Errors
    /// See [`DeploymentError`].
    pub fn pause_deployment(
        &mut self,
        state: &State,
        id: &str,
        pause: bool,
    ) -> Result<DeploymentUpdate, DeploymentError> {
        self.deployments.pause(state, id, pause)
    }

    /// Takes the deployment writes collected so far, for a caller that
    /// writes them itself (a deployment route).
    pub fn take_deployment_writes(&mut self) -> DeploymentWrites {
        self.deployments.take()
    }

    /// Puts deployment writes taken with
    /// [`Leader::take_deployment_writes`] back, when they could not be
    /// written.
    pub fn requeue_deployment_writes(&mut self, writes: DeploymentWrites) {
        self.deployments.requeue(writes);
    }

    /// Fails a deployment (`deployment fail`); see
    /// [`DeploymentWatcher::fail`].
    ///
    /// # Errors
    /// See [`DeploymentError`].
    pub fn fail_deployment(
        &mut self,
        state: &State,
        id: &str,
    ) -> Result<DeploymentUpdate, DeploymentError> {
        self.deployments.fail(state, id)
    }

    /// Sets the health of a deployment's allocations by hand; see
    /// [`DeploymentWatcher::set_alloc_health`].
    ///
    /// # Errors
    /// See [`DeploymentError`].
    pub fn set_alloc_health(
        &mut self,
        state: &State,
        id: &str,
        healthy: &[String],
        unhealthy: &[String],
    ) -> Result<Option<DeploymentUpdate>, DeploymentError> {
        self.deployments
            .set_alloc_health(state, id, healthy, unhealthy)
    }

    /// Collects everything terminal now, ignoring the thresholds
    /// (`nomad system gc`); the deletes go to the outbox. Returns `false`
    /// when not leading.
    pub fn force_gc(&mut self, state: &State) -> bool {
        self.gc.force(state)
    }
}
