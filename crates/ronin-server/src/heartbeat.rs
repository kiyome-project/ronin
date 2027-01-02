//! Client heartbeats (spec 05 §3).
//!
//! The leader gives each client a heartbeat TTL and expects the next
//! heartbeat within that TTL plus `heartbeat_grace`. Per the public server
//! configuration docs ("Client Heartbeats"):
//!
//! - the base TTL is the number of clients divided by
//!   `max_heartbeats_per_second`, and at least `min_heartbeat_ttl`. ronin
//!   counts the clients it expects heartbeats from: those whose expiry is being
//!   written do not add to the rate;
//! - a random factor of up to 2× is added to spread heartbeats out, so the
//!   TTL is in `[base, 2 × base)`;
//! - after a leader election every client gets `failover_heartbeat_ttl` to
//!   heartbeat, a disconnected one too.
//!
//! A client that misses its heartbeat is marked `down`, or `disconnected` if one
//! of its allocations waits for it, as its group's `disconnect.lost_after` says
//! (recorded: `docs/protocol/rpc.md` §4). [`missed_heartbeat`] makes that decision
//! from the state. A disconnected client has a timer as any other, and each time
//! that it runs out is decided in the same way: so it is `down` with the first one
//! after nobody waits for it any more. The end of each allocation's `lost_after`
//! is no timer here, but an evaluation that waits, in the state.
//!
//! [`Heartbeats`] only keeps the timers. It is synchronous and does no I/O;
//! the [`Leader`](crate::Leader) owns it and reports what expired. Each
//! expiry is reported once, and waits for its write: a heartbeat, a `down` or a
//! deregistration in between cancels it ([`Heartbeats::waits`], which the writer
//! asks right before it writes). A written `disconnected` starts the next time
//! ([`Heartbeats::disconnected`]).

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use kiyome_core::{Clock, Rng, rng};
use ronin_scheduler::alloc::{is_live, lost_after, lost_at};
use ronin_state::State;
use ronin_structs::{Allocation, Job};
use serde::{Deserialize, Serialize};

use crate::commit::{NODE_STATUS_DISCONNECTED, NODE_STATUS_DOWN};
use crate::plan_request::CLIENT_UNKNOWN;

/// Heartbeat settings from the agent's `server` block.
#[derive(Debug, Clone, PartialEq)]
pub struct HeartbeatConfig {
    /// `min_heartbeat_ttl`: the floor of the base TTL.
    pub min_ttl: Duration,
    /// `max_heartbeats_per_second`: the target rate the TTL grows to meet.
    /// Not positive or not finite means no target (the floor applies).
    pub max_per_second: f64,
    /// `heartbeat_grace`: extra time the leader waits beyond the TTL.
    pub grace: Duration,
    /// `failover_heartbeat_ttl`: time every client gets after an election.
    pub failover_ttl: Duration,
}

impl Default for HeartbeatConfig {
    /// The documented defaults: 10s, 50.0, 10s, 5m.
    fn default() -> Self {
        Self {
            min_ttl: Duration::from_secs(10),
            max_per_second: 50.0,
            grace: Duration::from_secs(10),
            failover_ttl: Duration::from_secs(300),
        }
    }
}

/// A timer that ran out.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum Expired {
    /// The node did not heartbeat in time. Decide its status with
    /// [`missed_heartbeat`].
    Missed(String),
    /// The disconnected node's `lost_after` passed: it is down. Only in the
    /// entries of builds from before 2027-01-02.
    LostAfter(String),
}

/// The status that a missed heartbeat at `now` gives the node `node_id`:
/// `disconnected` if an allocation on it waits for its client ([`waits`]), else
/// `down`. Without `now` as builds from before 2027-01-02 decided, for their entries.
#[must_use]
pub fn missed_heartbeat(state: &State, node_id: &str, now: Option<i64>) -> &'static str {
    let mut live = state.allocs_by_node(node_id).filter(|a| is_live(a));
    let away = live.any(|a| match now {
        Some(now) => waits(state, a, now),
        None => waited(a, job_of(state, a)),
    });
    if away {
        NODE_STATUS_DISCONNECTED
    } else {
        NODE_STATUS_DOWN
    }
}

/// The allocation's own copy of its job, else the job in the state.
fn job_of<'a>(state: &'a State, a: &'a Allocation) -> Option<&'a Job> {
    let stored = || state.job(&a.namespace, &a.job_id).map(AsRef::as_ref);
    a.job.as_deref().or_else(stored)
}

/// Whether the live allocation `a` waits at `now` for its client to come back: its
/// group has a `disconnect.lost_after`, which is not over if `a` is `unknown`
/// already. One of a `sysbatch` job does not (recorded: it stays as it is).
pub(crate) fn waits(state: &State, a: &Allocation, now: i64) -> bool {
    let job = job_of(state, a);
    if job.is_some_and(|j| j.r#type == "sysbatch") {
        false
    } else if a.client_status == CLIENT_UNKNOWN {
        lost_at(a, job).is_some_and(|at| at > now)
    } else {
        lost_after(a, job).is_some()
    }
}

/// As [`waits`], by the rule of the old entries.
fn waited(a: &Allocation, job: Option<&Job>) -> bool {
    let mut groups = job.iter().flat_map(|j| j.task_groups.iter().flatten());
    let group = groups.find(|g| g.name == a.task_group);
    lost_after(a, job)
        .or(group.and_then(|g| g.max_client_disconnect))
        .is_some_and(|n| n > 0)
}

/// The leader's heartbeat timers. See the module docs.
#[derive(Debug)]
pub struct Heartbeats {
    config: HeartbeatConfig,
    clock: Arc<dyn Clock>,
    rng: Arc<dyn Rng>,
    enabled: bool,
    /// Node → deadline in monotonic time.
    timers: HashMap<String, Duration>,
    queue: BTreeSet<(Duration, String)>,
    /// Nodes whose timer ran out, waiting for the writer.
    missed: HashSet<String>,
}

impl Heartbeats {
    /// A disabled tracker. The leader enables it on gaining leadership.
    #[must_use]
    pub fn new(config: HeartbeatConfig, clock: Arc<dyn Clock>, rng: Arc<dyn Rng>) -> Self {
        Self {
            config,
            clock,
            rng,
            enabled: false,
            timers: HashMap::new(),
            queue: BTreeSet::new(),
            missed: HashSet::new(),
        }
    }

    /// Enables or disables the tracker. Disabling drops every timer.
    pub fn set_enabled(&mut self, enabled: bool) {
        self.enabled = enabled;
        if !enabled {
            self.timers.clear();
            self.queue.clear();
            self.missed.clear();
        }
    }

    /// Whether the tracker runs.
    #[must_use]
    pub fn enabled(&self) -> bool {
        self.enabled
    }

    /// The node heartbeated (or registered). Returns the TTL to send it
    /// (`HeartbeatTTL`); the leader waits that plus the grace. `None` when
    /// disabled.
    pub fn heartbeat(&mut self, node_id: &str) -> Option<Duration> {
        if !self.enabled {
            return None;
        }
        // Counted before the TTL, so a new node is part of the rate.
        self.arm(node_id, Duration::ZERO);
        let ttl = self.ttl();
        self.arm(node_id, ttl.saturating_add(self.config.grace));
        Some(ttl)
    }

    /// After an election: the node has `failover_heartbeat_ttl` to
    /// heartbeat.
    pub fn await_failover(&mut self, node_id: &str) {
        if self.enabled {
            self.arm(node_id, self.config.failover_ttl);
        }
    }

    /// The node that missed its heartbeat was written as disconnected: it has the
    /// time of another heartbeat until it is decided again, unless it was heard from,
    /// went down or was deregistered since it missed.
    pub fn disconnected(&mut self, node_id: &str) {
        if self.missed.contains(node_id) {
            self.heartbeat(node_id);
        }
    }

    /// Stops watching the node (it is down or deregistered), including a
    /// missed heartbeat waiting for the writer.
    pub fn forget(&mut self, node_id: &str) {
        self.missed.remove(node_id);
        if let Some(due) = self.timers.remove(node_id) {
            self.queue.remove(&(due, node_id.to_owned()));
        }
    }

    fn arm(&mut self, node_id: &str, after: Duration) {
        self.forget(node_id);
        let due = self.clock.monotonic().saturating_add(after);
        self.timers.insert(node_id.to_owned(), due);
        self.queue.insert((due, node_id.to_owned()));
    }

    /// The TTL for the next heartbeat: the base for the current number of
    /// watched nodes, plus up to the base again at random.
    fn ttl(&self) -> Duration {
        let rate = self.config.max_per_second;
        let base = if rate.is_finite() && rate > 0.0 {
            #[allow(clippy::cast_precision_loss)] // node counts are far below 2^52
            let secs = self.timers.len() as f64 / rate;
            Duration::try_from_secs_f64(secs)
                .unwrap_or(Duration::MAX)
                .max(self.config.min_ttl)
        } else {
            self.config.min_ttl
        };
        let nanos = u64::try_from(base.as_nanos()).unwrap_or(u64::MAX);
        let extra = rng::below(self.rng.as_ref(), nanos).unwrap_or(0);
        base.saturating_add(Duration::from_nanos(extra))
    }

    /// Takes the timers that ran out.
    pub fn tick(&mut self) -> Vec<Expired> {
        let now = self.clock.monotonic();
        let mut out = Vec::new();
        while let Some((due, node)) = self.queue.pop_first() {
            if due > now {
                self.queue.insert((due, node));
                break;
            }
            self.timers.remove(&node);
            self.missed.insert(node.clone());
            out.push(Expired::Missed(node));
        }
        out
    }

    /// Whether `expired` still waits for its write: nothing was heard from the
    /// node since.
    #[must_use]
    pub fn waits(&self, expired: &Expired) -> bool {
        let (Expired::Missed(node) | Expired::LostAfter(node)) = expired;
        self.missed.contains(node)
    }

    /// When [`Heartbeats::tick`] next has work, in monotonic clock time.
    #[must_use]
    pub fn next_deadline(&self) -> Option<Duration> {
        self.queue.first().map(|(due, _)| *due)
    }

    /// Number of nodes with a running timer.
    #[must_use]
    pub fn tracked(&self) -> usize {
        self.timers.len()
    }
}
