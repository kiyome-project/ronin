//! Client heartbeats (spec 05 §3).
//!
//! The leader gives each client a heartbeat TTL and expects the next
//! heartbeat within that TTL plus `heartbeat_grace`. Per the public server
//! configuration docs ("Client Heartbeats"):
//!
//! - the base TTL is the number of clients divided by
//!   `max_heartbeats_per_second`, and at least `min_heartbeat_ttl`. ronin
//!   counts the clients it expects heartbeats from: disconnected clients
//!   and clients whose expiry is being written do not add to the rate;
//! - a random factor of up to 2× is added to spread heartbeats out, so the
//!   TTL is in `[base, 2 × base)`;
//! - after a leader election every client gets `failover_heartbeat_ttl` to
//!   heartbeat. A disconnected client gets the longer of that and its
//!   `lost_after` (the new leader does not know when it disconnected).
//!
//! A client that misses its heartbeat is marked `down`, or `disconnected`
//! if it runs allocations whose group sets `disconnect.lost_after`
//! (or the older `max_client_disconnect`). A disconnected client becomes
//! `down` when the longest of those durations has passed without a
//! heartbeat (public `disconnect` block docs). [`missed_heartbeat`] makes
//! that decision from the state.
//!
//! [`Heartbeats`] only keeps the timers. It is synchronous and does no I/O;
//! the [`Leader`](crate::Leader) owns it and reports what expired. Each
//! expiry is reported once, and waits for its write: a heartbeat, a `down` or a
//! deregistration in between cancels it ([`Heartbeats::waits`], which the writer
//! asks right before it writes). Only a written `disconnected` starts the node's
//! `lost_after` ([`Heartbeats::disconnected`]).

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::time::Duration;

use kiyome_core::{Clock, Rng, rng};
use ronin_state::State;
use serde::{Deserialize, Serialize};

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
    /// The disconnected node's `lost_after` passed: it is down.
    LostAfter(String),
}

/// What a missed heartbeat makes of a node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MissedHeartbeat {
    /// Mark it `down`.
    Down,
    /// Mark it `disconnected`; it is down after `lost_after` without a
    /// heartbeat.
    Disconnected {
        /// The longest `lost_after` of its running allocations.
        lost_after: Duration,
    },
}

const CLIENT_TERMINAL: [&str; 3] = ["complete", "failed", "lost"];

/// Decides what a missed heartbeat makes of node `node_id`: disconnected
/// when one of its running allocations (desired `run`, client status not
/// terminal) belongs to a group with a positive `disconnect.lost_after` or
/// `max_client_disconnect`; down otherwise.
#[must_use]
pub fn missed_heartbeat(state: &State, node_id: &str) -> MissedHeartbeat {
    let lost_after = state
        .allocs_by_node(node_id)
        .filter(|a| {
            a.desired_status == "run" && !CLIENT_TERMINAL.contains(&a.client_status.as_str())
        })
        .filter_map(|a| {
            // The allocation's own copy of its job, else the job in the state.
            let job = a
                .job
                .as_deref()
                .or_else(|| state.job(&a.namespace, &a.job_id).map(AsRef::as_ref))?;
            let group = job
                .task_groups
                .as_ref()?
                .iter()
                .find(|g| g.name == a.task_group)?;
            let nanos = group
                .disconnect
                .as_ref()
                .map(|d| d.lost_after)
                .filter(|n| *n > 0)
                .or(group.max_client_disconnect)?;
            u64::try_from(nanos).ok().filter(|n| *n > 0)
        })
        .max();
    match lost_after {
        Some(nanos) => MissedHeartbeat::Disconnected {
            lost_after: Duration::from_nanos(nanos),
        },
        None => MissedHeartbeat::Down,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Heartbeat,
    LostAfter,
}

/// The leader's heartbeat timers. See the module docs.
#[derive(Debug)]
pub struct Heartbeats {
    config: HeartbeatConfig,
    clock: Arc<dyn Clock>,
    rng: Arc<dyn Rng>,
    enabled: bool,
    /// Node → (deadline in monotonic time, kind).
    timers: HashMap<String, (Duration, Kind)>,
    queue: BTreeSet<(Duration, String)>,
    /// Nodes with a heartbeat timer (not a `lost_after` one).
    heartbeating: usize,
    /// Nodes whose timer ran out, by its kind, waiting for the writer.
    missed: HashMap<String, Kind>,
    /// No timer runs out: see [`Heartbeats::hold`].
    held: bool,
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
            heartbeating: 0,
            missed: HashMap::new(),
            held: false,
        }
    }

    /// Enables or disables the tracker. Disabling drops every timer.
    pub fn set_enabled(&mut self, enabled: bool) {
        self.enabled = enabled;
        self.held = false;
        if !enabled {
            self.timers.clear();
            self.queue.clear();
            self.heartbeating = 0;
            self.missed.clear();
        }
    }

    /// Whether the tracker runs.
    #[must_use]
    pub fn enabled(&self) -> bool {
        self.enabled
    }

    /// Lets no timer run out from now on: without its majority the leader
    /// refuses heartbeats, so a missing one means nothing. The tracker starts
    /// over once the majority is back.
    pub fn hold(&mut self) {
        self.held = true;
    }

    /// The node heartbeated (or registered). Returns the TTL to send it
    /// (`HeartbeatTTL`); the leader waits that plus the grace. `None` when
    /// disabled.
    pub fn heartbeat(&mut self, node_id: &str) -> Option<Duration> {
        if !self.enabled {
            return None;
        }
        // Counted before the TTL, so a new node is part of the rate.
        self.arm(node_id, Duration::ZERO, Kind::Heartbeat);
        let ttl = self.ttl();
        self.arm(
            node_id,
            ttl.saturating_add(self.config.grace),
            Kind::Heartbeat,
        );
        Some(ttl)
    }

    /// After an election: the node has `failover_heartbeat_ttl` to
    /// heartbeat.
    pub fn await_failover(&mut self, node_id: &str) {
        if self.enabled {
            self.arm(node_id, self.config.failover_ttl, Kind::Heartbeat);
        }
    }

    /// The node that missed its heartbeat was written as disconnected: it
    /// is down after `lost_after` unless it heartbeats first. Returns
    /// whether the timer started: not if the node heartbeated, went down or
    /// was deregistered since it missed.
    pub fn disconnected(&mut self, node_id: &str, lost_after: Duration) -> bool {
        if self.enabled && self.missed.get(node_id) == Some(&Kind::Heartbeat) {
            self.arm(node_id, lost_after, Kind::LostAfter);
            true
        } else {
            false
        }
    }

    /// After an election: the disconnected node is down after the longer of
    /// `lost_after` and `failover_heartbeat_ttl` unless it heartbeats first.
    pub fn await_failover_disconnected(&mut self, node_id: &str, lost_after: Duration) {
        if self.enabled {
            let after = lost_after.max(self.config.failover_ttl);
            self.arm(node_id, after, Kind::LostAfter);
        }
    }

    /// Stops watching the node (it is down or deregistered), including a
    /// missed heartbeat waiting for the writer.
    pub fn forget(&mut self, node_id: &str) {
        self.missed.remove(node_id);
        if let Some((due, kind)) = self.timers.remove(node_id) {
            self.queue.remove(&(due, node_id.to_owned()));
            if kind == Kind::Heartbeat {
                self.heartbeating = self.heartbeating.saturating_sub(1);
            }
        }
    }

    fn arm(&mut self, node_id: &str, after: Duration, kind: Kind) {
        self.forget(node_id);
        let due = self.clock.monotonic().saturating_add(after);
        self.timers.insert(node_id.to_owned(), (due, kind));
        self.queue.insert((due, node_id.to_owned()));
        if kind == Kind::Heartbeat {
            self.heartbeating += 1;
        }
    }

    /// The TTL for the next heartbeat: the base for the current number of
    /// heartbeating nodes, plus up to the base again at random.
    fn ttl(&self) -> Duration {
        let rate = self.config.max_per_second;
        let base = if rate.is_finite() && rate > 0.0 {
            #[allow(clippy::cast_precision_loss)] // node counts are far below 2^52
            let secs = self.heartbeating as f64 / rate;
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
        if self.held {
            return out;
        }
        while let Some((due, node)) = self.queue.pop_first() {
            if due > now {
                self.queue.insert((due, node));
                break;
            }
            match self.timers.remove(&node) {
                Some((_, Kind::Heartbeat)) => {
                    self.heartbeating = self.heartbeating.saturating_sub(1);
                    self.missed.insert(node.clone(), Kind::Heartbeat);
                    out.push(Expired::Missed(node));
                }
                Some((_, Kind::LostAfter)) => {
                    self.missed.insert(node.clone(), Kind::LostAfter);
                    out.push(Expired::LostAfter(node));
                }
                None => {}
            }
        }
        out
    }

    /// Whether `expired` still waits for its write: nothing was heard from the
    /// node since.
    #[must_use]
    pub fn waits(&self, expired: &Expired) -> bool {
        let (node, kind) = match expired {
            Expired::Missed(node) => (node, Kind::Heartbeat),
            Expired::LostAfter(node) => (node, Kind::LostAfter),
        };
        self.missed.get(node) == Some(&kind)
    }

    /// When [`Heartbeats::tick`] next has work, in monotonic clock time.
    #[must_use]
    pub fn next_deadline(&self) -> Option<Duration> {
        let first = self.queue.first().filter(|_| !self.held);
        first.map(|(due, _)| *due)
    }

    /// Number of nodes with a running timer.
    #[must_use]
    pub fn tracked(&self) -> usize {
        self.timers.len()
    }
}
