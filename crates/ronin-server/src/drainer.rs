//! The node drainer (spec 05 §3).
//!
//! A node drains while it has a `DrainStrategy`. The drainer moves its
//! allocations off by marking them for migration (`DesiredTransition.Migrate`)
//! and creating an evaluation for each affected job; the schedulers then stop
//! and replace them. Per the public `node drain`, `migrate` and node API docs:
//!
//! - service allocations migrate at most `migrate.max_parallel` (default 1)
//!   at a time per task group, across all draining nodes. A migration is in
//!   flight until the marked allocation stops and its replacement is
//!   healthy (or reported unhealthy after `healthy_deadline`). One that finds
//!   no place stays in flight: the next ones wait until the deadline, as
//!   recorded (`docs/protocol/scheduler.md`);
//! - batch and sysbatch allocations are left to finish until the deadline;
//! - system allocations are drained last, once every other allocation on the
//!   node has stopped, and never with `IgnoreSystemJobs`;
//! - at the deadline every remaining allocation is marked at once;
//! - the drain is complete when no allocation is left to drain. The node
//!   stays ineligible.
//!
//! An allocation has stopped when its client status is terminal. One the
//! scheduler told to stop is still on the node while its tasks shut down;
//! it is not marked again, but it holds up system allocations and the
//! drain's completion, and a marked one stays in flight.
//!
//! The evaluation for a marked allocation uses the job as it is now in the
//! state (its priority and `migrate` block), else the allocation's own
//! copy. An allocation without either is marked but gets no evaluation:
//! its job is gone and the schedulers stop such allocations anyway.
//!
//! Many marks go in several log entries ([`Drainer::take`]). What a group may
//! have in flight is counted before, over all of them.
//!
//! The docs do not define the API's `Deadline` encoding beyond "how long to
//! wait". ronin reads it as the CLI's three modes: negative is `-force`
//! (the deadline has passed), zero is `-no-deadline`, positive is a
//! deadline at `ForceDeadline` (or `StartedAt + Deadline` when that is
//! unset).
//!
//! The drainer keeps no drain state of its own: [`Drainer::update`]
//! recomputes everything from the committed state, so a new leader picks up
//! a drain where the old one left it. It only remembers what it asked to
//! write and has not seen committed yet, so it does not ask twice. Each
//! write is asked for once; the writer retries a failed write.
//!
//! Deadlines are wall-clock times. The timer for the next one wakes at the
//! latest after [`crate::leader::WALL_CLOCK_RECHECK`] to read the wall
//! clock again, so a clock step or a suspended host delays it by at most
//! that much.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use kiyome_core::{Clock, IdGen};
use serde::{Deserialize, Serialize};

use crate::leader::wall_deadline;
use crate::plan_request::DESIRED_RUN;
use ronin_scheduler::alloc::{CLIENT_TERMINAL, is_live};
use ronin_state::State;
use ronin_structs::go::GoTime;
use ronin_structs::{Allocation, DrainStrategy, Evaluation, Job, Node};

/// Evaluation trigger for drain migrations.
pub const TRIGGER_NODE_DRAIN: &str = "node-drain";

const JOB_SYSTEM: &str = "system";
const JOB_BATCH: [&str; 2] = ["batch", "sysbatch"];

/// What the drainer wants applied in one log entry.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DrainWrites {
    /// Allocations to mark with `DesiredTransition.Migrate = true`.
    pub migrate: Vec<String>,
    /// An evaluation for each job of those allocations.
    pub evals: Vec<Arc<Evaluation>>,
    /// Nodes whose drain is complete: their `DrainStrategy` is cleared and
    /// `LastDrain` set to complete. They stay ineligible.
    pub complete: Vec<DrainCompletion>,
}

/// A drain found complete (plan Q75).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DrainCompletion {
    /// The node.
    pub node_id: String,
    /// When the drain judged complete started: a write applies only to
    /// that drain, not to one set since.
    pub started_at: GoTime,
    /// Whether its deadline ended it (`-force`, or a deadline that passed).
    pub deadline_reached: bool,
}

/// The most marks in one write (provisional). With as many dispatched jobs, whose
/// IDs have up to 2,078 bytes, they encode to 12 MB, and an entry has at most
/// 16 MiB. The apply of one takes 30 to 60 ms in a state of 200,000 allocations
/// (measured).
const MARKS_PER_WRITE: usize = 5_000;

/// The most completed drains in one write (provisional): 50 kB, and each writes
/// its node.
const COMPLETE_PER_WRITE: usize = 500;

/// An allocation to mark, and its job when that was decided; `None`: it is gone.
type Mark = (Arc<Allocation>, Option<Arc<Job>>);

/// The job of `alloc`, by name.
fn job_key(alloc: &Allocation) -> (&str, &str) {
    (&alloc.namespace, &alloc.job_id)
}

/// The leader's node drainer. See the module docs.
#[derive(Debug)]
pub struct Drainer {
    clock: Arc<dyn Clock>,
    ids: Arc<dyn IdGen>,
    enabled: bool,
    /// Allocations asked to be marked, not yet marked in the state.
    marking: HashSet<String>,
    /// Nodes asked to be completed, with the start of the drain judged:
    /// kept while that drain is still the node's (a drain set since is
    /// judged afresh).
    completing: HashMap<String, GoTime>,
    /// Allocations to mark that nobody took yet.
    marks: Vec<Mark>,
    /// Drains found complete that nobody took yet.
    complete: Vec<DrainCompletion>,
    /// The next drain deadline still ahead.
    deadline: Option<jiff::Timestamp>,
}

/// What the drainer does with a live allocation on a draining node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Class {
    Service,
    Batch,
    System,
}

impl Drainer {
    /// A disabled drainer. The leader enables it on gaining leadership.
    #[must_use]
    pub fn new(clock: Arc<dyn Clock>, ids: Arc<dyn IdGen>) -> Self {
        Self {
            clock,
            ids,
            enabled: false,
            marking: HashSet::new(),
            completing: HashMap::new(),
            marks: Vec::new(),
            complete: Vec::new(),
            deadline: None,
        }
    }

    /// Enables or disables the drainer. Disabling drops everything.
    pub fn set_enabled(&mut self, enabled: bool) {
        self.enabled = enabled;
        if !enabled {
            self.marking.clear();
            self.completing.clear();
            self.marks.clear();
            self.complete.clear();
            self.deadline = None;
        }
    }

    /// Whether the drainer runs.
    #[must_use]
    pub fn enabled(&self) -> bool {
        self.enabled
    }

    /// When to call [`Drainer::update`] for the next drain deadline, in
    /// monotonic clock time (see the module docs).
    #[must_use]
    pub fn next_deadline(&self) -> Option<Duration> {
        self.deadline
            .map(|at| wall_deadline(self.clock.as_ref(), at))
    }

    /// Takes the writes collected so far, in parts for one log entry each. The
    /// writing may end after any of them, and a marked allocation is not looked
    /// at again: so each part has the evaluations for its own marks. The marks
    /// of a job are side by side, so few jobs are in two parts. The completed
    /// drains come after all marks.
    pub fn take(&mut self) -> Vec<DrainWrites> {
        let mut marks = std::mem::take(&mut self.marks);
        marks.sort_by(|(a, _), (b, _)| job_key(a).cmp(&job_key(b)));
        let complete = std::mem::take(&mut self.complete);
        let marks = marks.chunks(MARKS_PER_WRITE).map(|part| DrainWrites {
            migrate: part.iter().map(|(a, _)| a.id.clone()).collect(),
            evals: self.evals(part),
            complete: Vec::new(),
        });
        let complete = complete.chunks(COMPLETE_PER_WRITE).map(|c| DrainWrites {
            complete: c.to_vec(),
            ..DrainWrites::default()
        });
        marks.chain(complete).collect()
    }

    /// An evaluation for each job of `marks`, but those that are gone.
    fn evals(&self, marks: &[Mark]) -> Vec<Arc<Evaluation>> {
        let jobs: BTreeMap<_, _> = marks.iter().map(|(a, job)| (job_key(a), job)).collect();
        let evals = jobs.into_iter().filter_map(|((namespace, job_id), job)| {
            let job = job.as_ref()?;
            Some(Arc::new(Evaluation {
                id: self.ids.generate().to_string(),
                namespace: namespace.to_owned(),
                job_id: job_id.to_owned(),
                priority: job.priority,
                r#type: job.r#type.clone(),
                triggered_by: TRIGGER_NODE_DRAIN.to_owned(),
                job_modify_index: job.job_modify_index,
                status: crate::leader::EVAL_PENDING.to_owned(),
                ..Default::default()
            }))
        });
        evals.collect()
    }

    /// Recomputes the drains from the committed `state` and collects the
    /// writes they need. Call it after commits that change nodes or
    /// allocations, and at [`Drainer::next_deadline`].
    pub fn update(&mut self, state: &State) {
        if !self.enabled {
            return;
        }
        let now = self.clock.now();
        let draining: Vec<(&Arc<Node>, Deadline)> = state
            .nodes()
            .filter_map(|n| {
                let strategy = n.drain_strategy.as_deref()?;
                Some((n, Deadline::of(strategy)))
            })
            .collect();
        // Keep a completion asked for only while its drain is the node's.
        self.completing.retain(|id, started| {
            state
                .node(id)
                .and_then(|n| n.drain_strategy.as_deref())
                .is_some_and(|s| s.started_at == *started)
        });
        self.marking.retain(|id| {
            state
                .alloc(id)
                .is_some_and(|a| is_live(a) && !marked_in_state(a))
        });

        let mut deadline: Option<jiff::Timestamp> = None;
        let mut mark: Vec<&Arc<Allocation>> = Vec::new();
        // (namespace, job, group) → service allocations waiting to migrate.
        let mut waiting: BTreeMap<(&str, &str, &str), Vec<&Arc<Allocation>>> = BTreeMap::new();

        for (node, node_deadline) in &draining {
            let forced = match node_deadline {
                Deadline::Force => true,
                Deadline::None => false,
                Deadline::At(at) => {
                    if *at <= now {
                        true
                    } else {
                        deadline = Some(deadline.map_or(*at, |d| d.min(*at)));
                        false
                    }
                }
            };
            let ignore_system = node
                .drain_strategy
                .as_deref()
                .is_some_and(|s| s.ignore_system_jobs);

            let mut others_left = false;
            let mut system = Vec::new();
            for alloc in state.allocs_by_node(&node.id).filter(|a| on_node(a)) {
                let class = class_of(state, alloc);
                if class == Class::System {
                    if !ignore_system {
                        system.push(alloc);
                    }
                    continue;
                }
                others_left = true;
                if !is_live(alloc) || self.is_marked(alloc) {
                    continue;
                }
                match class {
                    _ if forced => mark.push(alloc),
                    Class::Service => waiting
                        .entry((&alloc.namespace, &alloc.job_id, &alloc.task_group))
                        .or_default()
                        .push(alloc),
                    Class::Batch | Class::System => {}
                }
            }
            if forced || !others_left {
                mark.extend(system.iter().filter(|a| is_live(a) && !self.is_marked(a)));
            }
            let started_at = node
                .drain_strategy
                .as_deref()
                .map(|s| s.started_at)
                .unwrap_or_default();
            if !others_left
                && system.is_empty()
                && self.completing.get(&node.id) != Some(&started_at)
            {
                self.completing.insert(node.id.clone(), started_at);
                self.complete.push(DrainCompletion {
                    node_id: node.id.clone(),
                    started_at,
                    deadline_reached: forced,
                });
            }
        }

        // Forced marks of this pass count against max_parallel too.
        let forced: HashSet<String> = mark.iter().map(|a| a.id.clone()).collect();
        for (group, mut allocs) in waiting {
            let (max_parallel, count) = pace(state, allocs.first().copied());
            let in_flight =
                self.in_flight(state, &forced, group) + self.missing(state, count, group);
            let free = max_parallel.saturating_sub(in_flight);
            allocs.sort_by(|a, b| (a.create_index, &a.id).cmp(&(b.create_index, &b.id)));
            mark.extend(allocs.into_iter().take(free));
        }

        // None of them is marked yet: marked ones are passed over above.
        for alloc in mark {
            self.marking.insert(alloc.id.clone());
            let job = job_of(state, alloc).cloned();
            self.marks.push((Arc::clone(alloc), job));
        }
        self.deadline = deadline;
    }

    fn is_marked(&self, alloc: &Allocation) -> bool {
        marked_in_state(alloc) || self.marking.contains(&alloc.id)
    }

    /// How many of the `count` allocations of a group have no place: neither one
    /// that is wanted, ended or not, nor a marked one still on its node.
    fn missing(
        &self,
        state: &State,
        count: usize,
        (namespace, job_id, group): (&str, &str, &str),
    ) -> usize {
        let there = state
            .allocs_by_job(namespace, job_id)
            .filter(|a| a.task_group == group)
            .filter(|a| a.desired_status == DESIRED_RUN || on_node(a) && self.is_marked(a));
        count.saturating_sub(there.count())
    }

    /// Migrations of `group` in flight: marked allocations (including
    /// `forced` ones of this pass) still on their node, and live
    /// replacements of marked allocations not yet reported healthy or
    /// unhealthy.
    fn in_flight(
        &self,
        state: &State,
        forced: &HashSet<String>,
        (namespace, job_id, group): (&str, &str, &str),
    ) -> usize {
        state
            .allocs_by_job(namespace, job_id)
            .filter(|a| a.task_group == group && on_node(a))
            .filter(|a| {
                self.is_marked(a)
                    || forced.contains(&a.id)
                    || (is_live(a)
                        && a.deployment_status
                            .as_deref()
                            .and_then(|d| d.healthy)
                            .is_none()
                        && state
                            .alloc(&a.previous_allocation)
                            .is_some_and(|p| self.is_marked(p)))
            })
            .count()
    }
}

/// A drain's deadline, decoded as described in the module docs.
#[derive(Debug, Clone, Copy)]
enum Deadline {
    Force,
    None,
    At(jiff::Timestamp),
}

impl Deadline {
    fn of(strategy: &DrainStrategy) -> Self {
        match strategy.deadline {
            d if d < 0 => Self::Force,
            0 => Self::None,
            d => {
                let at = if strategy.force_deadline == GoTime::default() {
                    timestamp(&strategy.started_at)
                        .checked_add(Duration::from_nanos(u64::try_from(d).unwrap_or(u64::MAX)))
                } else {
                    Ok(timestamp(&strategy.force_deadline))
                };
                Self::At(at.unwrap_or(jiff::Timestamp::MAX))
            }
        }
    }
}

fn timestamp(t: &GoTime) -> jiff::Timestamp {
    jiff::Timestamp::new(t.unix_secs(), i32::try_from(t.nsec).unwrap_or(0)).unwrap_or(
        if t.unix_secs() < 0 {
            jiff::Timestamp::MIN
        } else {
            jiff::Timestamp::MAX
        },
    )
}

/// Not stopped on the client yet.
fn on_node(alloc: &Allocation) -> bool {
    !CLIENT_TERMINAL.contains(&alloc.client_status.as_str())
}

fn marked_in_state(alloc: &Allocation) -> bool {
    alloc.desired_transition.migrate == Some(true)
}

/// The job as it is now in the state, else the allocation's own copy.
fn job_of<'a>(state: &'a State, alloc: &'a Allocation) -> Option<&'a Arc<Job>> {
    state
        .job(&alloc.namespace, &alloc.job_id)
        .or(alloc.job.as_ref())
}

/// Unknown job types (and allocations without a job) drain like services.
fn class_of(state: &State, alloc: &Allocation) -> Class {
    match job_of(state, alloc).map(|j| j.r#type.as_str()) {
        Some(JOB_SYSTEM) => Class::System,
        Some(t) if JOB_BATCH.contains(&t) => Class::Batch,
        _ => Class::Service,
    }
}

/// The `migrate.max_parallel` of the group of `alloc`, 1 when unset or not
/// positive, and its count, 0 when the group is unknown.
fn pace(state: &State, alloc: Option<&Arc<Allocation>>) -> (usize, usize) {
    let group = alloc.and_then(|a| {
        let mut groups = job_of(state, a)?.task_groups.iter().flatten();
        groups.find(|g| g.name == a.task_group)
    });
    let positive = |n: i64| usize::try_from(n).ok().filter(|n| *n > 0);
    let migrate = group.and_then(|g| g.migrate.as_deref());
    let max_parallel = migrate.and_then(|m| positive(m.max_parallel)).unwrap_or(1);
    (
        max_parallel,
        group.and_then(|g| positive(g.count)).unwrap_or(0),
    )
}
