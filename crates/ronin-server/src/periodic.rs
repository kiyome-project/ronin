//! The periodic dispatcher (spec 05 §3).
//!
//! A periodic job is a template: at each time its `periodic` block names,
//! the leader launches a child job from it. Per the public `periodic` block
//! and `job periodic force` docs:
//!
//! - only `batch` and `sysbatch` jobs can be periodic;
//! - `crons` (or the older `cron`) lists cron expressions, with predefined
//!   ones such as `@daily`; the job runs at the earliest time any of them
//!   matches;
//! - the expressions are read in `time_zone`, UTC by default. When the
//!   clocks spring forward, times in the skipped hour do not run that day;
//!   when they fall back, times in the repeated hour run twice;
//! - `prohibit_overlap` waits until earlier instances have completed;
//! - `enabled = false` stops both scheduled and forced launches;
//! - a forced launch runs at once, even if it overlaps.
//!
//! Where the docs are silent, ronin chooses, and says so here:
//!
//! - cron expressions have five fields, or six with a leading seconds
//!   field (the docs' examples use both); this is croner's reading;
//! - a child job is named `<parent>/periodic-<launch time in unix
//!   seconds>`, as in the docs' example, carries the parent's ID in
//!   `ParentID` and is not periodic itself;
//! - an earlier instance is running while a child job of the parent is not
//!   `dead`, or while a launch is on its way to the state. A launch that
//!   would overlap is skipped, not delayed. The docs say the job "should
//!   wait"; they also suggest `max_run_duration` so that the previous run
//!   ends "before the next scheduled run is allowed to start", which reads
//!   as skipping. ronin skips;
//! - launches missed while there was no leader, or while the leader was
//!   late, are not caught up: the next launch is the next time after now.
//!   A launch the leader was late for still runs once, named for the time
//!   it was due;
//! - a launch without room for another child ([`room_for_child`]) is skipped,
//!   and the schedule goes on. The dispatcher says so in one line for each job
//!   ([`PeriodicDispatcher::take_notices`]), and again only after a launch of
//!   it, or under a new leader. A forced one is refused;
//! - a job update keeps the next launch unless the `periodic` block
//!   changed;
//! - a stopped parent, a parameterized parent and a job whose expressions
//!   do not parse are not launched (validation at registration should
//!   reject the last). The docs' `crons` example uses four fields, which
//!   does not parse; it reads as a typo;
//! - launch times are wall-clock times; the timer reads the wall clock
//!   again at least every [`crate::leader::WALL_CLOCK_RECHECK`].
//!
//! The launch history (the last launch of each job) is not kept in the
//! state yet; the protocol docs do not describe it.
//!
//! Like the other leader subsystems, the dispatcher is synchronous and does
//! no I/O: it collects [`Launch`]es for the writer, which registers each
//! child job (creating its evaluation). Each launch is asked for once; the
//! writer retries a failed write.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use croner::Cron;
use croner::parser::{CronParser, Seconds};
use jiff::tz::{AmbiguousOffset, TimeZone};
use jiff::{SignedDuration, Timestamp, Zoned};
use kiyome_core::Clock;
use ronin_state::State;
use ronin_structs::{Job, PeriodicConfig};
use serde::{Deserialize, Serialize};

use crate::dispatch::{ChildrenFull, room_for_child};
use crate::leader::wall_deadline;

/// Job status: all of the job's allocations and evaluations are terminal.
pub const JOB_DEAD: &str = "dead";
/// Job status: waiting to be scheduled.
pub const JOB_PENDING: &str = "pending";

const PERIODIC_TYPES: [&str; 2] = ["batch", "sysbatch"];
const SPEC_CRON: &str = "cron";
/// How far before the start the search for the next match begins, in local
/// time: a repeated hour can put a later instant on an earlier wall clock.
const FOLD_REACH: SignedDuration = SignedDuration::from_hours(2);
/// Matches looked at before giving up (each skipped one is a nonexistent or
/// past wall-clock time).
const MAX_CANDIDATES: usize = 100_000;

/// Why a `periodic` block has no schedule.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ScheduleError {
    /// No cron expression.
    #[error("periodic block has no cron expression")]
    NoSpec,
    /// A spec type other than `cron`.
    #[error("unsupported periodic spec type {0:?}")]
    SpecType(String),
    /// A cron expression that does not parse.
    #[error("invalid cron expression {spec:?}: {reason}")]
    Cron {
        /// The expression.
        spec: String,
        /// Why it does not parse.
        reason: String,
    },
    /// An unknown time zone.
    #[error("unknown time zone {0:?}")]
    TimeZone(String),
}

/// A parsed `periodic` block: when a job launches.
#[derive(Debug, Clone)]
pub struct Schedule {
    crons: Vec<Cron>,
    tz: TimeZone,
}

impl Schedule {
    /// Parses `config`. `specs` wins over `spec` when it is not empty.
    ///
    /// # Errors
    /// See [`ScheduleError`].
    pub fn parse(config: &PeriodicConfig) -> Result<Self, ScheduleError> {
        if !config.spec_type.is_empty() && config.spec_type != SPEC_CRON {
            return Err(ScheduleError::SpecType(config.spec_type.clone()));
        }
        let specs: Vec<&str> = match config.specs.as_deref() {
            Some(specs) if !specs.is_empty() => specs.iter().map(String::as_str).collect(),
            _ if !config.spec.is_empty() => vec![config.spec.as_str()],
            _ => return Err(ScheduleError::NoSpec),
        };
        let parser = CronParser::builder().seconds(Seconds::Optional).build();
        let crons = specs
            .into_iter()
            .map(|spec| {
                parser.parse(spec).map_err(|e| ScheduleError::Cron {
                    spec: spec.to_owned(),
                    reason: e.to_string(),
                })
            })
            .collect::<Result<_, _>>()?;
        let tz = if config.time_zone.is_empty() {
            TimeZone::UTC
        } else {
            TimeZone::get(&config.time_zone)
                .map_err(|_| ScheduleError::TimeZone(config.time_zone.clone()))?
        };
        Ok(Self { crons, tz })
    }

    /// The first launch strictly after `after`, if there is one.
    #[must_use]
    pub fn next_after(&self, after: Timestamp) -> Option<Timestamp> {
        self.crons
            .iter()
            .filter_map(|cron| self.next_for(cron, after))
            .min()
    }

    /// Matches `cron` on the local wall clock, then finds the instants of
    /// each matching wall-clock time: none in a gap (skipped), two in a
    /// fold (both run). Matches come in wall-clock order, which is time
    /// order except when `after` lies in the first pass of a fold: then a
    /// wall-clock time at or before `after`'s comes again in the second
    /// pass (01:30 EST follows 01:30 EDT), and a later one comes sooner
    /// (01:30 EDT before 01:00 EST). Only then does the search start
    /// before `after` and go on past the first match.
    fn next_for(&self, cron: &Cron, after: Timestamp) -> Option<Timestamp> {
        let local = self.tz.to_datetime(after);
        let near = self
            .tz
            .following(after)
            .next()
            .is_some_and(|t| t.timestamp().duration_since(after) < FOLD_REACH);
        let start = if near {
            local.checked_sub(FOLD_REACH).unwrap_or(local)
        } else {
            local
        };
        // Wall-clock arithmetic: UTC has no gaps or folds.
        let mut cursor: Zoned = start.to_zoned(TimeZone::UTC).ok()?;
        let mut best: Option<Timestamp> = None;
        for _ in 0..MAX_CANDIDATES {
            let Ok(next) = cron.find_next_occurrence(&cursor, false) else {
                break;
            };
            cursor = next;
            let wall = cursor.datetime();
            if let Some(b) = best {
                let limit = self.tz.to_datetime(b).saturating_add(FOLD_REACH);
                if wall > limit {
                    break;
                }
            }
            let instants: Vec<Timestamp> = match self.tz.to_ambiguous_timestamp(wall).offset() {
                AmbiguousOffset::Unambiguous { offset } => {
                    offset.to_timestamp(wall).ok().into_iter().collect()
                }
                AmbiguousOffset::Gap { .. } => Vec::new(),
                AmbiguousOffset::Fold {
                    before,
                    after: later,
                } => [before, later]
                    .into_iter()
                    .filter_map(|o| o.to_timestamp(wall).ok())
                    .collect(),
            };
            for t in instants.into_iter().filter(|t| *t > after) {
                best = Some(best.map_or(t, |b| b.min(t)));
            }
            if !near && best.is_some() {
                break;
            }
        }
        best
    }
}

/// A child job to register.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Launch {
    /// The child job, derived from its parent.
    pub child: Arc<Job>,
    /// The time it was launched for.
    pub launch_time: Timestamp,
    /// Whether it was forced (`job periodic force`).
    pub forced: bool,
}

/// Why a periodic job cannot be force-launched.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ForceError {
    /// This server does not lead.
    #[error("not the leader")]
    NotLeader,
    /// No such job.
    #[error("job not found")]
    NotFound,
    /// The job is not periodic.
    #[error("job is not periodic")]
    NotPeriodic,
    /// The job's `periodic.enabled` is false.
    #[error("periodic job is disabled")]
    Disabled,
    /// The job is stopped.
    #[error("job is stopped")]
    Stopped,
    /// A child for this second already exists.
    #[error("job {0:?} already exists")]
    Exists(String),
    /// There is no room for another child.
    #[error(transparent)]
    Full(#[from] ChildrenFull),
}

#[derive(Debug)]
struct Tracked {
    job: Arc<Job>,
    schedule: Schedule,
    next: Option<Timestamp>,
    /// Whether its last launch had no room, which was said.
    full: bool,
}

type Key = (String, String);

/// The leader's periodic dispatcher. See the module docs.
#[derive(Debug)]
pub struct PeriodicDispatcher {
    clock: Arc<dyn Clock>,
    enabled: bool,
    tracked: HashMap<Key, Tracked>,
    queue: BTreeSet<(Timestamp, Key)>,
    launches: Vec<Launch>,
    /// Launched children not in the state yet: parent key → their IDs. One goes
    /// when its commit, or its parent's stop or removal, is reported; the state
    /// alone does not tell a child that came and went since the last look.
    pending: HashMap<Key, HashSet<String>>,
    /// Lines for the operator.
    notices: Vec<String>,
}

impl PeriodicDispatcher {
    /// A disabled dispatcher. The leader enables it on gaining leadership.
    #[must_use]
    pub fn new(clock: Arc<dyn Clock>) -> Self {
        Self {
            clock,
            enabled: false,
            tracked: HashMap::new(),
            queue: BTreeSet::new(),
            launches: Vec::new(),
            pending: HashMap::new(),
            notices: Vec::new(),
        }
    }

    /// Enables or disables the dispatcher. Disabling drops everything.
    pub fn set_enabled(&mut self, enabled: bool) {
        self.enabled = enabled;
        if !enabled {
            self.tracked.clear();
            self.queue.clear();
            self.launches.clear();
            self.pending.clear();
            self.notices.clear();
        }
    }

    /// Whether the dispatcher runs.
    #[must_use]
    pub fn enabled(&self) -> bool {
        self.enabled
    }

    /// The job was registered or changed. A job that launches periodically
    /// is (re)scheduled from now; any other stops being tracked. A child is no
    /// longer on its way, nor is one of a parent that stopped (its write skips
    /// it).
    pub fn upsert(&mut self, job: Arc<Job>) {
        if !self.enabled {
            return;
        }
        self.arrived(&job);
        let key = (job.namespace.clone(), job.id.clone());
        if job.stop {
            self.pending.remove(&key);
        }
        // Same schedule: keep the next launch, even one that is due now.
        if let Some(tracked) = self.tracked.get_mut(&key)
            && tracked.job.periodic == job.periodic
            && schedule_of(&job).is_some()
        {
            tracked.job = job;
            return;
        }
        let full = self.tracked.get(&key).is_some_and(|t| t.full);
        self.untrack(&key);
        let Some(schedule) = schedule_of(&job) else {
            return;
        };
        let next = schedule.next_after(self.clock.now());
        self.queue.extend(next.map(|at| (at, key.clone())));
        self.tracked.insert(
            key,
            Tracked {
                job,
                schedule,
                next,
                full,
            },
        );
    }

    /// The job was deregistered.
    pub fn remove(&mut self, namespace: &str, job_id: &str) {
        let key = (namespace.to_owned(), job_id.to_owned());
        self.pending.remove(&key);
        self.untrack(&key);
    }

    fn untrack(&mut self, key: &Key) {
        if let Some(Tracked { next: Some(at), .. }) = self.tracked.remove(key) {
            self.queue.remove(&(at, key.clone()));
        }
    }

    /// `child` is no longer on its way.
    fn arrived(&mut self, child: &Job) {
        let parent = (child.namespace.clone(), child.parent_id.clone());
        if let Some(children) = self.pending.get_mut(&parent) {
            children.remove(&child.id);
        }
    }

    /// Number of tracked periodic jobs.
    #[must_use]
    pub fn tracked(&self) -> usize {
        self.tracked.len()
    }

    /// The next launch of the tracked job, if any.
    #[must_use]
    pub fn next_launch(&self, namespace: &str, job_id: &str) -> Option<Timestamp> {
        self.tracked
            .get(&(namespace.to_owned(), job_id.to_owned()))
            .and_then(|t| t.next)
    }

    /// When to call [`PeriodicDispatcher::tick`] next, in monotonic clock
    /// time (see the module docs).
    #[must_use]
    pub fn next_deadline(&self) -> Option<Duration> {
        let (at, _) = self.queue.first()?;
        Some(wall_deadline(self.clock.as_ref(), *at))
    }

    /// Launches the jobs that are due, unless an earlier instance still
    /// runs and the job prohibits overlap. `state` is the committed state,
    /// for the earlier instances.
    pub fn tick(&mut self, state: &State) {
        if !self.enabled {
            return;
        }
        self.prune(state);
        let now = self.clock.now();
        while let Some((at, key)) = self.queue.pop_first() {
            if at > now {
                self.queue.insert((at, key));
                break;
            }
            // Every queued job is tracked: removing one dequeues it.
            let due = self.tracked.get_mut(&key).map(|tracked| {
                // Not caught up: the next launch is after now.
                tracked.next = tracked.schedule.next_after(at.max(now));
                (Arc::clone(&tracked.job), tracked.next)
            });
            if let Some((job, next)) = due {
                self.queue.extend(next.map(|n| (n, key.clone())));
                let overlap = job.periodic.as_deref().is_some_and(|p| p.prohibit_overlap)
                    && self.running_child(state, &job);
                // Forced in the same second: that launch is this one.
                if !overlap && !self.exists(state, &job, &child_id(&job, at)) {
                    match room_for_child(state, &job, self.on_the_way(&job)) {
                        Ok(()) => self.launch(&job, at, false),
                        Err(full) => self.skip(&key, &full),
                    }
                }
            }
        }
    }

    /// Launches the periodic job `job_id` in `namespace` now, overlap or
    /// not (`job periodic force`). Returns the launch for the caller to
    /// write (so it can answer with its evaluation); it is not queued for
    /// [`Self::take`], but counts as on its way until it reaches the state.
    ///
    /// # Errors
    /// See [`ForceError`].
    pub fn force(
        &mut self,
        state: &State,
        namespace: &str,
        job_id: &str,
    ) -> Result<Launch, ForceError> {
        if !self.enabled {
            return Err(ForceError::NotLeader);
        }
        self.prune(state);
        let job = state.job(namespace, job_id).ok_or(ForceError::NotFound)?;
        let periodic = job
            .periodic
            .as_deref()
            .filter(|_| launchable(job))
            .ok_or(ForceError::NotPeriodic)?;
        if !periodic.enabled {
            return Err(ForceError::Disabled);
        }
        if job.stop {
            return Err(ForceError::Stopped);
        }
        let now = self.clock.now();
        let id = child_id(job, now);
        if self.exists(state, job, &id) {
            return Err(ForceError::Exists(id));
        }
        room_for_child(state, job, self.on_the_way(job))?;
        Ok(self.started(&Arc::clone(job), now, true))
    }

    /// Skips a launch of the tracked job `key`, which has no room for a child,
    /// and says so unless that was said already.
    fn skip(&mut self, key: &Key, why: &ChildrenFull) {
        if let Some(tracked) = self.tracked.get_mut(key)
            && !std::mem::replace(&mut tracked.full, true)
        {
            let (namespace, id) = key;
            self.notices.push(format!(
                "periodic: job {id:?} in namespace {namespace:?} is not launched: {why}"
            ));
        }
    }

    /// Queues a launch of `parent` at `at` for [`Self::take`].
    fn launch(&mut self, parent: &Job, at: Timestamp, forced: bool) {
        let launch = self.started(parent, at, forced);
        self.launches.push(launch);
    }

    /// A launch of `parent` at `at`, recorded as on its way.
    fn started(&mut self, parent: &Job, at: Timestamp, forced: bool) -> Launch {
        let id = child_id(parent, at);
        let child = Arc::new(Job {
            id: id.clone(),
            name: id,
            parent_id: parent.id.clone(),
            periodic: None,
            status: JOB_PENDING.to_owned(),
            stop: false,
            create_index: 0,
            modify_index: 0,
            job_modify_index: 0,
            version: 0,
            ..parent.clone()
        });
        let key = (parent.namespace.clone(), parent.id.clone());
        if let Some(tracked) = self.tracked.get_mut(&key) {
            tracked.full = false;
        }
        self.pending
            .entry(key)
            .or_default()
            .insert(child.id.clone());
        Launch {
            child,
            launch_time: at,
            forced,
        }
    }

    /// Forgets `launch` (its write failed or was dropped): it no
    /// longer counts as on its way.
    pub fn abandon(&mut self, launch: &Launch) {
        self.arrived(&launch.child);
    }

    /// Takes the launches collected so far.
    pub fn take(&mut self) -> Vec<Launch> {
        std::mem::take(&mut self.launches)
    }

    /// Takes the lines for the operator collected so far.
    pub fn take_notices(&mut self) -> Vec<String> {
        std::mem::take(&mut self.notices)
    }

    /// Forgets pending launches that reached the state, and those whose
    /// parent was stopped or purged (their writes skip them).
    fn prune(&mut self, state: &State) {
        self.pending.retain(|(ns, parent), children| {
            children.retain(|id| state.job(ns, id).is_none());
            !children.is_empty() && state.job(ns, parent).is_some_and(|p| !p.stop)
        });
    }

    /// Whether the child `id` of `parent` exists or is on its way.
    fn exists(&self, state: &State, parent: &Job, id: &str) -> bool {
        state.job(&parent.namespace, id).is_some()
            || self
                .children_on_the_way(parent)
                .is_some_and(|children| children.contains(id))
    }

    fn children_on_the_way(&self, parent: &Job) -> Option<&HashSet<String>> {
        self.pending
            .get(&(parent.namespace.clone(), parent.id.clone()))
    }

    /// How many children of `parent` are on their way.
    fn on_the_way(&self, parent: &Job) -> u64 {
        self.children_on_the_way(parent)
            .map_or(0, |children| children.len() as u64)
    }

    /// Whether a child of `parent` is on its way or not dead yet.
    fn running_child(&self, state: &State, parent: &Job) -> bool {
        let prefix = format!("{}/periodic-", parent.id);
        self.on_the_way(parent) > 0
            || state
                .jobs_by_prefix(&parent.namespace, &prefix)
                .any(|j| j.parent_id == parent.id && j.status != JOB_DEAD)
    }
}

/// Whether the job is a periodic parent at all: a `batch` or `sysbatch`
/// job, not a child, not parameterized.
fn launchable(job: &Job) -> bool {
    job.parent_id.is_empty()
        && job.parameterized_job.is_none()
        && PERIODIC_TYPES.contains(&job.r#type.as_str())
}

/// The job's schedule, if it launches periodically (see the module docs).
fn schedule_of(job: &Job) -> Option<Schedule> {
    let periodic = job.periodic.as_deref()?;
    if !periodic.enabled || job.stop || !launchable(job) {
        return None;
    }
    Schedule::parse(periodic).ok()
}

fn child_id(parent: &Job, at: Timestamp) -> String {
    format!("{}/periodic-{}", parent.id, at.as_second())
}
