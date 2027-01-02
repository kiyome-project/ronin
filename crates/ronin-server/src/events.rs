//! Events from committed writes (API-007; jobs HTTP API plan Q112, Q113).
//!
//! A write's [`Tag`] says which event type it emits on each topic, and
//! whether its job and its evaluation go in frames of their own. [`frames`]
//! turns the [`Change`]s of its transaction into the [`Frame`]s of its
//! index. Events hold the written objects as `Arc`s, but an allocation as a
//! copy without its job and a variable as one without its items; each
//! subscriber encodes them to JSON as it reads.
//!
//! The forms are recorded (`fixtures/api/recorded/events.json`): a frame is
//! `{"Events","Index"}`, an event `{"FilterKeys","Index","Key","Namespace",
//! "Payload","Topic","Type"}`, and a payload holds the object as its API
//! read serializes it, under the object's name.
//!
//! An [`EventBroker`] keeps the newest frames (Q114) and hands them to
//! each [`Subscription`] in order.

use std::collections::VecDeque;
use std::io;
use std::sync::Arc;

use ronin_state::{Change, Object};
use ronin_structs::Allocation;
use serde::ser::{SerializeMap, SerializeStruct};
use serde::{Serialize, Serializer};
use tokio::sync::watch;

use crate::commit::Write;
use crate::raft::log::stderr;

/// The topic of jobs.
pub const TOPIC_JOB: &str = "Job";
/// The topic of evaluations.
pub const TOPIC_EVALUATION: &str = "Evaluation";
/// The topic of allocations.
pub const TOPIC_ALLOCATION: &str = "Allocation";
/// The topic of deployments.
pub const TOPIC_DEPLOYMENT: &str = "Deployment";
/// The topic of nodes.
pub const TOPIC_NODE: &str = "Node";
/// The topic of node pools.
pub const TOPIC_NODE_POOL: &str = "NodePool";
/// The topic of variables.
pub const TOPIC_VARIABLE: &str = "Variable";

/// A job registered, reverted, scaled, dispatched or launched.
pub const JOB_REGISTERED: &str = "JobRegistered";
/// A job stopped or purged.
pub const JOB_DEREGISTERED: &str = "JobDeregistered";
/// A job collected by the garbage collector (recorded `system.toml`, plan
/// Q126).
pub const JOB_BATCH_DEREGISTERED: &str = "JobBatchDeregistered";
/// A plan applied.
pub const PLAN_RESULT: &str = "PlanResult";
/// Evaluations written by the scheduler, cancelled, failed or followed up.
pub const EVALUATION_UPDATED: &str = "EvaluationUpdated";
/// A job evaluated, an allocation stopped, a drain's migrations.
pub const ALLOCATION_UPDATE_DESIRED_STATUS: &str = "AllocationUpdateDesiredStatus";
/// What a client reports of its allocations (the public event stream page's type
/// list; provisional).
pub const ALLOCATION_UPDATED: &str = "AllocationUpdated";
/// The deployment watcher's writes.
pub const DEPLOYMENT_STATUS_UPDATE: &str = "DeploymentStatusUpdate";
/// A promotion.
pub const DEPLOYMENT_PROMOTION: &str = "DeploymentPromotion";
/// A node's eligibility.
pub const NODE_ELIGIBILITY: &str = "NodeEligibility";
/// A node's drain set, cancelled or completed.
pub const NODE_DRAIN: &str = "NodeDrain";
/// A node registered, or marked down or disconnected by its timers.
pub const NODE_REGISTRATION: &str = "NodeRegistration";
/// A node purged (the docs' type list; provisional).
pub const NODE_DEREGISTRATION: &str = "NodeDeregistration";
/// A node pool written.
pub const NODE_POOL_UPSERTED: &str = "NodePoolUpserted";
/// A node pool deleted.
pub const NODE_POOL_DELETED: &str = "NodePoolDeleted";
/// A variable written, deleted, or its lock lapsed.
pub const VARIABLE_UPDATED: &str = "VariableUpdated";

/// What a write emits (Q113).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Tag {
    /// The type of its events; `None`: it emits nothing.
    pub kind: Option<&'static str>,
    /// The type of its node events, where it differs from `kind`.
    pub node_kind: Option<&'static str>,
    /// Whether its job events go in a frame of their own, before the
    /// frame of the rest.
    pub split: bool,
    /// Whether it emits events for deleted jobs only (a collection, plan
    /// Q126).
    pub jobs_only: bool,
}

impl Tag {
    const NONE: Self = Self {
        kind: None,
        node_kind: None,
        split: false,
        jobs_only: false,
    };

    const fn of(kind: &'static str) -> Self {
        Self {
            kind: Some(kind),
            ..Self::NONE
        }
    }

    const fn split(kind: &'static str) -> Self {
        Self {
            split: true,
            ..Self::of(kind)
        }
    }

    /// The type of its events on `topic`; `None`: it emits none there.
    #[must_use]
    pub fn kind(&self, topic: &str) -> Option<&'static str> {
        match topic {
            TOPIC_JOB => self.kind,
            _ if self.jobs_only => None,
            // A client's report is noted at its node, which is no change of it.
            TOPIC_NODE if self.kind == Some(ALLOCATION_UPDATED) => None,
            TOPIC_NODE => self.node_kind.or(self.kind),
            _ => self.kind,
        }
    }
}

/// What `write` emits (Q113): recorded where the H18 table says so,
/// provisional otherwise.
#[must_use]
pub fn tag(write: &Write) -> Tag {
    match write {
        Write::Plan(..) | Write::PlanJobOnce(..) => Tag::of(PLAN_RESULT),
        // A scale's evaluation is a write of its own (plan Q134; its type
        // provisional).
        Write::Evals(..)
        | Write::Cancel(_)
        | Write::Failed(_)
        | Write::Evaluations(_)
        | Write::ScalingEval { .. } => Tag::of(EVALUATION_UPDATED),
        Write::Expired(_)
        | Write::NodesExpired { .. }
        | Write::UpsertNode(_)
        | Write::RegisterNode { .. }
        | Write::NodeStatus { .. } => Tag::of(NODE_REGISTRATION),
        Write::Drain(_) => Tag {
            node_kind: Some(NODE_DRAIN),
            ..Tag::of(ALLOCATION_UPDATE_DESIRED_STATUS)
        },
        Write::Launches(_)
        | Write::Forced { .. }
        | Write::Register { .. }
        | Write::Revert { .. }
        | Write::Scale { .. }
        | Write::Dispatch { .. } => Tag::split(JOB_REGISTERED),
        Write::Deregister { .. } => Tag::split(JOB_DEREGISTERED),
        // The watcher's marks of failed allocations, with their evaluations (recorded).
        Write::Deployments(w)
            if w.updates.is_empty() && w.alloc_health.is_empty() && !w.reschedule.is_empty() =>
        {
            Tag::of(ALLOCATION_UPDATE_DESIRED_STATUS)
        }
        // Promotions alone, with their canaries and evaluations (recorded).
        Write::Deployments(w)
            if !w.updates.is_empty()
                && w.updates.iter().all(|u| !u.promote.is_empty())
                && w.alloc_health.is_empty()
                && w.reschedule.is_empty() =>
        {
            Tag::of(DEPLOYMENT_PROMOTION)
        }
        Write::Deployments(_) => Tag::of(DEPLOYMENT_STATUS_UPDATE),
        Write::SetVariable { .. } | Write::DeleteVariable { .. } | Write::LapseLocks(_) => {
            Tag::of(VARIABLE_UPDATED)
        }
        Write::UpsertNodePool(_) => Tag::of(NODE_POOL_UPSERTED),
        Write::DeleteNodePool { .. } => Tag::of(NODE_POOL_DELETED),
        // The evaluations were a write of their own, of this type.
        Write::NodeDrain { .. } => Tag {
            node_kind: Some(NODE_DRAIN),
            ..Tag::of(EVALUATION_UPDATED)
        },
        Write::NodePurge { .. } => Tag::of(NODE_DEREGISTRATION),
        Write::Eligibility { .. } => Tag {
            node_kind: Some(NODE_ELIGIBILITY),
            ..Tag::of(EVALUATION_UPDATED)
        },
        Write::StopAlloc { .. } | Write::Evaluate { .. } => {
            Tag::of(ALLOCATION_UPDATE_DESIRED_STATUS)
        }
        Write::ClientUpdates { .. } => Tag::of(ALLOCATION_UPDATED),
        // A collection's jobs, each a deleted job; its evaluations,
        // allocations and deployments emit nothing (recorded `system.toml`,
        // plan Q126; nodes provisional).
        Write::Gc(_) => Tag {
            jobs_only: true,
            ..Tag::of(JOB_BATCH_DEREGISTERED)
        },
        // A scaling event is not stored (plan Q42), and an evaluation
        // delete sends nothing (no frame at its index in the recorded
        // `backlog` `delete-events`, plan Q134).
        Write::UpsertNamespace(_)
        | Write::DeleteNamespace { .. }
        | Write::SchedulerConfig { .. }
        | Write::AutopilotConfig { .. }
        | Write::Stability { .. }
        | Write::ReconcileSummaries
        | Write::ScalingEvent { .. }
        | Write::DeleteEvals { .. }
        | Write::SigningKey(_) => Tag::NONE,
    }
}

/// One event: an object a write changed.
#[derive(Debug, Clone, PartialEq)]
pub struct Event {
    /// Its topic.
    pub topic: &'static str,
    /// Its type (`Type`).
    pub kind: &'static str,
    /// The object's ID, name or path.
    pub key: String,
    /// The object's namespace; `""` for nodes and pools.
    pub namespace: String,
    /// The job and deployment it belongs to, for evaluations, allocations
    /// and deployments.
    pub filter_keys: Option<Vec<String>>,
    /// The index of its write.
    pub index: u64,
    /// The object; an allocation is without its job, a variable without
    /// its items.
    pub payload: Change,
}

impl Serialize for Event {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let mut st = s.serialize_struct("Event", 7)?;
        st.serialize_field("FilterKeys", &self.filter_keys)?;
        st.serialize_field("Index", &self.index)?;
        st.serialize_field("Key", &self.key)?;
        st.serialize_field("Namespace", &self.namespace)?;
        st.serialize_field("Payload", &Payload(&self.payload))?;
        st.serialize_field("Topic", self.topic)?;
        st.serialize_field("Type", self.kind)?;
        st.end()
    }
}

/// An event's payload: the object under its name, as its API read
/// serializes it.
struct Payload<'a>(&'a Change);

impl Serialize for Payload<'_> {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let deleted = self.0.deleted;
        match &self.0.object {
            Object::Job(j) if deleted => {
                let mut m = s.serialize_map(Some(2))?;
                m.serialize_entry("Deleted", &true)?;
                m.serialize_entry("Job", j.as_ref())?;
                m.end()
            }
            Object::Job(j) => one(s, "Job", j.as_ref()),
            Object::Eval(e) => one(s, "Evaluation", e.as_ref()),
            Object::Alloc(a) => one(s, "Allocation", a.as_ref()),
            Object::Deployment(d) => one(s, "Deployment", d.as_ref()),
            Object::Node(n) => one(s, "Node", n.as_ref()),
            Object::NodePool(p) => one(s, "NodePool", p.as_ref()),
            Object::Variable(v) => {
                let mut m = s.serialize_map(Some(2))?;
                m.serialize_entry("Deleted", &deleted)?;
                m.serialize_entry("Metadata", &v.metadata())?;
                m.end()
            }
        }
    }
}

/// `{name: value}`.
fn one<S: Serializer, T: Serialize + ?Sized>(
    s: S,
    name: &str,
    value: &T,
) -> Result<S::Ok, S::Error> {
    let mut m = s.serialize_map(Some(1))?;
    m.serialize_entry(name, value)?;
    m.end()
}

/// The object with what its payload shows: an allocation without its job
/// ("no job information", the docs; the `Job` key is then omitted), a
/// variable without its items, and a node without its secret. A buffered frame
/// would else keep them in memory, and its size does not count them.
fn as_sent(object: &Object) -> Object {
    match object {
        Object::Alloc(a) => Object::Alloc(Arc::new(Allocation {
            job: None,
            ..Allocation::clone(a)
        })),
        Object::Variable(v) => Object::Variable(Arc::new(v.without_items())),
        Object::Node(n) => Object::Node(Arc::new(n.without_secret())),
        _ => object.clone(),
    }
}

/// The events of one index that go out together.
#[derive(Debug, Clone, PartialEq)]
pub struct Frame {
    /// The index of its write.
    pub index: u64,
    /// Its events, in the order of their objects' first write.
    pub events: Vec<Event>,
}

impl Serialize for Frame {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let mut st = s.serialize_struct("Frame", 2)?;
        st.serialize_field("Events", &self.events)?;
        st.serialize_field("Index", &self.index)?;
        st.end()
    }
}

/// The topic, key, namespace and filter keys of an object.
fn identify(object: &Object) -> (&'static str, String, String, Option<Vec<String>>) {
    match object {
        Object::Job(j) => (TOPIC_JOB, j.id.clone(), j.namespace.clone(), None),
        Object::Eval(e) => (
            TOPIC_EVALUATION,
            e.id.clone(),
            e.namespace.clone(),
            Some(vec![e.job_id.clone(), e.deployment_id.clone()]),
        ),
        Object::Alloc(a) => (
            TOPIC_ALLOCATION,
            a.id.clone(),
            a.namespace.clone(),
            Some(vec![a.job_id.clone(), a.deployment_id.clone()]),
        ),
        Object::Deployment(d) => (
            TOPIC_DEPLOYMENT,
            d.id.clone(),
            d.namespace.clone(),
            Some(vec![d.job_id.clone()]),
        ),
        Object::Node(n) => (TOPIC_NODE, n.id.clone(), String::new(), None),
        Object::NodePool(p) => (TOPIC_NODE_POOL, p.name.clone(), String::new(), None),
        Object::Variable(v) => (TOPIC_VARIABLE, v.path.clone(), v.namespace.clone(), None),
    }
}

/// The frames a write tagged `tag` emits at `index` for `changes`, its
/// transaction's changes in the order of their first write: one frame, or
/// with [`Tag::split`] the job events' frame and then the rest's. Frames
/// without events are left out.
#[must_use]
pub fn frames(tag: &Tag, index: u64, changes: &[Change]) -> Vec<Frame> {
    let mut first = Vec::new();
    let mut rest = Vec::new();
    for change in changes {
        let (topic, key, namespace, filter_keys) = identify(&change.object);
        let Some(kind) = tag.kind(topic) else {
            continue;
        };
        // A collection emits its deleted jobs only: a job it keeps (a
        // status refresh) emits nothing (plan Q126).
        if tag.jobs_only && !change.deleted {
            continue;
        }
        let event = Event {
            topic,
            kind,
            key,
            namespace,
            filter_keys,
            index,
            payload: Change {
                object: as_sent(&change.object),
                deleted: change.deleted,
            },
        };
        if tag.split && topic == TOPIC_JOB {
            first.push(event);
        } else {
            rest.push(event);
        }
    }
    [first, rest]
        .into_iter()
        .filter(|events| !events.is_empty())
        .map(|events| Frame { index, events })
        .collect()
}

/// The frames a dev agent's broker keeps (Q114: the docs'
/// `event_buffer_size` default, counted in frames).
pub const BUFFER_FRAMES: usize = 100;

/// The bytes of JSON that a broker's frames take together at most (node
/// registration plan Q2): decoded, a job takes up to 30 times as many.
pub const BUFFER_BYTES: usize = 16 << 20;

/// The newest frames, each with a sequence number: frames can share an
/// index, so subscribers count frames, not indexes.
#[derive(Debug)]
struct Buffer {
    /// Each with its size ([`size`]).
    frames: VecDeque<(Arc<Frame>, usize)>,
    /// The sequence number the next frame published gets.
    next: u64,
    /// How many frames it keeps, at least 1.
    capacity: usize,
    /// Set by [`EventBroker::close`]: every subscription ends.
    closed: bool,
}

impl Buffer {
    /// The oldest buffered frame's sequence number (`next` when empty).
    fn oldest(&self) -> u64 {
        self.next.saturating_sub(self.frames.len() as u64)
    }

    /// The frame numbered `seq`, if buffered.
    fn get(&self, seq: u64) -> Option<&Arc<Frame>> {
        let at = usize::try_from(seq.checked_sub(self.oldest())?).ok()?;
        self.frames.get(at).map(|(frame, _)| frame)
    }

    /// Where a subscription from `index` starts (the recorded `index`
    /// parameter): at the first frame of `index` if one is buffered, else
    /// at the newest frame below it, else at the oldest frame. Frames are
    /// published in index order.
    fn start(&self, index: u64) -> u64 {
        let indexes = || self.frames.iter().map(|(f, _)| f.index);
        let at_or_below = indexes().take_while(|i| *i <= index).count();
        let at = indexes().filter(|i| *i == index).count();
        let skip = if at > 0 {
            at_or_below.saturating_sub(at)
        } else {
            at_or_below.saturating_sub(1)
        };
        self.oldest().saturating_add(skip as u64)
    }

    /// The bytes that its frames take together.
    fn size(&self) -> usize {
        self.frames.iter().map(|(_, size)| size).sum()
    }
}

/// Counts what is written to it.
struct Count(usize);

impl io::Write for Count {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0 = self.0.saturating_add(bytes.len());
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// The bytes that `frame` takes as JSON; `None` if it has none, as with a
/// time past the year 9999.
fn size(frame: &Frame) -> Option<usize> {
    let mut count = Count(0);
    serde_json::to_writer(&mut count, frame).ok()?;
    Some(count.0)
}

/// The event broker: it keeps the newest frames and wakes subscriptions
/// (Q114). Share it as `Arc<EventBroker>`.
///
/// [`EventBroker::publish`] never waits for a subscriber: it appends under
/// a short lock that readers hold only to clone a frame's `Arc`, and
/// wakes the waiting subscriptions. A subscription that falls behind the
/// buffer goes on at its oldest frame. [`EventBroker::close`] ends every
/// subscription, so that open streams end when the agent stops.
#[derive(Debug)]
pub struct EventBroker {
    buffer: watch::Sender<Buffer>,
    /// How many bytes of frames it keeps; the newest frame always stays.
    bytes: usize,
}

impl EventBroker {
    /// A broker keeping the newest `capacity` frames of at most `bytes`
    /// together, encoded, but always the newest one.
    #[must_use]
    pub fn new(capacity: usize, bytes: usize) -> Self {
        Self {
            buffer: watch::Sender::new(Buffer {
                frames: VecDeque::new(),
                next: 0,
                capacity: capacity.max(1),
                closed: false,
            }),
            bytes,
        }
    }

    /// Appends `frames`, in index order after every frame before, dropping
    /// the oldest past the capacity or the bytes, and wakes the
    /// subscriptions. A frame that has no JSON is kept too, and counts as a
    /// full buffer: it leaves with the next one. One line on stderr names it.
    pub fn publish(&self, frames: Vec<Frame>) {
        // Before the broker's lock: a large frame takes milliseconds to
        // encode. The caller's lock on the state is held all the same.
        let frames: Vec<_> = frames
            .into_iter()
            .map(|frame| {
                let size = size(&frame).unwrap_or_else(|| {
                    stderr(&format!(
                        "events: the frame at index {} cannot be encoded",
                        frame.index
                    ));
                    self.bytes
                });
                (Arc::new(frame), size)
            })
            .collect();
        // Freed after the broker's lock.
        let mut left = Vec::new();
        self.buffer.send_if_modified(|buffer| {
            let any = !frames.is_empty();
            for frame in frames {
                buffer.frames.push_back(frame);
                buffer.next = buffer.next.saturating_add(1);
                while buffer.frames.len() > buffer.capacity
                    || buffer.frames.len() > 1 && buffer.size() > self.bytes
                {
                    left.extend(buffer.frames.pop_front());
                }
            }
            any
        });
    }

    /// A subscription from `index`: from the first buffered frame of
    /// `index`, else the newest frame below it, else the oldest frame
    /// (the recorded `index` parameter).
    #[must_use]
    pub fn subscribe(&self, index: u64) -> Subscription {
        let buffer = self.buffer.subscribe();
        let next = buffer.borrow().start(index);
        Subscription { buffer, next }
    }

    /// Ends every subscription, present and future: their
    /// [`Subscription::next`] returns `None` from now on, without the
    /// frames they have not read. Publishing goes on into the buffer.
    pub fn close(&self) {
        self.buffer
            .send_if_modified(|buffer| !std::mem::replace(&mut buffer.closed, true));
    }

    /// How many subscriptions are alive.
    #[must_use]
    pub fn subscribers(&self) -> usize {
        self.buffer.receiver_count()
    }
}

/// A subscriber's place in an [`EventBroker`]. Dropping it unsubscribes.
#[derive(Debug)]
pub struct Subscription {
    buffer: watch::Receiver<Buffer>,
    /// The sequence number of the frame it yields next.
    next: u64,
}

impl Subscription {
    /// The next frame, waiting for one to be published. One that left the
    /// buffer is skipped: it goes on at the oldest buffered frame (Q114).
    /// `None` once the broker is closed, or dropped and every frame it held
    /// is read. Cancel-safe: dropped while it waits, it loses no frame.
    pub async fn next(&mut self) -> Option<Arc<Frame>> {
        loop {
            {
                let buffer = self.buffer.borrow_and_update();
                if buffer.closed {
                    return None;
                }
                self.next = self.next.max(buffer.oldest());
                if let Some(frame) = buffer.get(self.next) {
                    self.next = self.next.saturating_add(1);
                    return Some(Arc::clone(frame));
                }
            }
            // Without the lock: a publish since the borrow above wakes it.
            self.buffer.changed().await.ok()?;
        }
    }
}
