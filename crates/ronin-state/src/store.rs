//! The store and its write transactions (STS-1, STS-3), on kiyome-state's
//! engine.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use kiyome_codec::Budget;
use ronin_structs::{
    Allocation, Deployment, Evaluation, Job, JobSubmission, JobSummary, Namespace, Node, NodePool,
    SchedulerConfiguration, SnapshotIndexEntry,
};

use ronin_structs::autopilot::AutopilotConfig;
use ronin_structs::secret::SecretBytes;
use ronin_structs::variable::Variable;

use crate::snapshot::{MIN_RECORD_BYTES, RaftPart, Record, Records, SnapshotError, restore_budget};
use crate::state::{Data, Index, NsKey, digest, identical};
use crate::table::Table;
use crate::watch::WatchKey;
use crate::{Error, Snapshot, State, StateReader};

/// An object of a table the event stream reports (H18, plan Q112).
#[derive(Debug, Clone, PartialEq)]
pub enum Object {
    /// A job's current version.
    Job(Arc<Job>),
    /// An evaluation.
    Eval(Arc<Evaluation>),
    /// An allocation.
    Alloc(Arc<Allocation>),
    /// A deployment.
    Deployment(Arc<Deployment>),
    /// A node.
    Node(Arc<Node>),
    /// A node pool.
    NodePool(Arc<NodePool>),
    /// A variable.
    Variable(Arc<Variable>),
}

/// One object a transaction wrote: its last value, or the object it
/// deleted.
#[derive(Debug, Clone, PartialEq)]
pub struct Change {
    /// The object.
    pub object: Object,
    /// Whether the transaction deleted it.
    pub deleted: bool,
}

/// What identifies an object in the journal: its table and its key.
type ObjectKey = (u8, String, String);

impl Object {
    fn key(&self) -> ObjectKey {
        match self {
            Self::Job(j) => (0, j.namespace.clone(), j.id.clone()),
            Self::Eval(e) => (1, String::new(), e.id.clone()),
            Self::Alloc(a) => (2, String::new(), a.id.clone()),
            Self::Deployment(d) => (3, String::new(), d.id.clone()),
            Self::Node(n) => (4, String::new(), n.id.clone()),
            Self::NodePool(p) => (5, String::new(), p.name.clone()),
            Self::Variable(v) => (6, v.namespace.clone(), v.path.clone()),
        }
    }
}

/// The objects a transaction upserted or deleted: one entry per object,
/// with its last value, in the order of its first write.
#[derive(Debug, Default)]
struct Journal {
    changes: Vec<Change>,
    positions: BTreeMap<ObjectKey, usize>,
}

impl Journal {
    fn record(&mut self, object: Object, deleted: bool) {
        let key = object.key();
        let change = Change { object, deleted };
        if let Some(slot) = self
            .positions
            .get(&key)
            .and_then(|&i| self.changes.get_mut(i))
        {
            *slot = change;
        } else {
            self.positions.insert(key, self.changes.len());
            self.changes.push(change);
        }
    }
}

/// The index a decoded snapshot's tables carry until
/// [`StateStore::install`] gives them the real one.
const UNINSTALLED: u64 = u64::MAX;

/// A snapshot's state, decoded by [`StateStore::decode_snapshot`] and not
/// yet installed.
#[derive(Debug, Clone)]
pub struct Decoded {
    data: Data,
    table_index: Vec<(Table, u64)>,
    whole: bool,
}

impl Decoded {
    /// Whether the snapshot is one of the Raft group, which holds all of its
    /// state ([`StateExt::write_raft_snapshot`](crate::StateExt::write_raft_snapshot)).
    #[must_use]
    pub fn is_whole(&self) -> bool {
        self.whole
    }

    /// Gives the state the configurations it lacks, as written at `index`,
    /// the one it is to be installed at: `scheduler` and `autopilot`. An
    /// operator's save never has the latter.
    pub fn set_missing_configs(
        &mut self,
        index: u64,
        scheduler: SchedulerConfiguration,
        autopilot: AutopilotConfig,
    ) {
        if self.data.scheduler_config.is_none() {
            self.data.scheduler_config = Some(Arc::new(SchedulerConfiguration {
                create_index: index,
                modify_index: index,
                ..scheduler
            }));
            self.table_index.push((Table::SchedulerConfig, index));
        }
        if self.data.autopilot_config.is_none() {
            self.data.autopilot_config = Some(Arc::new(AutopilotConfig {
                create_index: index,
                modify_index: index,
                ..autopilot
            }));
        }
    }

    /// The group's signing key, if the snapshot has one.
    #[must_use]
    pub fn signing_key(&self) -> Option<&SecretBytes> {
        self.data.signing_key.as_ref()
    }

    /// Gives the state the signing key `running` of the group it replaces the
    /// state of, if it has none itself: an operator's save never does
    /// (ADR-0018).
    pub fn set_missing_signing_key(&mut self, running: Option<&SecretBytes>) {
        if self.data.signing_key.is_none() {
            self.data.signing_key = running.cloned();
        }
    }
}

/// The state store: one writer (the FSM) and any number of [`StateReader`]s.
///
/// The store holds the current [`State`] behind an atomic pointer. A write
/// builds the next state from a cheap clone of the current one in a [`Txn`]
/// and publishes it on [`Txn::commit`]. The store is not `Clone`, and
/// [`txn`](Self::txn) takes `&mut self`, so there is exactly one writer.
#[derive(Debug, Default)]
pub struct StateStore(kiyome_state::Store<Data, Table>);

impl StateStore {
    /// An empty store at index 0.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The latest committed state.
    #[must_use]
    pub fn snapshot(&self) -> Snapshot {
        self.0.snapshot()
    }

    /// A read handle that sees every later commit.
    #[must_use]
    pub fn reader(&self) -> StateReader {
        self.0.reader()
    }

    /// Replaces the whole state with the `state.bin` of a snapshot taken at
    /// Raft index `index` (SNAP-001), and wakes every watch:
    /// [`StateStore::decode_snapshot`], then [`StateStore::install`].
    ///
    /// # Errors
    /// [`SnapshotError::ZeroIndex`] for index 0; else as
    /// [`StateStore::decode_snapshot`]. On error the store is unchanged.
    pub fn restore(&mut self, index: u64, state_bin: &[u8]) -> Result<Snapshot, SnapshotError> {
        self.install(index, Self::decode_snapshot(state_bin)?)
    }

    /// Decodes the `state.bin` that a client sent, without a store, so that a
    /// caller can do it off its locks (H16 review minor). Record types the
    /// store does not model are kept and written back by
    /// [`StateExt::write_snapshot`](crate::StateExt::write_snapshot). Table
    /// indexes come from the snapshot's index records; a table with data but
    /// no index record takes the index [`StateStore::install`] is given.
    ///
    /// # Errors
    /// [`SnapshotError::Header`] or [`SnapshotError::Record`] for malformed
    /// input; [`SnapshotError::AfterLast`] for a record after the one that
    /// ends a Raft snapshot; [`SnapshotError::TooManyRecords`] for more records than its
    /// length allows (restore hardening R2); [`SnapshotError::Budget`] or
    /// [`SnapshotError::Bytes`] over its [`restore_budget`].
    pub fn decode_snapshot(state_bin: &[u8]) -> Result<Decoded, SnapshotError> {
        Self::decode_snapshot_with_budget(state_bin, &mut restore_budget(state_bin.len()))
    }

    /// [`StateStore::decode_snapshot`], charging `budget` instead.
    ///
    /// # Errors
    /// As [`StateStore::decode_snapshot`].
    pub fn decode_snapshot_with_budget(
        state_bin: &[u8],
        budget: &mut Budget,
    ) -> Result<Decoded, SnapshotError> {
        Self::decode(state_bin, budget, state_bin.len() / MIN_RECORD_BYTES)
    }

    /// [`StateStore::decode_snapshot`] without a limit, for what a server of
    /// this group wrote itself or accepted from a client before: refused, it
    /// would stop this one for good (request limits plan Q7).
    ///
    /// # Errors
    /// As [`StateStore::decode_snapshot`], but for the limits.
    pub fn decode_accepted(state_bin: &[u8]) -> Result<Decoded, SnapshotError> {
        Self::decode(state_bin, &mut Budget::new(u64::MAX), usize::MAX)
    }

    /// Decodes `state_bin` within `budget` and up to `max_records` records.
    fn decode(
        state_bin: &[u8],
        budget: &mut Budget,
        max_records: usize,
    ) -> Result<Decoded, SnapshotError> {
        let mut scratch = StateStore::new();
        let mut txn = scratch.next_txn();
        let mut last = Last::default();
        let mut jobs = Jobs::default();
        for (n, rec) in Records::new(state_bin, budget)?.enumerate() {
            let mut rec = rec?;
            if n >= max_records {
                return Err(SnapshotError::TooManyRecords(max_records));
            }
            jobs.share(&mut rec);
            txn.apply(rec, &mut last);
        }
        // The tables written so far have data; their index records, if any,
        // follow.
        let written: Vec<Table> = txn.state().table_indexes().map(|(t, _)| t).collect();
        for t in written {
            txn.set_table_index(t, UNINSTALLED);
        }
        for e in last.table_index {
            match Table::from_name(&e.key) {
                Some(t) => txn.set_table_index(t, e.value),
                None => {
                    txn.data().other_table_index.insert(e.key, e.value);
                }
            }
        }
        let whole = last.raft_part.is_some();
        if let Some(part) = last.raft_part {
            txn.apply_raft_part(part);
        }
        let state = txn.state();
        Ok(Decoded {
            data: Data::clone(state),
            table_index: state.table_indexes().collect(),
            whole,
        })
    }

    /// Replaces the whole state with `decoded` at Raft index `index`, and
    /// wakes every watch.
    ///
    /// # Errors
    /// [`SnapshotError::ZeroIndex`] for index 0; the store is then unchanged.
    pub fn install(&mut self, index: u64, decoded: Decoded) -> Result<Snapshot, SnapshotError> {
        let table_index = decoded.table_index.into_iter();
        let table_index = table_index.map(|(t, v)| (t, if v == UNINSTALLED { index } else { v }));
        // kiyome-state's install fails only at index 0.
        self.0
            .install(index, decoded.data, table_index)
            .map_err(|_| SnapshotError::ZeroIndex)
    }

    /// Opens a write transaction for the Raft entry at `index`.
    ///
    /// Nothing is visible to readers until [`Txn::commit`]; dropping the
    /// transaction discards its writes and wakes nobody.
    ///
    /// # Errors
    /// [`Error::IndexNotAfter`] if `index` is not greater than the store's
    /// current index.
    pub fn txn(&mut self, index: u64) -> Result<Txn<'_>, Error> {
        Ok(Txn {
            inner: self.0.txn(index)?,
            journal: Journal::default(),
        })
    }

    /// Opens a write transaction at the store's current index + 1: the
    /// next entry of a log that only this store's owner writes.
    pub fn next_txn(&mut self) -> Txn<'_> {
        Txn {
            inner: self.0.next_txn(),
            journal: Journal::default(),
        }
    }
}

/// What tells the jobs of a snapshot apart: namespace, ID, `Version` and
/// `ModifyIndex`.
type JobKey = (String, String, u64, u64);

/// The jobs of the records decoded so far. Allocations come before the stored
/// versions of their jobs, so the state cannot tell what they share.
#[derive(Debug, Default)]
struct Jobs(HashMap<JobKey, Arc<Job>>);

impl Jobs {
    /// Lets the job in `rec` be the first one that was decoded, if it is
    /// [`identical`].
    fn share(&mut self, rec: &mut Record) {
        let (Record::Job(job)
        | Record::JobVersion(job)
        | Record::Alloc(Allocation { job: Some(job), .. })) = rec
        else {
            return;
        };
        let (namespace, id) = ns_key(&job.namespace, &job.id);
        let key = (namespace, id, job.version, job.modify_index);
        let first = self.0.entry(key).or_insert_with(|| Arc::clone(job));
        if identical(first, job) {
            *job = Arc::clone(first);
        }
    }
}

/// The restored records that apply after all data.
#[derive(Debug, Default)]
struct Last {
    /// Data sets indexes, too.
    table_index: Vec<SnapshotIndexEntry>,
    raft_part: Option<RaftPart>,
}

/// A write transaction at one Raft index.
///
/// Every write sets the index of the changed table and of the watch keys it
/// affects to the transaction's index. A delete of a missing object changes
/// nothing.
///
/// The public writes of jobs, evaluations, allocations, deployments, nodes,
/// node pools and variables are journaled ([`Txn::changes`]); restoring a
/// snapshot is not.
#[derive(Debug)]
pub struct Txn<'a> {
    inner: kiyome_state::Txn<'a, Data, Table>,
    journal: Journal,
}

fn file<G: Ord + Clone>(index: &mut Index<G>, group: G, id: &str) {
    index.insert((group, id.to_owned()));
}

fn unfile<G: Ord + Clone>(index: &mut Index<G>, group: G, id: &str) {
    index.remove(&(group, id.to_owned()));
}

fn ns_key(namespace: &str, id: &str) -> NsKey {
    (namespace.to_owned(), id.to_owned())
}

impl Txn<'_> {
    /// The Raft index this transaction writes at.
    #[must_use]
    pub fn index(&self) -> u64 {
        self.inner.index()
    }

    /// The state including this transaction's writes so far.
    #[must_use]
    pub fn state(&self) -> &State {
        self.inner.state()
    }

    fn data(&mut self) -> &mut Data {
        self.inner.data_mut()
    }

    /// The objects of the journaled tables this transaction upserted or
    /// deleted so far: one entry per object, with its last value, in the
    /// order of its first write. A deletion carries the deleted object; a
    /// delete of a missing object is no change.
    #[must_use]
    pub fn changes(&self) -> Vec<Change> {
        self.journal.changes.clone()
    }

    /// Publishes the writes to all readers, wakes the watches on what changed
    /// and returns the new state.
    #[allow(
        clippy::must_use_candidate,
        reason = "the FSM commits for the side effect; the snapshot is a convenience"
    )]
    pub fn commit(self) -> Snapshot {
        self.inner.commit()
    }

    /// Sets a table's index directly, for restoring a snapshot's index records.
    pub fn set_table_index(&mut self, table: Table, index: u64) {
        self.inner.set_table_index(table, index);
    }

    /// Moves `table`'s index to the transaction's index without writing an
    /// object in it, and wakes its watchers (a summary reconcile without
    /// jobs, jobs HTTP API plan Q127).
    pub fn touch_table(&mut self, table: Table) {
        self.touch(table, &[]);
    }

    /// Applies one restored record, or keeps it in `last`.
    fn apply(&mut self, rec: Record, last: &mut Last) {
        match rec {
            Record::Node(mut v) => {
                // `Drain` is JSON-only: the record does not carry it.
                v.drain = v.drain_strategy.is_some();
                self.upsert_node_arc(&Arc::new(v));
            }
            Record::Job(v) => self.upsert_job_arc(v),
            Record::Eval(v) => self.upsert_eval_arc(&Arc::new(v)),
            Record::Alloc(v) => self.upsert_alloc_arc(&Arc::new(v)),
            Record::JobSummary(v) => self.upsert_job_summary(v),
            Record::JobVersion(v) => self.upsert_job_version(v),
            Record::JobSubmission(v) => self.upsert_job_submission(v),
            Record::Deployment(v) => self.upsert_deployment_arc(&Arc::new(v)),
            Record::NodePool(v) => self.upsert_node_pool_arc(Arc::new(v)),
            Record::Namespace(v) => self.upsert_namespace(v),
            Record::SchedulerConfig(v) => self.set_scheduler_config(v),
            Record::Opaque(kind, raw) => self.data().opaque.push_back((kind, raw)),
            Record::Index(e) => last.table_index.push(e),
            Record::RaftPart(part) => last.raft_part = Some(part),
        }
    }

    /// Applies what only a Raft snapshot holds.
    fn apply_raft_part(&mut self, part: RaftPart) {
        let data = self.data();
        data.autopilot_config = part.autopilot_config;
        data.signing_key = part.signing_key;
        let variables = part.variables.into_iter();
        data.variables = variables
            .map(|v| (ns_key(&v.namespace, &v.path), v))
            .collect();
        for t in Table::UNSAVED {
            if let Some(e) = part.table_index.iter().find(|e| e.key == t.name()) {
                self.set_table_index(t, e.value);
            }
        }
    }

    fn touch(&mut self, table: Table, keys: &[WatchKey]) {
        self.inner.touch(table);
        for key in keys {
            self.inner.touch_key(key);
        }
    }

    // --- nodes ---

    /// Inserts or replaces a node.
    pub fn upsert_node(&mut self, node: impl Into<Arc<Node>>) {
        let node = node.into();
        self.upsert_node_arc(&node);
        self.journal.record(Object::Node(node), false);
    }

    fn upsert_node_arc(&mut self, node: &Arc<Node>) {
        let mut keys = vec![
            WatchKey::Node(node.id.clone()),
            WatchKey::NodesByPool(node.node_pool.clone()),
        ];
        if let Some(old) = self.data().nodes.insert(node.id.clone(), Arc::clone(node)) {
            unfile(
                &mut self.data().nodes_by_pool,
                old.node_pool.clone(),
                &old.id,
            );
            let secret = digest(&old.secret_id);
            unfile(&mut self.data().nodes_by_secret, secret, &old.id);
            keys.push(WatchKey::NodesByPool(old.node_pool.clone()));
        }
        file(
            &mut self.data().nodes_by_pool,
            node.node_pool.clone(),
            &node.id,
        );
        let secret = digest(&node.secret_id);
        file(&mut self.data().nodes_by_secret, secret, &node.id);
        self.touch(Table::Nodes, &keys);
    }

    /// Removes a node and returns it.
    pub fn delete_node(&mut self, id: &str) -> Option<Arc<Node>> {
        let old = self.data().nodes.remove(id)?;
        unfile(
            &mut self.data().nodes_by_pool,
            old.node_pool.clone(),
            &old.id,
        );
        let secret = digest(&old.secret_id);
        unfile(&mut self.data().nodes_by_secret, secret, &old.id);
        self.touch(
            Table::Nodes,
            &[
                WatchKey::Node(old.id.clone()),
                WatchKey::NodesByPool(old.node_pool.clone()),
            ],
        );
        self.journal.record(Object::Node(Arc::clone(&old)), true);
        Some(old)
    }

    // --- jobs ---

    /// Inserts or replaces the current version of a job.
    pub fn upsert_job(&mut self, job: impl Into<Arc<Job>>) {
        let job = job.into();
        self.upsert_job_arc(Arc::clone(&job));
        self.journal.record(Object::Job(job), false);
    }

    fn upsert_job_arc(&mut self, job: Arc<Job>) {
        let key = WatchKey::Job(job.namespace.clone(), job.id.clone());
        if !job.parent_id.is_empty() {
            file(
                &mut self.data().jobs_by_parent,
                ns_key(&job.namespace, &job.parent_id),
                &job.id,
            );
        }
        let parent = job.parent_id.clone();
        if let Some(old) = self
            .data()
            .jobs
            .insert(ns_key(&job.namespace, &job.id), job)
        {
            self.unfile_child(&old, &parent);
        }
        self.touch(Table::Jobs, &[key]);
    }

    /// Removes the current version of a job and returns it. Stored versions
    /// and the summary stay until deleted separately.
    pub fn delete_job(&mut self, namespace: &str, id: &str) -> Option<Arc<Job>> {
        let old = self.data().jobs.remove(&ns_key(namespace, id))?;
        self.unfile_child(&old, "");
        self.touch(
            Table::Jobs,
            &[WatchKey::Job(namespace.to_owned(), id.to_owned())],
        );
        self.journal.record(Object::Job(Arc::clone(&old)), true);
        Some(old)
    }

    /// Drops `old` from its parent's children unless its parent stays
    /// `kept`.
    fn unfile_child(&mut self, old: &Job, kept: &str) {
        if !old.parent_id.is_empty() && old.parent_id != kept {
            unfile(
                &mut self.data().jobs_by_parent,
                ns_key(&old.namespace, &old.parent_id),
                &old.id,
            );
        }
    }

    /// Inserts or replaces one stored version of a job (keyed by its
    /// `Version`).
    pub fn upsert_job_version(&mut self, job: impl Into<Arc<Job>>) {
        self.upsert_job_version_arc(job.into());
    }

    fn upsert_job_version_arc(&mut self, job: Arc<Job>) {
        let key = WatchKey::JobVersions(job.namespace.clone(), job.id.clone());
        self.data()
            .job_versions
            .insert((job.namespace.clone(), job.id.clone(), job.version), job);
        self.touch(Table::JobVersion, &[key]);
    }

    /// Removes one stored version of a job and returns it.
    pub fn delete_job_version(
        &mut self,
        namespace: &str,
        id: &str,
        version: u64,
    ) -> Option<Arc<Job>> {
        let old =
            self.data()
                .job_versions
                .remove(&(namespace.to_owned(), id.to_owned(), version))?;
        self.touch(
            Table::JobVersion,
            &[WatchKey::JobVersions(namespace.to_owned(), id.to_owned())],
        );
        Some(old)
    }

    /// Inserts or replaces the submission of one job version (keyed by its
    /// `Namespace`, `JobID` and `Version`; plan Q124).
    pub fn upsert_job_submission(&mut self, submission: impl Into<Arc<JobSubmission>>) {
        let s: Arc<JobSubmission> = submission.into();
        self.data()
            .job_submissions
            .insert((s.namespace.clone(), s.job_id.clone(), s.version), s);
        self.touch(Table::JobSubmission, &[]);
    }

    /// Removes the submission of one job version and returns it.
    pub fn delete_job_submission(
        &mut self,
        namespace: &str,
        id: &str,
        version: u64,
    ) -> Option<Arc<JobSubmission>> {
        let old =
            self.data()
                .job_submissions
                .remove(&(namespace.to_owned(), id.to_owned(), version))?;
        self.touch(Table::JobSubmission, &[]);
        Some(old)
    }

    /// Inserts or replaces a job summary.
    pub fn upsert_job_summary(&mut self, summary: impl Into<Arc<JobSummary>>) {
        self.upsert_job_summary_arc(summary.into());
    }

    fn upsert_job_summary_arc(&mut self, summary: Arc<JobSummary>) {
        let key = WatchKey::JobSummary(summary.namespace.clone(), summary.job_id.clone());
        self.data()
            .job_summaries
            .insert(ns_key(&summary.namespace, &summary.job_id), summary);
        self.touch(Table::JobSummary, &[key]);
    }

    /// Removes a job summary and returns it.
    pub fn delete_job_summary(&mut self, namespace: &str, job_id: &str) -> Option<Arc<JobSummary>> {
        let old = self
            .data()
            .job_summaries
            .remove(&ns_key(namespace, job_id))?;
        self.touch(
            Table::JobSummary,
            &[WatchKey::JobSummary(
                namespace.to_owned(),
                job_id.to_owned(),
            )],
        );
        Some(old)
    }

    // --- evaluations ---

    /// Inserts or replaces an evaluation.
    pub fn upsert_eval(&mut self, eval: impl Into<Arc<Evaluation>>) {
        let eval = eval.into();
        self.upsert_eval_arc(&eval);
        self.journal.record(Object::Eval(eval), false);
    }

    fn upsert_eval_arc(&mut self, eval: &Arc<Evaluation>) {
        let mut keys = vec![
            WatchKey::Eval(eval.id.clone()),
            WatchKey::EvalsByJob(eval.namespace.clone(), eval.job_id.clone()),
        ];
        if let Some(old) = self.data().evals.insert(eval.id.clone(), Arc::clone(eval)) {
            self.unfile_eval(&old);
            keys.push(WatchKey::EvalsByJob(
                old.namespace.clone(),
                old.job_id.clone(),
            ));
        }
        file(
            &mut self.data().evals_by_job,
            ns_key(&eval.namespace, &eval.job_id),
            &eval.id,
        );
        if !eval.node_id.is_empty() {
            let by_node = &mut self.data().evals_by_node;
            file(by_node, eval.node_id.clone(), &eval.id);
        }
        self.touch(Table::Evals, &keys);
    }

    fn unfile_eval(&mut self, e: &Evaluation) {
        let s = self.data();
        unfile(&mut s.evals_by_job, ns_key(&e.namespace, &e.job_id), &e.id);
        unfile(&mut s.evals_by_node, e.node_id.clone(), &e.id);
    }

    /// Removes an evaluation and returns it.
    pub fn delete_eval(&mut self, id: &str) -> Option<Arc<Evaluation>> {
        let old = self.delete_eval_unindexed(id)?;
        self.touch(
            Table::Evals,
            &[
                WatchKey::Eval(old.id.clone()),
                WatchKey::EvalsByJob(old.namespace.clone(), old.job_id.clone()),
            ],
        );
        Some(old)
    }

    /// Removes an evaluation and returns it, without moving any index or
    /// waking a watcher: an evaluation delete by filter leaves the
    /// evaluations' index where it was (observed on the 2.0.7 reference,
    /// 2026-12-19 — `docs/protocol/http-api.md` (`DELETE
    /// /v1/evaluations`); jobs HTTP API plan Q128).
    pub fn delete_eval_unindexed(&mut self, id: &str) -> Option<Arc<Evaluation>> {
        let old = self.data().evals.remove(id)?;
        self.unfile_eval(&old);
        self.journal.record(Object::Eval(Arc::clone(&old)), true);
        Some(old)
    }

    // --- allocations ---

    fn alloc_keys(a: &Allocation, keys: &mut Vec<WatchKey>) {
        keys.extend([
            WatchKey::AllocsByNode(a.node_id.clone()),
            WatchKey::AllocsByJob(a.namespace.clone(), a.job_id.clone()),
            WatchKey::AllocsByEval(a.eval_id.clone()),
            WatchKey::AllocsByDeployment(a.deployment_id.clone()),
        ]);
    }

    fn unfile_alloc(&mut self, a: &Allocation) {
        let s = self.data();
        unfile(&mut s.allocs_by_node, a.node_id.clone(), &a.id);
        unfile(&mut s.allocs_by_job, ns_key(&a.namespace, &a.job_id), &a.id);
        unfile(&mut s.allocs_by_eval, a.eval_id.clone(), &a.id);
        unfile(&mut s.allocs_by_deployment, a.deployment_id.clone(), &a.id);
    }

    /// Lets `alloc` hold the copy of its job that the state has already: of the
    /// job itself, else of the allocation it replaces, of one of its evaluation
    /// or of its node. Only one that is [`identical`] is taken. A changed clone
    /// of the stored allocation keeps the copy that it holds.
    fn share_job(&self, alloc: &mut Allocation) {
        let Some(job) = &alloc.job else { return };
        let state = self.state();
        let replaced = state.alloc(&alloc.id).and_then(|a| a.job.as_ref());
        // Before any comparison: most writes are such clones, and a large job
        // takes tens of ms to compare.
        if replaced.is_some_and(|j| Arc::ptr_eq(j, job)) {
            return;
        }
        let its_job = |a: &Arc<Allocation>| {
            let own = a.job.as_ref().filter(|j| identical(j, job));
            own.cloned()
        };
        let held = state
            .held_job(job)
            .cloned()
            .or_else(|| state.alloc(&alloc.id).and_then(its_job))
            .or_else(|| state.allocs_by_eval(&alloc.eval_id).find_map(its_job))
            .or_else(|| state.allocs_by_node(&alloc.node_id).find_map(its_job));
        if held.is_some() {
            alloc.job = held;
        }
    }

    /// Inserts or replaces an allocation, which then shares its job with the
    /// others that have the same.
    pub fn upsert_alloc(&mut self, alloc: impl Into<Arc<Allocation>>) {
        let mut alloc = alloc.into();
        self.share_job(Arc::make_mut(&mut alloc));
        self.upsert_alloc_arc(&alloc);
        self.journal.record(Object::Alloc(alloc), false);
    }

    fn upsert_alloc_arc(&mut self, a: &Arc<Allocation>) {
        let mut keys = vec![WatchKey::Alloc(a.id.clone())];
        Self::alloc_keys(a, &mut keys);
        if let Some(old) = self.data().allocs.insert(a.id.clone(), Arc::clone(a)) {
            self.unfile_alloc(&old);
            Self::alloc_keys(&old, &mut keys);
        }
        let s = self.data();
        file(&mut s.allocs_by_node, a.node_id.clone(), &a.id);
        file(&mut s.allocs_by_job, ns_key(&a.namespace, &a.job_id), &a.id);
        file(&mut s.allocs_by_eval, a.eval_id.clone(), &a.id);
        file(&mut s.allocs_by_deployment, a.deployment_id.clone(), &a.id);
        self.touch(Table::Allocs, &keys);
    }

    /// Removes an allocation and returns it.
    pub fn delete_alloc(&mut self, id: &str) -> Option<Arc<Allocation>> {
        let old = self.data().allocs.remove(id)?;
        self.unfile_alloc(&old);
        let mut keys = vec![WatchKey::Alloc(old.id.clone())];
        Self::alloc_keys(&old, &mut keys);
        self.touch(Table::Allocs, &keys);
        self.journal.record(Object::Alloc(Arc::clone(&old)), true);
        Some(old)
    }

    // --- deployments ---

    /// Inserts or replaces a deployment.
    pub fn upsert_deployment(&mut self, deployment: impl Into<Arc<Deployment>>) {
        let deployment = deployment.into();
        self.upsert_deployment_arc(&deployment);
        self.journal.record(Object::Deployment(deployment), false);
    }

    fn upsert_deployment_arc(&mut self, d: &Arc<Deployment>) {
        let mut keys = vec![
            WatchKey::Deployment(d.id.clone()),
            WatchKey::DeploymentsByJob(d.namespace.clone(), d.job_id.clone()),
        ];
        if let Some(old) = self.data().deployments.insert(d.id.clone(), Arc::clone(d)) {
            unfile(
                &mut self.data().deployments_by_job,
                ns_key(&old.namespace, &old.job_id),
                &old.id,
            );
            keys.push(WatchKey::DeploymentsByJob(
                old.namespace.clone(),
                old.job_id.clone(),
            ));
        }
        file(
            &mut self.data().deployments_by_job,
            ns_key(&d.namespace, &d.job_id),
            &d.id,
        );
        self.touch(Table::Deployment, &keys);
    }

    /// Removes a deployment and returns it.
    pub fn delete_deployment(&mut self, id: &str) -> Option<Arc<Deployment>> {
        let old = self.data().deployments.remove(id)?;
        unfile(
            &mut self.data().deployments_by_job,
            ns_key(&old.namespace, &old.job_id),
            &old.id,
        );
        self.touch(
            Table::Deployment,
            &[
                WatchKey::Deployment(old.id.clone()),
                WatchKey::DeploymentsByJob(old.namespace.clone(), old.job_id.clone()),
            ],
        );
        self.journal
            .record(Object::Deployment(Arc::clone(&old)), true);
        Some(old)
    }

    // --- namespaces and node pools ---

    /// Inserts or replaces a namespace.
    pub fn upsert_namespace(&mut self, namespace: impl Into<Arc<Namespace>>) {
        self.upsert_namespace_arc(namespace.into());
    }

    fn upsert_namespace_arc(&mut self, ns: Arc<Namespace>) {
        let key = WatchKey::Namespace(ns.name.clone());
        self.data().namespaces.insert(ns.name.clone(), ns);
        self.touch(Table::Namespaces, &[key]);
    }

    /// Removes a namespace and returns it.
    pub fn delete_namespace(&mut self, name: &str) -> Option<Arc<Namespace>> {
        let old = self.data().namespaces.remove(name)?;
        self.touch(Table::Namespaces, &[WatchKey::Namespace(name.to_owned())]);
        Some(old)
    }

    /// Inserts or replaces a node pool.
    pub fn upsert_node_pool(&mut self, pool: impl Into<Arc<NodePool>>) {
        let pool = pool.into();
        self.upsert_node_pool_arc(Arc::clone(&pool));
        self.journal.record(Object::NodePool(pool), false);
    }

    fn upsert_node_pool_arc(&mut self, pool: Arc<NodePool>) {
        let key = WatchKey::NodePool(pool.name.clone());
        self.data().node_pools.insert(pool.name.clone(), pool);
        self.touch(Table::NodePools, &[key]);
    }

    /// Removes a node pool and returns it.
    pub fn delete_node_pool(&mut self, name: &str) -> Option<Arc<NodePool>> {
        let old = self.data().node_pools.remove(name)?;
        self.touch(Table::NodePools, &[WatchKey::NodePool(name.to_owned())]);
        self.journal
            .record(Object::NodePool(Arc::clone(&old)), true);
        Some(old)
    }

    // --- the signing key ---

    /// Gives the group its signing key (PKCS#8), if it has none. No table
    /// index moves and no change is journaled: nothing that an answer or an
    /// event shows has changed.
    pub fn set_missing_signing_key(&mut self, key: SecretBytes) {
        self.data().signing_key.get_or_insert(key);
    }

    // --- the scheduler configuration ---

    /// Writes the scheduler configuration, replacing the stored one.
    pub fn set_scheduler_config(&mut self, config: impl Into<Arc<SchedulerConfiguration>>) {
        self.data().scheduler_config = Some(config.into());
        self.touch(Table::SchedulerConfig, &[]);
    }

    // --- the autopilot configuration ---

    /// Writes the autopilot configuration, replacing the stored one. It has
    /// no table, so no table index moves and no blocking query wakes (its
    /// read does not block; plan Q104).
    pub fn set_autopilot_config(&mut self, config: impl Into<Arc<AutopilotConfig>>) {
        self.data().autopilot_config = Some(config.into());
    }

    // --- variables ---

    /// Inserts or replaces a variable.
    pub fn upsert_variable(&mut self, variable: impl Into<Arc<Variable>>) {
        let v: Arc<Variable> = variable.into();
        let key = WatchKey::Variable(v.namespace.clone(), v.path.clone());
        self.data()
            .variables
            .insert(ns_key(&v.namespace, &v.path), Arc::clone(&v));
        self.touch(Table::Variables, &[key]);
        self.journal.record(Object::Variable(v), false);
    }

    /// Removes a variable and returns it. Removing a missing one still
    /// counts as a write of the table (a delete answers a new index).
    pub fn delete_variable(&mut self, namespace: &str, path: &str) -> Option<Arc<Variable>> {
        let old = self.data().variables.remove(&ns_key(namespace, path));
        self.touch(
            Table::Variables,
            &[WatchKey::Variable(namespace.to_owned(), path.to_owned())],
        );
        if let Some(v) = &old {
            self.journal.record(Object::Variable(Arc::clone(v)), true);
        }
        old
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // req: API-007 (snapshot restores emit nothing: restored records are
    // not journaled)
    #[test]
    fn restored_records_are_not_journaled() {
        let mut store = StateStore::new();
        let mut txn = store.next_txn();
        let mut last = Last::default();
        for rec in [
            Record::Node(Node {
                id: "n".into(),
                ..Default::default()
            }),
            Record::Job(Arc::new(Job {
                id: "j".into(),
                ..Default::default()
            })),
            Record::Eval(Evaluation {
                id: "e".into(),
                ..Default::default()
            }),
            Record::Alloc(Allocation {
                id: "a".into(),
                ..Default::default()
            }),
            Record::Deployment(Deployment {
                id: "d".into(),
                ..Default::default()
            }),
            Record::NodePool(NodePool {
                name: "p".into(),
                ..Default::default()
            }),
        ] {
            txn.apply(rec, &mut last);
        }
        let s = txn.state();
        assert_eq!(
            (
                s.node("n").is_some(),
                s.job("", "j").is_some(),
                s.eval("e").is_some(),
                s.alloc("a").is_some(),
                s.deployment("d").is_some(),
                s.node_pool("p").is_some(),
            ),
            (true, true, true, true, true, true),
            "restored"
        );
        assert!(txn.changes().is_empty(), "{:?}", txn.changes());
    }
}
