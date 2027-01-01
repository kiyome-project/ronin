//! The FSM part of a Nomad snapshot, `state.bin` (docs/protocol/snapshot.md
//! §2; SNAP-001, SNAP-002).
//!
//! `state.bin` is one msgpack header value, then records until the end:
//! `[record type u8][msgpack value]`. Restoring decodes the record types the
//! store models into their tables. Every other record, and index records of
//! tables the store does not model, is kept as-is and written back on save,
//! so data ronin does not understand yet survives a restore/save round trip.
//!
//! A snapshot of the Raft group ends with one record of ronin's own,
//! [`RaftPart`]: what a log entry can change and Nomad's records do not hold.
//! It is never among the records kept as-is, so no operator's save has it.
//!
//! Saving writes the record types in the order observed in Nomad 2.0.7
//! snapshots (index records first, by table name). Within a type, records
//! come in key order; Nomad's restore does not depend on that order.

use std::io::Write;
use std::sync::Arc;

use kiyome_codec::{Budget, Options, Value};
use ronin_structs::autopilot::AutopilotConfig;
use ronin_structs::secret::SecretBytes;
use ronin_structs::variable::Variable;
use ronin_structs::{
    Allocation, Deployment, Evaluation, Job, JobSubmission, JobSummary, Namespace, Node, NodePool,
    SchedulerConfiguration, SnapshotIndexEntry,
};
use serde::{Deserialize, Serialize};

use crate::State;
use crate::state::Data;
use crate::table::Table;

/// Record type numbers (docs/protocol/snapshot.md §2).
mod kind {
    pub const NODE: u8 = 0;
    pub const JOB: u8 = 1;
    pub const INDEX: u8 = 2;
    pub const EVAL: u8 = 3;
    pub const ALLOC: u8 = 4;
    pub const JOB_SUMMARY: u8 = 7;
    pub const JOB_VERSION: u8 = 9;
    pub const DEPLOYMENT: u8 = 10;
    pub const NODE_POOL: u8 = 28;
    pub const JOB_SUBMISSION: u8 = 29;
    pub const SCHEDULER_CONFIG: u8 = 13;
    pub const NAMESPACE: u8 = 64;
    /// ronin's own, far from the types observed.
    pub const RAFT_PART: u8 = 255;
}

/// The header Nomad 2.0.7 writes: an empty msgpack map.
const HEADER: u8 = 0x80;

/// The most decoded elements (kiyome-codec budget units) a restore spends
/// across one whole `state.bin` (SNAP-001; restore caps, plan R2a Q13).
///
/// Calibrated in ronin-server's snapshot
/// tests, 2026-12-22: the recorded Nomad 2.0.7 capture (59 050 bytes) takes
/// 4 303 elements; a ronin save of 10 000 jobs with 3 allocations each, made
/// from the capture's largest job and allocation (251 335 599 bytes), takes
/// 19 070 007. Ten times the larger, rounded up to a power of two: 2^28.
/// It bounds decoded elements, not memory ([`restore_budget`]).
pub const MAX_RESTORE_ELEMENTS: u64 = 1 << 28;

/// The bytes of memory that any restore may take, as kiyome-codec charges them.
const MIN_RESTORE_BYTES: u64 = 256 << 20;

/// The bytes that a restore may take for each byte of its `state.bin`, if that
/// is more than [`MIN_RESTORE_BYTES`].
///
/// Calibrated with `measure_restore_charges` in ronin-server's snapshot tests,
/// 2026-12-26: a job with 3 allocations is charged 2.1 bytes for each of its
/// own, an evaluation whose group was not placed 7 to 11, and one of 1000
/// groups with short names that were placed 11.4. A little over twice the last.
const RESTORE_BYTES_PER_BYTE: u64 = 24;

/// The most levels inside each other in a record that a client sent, fewer than
/// the codec takes: a log entry holds a job deeper than its record does, and an
/// entry that is not read again halts every server.
const MAX_RESTORE_DEPTH: usize = 200;

/// The budget for restoring a `state.bin` of `len` bytes that a client sent, in
/// decoded elements and in bytes of memory (SNAP-001, ARC-6), with
/// [`MAX_RESTORE_DEPTH`]. The heap that the
/// restore takes can be twice the bytes.
#[must_use]
pub fn restore_budget(len: usize) -> Budget {
    let len = u64::try_from(len).unwrap_or(u64::MAX);
    let bytes = len.saturating_mul(RESTORE_BYTES_PER_BYTE);
    let mut limits = Options::default();
    limits.max_elements = Some(MAX_RESTORE_ELEMENTS);
    limits.max_bytes = Some(bytes.max(MIN_RESTORE_BYTES));
    limits.max_depth = Some(MAX_RESTORE_DEPTH);
    Budget::with_options(limits)
}

/// The fewest bytes a record of `state.bin` takes, for the record budget
/// (restore hardening R2): a record is a type byte and a map with at least
/// an ID. Provisional; the smallest recorded Nomad 2.0.7 record takes 18.
pub(crate) const MIN_RECORD_BYTES: usize = 16;

/// A snapshot read or write failure.
#[derive(Debug, thiserror::Error)]
pub enum SnapshotError {
    /// The header value is malformed or missing.
    #[error("snapshot header: {0}")]
    Header(#[source] kiyome_codec::Error),
    /// A record is malformed, truncated, or does not decode as its type.
    #[error("snapshot record {record} (type {kind}) at byte {offset}: {source}")]
    Record {
        /// Position of the record, from 0.
        record: usize,
        /// The record type byte.
        kind: u8,
        /// Byte offset of the record type in `state.bin`.
        offset: usize,
        /// The decoding failure.
        #[source]
        source: kiyome_codec::Error,
    },
    /// A record follows ronin's own (type 255), which ends a Raft snapshot;
    /// a second one does too.
    #[error(
        "snapshot record {record} (type {kind}) at byte {offset}: it follows the record that ends a Raft snapshot"
    )]
    AfterLast {
        /// Position of the record, from 0.
        record: usize,
        /// The record type byte.
        kind: u8,
        /// Byte offset of the record type in `state.bin`.
        offset: usize,
    },
    /// `state.bin` decodes into more elements than its budget
    /// ([`MAX_RESTORE_ELEMENTS`] for a restore).
    #[error("snapshot exceeds {limit} decoded elements")]
    Budget {
        /// The budget, in decoded elements.
        limit: u64,
    },
    /// `state.bin` decodes into more bytes than its budget
    /// ([`restore_budget`]).
    #[error("snapshot takes more than the limit of {limit} bytes in memory")]
    Bytes {
        /// The budget, in bytes.
        limit: u64,
    },
    /// `state.bin` holds more records than its length allows
    /// (`MIN_RECORD_BYTES` per record; restore hardening R2). The text is
    /// provisional.
    #[error("snapshot state.bin holds more records than the limit of {0}")]
    TooManyRecords(usize),
    /// A restore must be at a Raft index above 0.
    #[error("snapshot restore at index 0")]
    ZeroIndex,
    /// A stored object could not be encoded.
    #[error("encoding a snapshot record: {0}")]
    Encode(#[source] kiyome_codec::Error),
    /// Writing the output failed.
    #[error("writing the snapshot: {0}")]
    Io(#[from] std::io::Error),
}

/// What a log entry can change and an operator's save does not hold: the last
/// record of a Raft snapshot. Later builds read it, so a new field needs a
/// default; a build without that field refuses it, as it would lose it.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct RaftPart {
    pub(crate) autopilot_config: Option<Arc<AutopilotConfig>>,
    pub(crate) variables: Vec<Arc<Variable>>,
    /// Of the tables in [`Table::UNSAVED`].
    pub(crate) table_index: Vec<SnapshotIndexEntry>,
    pub(crate) signing_key: Option<SecretBytes>,
}

/// One decoded record.
#[derive(Debug)]
#[allow(
    clippy::large_enum_variant,
    reason = "each record is decoded once and moved straight into an Arc"
)]
pub(crate) enum Record {
    Node(Node),
    Job(Arc<Job>),
    Index(SnapshotIndexEntry),
    Eval(Evaluation),
    Alloc(Allocation),
    JobSummary(JobSummary),
    JobVersion(Arc<Job>),
    Deployment(Deployment),
    NodePool(NodePool),
    Namespace(Namespace),
    SchedulerConfig(SchedulerConfiguration),
    JobSubmission(JobSubmission),
    RaftPart(RaftPart),
    /// A record type the store does not model, kept as encoded.
    Opaque(u8, Arc<[u8]>),
}

/// The records of `state.bin`, in file order, all decoded within one
/// budget. A failed decode keeps its charge, and the first error ends the
/// records, so no record is decoded twice.
pub(crate) struct Records<'a, 'b> {
    input: &'a [u8],
    offset: usize,
    record: usize,
    /// [`Record::RaftPart`] was read: nothing may follow it.
    ended: bool,
    budget: &'b mut Budget,
}

impl<'a, 'b> Records<'a, 'b> {
    /// Reads past the header, charging it to `budget`.
    pub(crate) fn new(input: &'a [u8], budget: &'b mut Budget) -> Result<Self, SnapshotError> {
        let (_, used) = kiyome_codec::from_slice_partial_budget::<Value>(input, budget)
            .map_err(|e| over_budget(e, SnapshotError::Header))?;
        Ok(Self {
            input,
            offset: used,
            record: 0,
            ended: false,
            budget,
        })
    }

    fn decode(
        kind: u8,
        body: &[u8],
        budget: &mut Budget,
    ) -> Result<(Record, usize), kiyome_codec::Error> {
        fn typed<'b, T: serde::Deserialize<'b>>(
            body: &'b [u8],
            budget: &mut Budget,
            wrap: fn(T) -> Record,
        ) -> Result<(Record, usize), kiyome_codec::Error> {
            kiyome_codec::from_slice_partial_budget::<T>(body, budget)
                .map(|(v, used)| (wrap(v), used))
        }
        match kind {
            kind::NODE => typed(body, budget, Record::Node),
            kind::JOB => typed(body, budget, Record::Job),
            kind::INDEX => typed(body, budget, Record::Index),
            kind::EVAL => typed(body, budget, Record::Eval),
            kind::ALLOC => typed(body, budget, Record::Alloc),
            kind::JOB_SUMMARY => typed(body, budget, Record::JobSummary),
            kind::JOB_VERSION => typed(body, budget, Record::JobVersion),
            kind::DEPLOYMENT => typed(body, budget, Record::Deployment),
            kind::NODE_POOL => typed(body, budget, Record::NodePool),
            kind::NAMESPACE => typed(body, budget, Record::Namespace),
            kind::SCHEDULER_CONFIG => typed(body, budget, Record::SchedulerConfig),
            kind::JOB_SUBMISSION => typed(body, budget, Record::JobSubmission),
            kind::RAFT_PART => typed(body, budget, Record::RaftPart),
            _ => {
                let (_, used) = kiyome_codec::from_slice_partial_budget::<Value>(body, budget)?;
                let raw = body.get(..used).unwrap_or_default();
                Ok((Record::Opaque(kind, raw.into()), used))
            }
        }
    }
}

impl Iterator for Records<'_, '_> {
    type Item = Result<Record, SnapshotError>;

    fn next(&mut self) -> Option<Self::Item> {
        let rest = self.input.get(self.offset..).unwrap_or_default();
        let (&kind, body) = rest.split_first()?;
        if self.ended {
            let err = SnapshotError::AfterLast {
                record: self.record,
                kind,
                offset: self.offset,
            };
            // Stop after the first error.
            self.offset = self.input.len();
            return Some(Err(err));
        }
        let item = match Self::decode(kind, body, self.budget) {
            Ok((rec, used)) => {
                self.offset += 1 + used;
                self.ended = matches!(rec, Record::RaftPart(_));
                Ok(rec)
            }
            Err(source) => {
                let err = over_budget(source, |source| SnapshotError::Record {
                    record: self.record,
                    kind,
                    offset: self.offset,
                    source: without_content(source),
                });
                // Stop after the first error.
                self.offset = self.input.len();
                Err(err)
            }
        };
        self.record += 1;
        Some(item)
    }
}

/// `e` without what it quotes of the input, by serde or by a field's own check:
/// it may be a variable's value, and the text is reported.
#[must_use]
pub fn without_content(e: kiyome_codec::Error) -> kiyome_codec::Error {
    let kiyome_codec::Error::Message(text) = &e else {
        return e;
    };
    // These quote the name of a field of ours.
    let ours = ["missing field ", "duplicate field "];
    if ours.iter().any(|lead| text.starts_with(lead)) {
        return e;
    }
    let Some((what, found)) = text.split_once(['"', '`']) else {
        return e;
    };
    // What serde expected is ours too. A check of our own says nothing after
    // its quote, and in a text that the codec cut, all is of the input.
    let expected = found
        .rsplit_once(", expected ")
        .filter(|_| !found.ends_with(['"', '…']))
        .map_or(String::new(), |(_, e)| format!(", expected {e}"));
    kiyome_codec::Error::Message(format!("{}{expected}", what.trim_end()))
}

/// [`SnapshotError::Budget`] or [`SnapshotError::Bytes`] for a budget error, else `other(e)`.
fn over_budget(
    e: kiyome_codec::Error,
    other: impl FnOnce(kiyome_codec::Error) -> SnapshotError,
) -> SnapshotError {
    match e {
        kiyome_codec::Error::Budget { limit } => SnapshotError::Budget { limit },
        kiyome_codec::Error::ByteBudget { limit } => SnapshotError::Bytes { limit },
        e => other(e),
    }
}

fn record<W: Write, T: Serialize>(out: &mut W, kind: u8, value: &T) -> Result<(), SnapshotError> {
    let bytes = kiyome_codec::to_vec(value).map_err(SnapshotError::Encode)?;
    out.write_all(&[kind])?;
    out.write_all(&bytes)?;
    Ok(())
}

fn records<'a, W: Write, T: Serialize + 'a>(
    out: &mut W,
    kind: u8,
    values: impl Iterator<Item = &'a Arc<T>>,
) -> Result<(), SnapshotError> {
    values.into_iter().try_for_each(|v| record(out, kind, &**v))
}

/// The index records of `tables`, without those never written.
fn table_index(state: &State, tables: &[Table]) -> Vec<SnapshotIndexEntry> {
    let tables = tables.iter().map(|&t| (t, state.table_index(t)));
    tables
        .filter(|&(_, i)| i > 0)
        .map(|(t, value)| SnapshotIndexEntry {
            key: t.name().to_owned(),
            value,
        })
        .collect()
}

/// Writes `state` as the `state.bin` of a Raft snapshot, for
/// [`StateExt::write_raft_snapshot`](crate::StateExt::write_raft_snapshot).
pub(crate) fn write_raft<W: Write>(state: &State, out: &mut W) -> Result<(), SnapshotError> {
    write(state, out)?;
    let part = RaftPart {
        autopilot_config: state.autopilot_config.clone(),
        variables: state.variables.values().cloned().collect(),
        table_index: table_index(state, &Table::UNSAVED),
        signing_key: state.signing_key.clone(),
    };
    record(out, kind::RAFT_PART, &part)
}

/// Writes `state` as `state.bin` (SNAP-002), for
/// [`StateExt::write_snapshot`](crate::StateExt::write_snapshot).
pub(crate) fn write<W: Write>(state: &State, out: &mut W) -> Result<(), SnapshotError> {
    // Every field by name: a new one does not compile until it is written
    // here or in `write_raft`, or is known to follow from the others.
    let Data {
        other_table_index,
        opaque,
        nodes,
        jobs,
        job_versions,
        job_summaries,
        job_submissions,
        evals,
        allocs,
        deployments,
        namespaces,
        node_pools,
        scheduler_config,
        // Only a Raft snapshot has them (`write_raft`).
        variables: _,
        autopilot_config: _,
        signing_key: _,
        // Built from the objects by a restore.
        nodes_by_pool: _,
        nodes_by_secret: _,
        jobs_by_parent: _,
        evals_by_job: _,
        evals_by_node: _,
        allocs_by_node: _,
        allocs_by_job: _,
        allocs_by_eval: _,
        allocs_by_deployment: _,
        deployments_by_job: _,
    } = &**state;
    out.write_all(&[HEADER])?;

    let mut index = table_index(state, &Table::ALL);
    index.extend(
        other_table_index
            .iter()
            .map(|(key, &value)| SnapshotIndexEntry {
                key: key.clone(),
                value,
            }),
    );
    index.sort_by(|a, b| a.key.cmp(&b.key));
    index.iter().try_for_each(|e| record(out, kind::INDEX, e))?;

    records(out, kind::NODE, nodes.values())?;
    records(out, kind::NODE_POOL, node_pools.values())?;
    records(out, kind::JOB, jobs.values())?;
    records(out, kind::EVAL, evals.values())?;
    records(out, kind::ALLOC, allocs.values())?;
    records(out, kind::JOB_SUMMARY, job_summaries.values())?;
    records(out, kind::JOB_VERSION, job_versions.values())?;
    records(out, kind::DEPLOYMENT, deployments.values())?;
    records(out, kind::NAMESPACE, namespaces.values())?;
    records(out, kind::SCHEDULER_CONFIG, scheduler_config.iter())?;
    for (kind, raw) in opaque {
        out.write_all(&[*kind])?;
        out.write_all(raw)?;
    }
    // Last, as in the 2.0.7 capture (after record 30).
    records(out, kind::JOB_SUBMISSION, job_submissions.values())?;
    Ok(())
}

impl Data {
    /// Records kept as-is because the store does not model their type, in
    /// the order they were restored: `(record type, msgpack bytes)`.
    pub fn opaque_records(&self) -> impl Iterator<Item = (u8, &[u8])> {
        self.opaque.iter().map(|(k, raw)| (*k, &**raw))
    }
}
