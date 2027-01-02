//! A [`Write`] as a Raft log entry (spec 05 §2, FSM-1, FSM-2).
//!
//! The entry layout and the kind IDs are ronin's own and never shared with
//! Go Nomad servers (`docs/adr/0017-internal-raft-log.md`). The log store
//! encodes an [`Entry`] with postcard, so it holds only plain fields; the
//! [`Write`] itself is msgpack ([`kiyome_codec`]) in `payload`.
//!
//! Kinds, by [`Write`] variant. 0 is reserved. A new variant takes the
//! next free number; a removed variant's number is never reused.
//!
//! The payload's variant and field names are part of the log format, for
//! rolling upgrades between ronin versions: add a field only with a
//! default (`#[serde(default)]`), never change a field's meaning, and give
//! a new meaning a new kind.
//!
//! | kind | variant | kind | variant |
//! |---:|---|---:|---|
//! | 1 | `Plan` | 19 | `DeleteVariable` |
//! | 2 | `Evals` | 20 | `DeleteNamespace` |
//! | 3 | `Cancel` | 21 | `UpsertNodePool` |
//! | 4 | `Failed` | 22 | `DeleteNodePool` |
//! | 5 | `Expired` | 23 | `NodeDrain` |
//! | 6 | `Drain` | 24 | `NodePurge` |
//! | 7 | `Launches` | 25 | `Evaluations` |
//! | 8 | `Forced` | 26 | `Eligibility` |
//! | 9 | `Gc` | 27 | `StopAlloc` |
//! | 10 | `Deployments` | 28 | `Evaluate` |
//! | 11 | `Register` | 29 | `Revert` |
//! | 12 | `UpsertNode` | 30 | `Scale` |
//! | 13 | `Deregister` | 31 | `ScalingEval` |
//! | 14 | `UpsertNamespace` | 32 | `ScalingEvent` |
//! | 15 | `SetVariable` | 33 | `Dispatch` |
//! | 16 | `SchedulerConfig` | 34 | `ReconcileSummaries` |
//! | 17 | `AutopilotConfig` | 35 | `DeleteEvals` |
//! | 18 | `LapseLocks` | 36 | `Stability` |
//! | 38 | `PlanJobOnce` | 40 | `RegisterNode` |
//! | 41 | `NodesExpired` | 42 | `NodeStatus` |
//! | 43 | `ClientUpdates` | 44 | `SigningKey` |
//!
//! Kind 38 is the `Plan` that leaders write now, with its job once (raft
//! liveness plan Q5). A server that does not know it halts. Kind 1 has every
//! job and applies as it always did.
//!
//! Kinds 1, 10, 38 and 43 have the field `derived` since 2027-01-02, which leaders
//! set: the entry counts allocations in their deployments, and a plan (1 and 38)
//! also links an allocation to its replacement and describes an unknown one. That
//! moves the `ModifyIndex` of deployments and allocations. Without it, it is false
//! and the entry applies as it always did: the later changes and collections in an
//! old log name the index from before. No other kind places an allocation or changes
//! its health. The changes in kind 10 have `unless_ended` and `evaluation` since then,
//! and the kind itself `reschedule`: an entry without it marks no allocation. Since
//! then a plan also writes the tracker of an allocation that it has with
//! `no placement`; no earlier build put that into an entry.
//!
//! Kinds 1, 38 and 40 to 43 have the field `away` since 2027-01-02, which leaders set:
//! each allocation waits for a client that is away for its own time. Without it, it is
//! false, and the entry applies as it did:
//!
//! - 41: a node is `disconnected` also for a `max_client_disconnect`, for a `sysbatch`
//!   job and for an allocation whose time is over, and `LastMissedHeartbeatIndex` stays.
//!   An expired `LostAfter` is only in such entries;
//! - 42: a node that was `disconnected` has the status that its client says;
//! - 40 to 42: the jobs of any type on a node are evaluated, and `system` and
//!   `sysbatch` jobs only if it is `ready` and eligible; none if it is `initializing`;
//! - 43: nothing is made or cancelled for an allocation that was `unknown`, and the
//!   node does not note the report;
//! - 1 and 38: `AllocStates` stay as they are, and an allocation is called `unknown`
//!   also if its node is back.
//!
//! Kinds 23, 24 and 26 have the field `seed` since 2027-01-02: a node that is purged or
//! made eligible again evaluates its jobs in the same entry. Without it the entry makes
//! no evaluations; those are in an entry of kind 25, which older leaders wrote next.
//!
//! Kinds 40 to 42 have the field `recorded` since 2027-01-02, which leaders set: nodes
//! register, go and return as the reference was recorded. Without it, it is false, and
//! the entry applies as it did:
//!
//! - 40: a node that is known gets the status that its client sends;
//! - 40 to 42: a node whose status stays evaluates its jobs if it has another
//!   `ComputedClass`, and no `system` job for an `unknown` allocation that runs where the
//!   job does not go any more;
//! - 41 and 42: the node gets no event.
//!
//! Kinds 1 and 38 have the field `checked` since 2027-01-02, which leaders set: each
//! server checks the plan again as it applies the entry
//! ([`apply`](crate::applier::apply)), so what the entries before it changed can still
//! refuse a part. Without it, it is false, and the plan applies as the leader sent it.
//! It also says that `AllocModifyIndex` moves with all that the plan writes of an
//! allocation, not only with what is desired, and that `RequireProgressBy` moves, for
//! which kinds 10 and 43 have the field `progress`; and that a canary of a group that is
//! promoted already is placed as a normal allocation. Kind 10 also has `seen_version`, the
//! only version of a job that the failure of a deployment may roll back; without it, it
//! rolls back any. And it has `canaries`: a promotion makes normal allocations of the
//! canaries; without it, it changes only the deployment.
//!
//! Kind [`GROUP_KIND`], 37, is no [`Write`]: its payload is the 16 bytes of
//! a Raft group ID the leader of a group without one proposes (raft safety
//! plan Q1). It carries `ignore_unknown`, and [`decode`] does not know it.
//!
//! Kind [`RESTORE_KIND`], 39, is no [`Write`] either: its payload is the
//! msgpack [`ArchiveId`] of the snapshot archive that replaces the state
//! (raft restore plan Q2), with the default configurations an archive lacks.
//! A server that does not know it halts.
//!
//! Kind 40 is a node's registration by its client. A server that does not know
//! it halts, and so does a build of 2026-12-29, which needs the field `evals`
//! that it had. One without a `seed` makes no evaluations. Kind 12 stays for
//! old logs and tests: it writes the node as it is.
//!
//! Kind 41 is what leaders write now when timers of nodes run out, and kind 42 a
//! status that a client reports. A server that does not know them halts. Kind 5
//! applies as it always did: the nodes change, no job is evaluated.
//!
//! Kind 43 is what a client reports of its allocations. A server that does not
//! know it halts.
//!
//! Kind 44 is the group's signing key, in clear as variables are (ADR-0018). A
//! server that does not know it halts.

use std::fmt;

use kiyome_raft::openraft::{Entry as RaftEntry, EntryPayload};
pub use ronin_rpc::ArchiveId;
use serde::{Deserialize, Serialize};

use super::machine::TypeConfig;
use crate::commit::Write;

/// The kind of the entry that names the Raft group (module docs).
pub const GROUP_KIND: u8 = 37;

/// The kind of the entry that restores a snapshot archive (module docs).
pub const RESTORE_KIND: u8 = 39;

/// The archive the restore entry `entry` names; `None` for any other entry,
/// and for one that names none, which halts the machine.
pub(crate) fn named(entry: &RaftEntry<TypeConfig>) -> Option<ArchiveId> {
    match &entry.payload {
        EntryPayload::Normal(e) if e.kind == RESTORE_KIND => {
            kiyome_codec::from_slice(&e.payload).ok()
        }
        _ => None,
    }
}

/// One Raft log entry: a write, with what every server applies it with.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Entry {
    /// The write's kind (module docs).
    pub kind: u8,
    /// Whether a server that does not know `kind` skips the entry instead
    /// of halting (FSM-2).
    pub ignore_unknown: bool,
    /// The leader's time when it proposed the write, in Unix nanoseconds:
    /// every server applies the write with it.
    pub now: i64,
    /// Who proposed the write, so that server answers its writer.
    pub proposer: Option<Proposal>,
    /// The [`Write`], msgpack; of the kinds that are none, see the module
    /// docs.
    #[serde(with = "ronin_rpc::raw")]
    pub payload: Vec<u8>,
}

impl fmt::Debug for Entry {
    /// Without the payload, which may hold a secret: only its length.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Entry")
            .field("kind", &self.kind)
            .field("ignore_unknown", &self.ignore_unknown)
            .field("now", &self.now)
            .field("proposer", &self.proposer)
            .field("payload_len", &self.payload.len())
            .finish()
    }
}

/// A proposing server and its writer's number.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Proposal {
    /// The server's Raft node ID.
    pub node: u64,
    /// The writer's number on that server.
    pub seq: u64,
}

/// Why a write has no entry.
#[derive(Debug, thiserror::Error)]
#[error("encoding a write: {0}")]
pub struct EncodeError(#[from] kiyome_codec::Error);

/// Why an entry has no write: each halts the log (FSM-2).
#[derive(Debug, thiserror::Error)]
pub enum DecodeError {
    /// A kind this server does not know, without `ignore_unknown`.
    #[error("unknown log entry kind {0}")]
    UnknownKind(u8),
    /// A payload that is no write; the text quotes none of it.
    #[error("decoding a log entry: {0}")]
    Codec(#[source] kiyome_codec::Error),
    /// A payload of another kind than the entry names.
    #[error("log entry of kind {entry} holds a write of kind {payload}")]
    KindMismatch {
        /// The entry's kind.
        entry: u8,
        /// The payload's kind.
        payload: u8,
    },
}

impl From<kiyome_codec::Error> for DecodeError {
    fn from(e: kiyome_codec::Error) -> Self {
        Self::Codec(ronin_state::without_content(e))
    }
}

/// Defines [`Write::kind`] and `KINDS` from one table, so the two
/// cannot disagree.
macro_rules! kinds {
    ($($variant:ident = $kind:literal),* $(,)?) => {
        impl Write {
            /// The write's kind (module docs).
            #[must_use]
            pub fn kind(&self) -> u8 {
                match self {
                    $(Write::$variant { .. } => $kind,)*
                }
            }
        }

        /// Every kind a [`Write`] has.
        const KINDS: &[u8] = &[$($kind),*];
    };
}

kinds! {
    Plan = 1,
    Evals = 2,
    Cancel = 3,
    Failed = 4,
    Expired = 5,
    Drain = 6,
    Launches = 7,
    Forced = 8,
    Gc = 9,
    Deployments = 10,
    Register = 11,
    UpsertNode = 12,
    Deregister = 13,
    UpsertNamespace = 14,
    SetVariable = 15,
    SchedulerConfig = 16,
    AutopilotConfig = 17,
    LapseLocks = 18,
    DeleteVariable = 19,
    DeleteNamespace = 20,
    UpsertNodePool = 21,
    DeleteNodePool = 22,
    NodeDrain = 23,
    NodePurge = 24,
    Evaluations = 25,
    Eligibility = 26,
    StopAlloc = 27,
    Evaluate = 28,
    Revert = 29,
    Scale = 30,
    ScalingEval = 31,
    ScalingEvent = 32,
    Dispatch = 33,
    ReconcileSummaries = 34,
    DeleteEvals = 35,
    Stability = 36,
    PlanJobOnce = 38,
    RegisterNode = 40,
    NodesExpired = 41,
    NodeStatus = 42,
    ClientUpdates = 43,
    SigningKey = 44,
}

/// `write` as an entry the leader proposes at `now`.
///
/// # Errors
/// When the write has no msgpack form.
pub fn encode(write: &Write, now: i64, proposer: Option<Proposal>) -> Result<Entry, EncodeError> {
    Ok(Entry {
        kind: write.kind(),
        ignore_unknown: false,
        now,
        proposer,
        payload: kiyome_codec::to_vec(write)?,
    })
}

/// The write in `entry`; `None` for an unknown kind to skip (FSM-2).
///
/// # Errors
/// An unknown kind without `ignore_unknown`, a payload that is no write,
/// or a write of another kind than the entry's.
pub fn decode(entry: &Entry) -> Result<Option<Write>, DecodeError> {
    if !KINDS.contains(&entry.kind) {
        return if entry.ignore_unknown {
            Ok(None)
        } else {
            Err(DecodeError::UnknownKind(entry.kind))
        };
    }
    let write: Write = kiyome_codec::from_slice(&entry.payload)?;
    if write.kind() != entry.kind {
        return Err(DecodeError::KindMismatch {
            entry: entry.kind,
            payload: write.kind(),
        });
    }
    Ok(Some(write))
}
