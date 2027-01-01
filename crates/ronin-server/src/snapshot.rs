//! Snapshots of the committed state (SNAP-001, SNAP-002; jobs HTTP API
//! plan H16, Q100, Q101): [`save`] writes the archive
//! `operator snapshot save` downloads, in the format
//! `docs/protocol/snapshot.md` describes. Restoring goes through the log
//! ([`crate::log::Log::restore`]), which owns the store.

use std::path::PathBuf;

use ronin_fsm::ArchiveStateError;

use crate::log::LogError;
use crate::raft::DISK_RESERVE;
use crate::raft::log::StageError;
use ronin_fsm::archive::{SnapshotMeta, write_archive};
use ronin_identity::SigningKey;
use ronin_state::{Decoded, Snapshot, StateExt, StateStore};

/// How [`RestoreError::NoSpace`] begins; numbers that change follow.
pub(crate) const NO_SPACE: &str = "not enough disk space";

/// The snapshot archive of `state` with `meta` (its `Size` set) and tar
/// entry time `mtime` (unix seconds). Record kinds ronin does not model are
/// written back as they were restored (plan Q106).
///
/// # Errors
/// [`ArchiveStateError`] if the state or the archive cannot be encoded.
pub fn save(
    state: &Snapshot,
    meta: &SnapshotMeta,
    mtime: u64,
) -> Result<Vec<u8>, ArchiveStateError> {
    let mut bin = Vec::new();
    state.write_snapshot(&mut bin)?;
    Ok(write_archive(Vec::new(), meta, &bin, mtime)?)
}

/// The archive of `state` for a snapshot of the Raft group: that of [`save`],
/// with the part of the state that Nomad's records do not hold
/// (`docs/protocol/snapshot.md` §3).
pub(crate) fn save_raft(
    state: &Snapshot,
    meta: &SnapshotMeta,
) -> Result<Vec<u8>, ArchiveStateError> {
    let mut bin = Vec::new();
    state.write_raft_snapshot(&mut bin)?;
    Ok(write_archive(Vec::new(), meta, &bin, 0)?)
}

/// The state in `state_bin` that an operator uploaded. One with a signing key that
/// cannot be read is none: the servers could sign no identity from then on.
pub(crate) fn decode_upload(state_bin: &[u8]) -> Result<Decoded, RestoreError> {
    let state = StateStore::decode_snapshot(state_bin).map_err(ArchiveStateError::from)?;
    if let Some(key) = state.signing_key() {
        SigningKey::from_pkcs8(key.as_bytes()).map_err(|_| RestoreError::SigningKey)?;
    }
    Ok(state)
}

/// Why a restore changed nothing; but after [`RestoreError::MajorityLost`] and
/// [`LogError::Halted`] nobody knows whether it did, or still will.
#[derive(Debug, thiserror::Error)]
pub enum RestoreError {
    /// The archive, or the state in it, is not valid.
    #[error(transparent)]
    Archive(#[from] ArchiveStateError),
    /// The archive's index leaves the servers no room to count on.
    #[error("snapshot archive: its index {0} is out of range")]
    Index(u64),
    /// The archive has a signing key that is none.
    #[error("snapshot archive: its signing key cannot be read")]
    SigningKey,
    /// The archive would leave the other files of the server, its Raft log
    /// above all, too little room.
    #[error(
        "{} in {}: {} MiB free, {} MiB must stay free",
        NO_SPACE,
        .dir.display(),
        .free >> 20,
        DISK_RESERVE >> 20
    )]
    NoSpace {
        /// Where the archives are kept.
        dir: PathBuf,
        /// The bytes free there.
        free: u64,
    },
    /// Too few servers took the archive in time.
    #[error("no majority of the servers took the archive")]
    NoMajority,
    /// A member runs a ronin that does not know restores.
    #[error(transparent)]
    Stage(#[from] StageError),
    /// The leader lost its majority, or its lead, after it proposed the
    /// restore.
    #[error("the majority was lost after the restore was proposed")]
    MajorityLost,
    /// The log takes no restore (it halted, or takes no snapshots).
    #[error(transparent)]
    Log(#[from] LogError),
}
