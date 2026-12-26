//! The replicated state machine (spec 05 §1, §2; RFT-003, FSM-1, FSM-2).
//!
//! [`Machine`] applies each committed [`Entry`] the way
//! [`LocalLog`](crate::log::LocalLog) applies a write: [`commit::apply`]
//! in a transaction, the commit, then the commit's events. Every server
//! applies the decoded write with the entry's `now`, so all of them store
//! the same state.
//!
//! - **Index rule.** A write at Raft index `i` is applied at state index
//!   `i + base`. Blank and membership entries change no state. A restore
//!   ([`RESTORE_KIND`]) at `i` is applied at `i + base` or just above its
//!   archive's index, the higher of the two, and `base` follows from that.
//!   No other entry changes it. It travels with each snapshot in its ID,
//!   `<base>-<node>-<n>`. An installed snapshot puts the store at its
//!   archive's index, the store's own index when it was built, so every
//!   server that applied the same entries has the same state at the same
//!   index.
//! - **Results.** A [`CommitError`](crate::commit::CommitError) drops the
//!   transaction on every server alike, and the machine goes on. The result
//!   goes to the waiting writer only on the server that proposed the entry.
//! - **Leader.** Commits are reported to the leader only while the
//!   leadership watch reads `Some(term)`.
//! - **Restores (raft restore plan Q4).** The state is decoded before the
//!   machine is locked, on a blocking thread, unless it is still staged
//!   (`restores`). What it lacks is set with it ([`install_restored`]), so
//!   the entry leaves nothing for a leader to write that may be gone by then.
//!   A leader starts over on it.
//! - **Halts (FSM-2).** An entry that does not decode, that names an
//!   unknown kind without `ignore_unknown`, or whose archive is missing or
//!   damaged, halts the machine: it applies nothing more, answers each later
//!   write of this server with the reason, and keeps its last applied ID, so
//!   a restart halts again. It still snapshots its frozen state, since
//!   openraft stops on a failed build: once, then it hands back that pair. A
//!   snapshot install brings it back, replacing the whole state with the
//!   leader's past the entry that halted it; the reason it clears stays
//!   readable ([`Machine::cleared_halt`]). A panic in an apply, or while a
//!   snapshot is built, installed or read, halts it for good (raft hardening
//!   plan Q1): openraft hears of it late or never. The state it leaves is in
//!   no snapshot.
//! - **Snapshots.** A snapshot is the Nomad archive of
//!   [`snapshot::save`](crate::snapshot::save) and one record more, with what
//!   an entry can change and Nomad's records do not hold, so a server that
//!   starts from it, or gets it from its leader, has the whole state. One of
//!   an earlier build lacks that record (`FRESH`). It is kept in the snapshot
//!   directory as `<n>.snap` with openraft's metadata in `<n>.json`; `n`
//!   counts up from when the state was read, so an installed snapshot stays
//!   the newest while an older build ends after it. The two newest pairs are
//!   kept; one that cannot be deleted is left behind. Opening the machine
//!   removes leftovers of an interrupted write, and loads the newest pair
//!   that reads, falling back to the older one. A newer pair that does not
//!   read is no pair any more, but stays until the operator deletes it: its
//!   `.json` becomes `<n>.json.unreadable`. stderr names each pair that was
//!   passed over.

// openraft's storage traits are async; the state store is synchronous.
#![allow(clippy::unused_async_trait_impl)]

use std::collections::HashMap;
use std::ffi::OsString;
use std::fmt::Display;
use std::fs;
use std::hash::{BuildHasher, RandomState};
use std::io::{self, Cursor, Write as _};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll};

use kiyome_raft::openraft::storage::{RaftStateMachine, Snapshot, SnapshotMeta};
use kiyome_raft::openraft::{
    AnyError, BasicNode, EntryPayload, LogId, OptionalSend, RaftSnapshotBuilder, StorageError,
    StorageIOError, StoredMembership,
};
use ronin_fsm::archive::{self, Configuration};
use ronin_fsm::{ArchiveStateError, Limits, SnapshotMeta as ArchiveMeta};
use ronin_state::{Decoded, StateReader, StateStore};
use tokio::io::{AsyncRead, AsyncSeek, AsyncWrite, ReadBuf};
use tokio::sync::{oneshot, watch};

use super::entry::{ArchiveId, DecodeError, Entry, GROUP_KIND, RESTORE_KIND, decode};
use super::log::{GroupFile, stderr};
use super::restores::Archives;
use crate::commit::{self, Applied};
use crate::events::{self, EventBroker};
use crate::log::{LogError, RESTORE_PANICKED, install_restored, set_defaults};
use crate::runtime::blocking;
use crate::{LeaderHandle, Leadership};

kiyome_raft::openraft::declare_raft_types!(
    /// The Raft types of ronin's log.
    pub TypeConfig:
        D = Entry,
        R = (),
        SnapshotData = ArchiveBuf,
);

/// A snapshot archive in memory, as openraft reads and writes it. A write
/// that would take it past its cap fails, so a leader cannot make a
/// follower buffer more than the follower's [`Limits`] allow.
#[derive(Debug)]
pub struct ArchiveBuf {
    bytes: Cursor<Vec<u8>>,
    cap: u64,
}

impl From<Vec<u8>> for ArchiveBuf {
    /// The archive `bytes`, not capped.
    fn from(bytes: Vec<u8>) -> Self {
        Self {
            bytes: Cursor::new(bytes),
            cap: u64::MAX,
        }
    }
}

impl ArchiveBuf {
    /// The archive.
    #[must_use]
    pub fn get_ref(&self) -> &[u8] {
        self.bytes.get_ref()
    }

    /// The archive, taken out.
    #[must_use]
    pub fn into_inner(self) -> Vec<u8> {
        self.bytes.into_inner()
    }

    /// An empty buffer for an archive whose members fit `limits`.
    fn receiving(limits: Limits) -> Self {
        Self {
            bytes: Cursor::default(),
            cap: largest_archive(limits),
        }
    }
}

/// The most bytes of an archive whose members fit `limits`: their sizes,
/// plus 1/8192 of them for gzip's stored blocks and 64 KiB for tar headers
/// and padding.
pub(super) fn largest_archive(limits: Limits) -> u64 {
    let members = limits
        .state_bin
        .saturating_add(limits.small_member.saturating_mul(2));
    members
        .saturating_add(members / 8192)
        .saturating_add(64 * 1024)
}

impl AsyncRead for ArchiveBuf {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().bytes).poll_read(cx, buf)
    }
}

impl AsyncSeek for ArchiveBuf {
    fn start_seek(self: Pin<&mut Self>, position: io::SeekFrom) -> io::Result<()> {
        Pin::new(&mut self.get_mut().bytes).start_seek(position)
    }

    fn poll_complete(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<u64>> {
        Pin::new(&mut self.get_mut().bytes).poll_complete(cx)
    }
}

impl AsyncWrite for ArchiveBuf {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();
        let end = u64::try_from(buf.len())
            .ok()
            .and_then(|len| this.bytes.position().checked_add(len));
        if end.is_none_or(|end| end > this.cap) {
            return Poll::Ready(Err(io::Error::other(format!(
                "snapshot from leader exceeds {} bytes",
                this.cap
            ))));
        }
        Pin::new(&mut this.bytes).poll_write(cx, buf)
    }

    // In memory: nothing to flush or close.
    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

/// What the writer of a proposed entry gets: its state index and what it
/// changed, or why it was not applied.
pub type Outcome = Result<(u64, Applied), LogError>;

/// A snapshot's openraft metadata and archive.
type Pair = (SnapshotMeta<u64, BasicNode>, Vec<u8>);

/// How many snapshot pairs are kept.
const KEEP: usize = 2;

/// Where a snapshot of an earlier build, which lacks the autopilot
/// configuration, gets the default one: at the index every server's store
/// starts with ([`bootstrap`](crate::node_pools::bootstrap)). Each server
/// snapshots at an index of its own, and a check-and-set must find the same
/// one on all of them.
const FRESH: u64 = 1;

/// What the `.json` of a pair that did not read ends in from then on.
const UNREADABLE: &str = "json.unreadable";

/// The writers of this server waiting for their entries, by number.
#[derive(Debug, Clone)]
pub struct Waiters {
    next: Arc<AtomicU64>,
    waiting: Arc<Mutex<HashMap<u64, oneshot::Sender<Outcome>>>>,
}

impl Default for Waiters {
    /// Numbers start at a random point, so they do not meet those of an
    /// earlier run, whose entries a restart may apply again.
    fn default() -> Self {
        let start = RandomState::new().hash_one(0_u8);
        Self {
            next: Arc::new(AtomicU64::new(start)),
            waiting: Arc::default(),
        }
    }
}

impl Waiters {
    /// A fresh number to propose with, and where its outcome arrives.
    #[must_use]
    pub fn register(&self) -> (u64, oneshot::Receiver<Outcome>) {
        let seq = self.next.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        lock(&self.waiting).insert(seq, tx);
        (seq, rx)
    }

    /// Answers every waiting writer with `err`.
    pub fn fail_all(&self, err: &LogError) {
        for (_, tx) in lock(&self.waiting).drain() {
            // A writer that went away needs no answer.
            let _ = tx.send(Err(err.clone()));
        }
    }

    /// Takes the writer waiting under `seq` away.
    pub(crate) fn take(&self, seq: u64) -> Option<oneshot::Sender<Outcome>> {
        lock(&self.waiting).remove(&seq)
    }
}

pub(super) fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Why the machine could not load or keep a snapshot.
#[derive(Debug, thiserror::Error)]
pub enum MachineError {
    /// The snapshot directory.
    #[error("snapshot directory: {0}")]
    Io(#[from] io::Error),
    /// A snapshot's openraft metadata.
    #[error("snapshot metadata: {0}")]
    Meta(#[from] serde_json::Error),
    /// The archive, or the state in it.
    #[error(transparent)]
    Archive(#[from] ArchiveStateError),
    /// A snapshot ID that is not `<base>-<node>-<n>`.
    #[error("snapshot ID {0:?} names no base")]
    SnapshotId(String),
    /// An archive at an index its log index and base cannot reach.
    #[error("snapshot archive index {archive} is above log index {log} plus base {base}")]
    Ahead {
        /// The archive's index.
        archive: u64,
        /// The Raft log index it was sent under.
        log: u64,
        /// The base in its ID.
        base: u64,
    },
}

#[derive(Debug)]
struct Inner {
    store: StateStore,
    last_applied: Option<LogId<u64>>,
    last_membership: StoredMembership<u64, BasicNode>,
    base: u64,
    halt: Option<String>,
    /// It halted for a panic, which no install clears.
    panicked: bool,
    /// The halt the last snapshot install cleared.
    cleared: Option<String>,
    /// The number of the next snapshot pair.
    next_snapshot: u64,
}

/// The replicated state machine. Clones share it. See the module docs.
#[derive(Debug, Clone)]
pub struct Machine {
    inner: Arc<Mutex<Inner>>,
    reader: StateReader,
    /// Held while snapshot files are written, read or removed.
    files: Arc<Mutex<PathBuf>>,
    node: u64,
    waiters: Waiters,
    leader: LeaderHandle,
    leadership: watch::Receiver<Leadership>,
    events: Arc<EventBroker>,
    /// Follows the halt, for those that wait on it.
    halts: watch::Sender<Option<String>>,
    /// What a snapshot from the leader must fit.
    limits: Limits,
    /// Where an applied group entry goes; `None` ignores it.
    group: Option<GroupFile>,
    /// What an applied restore entry names; `None` halts on one.
    pub(super) archives: Option<Archives>,
}

/// Halts the machine when it is dropped by a panic: `what` panicked. Declared
/// before any lock is taken, so that its drop finds the machine unlocked.
struct HaltOnPanic<'a>(&'a Machine, &'static str);

impl Drop for HaltOnPanic<'_> {
    fn drop(&mut self) {
        let Self(machine, what) = self;
        if std::thread::panicking() {
            let mut inner = lock(&machine.inner);
            inner.panicked = true;
            let reason = || format!("raft: {what} panicked");
            inner.halt.get_or_insert_with(reason);
            machine.publish_halt(&inner);
        }
    }
}

impl Machine {
    /// The machine of Raft node `node` over `store`, keeping snapshots in
    /// `snapshot_dir`, from whose newest snapshot it starts.
    ///
    /// # Errors
    /// [`MachineError`] when the directory or its newest snapshot cannot be
    /// read.
    pub fn open(
        snapshot_dir: PathBuf,
        node: u64,
        store: StateStore,
        waiters: Waiters,
        leader: LeaderHandle,
        leadership: watch::Receiver<Leadership>,
        events: Arc<EventBroker>,
    ) -> Result<Self, MachineError> {
        fs::create_dir_all(&snapshot_dir)?;
        tidy(&snapshot_dir)?;
        // A pair a crash left visible, but not yet on disk, must not cover
        // a purge.
        fs::File::open(&snapshot_dir)?.sync_all()?;
        let pairs = pairs(&snapshot_dir)?;
        let machine = Self {
            reader: store.reader(),
            inner: Arc::new(Mutex::new(Inner {
                store,
                last_applied: None,
                last_membership: StoredMembership::default(),
                base: 0,
                halt: None,
                panicked: false,
                cleared: None,
                next_snapshot: 0,
            })),
            files: Arc::new(Mutex::new(snapshot_dir)),
            node,
            waiters,
            leader,
            leadership,
            events,
            halts: watch::Sender::new(None),
            limits: Limits::DEFAULT,
            group: None,
            archives: None,
        };
        let mut loaded = Ok(());
        let mut used = 0;
        let mut unread = Vec::new();
        for &n in pairs.iter().rev() {
            let pair = read_pair(&lock(&machine.files), n);
            // Its own pairs, kept within the limits it had: a lower limit
            // must not drop them.
            loaded = pair
                .and_then(|(meta, data)| machine.install(&meta, &data, Limits::DEFAULT).map(drop));
            match &loaded {
                Ok(()) => {
                    used = n;
                    break;
                }
                Err(e) => unread.push((n, e.to_string(), matches!(e, MachineError::Io(_)))),
            }
        }
        loaded?;
        // The newer pairs that do not read are renamed, so openraft is served
        // the loaded one. One that keeps its name is tried again at the next
        // open.
        for (n, why, may_pass) in unread {
            stderr(&format!(
                "raft: snapshot {n:020}.snap does not read: {why}; using {used:020}.snap"
            ));
            // A failing read may pass: that pair stays.
            if may_pass {
                continue;
            }
            let dir = lock(&machine.files);
            let _ = fs::rename(path(&dir, n, "json"), path(&dir, n, UNREADABLE));
        }
        // After the install: the pair it loaded is on disk already. Above
        // every archive, so none that did not read is overwritten.
        let last = numbers(&lock(&machine.files), ".snap")?.pop();
        lock(&machine.inner).next_snapshot = last.map_or(1, |n| n + 1);
        Ok(machine)
    }

    /// The machine, reading snapshots from the leader within `limits`
    /// instead of [`Limits::DEFAULT`].
    #[must_use]
    pub const fn with_limits(mut self, limits: Limits) -> Self {
        self.limits = limits;
        self
    }

    /// The machine, taking the Raft group ID of the first group entry it
    /// applies into `group` (raft safety plan Q1).
    #[must_use]
    pub(crate) fn with_group(mut self, group: GroupFile) -> Self {
        self.group = Some(group);
        self
    }

    /// The machine, restoring the archives in `server_dir`. A log opens them
    /// itself.
    ///
    /// # Errors
    /// When their directory cannot be created.
    pub fn with_archives(mut self, server_dir: &Path) -> io::Result<Self> {
        self.archives = Some(Archives::open(server_dir, self.limits)?);
        Ok(self)
    }

    /// The committed state.
    #[must_use]
    pub fn reader(&self) -> StateReader {
        self.reader.clone()
    }

    /// Why the machine halted, if it did.
    #[must_use]
    pub fn halted(&self) -> Option<String> {
        // Not from under the machine's lock, which a restore holds for as long
        // as the leader starts over: every writer asks.
        self.halts.borrow().clone()
    }

    /// Follows why the machine halted: `None` while it runs.
    #[must_use]
    pub fn halts(&self) -> watch::Receiver<Option<String>> {
        self.halts.subscribe()
    }

    /// Publishes the halt of `inner` to [`Machine::halts`].
    fn publish_halt(&self, inner: &Inner) {
        self.halts.send_if_modified(|h| {
            let changed = *h != inner.halt;
            h.clone_from(&inner.halt);
            changed
        });
    }

    /// What a Raft index is added to for its state index.
    #[must_use]
    pub fn base(&self) -> u64 {
        lock(&self.inner).base
    }

    /// The reason of the last halt a snapshot install cleared, for the
    /// leader to report.
    #[must_use]
    pub fn cleared_halt(&self) -> Option<String> {
        lock(&self.inner).cleared.clone()
    }

    /// The archive's index and state of the restore entry at Raft index
    /// `index` with `payload`, decoded without the machine's lock on a
    /// blocking thread; or why there is none.
    async fn restored(&self, index: u64, payload: &[u8]) -> Result<(u64, Decoded), String> {
        let id: ArchiveId =
            kiyome_codec::from_slice(payload).map_err(|e| DecodeError::from(e).to_string())?;
        let archives = self
            .archives
            .clone()
            .ok_or("this server keeps no archives")?;
        archives.name(index, id);
        let path = archives.path(&id.sha256);
        let damaged = archives.damaged(&id.sha256);
        let taken = tokio::task::spawn_blocking(move || {
            archives.take(&id).map_err(|e| {
                if damaged.exists() {
                    let damaged = damaged.display();
                    format!("{e} (a damaged file of it is kept as {damaged})")
                } else {
                    e.to_string()
                }
            })
        })
        .await;
        let why = match taken {
            Ok(Ok(state)) => return Ok(state),
            Ok(Err(e)) => format!(
                "{e}; in a group, copy this file from another server, or delete this server's \
                 data and let it join again"
            ),
            Err(_) => RESTORE_PANICKED.into(),
        };
        Err(format!("restoring {}: {why}", path.display()))
    }

    /// Applies the restore entry at Raft index `index`, whose state is
    /// `restored` (module docs); not on a halted machine.
    fn apply_restore(
        &self,
        inner: &mut Inner,
        index: u64,
        restored: Result<(u64, Decoded), String>,
    ) -> Outcome {
        let (archived, decoded) = restored.map_err(|e| halt(inner, index, e))?;
        let above = index.checked_add(inner.base).zip(archived.checked_add(1));
        let Some(state_index) = above.map(|(log, archive)| log.max(archive)) else {
            return Err(halt(inner, index, "its state index is out of range"));
        };
        // Freeing the state before it takes long, too.
        let installed = blocking(|| install_restored(&mut inner.store, state_index, decoded));
        let state = installed.map_err(|e| halt(inner, index, e))?;
        inner.base = state_index - index;
        blocking(|| {
            self.leader.with(|leader| {
                if leader.is_leader() {
                    leader.establish(&state);
                }
            });
        });
        Ok((state_index, Applied::default()))
    }

    /// Applies one committed entry (module docs); `restored` is what
    /// [`Machine::restored`] gave for a restore entry, unless the machine
    /// halted.
    fn apply_one(
        &self,
        inner: &mut Inner,
        entry: kiyome_raft::openraft::Entry<TypeConfig>,
        restored: Option<Result<(u64, Decoded), String>>,
    ) {
        let log_id = entry.log_id;
        let outcome = match entry.payload {
            EntryPayload::Normal(e) if e.kind == GROUP_KIND => {
                if let Some(group) = &self.group {
                    group.adopt(&e.payload);
                }
                None
            }
            EntryPayload::Normal(e) => {
                let outcome = match restored {
                    // A build can have panicked while it was decoded.
                    Some(r) if inner.halt.is_none() => {
                        Some(self.apply_restore(inner, log_id.index, r))
                    }
                    _ => self.apply_write(inner, log_id.index, &e),
                };
                Some((e.proposer, outcome))
            }
            EntryPayload::Membership(m) if inner.halt.is_none() => {
                inner.last_membership = StoredMembership::new(Some(log_id), m);
                None
            }
            _ => None,
        };
        if inner.halt.is_none() {
            inner.last_applied = Some(log_id);
        }
        if let Some((Some(p), outcome)) = outcome
            && p.node == self.node
            && let Some(tx) = self.waiters.take(p.seq)
            && let Some(outcome) = outcome
        {
            // A writer that went away needs no answer.
            let _ = tx.send(outcome);
        }
    }

    /// Applies the write of `entry` at Raft index `index`; `None` for an
    /// entry skipped (FSM-2).
    fn apply_write(&self, inner: &mut Inner, index: u64, entry: &Entry) -> Option<Outcome> {
        if let Some(reason) = &inner.halt {
            return Some(Err(LogError::Halted(reason.clone())));
        }
        let write = match decode(entry) {
            Ok(write) => write?,
            Err(e) => return Some(Err(halt(inner, index, e))),
        };
        let Some(state_index) = index.checked_add(inner.base) else {
            return Some(Err(halt(inner, index, "its state index is out of range")));
        };
        let mut txn = match inner.store.txn(state_index) {
            Ok(txn) => txn,
            Err(e) => return Some(Err(halt(inner, index, e))),
        };
        let tag = events::tag(&write);
        let outcome = commit::apply(&mut txn, write, entry.now)
            .map(|applied| {
                let changes = txn.changes();
                let state = txn.commit();
                // After the commit, under the machine's lock, so frames come
                // out in index order (as in `LocalLog`).
                self.events
                    .publish(events::frames(&tag, state_index, &changes));
                if self.leadership.borrow().is_some() {
                    self.leader.with(|leader| {
                        commit::report(leader, &applied, state_index);
                        leader.state_committed(&state);
                    });
                }
                (state_index, applied)
            })
            .map_err(LogError::from);
        Some(outcome)
    }

    /// Replaces the state with the archive `data` that `meta` describes,
    /// at the archive's index, and clears a halt; returns the number to
    /// keep it under. The archive is read within `limits`. A refused
    /// snapshot changes nothing.
    fn install(
        &self,
        meta: &SnapshotMeta<u64, BasicNode>,
        data: &[u8],
        limits: Limits,
    ) -> Result<u64, MachineError> {
        let base = base_of(&meta.snapshot_id)
            .ok_or_else(|| MachineError::SnapshotId(meta.snapshot_id.clone()))?;
        let archive =
            archive::read_archive_with_limits(data, limits).map_err(ArchiveStateError::from)?;
        let mut decoded =
            StateStore::decode_snapshot(&archive.state_bin).map_err(ArchiveStateError::from)?;
        if !decoded.is_whole() {
            set_defaults(&mut decoded, FRESH);
        }
        let (index, log) = (
            archive.meta.index,
            meta.last_log_id.map_or(0, |id| id.index),
        );
        let Some(reach) = log.checked_add(base) else {
            return Err(MachineError::SnapshotId(meta.snapshot_id.clone()));
        };
        if index > reach {
            return Err(MachineError::Ahead {
                archive: index,
                log,
                base,
            });
        }
        let mut inner = lock(&self.inner);
        // Index 0: nothing was written yet; the store refuses it.
        if index > 0 {
            inner
                .store
                .install(index, decoded)
                .map_err(ArchiveStateError::from)?;
        }
        inner.last_applied = meta.last_log_id;
        inner.last_membership = meta.last_membership.clone();
        inner.base = base;
        if !inner.panicked
            && let Some(reason) = inner.halt.take()
        {
            inner.cleared = Some(reason);
        }
        self.publish_halt(&inner);
        let n = next_snapshot(&mut inner);
        drop(inner);
        // Its entry may be covered, and is never applied then. Not under the
        // machine's lock: freeing a state takes long.
        if let Some(archives) = &self.archives {
            drop(archives.unstage());
            drop(archives.applied(log));
        }
        Ok(n)
    }

    /// Writes the snapshot pair `n`, then removes all but the newest pairs.
    /// Once the pair is stored, a failed removal is only reported.
    fn persist(
        &self,
        n: u64,
        meta: &SnapshotMeta<u64, BasicNode>,
        data: &[u8],
    ) -> Result<(), MachineError> {
        let dir = lock(&self.files);
        write_atomic(&dir, &path(&dir, n, "snap"), data)?;
        write_atomic(&dir, &path(&dir, n, "json"), &serde_json::to_vec(meta)?)?;
        if let Err(e) = remove_old(&dir) {
            let _ = writeln!(
                io::stderr().lock(),
                "raft: cannot remove an old snapshot: {e}"
            );
        }
        Ok(())
    }

    /// The newest snapshot pair on disk.
    fn newest(&self) -> Result<Option<Pair>, MachineError> {
        let dir = lock(&self.files);
        pairs(&dir)?.pop().map(|n| read_pair(&dir, n)).transpose()
    }
}

/// The snapshot pair `n` in `dir`.
fn read_pair(dir: &Path, n: u64) -> Result<Pair, MachineError> {
    let meta = serde_json::from_slice(&fs::read(path(dir, n, "json"))?)?;
    Ok((meta, fs::read(path(dir, n, "snap"))?))
}

/// The base in a snapshot ID `<base>-<node>-<n>`.
fn base_of(id: &str) -> Option<u64> {
    let mut parts = id.split('-').map(str::parse::<u64>);
    let base = parts.next()?.ok()?;
    let rest: Vec<_> = parts.collect();
    (rest.len() == 2 && rest.iter().all(Result::is_ok)).then_some(base)
}

/// Halts the machine at Raft index `index` for `e`; the error to answer.
fn halt(inner: &mut Inner, index: u64, e: impl Display) -> LogError {
    let reason = format!("log entry {index}: {e}");
    inner.halt = Some(reason.clone());
    LogError::Halted(reason)
}

fn next_snapshot(inner: &mut Inner) -> u64 {
    let n = inner.next_snapshot;
    inner.next_snapshot += 1;
    n
}

fn path(dir: &Path, n: u64, ext: &str) -> PathBuf {
    dir.join(format!("{n:020}.{ext}"))
}

/// The numbers of the snapshot pairs in `dir`, oldest first. A pair is
/// complete once its `.json` is there, which is written last.
pub(super) fn pairs(dir: &Path) -> io::Result<Vec<u64>> {
    numbers(dir, ".json")
}

/// The numbers of the pairs in `dir` that did not read ([`UNREADABLE`]).
pub(super) fn unread(dir: &Path) -> io::Result<Vec<u64>> {
    numbers(dir, &format!(".{UNREADABLE}"))
}

/// The numbers `n` of the files `<n><suffix>` in `dir`, lowest first.
fn numbers(dir: &Path, suffix: &str) -> io::Result<Vec<u64>> {
    let mut found = Vec::new();
    for e in fs::read_dir(dir)? {
        let name = e?.file_name();
        let n = name.to_str().and_then(|n| n.strip_suffix(suffix));
        if let Some(n) = n.and_then(|n| n.parse().ok()) {
            found.push(n);
        }
    }
    found.sort_unstable();
    Ok(found)
}

/// Removes all but the newest pairs in `dir`.
fn remove_old(dir: &Path) -> io::Result<()> {
    for old in pairs(dir)?.iter().rev().skip(KEEP) {
        fs::remove_file(path(dir, *old, "json"))?;
        fs::remove_file(path(dir, *old, "snap"))?;
    }
    Ok(())
}

/// Removes what an interrupted write or removal left in `dir`: temporary
/// files, and either file of a pair without the other. A pair that did not
/// read stays ([`UNREADABLE`]).
fn tidy(dir: &Path) -> io::Result<()> {
    let names: Vec<String> = fs::read_dir(dir)?
        .filter_map(|e| e.ok()?.file_name().into_string().ok())
        .collect();
    for name in &names {
        let stray = match name.rsplit_once('.') {
            Some((_, "tmp")) => true,
            Some((n, "snap")) => ["json", UNREADABLE]
                .iter()
                .all(|ext| !names.contains(&format!("{n}.{ext}"))),
            Some((n, "json")) => !names.contains(&format!("{n}.snap")),
            _ => false,
        };
        if stray {
            fs::remove_file(dir.join(name))?;
        }
    }
    Ok(())
}

/// Writes `data` to `to` in `dir` through its own synced temporary file and
/// a rename, and syncs `dir`.
///
/// # Errors
/// When any of these steps fails; `to` then holds its old or its new content.
pub fn write_atomic(dir: &Path, to: &Path, data: &[u8]) -> io::Result<()> {
    let mut tmp = OsString::from(to);
    tmp.push(".tmp");
    let mut file = fs::File::create(&tmp)?;
    file.write_all(data)?;
    file.sync_all()?;
    fs::rename(&tmp, to)?;
    fs::File::open(dir)?.sync_all()
}

fn write_error(e: &MachineError) -> StorageError<u64> {
    StorageIOError::write_snapshot(None, AnyError::new(e)).into()
}

fn read_error(e: &MachineError) -> StorageError<u64> {
    StorageIOError::read_snapshot(None, AnyError::new(e)).into()
}

impl RaftSnapshotBuilder<TypeConfig> for Machine {
    async fn build_snapshot(&mut self) -> Result<Snapshot<TypeConfig>, StorageError<u64>> {
        let _halts = HaltOnPanic(self, "the snapshot build");
        // Halted, the state is frozen: a pair of it is handed back, not
        // built again on every commit (module docs). Checked again after
        // the read, which an install may pass.
        let frozen = |meta: &SnapshotMeta<u64, BasicNode>| {
            let inner = lock(&self.inner);
            (inner.halt.is_some(), inner.last_applied) == (true, meta.last_log_id)
        };
        if lock(&self.inner).halt.is_some()
            && let Ok(Some((meta, data))) = blocking(|| self.newest())
            && frozen(&meta)
        {
            return Ok(Snapshot {
                meta,
                snapshot: Box::new(ArchiveBuf::from(data)),
            });
        }
        let (state, meta, n) = {
            let mut inner = lock(&self.inner);
            // It may have waited for an apply that panicked: the store can be
            // past `last_applied`, and no server could start from such a pair.
            if self.inner.is_poisoned() {
                let why = AnyError::error("a panic left the state half applied");
                return Err(StorageIOError::write_snapshot(None, why).into());
            }
            let n = next_snapshot(&mut inner);
            let meta = SnapshotMeta {
                last_log_id: inner.last_applied,
                last_membership: inner.last_membership.clone(),
                snapshot_id: format!("{}-{}-{n}", inner.base, self.node),
            };
            (inner.store.snapshot(), meta, n)
        };
        let index = state.index();
        let term = meta.last_log_id.map_or(0, |id| id.leader_id.term);
        let archive_meta = ArchiveMeta::new(term, index, 0, Configuration::default(), 0);
        // Raft needs a thread to send its heartbeats meanwhile.
        let data = blocking(|| {
            let data = crate::snapshot::save_raft(&state, &archive_meta)?;
            self.persist(n, &meta, &data).map(|()| data)
        });
        let data = data.map_err(|e| write_error(&e))?;
        Ok(Snapshot {
            meta,
            snapshot: Box::new(ArchiveBuf::from(data)),
        })
    }
}

impl RaftStateMachine<TypeConfig> for Machine {
    type SnapshotBuilder = Self;

    async fn applied_state(
        &mut self,
    ) -> Result<(Option<LogId<u64>>, StoredMembership<u64, BasicNode>), StorageError<u64>> {
        let inner = lock(&self.inner);
        Ok((inner.last_applied, inner.last_membership.clone()))
    }

    async fn apply<I>(&mut self, entries: I) -> Result<Vec<()>, StorageError<u64>>
    where
        I: IntoIterator<Item = kiyome_raft::openraft::Entry<TypeConfig>> + OptionalSend,
        I::IntoIter: OptionalSend,
    {
        let _halts = HaltOnPanic(self, "the apply");
        let mut applied = Vec::new();
        for entry in entries {
            let restored = match &entry.payload {
                // A halted machine applies none, so it decodes none.
                EntryPayload::Normal(e) if e.kind == RESTORE_KIND && self.halted().is_none() => {
                    Some(self.restored(entry.log_id.index, &e.payload).await)
                }
                _ => None,
            };
            let index = entry.log_id.index;
            {
                // Per entry: decoding a restore must not hold it.
                let mut inner = lock(&self.inner);
                self.apply_one(&mut inner, entry, restored);
                self.publish_halt(&inner);
            }
            // Nor freeing the state of one that is not applied.
            if let Some(archives) = &self.archives {
                drop(archives.applied(index));
            }
            applied.push(());
        }
        Ok(applied)
    }

    async fn get_snapshot_builder(&mut self) -> Self::SnapshotBuilder {
        self.clone()
    }

    async fn begin_receiving_snapshot(&mut self) -> Result<Box<ArchiveBuf>, StorageError<u64>> {
        Ok(Box::new(ArchiveBuf::receiving(self.limits)))
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMeta<u64, BasicNode>,
        snapshot: Box<ArchiveBuf>,
    ) -> Result<(), StorageError<u64>> {
        let _halts = HaltOnPanic(self, "the snapshot install");
        let data = snapshot.into_inner();
        // As in `build_snapshot`: each may take long.
        let installed = blocking(|| self.install(meta, &data, self.limits));
        let n = installed.map_err(|e| read_error(&e))?;
        // Entries this server proposed may be in the snapshot or gone: their
        // writers learn no outcome here.
        self.waiters.fail_all(&LogError::NotLeader(String::new()));
        blocking(|| self.persist(n, meta, &data)).map_err(|e| write_error(&e))
    }

    async fn get_current_snapshot(
        &mut self,
    ) -> Result<Option<Snapshot<TypeConfig>>, StorageError<u64>> {
        let _halts = HaltOnPanic(self, "the snapshot read");
        let newest = blocking(|| self.newest()).map_err(|e| read_error(&e))?;
        Ok(newest.map(|(meta, data)| Snapshot {
            meta,
            snapshot: Box::new(ArchiveBuf::from(data)),
        }))
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)] // test-only

    use kiyome_core::Env;
    use kiyome_raft::openraft::CommittedLeaderId;
    use kiyome_testkit::{FakeClock, SeededRng, SeqIdGen};

    use super::*;
    use crate::events::BUFFER_FRAMES;
    use crate::{Leader, LeaderConfig};

    /// The machine of node 1 with an empty state over `snapshots`.
    fn machine(snapshots: PathBuf) -> Machine {
        let clock = Arc::new(FakeClock::new(jiff::Timestamp::UNIX_EPOCH));
        let env = Env::new(
            clock.clone(),
            Arc::new(SeededRng::new(1)),
            Arc::new(SeqIdGen::default()),
        );
        Machine::open(
            snapshots,
            1,
            StateStore::new(),
            Waiters::default(),
            LeaderHandle::new(Leader::new(LeaderConfig::default(), &env), clock),
            watch::channel(None).1,
            Arc::new(EventBroker::new(BUFFER_FRAMES)),
        )
        .unwrap()
    }

    fn build(mut machine: Machine) -> Snapshot<TypeConfig> {
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        rt.block_on(machine.build_snapshot()).unwrap()
    }

    /// What the archive of an empty state is installed as.
    fn newer() -> SnapshotMeta<u64, BasicNode> {
        SnapshotMeta {
            last_log_id: Some(LogId::new(CommittedLeaderId::new(1, 9), 5)),
            last_membership: StoredMembership::default(),
            snapshot_id: "0-9-1".into(),
        }
    }

    // req: SNAP-001 (raft restore Q4: a state decoded for an entry that an
    // installed snapshot may cover does not stay in memory)
    #[test]
    fn an_install_drops_a_staged_state() {
        let dir = tempfile::tempdir().unwrap();
        let machine = machine(dir.path().join("snapshots"));
        let machine = machine.with_archives(dir.path()).unwrap();
        let archive = build(machine.clone()).snapshot.into_inner();
        let archives = machine.archives.clone().unwrap();
        let hold = || archives.hold(Box::new(Cursor::new(archive.clone())));
        let id = hold().unwrap();
        let file = archives.path(&id.sha256);
        fs::remove_file(&file).unwrap();
        archives.take(&id).expect("it is staged");

        hold().unwrap();
        let limits = Limits::DEFAULT;
        machine.install(&newer(), &archive, limits).unwrap();
        fs::remove_file(&file).unwrap();
        assert!(archives.take(&id).is_err());

        // One that arrives later for an entry the snapshot covers.
        archives.fetch(&id, Some(5), archive.as_slice()).unwrap();
        fs::remove_file(&file).unwrap();
        assert!(archives.take(&id).is_err());
    }

    // req: SNAP-001 (raft restore Q4: a state decoded for an entry does not
    // stay in memory when another leader's entry is applied in its place)
    #[tokio::test]
    async fn another_entry_in_its_place_drops_a_staged_state() {
        let dir = tempfile::tempdir().unwrap();
        let machine = machine(dir.path().join("snapshots"));
        let mut machine = machine.with_archives(dir.path()).unwrap();
        let snapshot = machine.build_snapshot().await.unwrap();
        let archive = snapshot.snapshot.into_inner();
        let archives = machine.archives.clone().unwrap();
        let id = archives
            .hold(Box::new(Cursor::new(archive.clone())))
            .unwrap();
        archives.fetch(&id, Some(1), archive.as_slice()).unwrap();
        fs::remove_file(archives.path(&id.sha256)).unwrap();
        let blank = kiyome_raft::openraft::Entry {
            log_id: LogId::new(CommittedLeaderId::new(1, 9), 1),
            payload: EntryPayload::Blank,
        };
        machine.apply([blank]).await.unwrap();
        assert!(archives.take(&id).is_err());
    }

    // req: RFT-003 (raft safety Q11: a build that began before an install and
    // is stored after it does not replace the installed, newer snapshot)
    #[test]
    fn an_older_build_does_not_replace_a_newer_install() {
        let dir = tempfile::tempdir().unwrap();
        let machine = machine(dir.path().to_path_buf());
        let archive = build(machine.clone()).snapshot.into_inner();
        let newer = newer();

        // The build waits for the files with its state and number taken.
        let files = lock(&machine.files);
        let started = lock(&machine.inner).next_snapshot;
        let older = std::thread::spawn({
            let machine = machine.clone();
            move || build(machine)
        });
        while lock(&machine.inner).next_snapshot == started {
            std::thread::yield_now();
        }
        let n = machine.install(&newer, &archive, Limits::DEFAULT).unwrap();
        fs::write(path(&files, n, "snap"), &archive).unwrap();
        fs::write(path(&files, n, "json"), serde_json::to_vec(&newer).unwrap()).unwrap();
        drop(files);
        assert_eq!(older.join().unwrap().meta.last_log_id, None);
        assert_eq!(pairs(dir.path()).unwrap(), [n - 1, n], "both are stored");
        assert_eq!(machine.newest().unwrap().unwrap().0, newer);
    }
}
