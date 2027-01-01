//! The log writes go through (spec 05 §2; jobs HTTP API plan Q31).
//!
//! [`Log`] is what the API and the leader write through. The agent's log
//! is the Raft log ([`RaftLog`](crate::raft::RaftLog)). [`LocalLog`] is the
//! in-memory log tests build cheaply: it owns the state store, applies each
//! write with [`commit::apply`] at the state's index + 1, one at a time, and
//! reports it to the leader with [`commit::report`] before the next write,
//! so the leader sees commits in index order. It plays the roles the
//! runtime gives the Raft writer (taking the leader's outbox,
//! [`LocalLog::run_outbox`]) and the state machine (reporting commits);
//! both logs apply through the same functions.
//!
//! A write whose apply fails is not committed. The log halts (plan Q31,
//! FSM-2) when a write from the leader's outbox fails, or when a server
//! task it serves ends while the server is not stopping
//! ([`LocalLog::halt_when_done`]): every later write is refused with the
//! first reason, and the agent exits.
//!
//! [`LocalLog`] publishes each commit's [`events::frames`] to its
//! [`EventBroker`] after the commit, under the store's lock, so frames come
//! out in index order and a subscriber that reads the state on receipt sees
//! the write (API-007).

use std::fmt::Debug;
use std::io::Read;
use std::sync::{Arc, Mutex, PoisonError};

use kiyome_core::{Clock, IdGen};
use ronin_fsm::Limits;
use ronin_rpc::ArchiveId;
use ronin_state::{Decoded, Snapshot, SnapshotError, StateReader, StateStore};
use ronin_structs::autopilot::AutopilotConfig;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::LeaderHandle;
use crate::commit::{self, Applied, CommitError, Write};
use crate::events::{self, BUFFER_BYTES, BUFFER_FRAMES, EventBroker};
use crate::raft::log::MAX_ENTRY;
use crate::snapshot::RestoreError;
use crate::worker::BoxFuture;

/// Why a write was not committed.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum LogError {
    /// The log takes no writes (a read-only log, or a halted one).
    #[error("the log halted: {0}")]
    Halted(String),
    /// This write failed.
    #[error("the write failed: {0}")]
    Commit(#[from] CommitError),
    /// The Raft log takes no entry of this write's size, in bytes.
    #[error("the write is too large for the Raft log ({0} bytes, at most {MAX_ENTRY})")]
    TooLarge(usize),
    /// This server does not lead; the leader's address, or `""`.
    #[error("this server does not lead (leader {0:?})")]
    NotLeader(String),
}

/// Where writes go.
pub trait Log: Send + Sync + Debug {
    /// Commits `write`; returns its index and what it changed.
    fn write(&self, write: Write) -> BoxFuture<'_, Result<(u64, Applied), LogError>>;
    /// The committed state.
    fn reader(&self) -> StateReader;
    /// Replaces the state with the snapshot archive `archive` reads, a
    /// blocking reader; returns the restore's index (plan Q101). A log that
    /// takes no snapshots refuses.
    fn restore(&self, archive: Box<dyn Read + Send>) -> BoxFuture<'_, Result<u64, RestoreError>> {
        drop(archive);
        Box::pin(async { Err(LogError::Halted(NO_SNAPSHOTS.into()).into()) })
    }

    /// Reads, checks and keeps the snapshot archive `archive` reads, a blocking
    /// reader, for a restore that another server commits. Changes nothing in
    /// the state. A log that takes no snapshots refuses.
    fn hold(
        &self,
        archive: Box<dyn Read + Send>,
    ) -> BoxFuture<'_, Result<ArchiveId, RestoreError>> {
        drop(archive);
        Box::pin(async { Err(LogError::Halted(NO_SNAPSHOTS.into()).into()) })
    }

    /// The broker its commits' events go to; `None`: it publishes none.
    fn events(&self) -> Option<Arc<EventBroker>> {
        None
    }
}

/// Why a restore failed when its decoding task panicked.
pub const RESTORE_PANICKED: &str = "the snapshot decoding panicked";

/// Why a log without a store refuses a restore.
pub const NO_SNAPSHOTS: &str = "this log takes no snapshots";

/// The in-memory log of tests. See the module docs.
#[derive(Debug)]
pub struct LocalLog {
    store: Mutex<StateStore>,
    reader: StateReader,
    handle: LeaderHandle,
    clock: Arc<dyn Clock>,
    ids: Arc<dyn IdGen>,
    halt: watch::Sender<Option<String>>,
    events: Arc<EventBroker>,
    limits: Limits,
    /// Held by the restore that runs (restore hardening R1).
    restoring: Arc<tokio::sync::Mutex<()>>,
}

impl LocalLog {
    /// A log over `store`, reporting to the leader of `handle`, stamping
    /// times from `clock`, with evaluation IDs from `ids`.
    #[must_use]
    pub fn new(
        store: StateStore,
        handle: LeaderHandle,
        clock: Arc<dyn Clock>,
        ids: Arc<dyn IdGen>,
    ) -> Self {
        Self {
            reader: store.reader(),
            store: Mutex::new(store),
            handle,
            clock,
            ids,
            halt: watch::Sender::new(None),
            events: Arc::new(EventBroker::new(BUFFER_FRAMES, BUFFER_BYTES)),
            limits: Limits::DEFAULT,
            restoring: Arc::default(),
        }
    }

    /// The log, reading restored archives within `limits` instead of
    /// [`Limits::DEFAULT`].
    #[must_use]
    pub const fn with_restore_limits(mut self, limits: Limits) -> Self {
        self.limits = limits;
        self
    }

    /// Closes its event broker: every open event stream ends, and later
    /// ones end at once (Q114: the agent's stop). Commits go on.
    pub fn close_events(&self) {
        self.events.close();
    }

    /// Halts the log for `reason`; the first reason stays.
    pub fn halt(&self, reason: impl Into<String>) {
        halt(&self.halt, reason.into());
    }

    /// Completes with the reason once the log halts.
    pub async fn halted(&self) -> String {
        halted(&self.halt).await
    }

    /// Waits for `task`, the server task `what`; if it ends while `stop`
    /// is not cancelled, the log halts.
    pub async fn halt_when_done<T: Send + 'static>(
        self: Arc<Self>,
        what: &'static str,
        task: JoinHandle<T>,
        stop: CancellationToken,
    ) {
        halt_when_done(&self.halt, what, task, stop).await;
    }

    /// Applies, commits and reports `write` (module docs).
    fn commit(&self, write: Write) -> Result<(u64, Applied), LogError> {
        let mut store = self.store.lock().unwrap_or_else(PoisonError::into_inner);
        self.commit_locked(&mut store, write)
    }

    /// [`LocalLog::commit`] with the store already locked.
    fn commit_locked(
        &self,
        store: &mut StateStore,
        write: Write,
    ) -> Result<(u64, Applied), LogError> {
        if let Some(reason) = self.halt.borrow().clone() {
            return Err(LogError::Halted(reason));
        }
        let now = i64::try_from(self.clock.now().as_nanosecond()).unwrap_or(i64::MAX);
        let mut txn = store.next_txn();
        let index = txn.index();
        let tag = events::tag(&write);
        commit::apply(&mut txn, write, now)
            .map(|applied| {
                let changes = txn.changes();
                let state = txn.commit();
                // After the commit, under the store's lock (module docs).
                self.events.publish(events::frames(&tag, index, &changes));
                self.handle.with(|leader| {
                    commit::report(leader, &applied, index);
                    // Deployments and drains move on what the commit
                    // changed (H11 Task 49, H12 Q76).
                    leader.state_committed(&state);
                });
                (index, applied)
            })
            .map_err(LogError::from)
    }

    /// Takes the leader's writes and commits them until `stop` is
    /// cancelled or the log halts; a write that fails halts it.
    ///
    /// # Errors
    /// [`LogError::Halted`] once the log halted, or the write that failed.
    pub async fn run_outbox(self: Arc<Self>, stop: CancellationToken) -> Result<(), LogError> {
        loop {
            let (outbox, generation) = tokio::select! {
                () = stop.cancelled() => return Ok(()),
                reason = self.halted() => return Err(LogError::Halted(reason)),
                taken = self.handle.next_outbox_of_generation() => taken,
            };
            // Under the store's lock, so no restore comes between: a batch
            // taken before the leader started over (a restore's establish)
            // is dropped, its tickets already resolved (final review of
            // H16).
            let mut store = self.store.lock().unwrap_or_else(PoisonError::into_inner);
            let current = self.handle.read(crate::Leader::generation) == generation;
            let writes = commit::writes_of(outbox, &*self.ids);
            for write in writes.into_iter().filter(|_| current) {
                let Some(write) = self.handle.still_due(write) else {
                    continue;
                };
                self.commit_locked(&mut store, write)
                    .inspect_err(|e| self.halt(e.to_string()))?;
            }
        }
    }
}

/// Halts the log of `halt` for `reason`; the first reason stays.
pub(crate) fn halt(halt: &watch::Sender<Option<String>>, reason: String) {
    halt.send_if_modified(|halted| {
        let first = halted.is_none();
        if first {
            *halted = Some(reason);
        }
        first
    });
}

/// Waits for `task`, the server task `what`; if it ends while `stop` is not
/// cancelled, the log of `halt` halts.
pub(crate) async fn halt_when_done<T: Send + 'static>(
    halt_of: &watch::Sender<Option<String>>,
    what: &'static str,
    task: JoinHandle<T>,
    stop: CancellationToken,
) {
    let ended = task.await;
    if !stop.is_cancelled() {
        halt(
            halt_of,
            match ended {
                Ok(_) => format!("{what} ended"),
                Err(_) => format!("{what} panicked"),
            },
        );
    }
}

/// Completes with the reason once the log of `halt` halts.
pub(crate) async fn halted(halt: &watch::Sender<Option<String>>) -> String {
    let mut halted = halt.subscribe();
    loop {
        if let Some(reason) = halted.borrow_and_update().clone() {
            return reason;
        }
        // The sender lives as long as the log, which the caller holds.
        let _ = halted.changed().await;
    }
}

/// Reads `archive` within `limits` and decodes its state on a blocking
/// thread, which holds `turn` even if the caller goes away; the archive's
/// index and the state.
async fn decode_archive<T: Send + 'static>(
    archive: Box<dyn Read + Send>,
    limits: Limits,
    turn: T,
) -> Result<(u64, Decoded, T), RestoreError> {
    tokio::task::spawn_blocking(move || {
        let archive = ronin_fsm::archive::read_archive_with_limits(archive, limits)
            .map_err(ronin_fsm::ArchiveStateError::from)?;
        let decoded = StateStore::decode_snapshot(&archive.state_bin)
            .map_err(ronin_fsm::ArchiveStateError::from)?;
        Ok::<_, RestoreError>((archive.meta.index, decoded, turn))
    })
    .await
    .map_err(|_| LogError::Halted(RESTORE_PANICKED.into()))?
}

/// Gives `decoded` the configurations it lacks, as written at `index` (plan
/// Q101): the scheduler configuration when it has none, and the autopilot
/// configuration.
pub(crate) fn set_defaults(decoded: &mut Decoded, index: u64) {
    let scheduler = ronin_scheduler::select::nomad_defaults();
    decoded.set_missing_configs(index, scheduler, AutopilotConfig::default());
}

/// Installs the restored state `decoded` in `store` at `index`, with what the
/// snapshot lacks at the same index ([`set_defaults`]): the autopilot
/// configuration unless it is a Raft snapshot's file.
///
/// The signing key is the one of the file, which only a Raft snapshot's has:
/// its nodes come with it, and their clients hold identities signed with it.
/// Without one in the file the store keeps its own (ADR-0018). So a log from
/// before the key, which has none, gives the same state as it always did.
///
/// This is for restores alone: a snapshot that a server loads at its start, or
/// gets from its leader, is installed as it is.
///
/// These defaults are part of what a restore's Raft entry means: a build that
/// changes them applies the same entry to another state than the servers
/// before it. That needs a new entry kind.
pub(crate) fn install_restored(
    store: &mut StateStore,
    index: u64,
    mut decoded: Decoded,
) -> Result<Snapshot, SnapshotError> {
    set_defaults(&mut decoded, index);
    decoded.set_missing_signing_key(store.snapshot().signing_key());
    store.install(index, decoded)
}

impl Log for LocalLog {
    fn write(&self, write: Write) -> BoxFuture<'_, Result<(u64, Applied), LogError>> {
        Box::pin(async move { self.commit(write) })
    }

    /// One restore at a time (restore hardening R1): a later one waits.
    /// Reads the archive within the log's limits and decodes it on a
    /// blocking thread, off the store's lock (H16 review minor); that thread
    /// holds the turn even if the caller goes away. Then, under the lock:
    /// installs the state at the index above both the log's and the
    /// snapshot's (the tables keep the snapshot's indexes), with the
    /// configurations the snapshot lacks (plan Q101), and lets the leader
    /// start over on it. A failure changes nothing.
    fn restore(&self, archive: Box<dyn Read + Send>) -> BoxFuture<'_, Result<u64, RestoreError>> {
        Box::pin(async move {
            let turn = Arc::clone(&self.restoring).lock_owned().await;
            let (meta_index, decoded, _turn) = decode_archive(archive, self.limits, turn).await?;
            let mut store = self.store.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(reason) = self.halt.borrow().clone() {
                return Err(LogError::Halted(reason).into());
            }
            let index = store.reader().snapshot().index().max(meta_index) + 1;
            let state = install_restored(&mut store, index, decoded)
                .map_err(ronin_fsm::ArchiveStateError::from)?;
            self.handle.with(|leader| {
                if leader.is_leader() {
                    leader.establish(&state);
                }
            });
            Ok(index)
        })
    }

    fn reader(&self) -> StateReader {
        self.reader.clone()
    }

    fn events(&self) -> Option<Arc<EventBroker>> {
        Some(Arc::clone(&self.events))
    }
}
