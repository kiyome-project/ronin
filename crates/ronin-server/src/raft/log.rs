//! The [`Log`] of a server in a Raft group (spec 05 §1, §2; RFT-001,
//! RFT-003).
//!
//! [`RaftLog`] proposes each write as an [`Entry`] stamped with this
//! server's time. openraft keeps the log in a [`RedbLogStore`] and
//! replicates it over [`StreamNetworkFactory`], dialling each peer's RPC
//! listener with [`RpcConnector`], and every server's
//! [`Machine`] applies the committed entries. The writer waits for the
//! outcome that the machine of its own server hands back.
//!
//! - **The same start everywhere.** Every server's store starts with the
//!   built-in node pools ([`node_pools::bootstrap`]) at index 1, never only
//!   the bootstrapping one, so all of them apply the same entries to the
//!   same state.
//! - **Leadership.** The watch [`RaftLog::open`] returns reads `Some(term)`
//!   while openraft's metrics show this server leading and having applied
//!   the first entry of its term, so the leader starts from every earlier
//!   commit; `None` otherwise. A server that stopped while it led leads on
//!   in the same term after its start, so it also waits for all its log had
//!   then.
//! - **Majority (raft safety plan Q7).** openraft never gives up a lead, so
//!   [`RaftLog::confirmed`] says when a majority of the voters last answered
//!   this leader. It counts on while the metrics stand still, as they do
//!   while openraft's core is held up. [`RaftLog::majority_lost`] ends once
//!   that is [`QUORUM_LOST`] ago, or no leader is known for [`LEADER_WAIT`];
//!   the log's own writes wait on regardless.
//! - **Group (raft safety plan Q1).** The group's ID, 16 random bytes, is
//!   kept in `<data_dir>/server/raft-group`. The bootstrapper creates it
//!   before it initializes the group; a follower adopts it from the
//!   leader of its own membership (the RPC listener); a group without one gets it through the
//!   log ([`RaftLog::propose_group`]), and every server takes the first one
//!   it applies. It is never overwritten. Only a founder whose start openraft
//!   refuses forgets the one it made (raft hardening plan Q6). The file counts
//!   only with a log or a snapshot: whoever joined the group has its membership
//!   there. Without one, even beside a stored vote, it is that of a bootstrap that
//!   started no group, and is deleted. Without `raft.db` the server does not start.
//! - **Purge (raft safety plan Q11).** openraft purges the log while the
//!   snapshot that covers it is still being installed. [`durable::pair`]
//!   holds the purge back until that snapshot is stored, so an install that
//!   fails or is cut off leaves the old log to start from. While it waits,
//!   openraft's core answers nothing: no vote, no heartbeat, no append.
//!   Measured 2026-12-24 (release build, dev VM): 3.3 to 3.8 s for a 100 MB
//!   archive of a million evaluations, far beyond the election timeout. It
//!   costs no election: `network::respond` switches them off with openraft's
//!   `runtime_config().elect()` until the install has ended, so nothing in
//!   ronin may use that switch. For up to one lease afterwards the voter
//!   still refuses other candidates (raft liveness plan Q1; `rpc.md` §1).
//! - **Heartbeats and large entries (raft liveness plan Q5).** openraft has
//!   one setting for its heartbeat and for the time an `AppendEntries` may
//!   take. A large entry needs more of it than a follower may be left without
//!   contact, so the leader sends the heartbeats itself. An entry over
//!   [`MAX_ENTRY`] is refused before it is proposed. One that an older log
//!   holds is sent by itself, up to kiyome-raft's own limit of 64 MiB; a
//!   larger one blocks each follower it is due for, and can stop a group
//!   (`rpc.md` §1, "Large entries": who is affected, and the way out). After
//!   a request that did not cross in time the next one holds half as much.
//! - **Restore (raft restore plan Q2 to Q4).** The archive is read, checked,
//!   decoded and stored first (`restores`), while writes go on; one that is
//!   refused changes nothing. Then one small entry that names it is proposed,
//!   and every server that applies it installs the same state at the same
//!   index, with the configurations the archive lacks. All of it goes on
//!   without its caller.
//! - **Restore in a group (raft restore plan Q7).** Between the two the other
//!   members take the archive, each asked with [`RaftLog::stage`], a learner
//!   and one added meanwhile too. The entry is proposed once a majority of the
//!   voters holds it, so writes do not wait for it to cross; the gate has the
//!   others follow. Without such a majority after [`SPREAD_WAIT`], or with a
//!   member that runs a ronin from before restore entries, which one would
//!   halt, nothing is proposed. Once it is, the caller is answered as a
//!   writer is: at the latest when the majority is lost, while the restore
//!   goes on and may still be applied. One that was answered while it waited for
//!   the outbox is not proposed any more (raft hardening plan Q5). A lead that is
//!   lost says no more: the next leader's log may have the entry, or its snapshot
//!   what it did. A member answers after [`STAGE_TURN`] at the latest and goes on;
//!   the leader asks it again, and does not wait long for one that vanished (raft
//!   hardening plan Q4).
//! - **Restore through another server (raft restore plan Q8).** That one
//!   takes the upload ([`Log::hold`]) and refuses a bad archive itself, then
//!   asks the leader for [`RaftLog::commit_restore`], which has the leader pull
//!   the archive from it and goes on as above. No entry names the archive
//!   before that: if the other server restarts first the archive may be gone,
//!   and the leader, unless it has it already, proposes nothing.
//! - **Archives (raft restore plan Q5, Q6).** No server takes a restore's
//!   entry into its log before it holds the archive: the RPC listener keeps
//!   the entry back and has the archive pulled from the leader. A server that
//!   is about to join is asked first to take every archive this log still
//!   names ([`RaftLog::stage`]): it may not learn the leader's address from
//!   the entries before the restore.
//! - **Halts (plan Q31).** As in [`LocalLog`](crate::log::LocalLog): a
//!   write of the leader's outbox that fails halts the log, and every later
//!   write is refused with the first reason. A write refused because
//!   leadership moved on does not halt it, and neither does a plan or an
//!   evaluation write over [`MAX_ENTRY`] (raft liveness plan Q5): the next
//!   leader would compute it again. Its ticket fails, the worker nacks, and
//!   the broker's delivery limit ends the evaluation as failed. A periodic
//!   launch over it is skipped, since a child is a little larger than its
//!   parent, and the schedule goes on (request limits plan, Task 3). What grows
//!   with the cluster goes in several entries ([`commit::writes_of`]), most
//!   split by number; ended evaluations, collected jobs and lapsed locks by
//!   size, since what a client names has few bounds. One of them over the
//!   limit all the same halts the log. Two things can make one: objects of a
//!   restored save that are larger than a request can make them (an evaluation
//!   over the limit, IDs of kilobytes), and a deployment with some ten
//!   thousand evaluations waiting, since what belongs to one deployment stays
//!   together. A Raft that ends, unless it is shut down, halts the log too. A
//!   halted machine refuses writes before they are proposed, and
//!   [`RaftLog::halted`] reports it as well. A snapshot install could bring
//!   the machine back; nothing sends one to a single server, so its agent
//!   stops.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::{self, Debug};
use std::io::{self, Read, Write as _};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::{Duration, Instant};

use kiyome_core::{Clock, IdGen};
use kiyome_raft::durable::{self, StartError};
use kiyome_raft::log_store::RedbLogStore;
use kiyome_raft::network::{StreamNetworkFactory, frame_len};
use kiyome_raft::openraft::error::{ClientWriteError, Fatal, InitializeError, RaftError};
use kiyome_raft::openraft::storage::{RaftLogReader, RaftLogStorage, RaftStateMachine};
use kiyome_raft::openraft::{
    BasicNode, Config, ConfigError, LogId, Raft, RaftMetrics, ServerState, SnapshotPolicy, Vote,
};
use kiyome_rpc::{CallError, Pool, TokioNet};
use ronin_fsm::Limits;
use ronin_identity::SigningKey;
use ronin_rpc::{
    ArchiveRequest, BootstrapRequest, Contacts, GROUP_LEN, Group, METHOD_BOOTSTRAP, METHOD_STAGE,
    RpcConnector, StageRequest, group_hex, group_id, pool_config, unknown_method,
};
use ronin_state::{StateReader, StateStore};
use ronin_structs::Job;
use tokio::sync::OwnedMutexGuard;
use tokio::sync::watch;
use tokio::task::{self, JoinHandle, JoinSet};
use tokio::time::MissedTickBehavior;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::entry::{ArchiveId, Entry, GROUP_KIND, Proposal, RESTORE_KIND, encode, named};
use super::listener::Heard;
use super::machine::{
    Machine, MachineError, Outcome, TypeConfig, Waiters, pairs, unread, write_atomic,
};
use super::restores::{self, Archives, Need, PART, Pulls, hex};
use crate::applier::Ticket;
use crate::commit::{self, Applied, CommitError, Write};
use crate::events::EventBroker;
use crate::log::{Log, LogError, RESTORE_PANICKED, halt, halt_when_done, halted};
use crate::snapshot::RestoreError;
use crate::worker::BoxFuture;
use crate::{Launch, Leader, LeaderHandle, Leadership, node_pools};

/// What a writer waiting on a log that shuts down is answered.
pub const SHUT_DOWN: &str = "the log shut down";

/// How long a server may lead without an answer of a majority of the voters
/// before it counts as no leader (raft safety plan Q7, provisional).
pub const QUORUM_LOST: Duration = Duration::from_secs(2);

/// How long a request that needs a leader waits for one (recorded:
/// `fixtures/api/probes/no-leader.json`), and a write already taken after its
/// leader stepped down. An election took up to 2.12 s here.
pub const LEADER_WAIT: Duration = Duration::from_secs(5);

/// The most bytes of an encoded entry (raft liveness plan Q5, provisional). An
/// entry cannot be split, and has `append_timeout_ms` to cross the link.
pub const MAX_ENTRY: usize = 16 << 20;

/// The most bytes of one request with entries: one of [`MAX_ENTRY`] and, with
/// room to spare, the IDs and votes around it. Entries that wait together go in
/// several requests. A larger one, from a log older than [`MAX_ENTRY`], goes in
/// a request of its own, which may have more (`rpc.md` §1, "Large entries").
pub(super) const MAX_FRAME: u32 = (16 << 20) + (1 << 10);

/// How long a server that is asked to take an archive has for its answer
/// ([`RaftLog::pull_turn`]), and how long a restore of an archive that the leader
/// holds waits behind the pull of another one (raft hardening plan Q4,
/// provisional).
pub const STAGE_TURN: Duration = Duration::from_secs(10);

/// What a server answers that has not taken the archive within [`STAGE_TURN`]
/// (provisional).
pub const STILL_TAKING: &str = "still taking the archive";

/// How long one [`RaftLog::stage`] may take (raft hardening plan Q4,
/// provisional): longer than [`STAGE_TURN`], so only a server that is gone
/// needs it.
const STAGE_TIMEOUT: Duration = Duration::from_secs(20);

/// How long a restore waits for a majority of the voters to hold its archive
/// (raft restore plan Q7, provisional).
pub const SPREAD_WAIT: Duration = Duration::from_mins(10);

/// How much longer it waits for the other members' first answers: one that
/// must refuse the restore answers at once, but maybe after that majority.
const ANSWER_WAIT: Duration = Duration::from_secs(1);

/// How long after a member failed to take the archive it is asked again.
const STAGE_PAUSE: Duration = Duration::from_secs(1);

/// How long a server that let one bootstrap refuses all others (provisional).
/// A bound on time, not a proof: a founder that is paused between its last look
/// at the clock ([`in_time`]) and the moment openraft stored the membership, or
/// cut off right after, can outlive it (`docs/protocol/gossip.md`, Agreement).
const BOOTSTRAP_HOLD: Duration = Duration::from_secs(5);

/// How long before the end of [`BOOTSTRAP_HOLD`] a founder gives up
/// (provisional). What is left for that time is to store the membership, be
/// elected and send the first entries, after which the others refuse by
/// themselves: normally milliseconds.
const BOOTSTRAP_MARGIN: Duration = Duration::from_secs(1);

/// The longest call to a server asked to agree to a bootstrap (provisional).
/// Its pool ends a session that stays silent for that long.
const ASK_TIMEOUT: Duration = Duration::from_secs(1);

/// Why a server agrees to no bootstrap for good.
const IN_A_GROUP: &str = "it is in a Raft group already";

/// How long after a failure a leader tries again to give its group a signing
/// key (provisional).
const KEY_PAUSE: Duration = Duration::from_secs(1);

/// How often [`RaftLog::majority_lost`] looks, and a restore at the members.
const LOST_POLL: Duration = Duration::from_millis(50);

/// Where a server keeps its log and how it snapshots.
#[derive(Debug, Clone)]
pub struct RaftLogConfig {
    /// The data directory; the log lives in its `server/`.
    pub data_dir: PathBuf,
    /// This server's Raft node ID.
    pub node: u64,
    /// The address other servers reach its Raft listener at.
    pub addr: String,
    /// Whether this server starts the group, when nothing is initialized.
    pub bootstrap: bool,
    /// Entries applied since the last snapshot that start a new one.
    pub snapshot_threshold: u64,
    /// Entries a snapshot covers that are kept in the log.
    pub trailing_logs: u64,
    /// How often this server sends its followers a heartbeat while it leads,
    /// in milliseconds.
    pub heartbeat_ms: u64,
    /// How long one `AppendEntries` may take, in milliseconds: openraft's
    /// `heartbeat_interval`. openraft looks for an election every 1.5 times
    /// that.
    pub append_timeout_ms: u64,
    /// The range a follower's election timeout is drawn from, in
    /// milliseconds.
    pub election_timeout_ms: (u64, u64),
    /// The most bytes of a snapshot sent in one request. Only an arriving
    /// chunk keeps a voter from calling an election during a transfer.
    pub snapshot_chunk: u64,
    /// How long a restore waits for a majority to hold its archive.
    pub spread_wait: Duration,
    /// Where each peer's last Raft response is recorded (raft operations
    /// plan Q10).
    pub contacts: Contacts,
}

impl Default for RaftLogConfig {
    /// The thresholds are the documented defaults of
    /// `raft_snapshot_threshold` and `raft_trailing_logs` (plan Q6), the
    /// timers and the chunk those of the raft liveness plan (Q1, Q5).
    fn default() -> Self {
        Self {
            data_dir: PathBuf::new(),
            node: 0,
            addr: String::new(),
            bootstrap: false,
            snapshot_threshold: 8192,
            trailing_logs: 10240,
            heartbeat_ms: 90,
            append_timeout_ms: 300,
            election_timeout_ms: (500, 1000),
            snapshot_chunk: 512 << 10,
            spread_wait: SPREAD_WAIT,
            contacts: Contacts::default(),
        }
    }
}

impl RaftLogConfig {
    /// openraft's configuration.
    fn raft(&self) -> Result<Config, Box<ConfigError>> {
        Config {
            snapshot_policy: SnapshotPolicy::LogsSinceLast(self.snapshot_threshold),
            max_in_snapshot_log_to_keep: self.trailing_logs,
            heartbeat_interval: self.append_timeout_ms,
            election_timeout_min: self.election_timeout_ms.0,
            election_timeout_max: self.election_timeout_ms.1,
            // For one chunk, and for the last one the install too: the
            // listener's REQUEST_DEADLINE (raft liveness plan Q1).
            install_snapshot_timeout: 30_000,
            snapshot_max_chunk_size: self.snapshot_chunk,
            ..Config::default()
        }
        .validate()
        .map_err(Box::new)
    }
}

/// What the log reports to and stamps writes with.
#[derive(Debug, Clone)]
pub struct LogDeps {
    /// The leader commits are reported to while this server leads.
    pub leader: LeaderHandle,
    /// The time writes are stamped with.
    pub clock: Arc<dyn Clock>,
    /// Evaluation IDs of the outbox's writes.
    pub ids: Arc<dyn IdGen>,
    /// Where commits' events go.
    pub events: Arc<EventBroker>,
    /// What an archive that a client sends may hold.
    pub limits: Limits,
}

/// Why a log did not open.
#[derive(Debug, thiserror::Error)]
pub enum OpenError {
    /// The data directory.
    #[error("data directory: {0}")]
    Io(#[from] io::Error),
    /// The log store, at this path, cannot be read; and the [`way_out`].
    #[error(
        "raft log store {0}: {1}. The file may still be good: another agent may run on this \
         directory, the disk or the access rights may be at fault, or another ronin version may \
         read it. In a group of several servers, put no older copy in its place: it has \
         forgotten votes. {2}"
    )]
    Store(
        PathBuf,
        #[source] Box<dyn std::error::Error + Send + Sync>,
        String,
    ),
    /// The log store, at this path, is a file of 0 bytes; and the [`way_out`].
    #[error("raft log store {0}: {1}. {2}")]
    Empty(
        PathBuf,
        #[source] Box<dyn std::error::Error + Send + Sync>,
        String,
    ),
    /// The state machine's snapshots.
    #[error(transparent)]
    Machine(#[from] MachineError),
    /// The log and the snapshots do not fit together, or cannot be read.
    #[error("raft log: {0}")]
    Start(#[from] Box<StartError<u64>>),
    /// The log is purged beyond the snapshots, or none of them covers the
    /// state; and the [`way_out`].
    #[error("raft log: {0}. {1}")]
    LostSnapshot(Box<StartError<u64>>, String),
    /// A group ID or snapshots without the log they belong to; and the
    /// [`way_out`].
    #[error(
        "{0} is missing or empty, but this server was in a Raft group: it has forgotten its vote \
         and the entries it confirmed. In a group of several servers, an older copy of the file \
         does not do. A copy is of use only beside the `node-id` it ran with. {1}"
    )]
    LostLog(PathBuf, String),
    /// openraft's configuration.
    #[error("raft configuration: {0}")]
    Config(#[from] Box<ConfigError>),
    /// openraft stopped.
    #[error("raft: {0}")]
    Fatal(#[from] Box<Fatal<u64>>),
    /// Starting the group.
    #[error("raft: {0}")]
    Initialize(#[from] Box<RaftError<u64, InitializeError<u64, BasicNode>>>),
}

/// What to do about a server whose directory `server` has `lost` something
/// it cannot start without, or whose `raft.db` cannot be read (`None`). Its
/// log, its snapshots, or the archive of a restore no snapshot covers yet, may
/// be the group's last copy of the state, so keeping them comes first.
#[must_use]
pub fn way_out(server: &Path, lost: Option<&str>) -> String {
    let db = server.join("raft.db");
    // A lost one can be there, but empty.
    let log = if lost != Some("raft.db") && holds_bytes(&db) {
        format!(
            "If this was the only server of its group, first copy {} elsewhere: it may hold the \
             only copy of the state, or of the last writes. ",
            db.display()
        )
    } else {
        String::new()
    };
    let snapshots = server.join("snapshots");
    let keep = if pairs(&snapshots).is_ok_and(|p| !p.is_empty()) {
        format!(
            "If this was the only server of its group, first copy {} elsewhere: `PUT \
             /v1/operator/snapshot` (`nomad operator snapshot restore`) loads the newest `.snap` \
             file, or the one before if that does not read, into a new server. ",
            snapshots.display()
        )
    } else {
        String::new()
    };
    let restores = server.join("restores");
    let archives = if restores::kept(&restores).is_ok_and(|a| !a.is_empty()) {
        format!(
            "If this was the only server of its group, first copy {} elsewhere: the newest \
             `.snap` file in it (keep the file times) is the archive of the last restore, or of \
             one that failed, which loads the same way (`PUT /v1/operator/snapshot`) and may be \
             newer than any other copy of the state. ",
            restores.display()
        )
    } else {
        String::new()
    };
    let damaged = if restores::damaged(&restores).is_ok_and(|d| !d.is_empty()) {
        format!(
            "If this was the only server of its group, first copy {} elsewhere: a \
             `<hash>.damaged` file in it whose SHA-256 is its name is the archive: rename it back \
             to `<hash>.snap` for a ronin version that reads it. Any other `.damaged` file is \
             damaged. ",
            restores.display()
        )
    } else {
        String::new()
    };
    let rename = if unread(&snapshots).is_ok_and(|n| !n.is_empty()) {
        "A snapshot that did not read has its `<n>.json` renamed to `<n>.json.unreadable`: rename \
         it back once its `<n>.snap` is put back, or for a ronin version that reads it. "
    } else {
        ""
    };
    let start = lost.map_or("If the file is damaged,".into(), |lost| {
        format!("Put the lost {lost} back, or")
    });
    format!(
        "{log}{keep}{archives}{damaged}{rename}{start} delete the whole server directory to start \
         as a new server"
    )
}

/// This server's Raft group ID and the file it is kept in,
/// `<data_dir>/server/raft-group`: 32 hex digits and a newline (raft
/// safety plan Q1). Clones share both.
#[derive(Debug, Clone)]
pub(crate) struct GroupFile {
    group: Group,
    dir: PathBuf,
    /// Held while the file is written, so the file and `group` agree.
    kept: Arc<Mutex<Kept>>,
}

/// What is known of a [`GroupFile`]'s group.
#[derive(Debug, Default)]
struct Kept {
    /// It is not in the file yet.
    unstored: bool,
    /// This server created it, and did not join it.
    founded: bool,
}

impl GroupFile {
    /// The group in `dir`, not known yet.
    fn new(dir: &Path) -> Self {
        Self {
            group: Group::default(),
            dir: dir.to_path_buf(),
            kept: Arc::default(),
        }
    }

    /// The group stored in `dir`; unknown without a file.
    fn open(dir: &Path) -> io::Result<Self> {
        let file = Self::new(dir);
        let path = dir.join("raft-group");
        match std::fs::read_to_string(&path) {
            Ok(text) => {
                let id = group_id(text.trim()).ok_or_else(|| {
                    let what = format!("{} holds no Raft group ID", path.display());
                    io::Error::new(io::ErrorKind::InvalidData, what)
                })?;
                // A new group: it was unknown.
                let _ = file.group.set(id);
            }
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
        Ok(file)
    }

    pub(crate) fn group(&self) -> &Group {
        &self.group
    }

    /// Takes `id` if no group is known, and stores it; true if it took it.
    /// One it cannot store stays known, for [`GroupFile::keep`] to store:
    /// a leader that knew none would propose another. Says both to `say`,
    /// once, since a group is taken once.
    pub(crate) fn join(&self, id: [u8; GROUP_LEN], say: impl Fn(&str)) -> bool {
        let mut kept = self.lock();
        if !self.group.set(id) {
            return false;
        }
        say(&format!("raft: joined group {}", group_hex(&id)));
        if let Err(e) = self.write(&id) {
            kept.unstored = true;
            say(&format!("raft: cannot store the Raft group: {e}"));
        }
        true
    }

    /// Stores a group that could not be stored before.
    fn keep(&self) {
        let mut kept = self.lock();
        if kept.unstored
            && let Some(id) = self.group.get()
        {
            kept.unstored = self.write(&id).is_err();
        }
    }

    /// Creates the group's ID if none is known: stored first, so a
    /// bootstrapper that cannot store one starts no group. An ID counts only
    /// if the server still `may` start one once it is stored; else none is
    /// known or stored, and this server may join another group.
    fn found(&self, may: impl Fn() -> Result<(), &'static str>) -> io::Result<()> {
        let mut kept = self.lock();
        let may = || may().map_err(io::Error::other);
        if self.group.get().is_some() {
            return may();
        }
        let id = Uuid::new_v4().into_bytes();
        if let Err(e) = self.write(&id).and_then(|()| may()) {
            // One that stays is overwritten by the next ID, or deleted at the
            // next start.
            let _ = self.delete();
            return Err(e);
        }
        // Unknown, under the lock every setter holds.
        kept.founded = self.group.set(id);
        Ok(())
    }

    /// Forgets the ID that this server created, in memory and in the file:
    /// only once it is certain that no membership was stored with it. One that
    /// it joined stays.
    fn forget(&self) -> io::Result<()> {
        let mut kept = self.lock();
        if !std::mem::take(&mut kept.founded) {
            return Ok(());
        }
        self.group.clear();
        self.delete().map_err(|e| {
            io::Error::other(format!(
                "this server started no Raft group, but cannot delete its ID in {}: {e}; the next \
                 start tries again",
                self.dir.join("raft-group").display()
            ))
        })
    }

    fn delete(&self) -> io::Result<()> {
        std::fs::remove_file(self.dir.join("raft-group"))?;
        std::fs::File::open(&self.dir)?.sync_all()
    }

    fn lock(&self) -> MutexGuard<'_, Kept> {
        self.kept.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn write(&self, id: &[u8; GROUP_LEN]) -> io::Result<()> {
        let text = format!("{}\n", group_hex(id));
        write_atomic(&self.dir, &self.dir.join("raft-group"), text.as_bytes())
    }

    /// Takes the ID of an applied group entry, `payload`, if none is known.
    pub(crate) fn adopt(&self, payload: &[u8]) {
        // Only ronin proposes the entry, always with 16 bytes.
        if let Ok(id) = <[u8; GROUP_LEN]>::try_from(payload) {
            self.join(id, stderr);
        }
    }
}

/// Why the log and the snapshots in `server` do not go together.
fn unpaired(e: StartError<u64>, server: &Path) -> OpenError {
    match e {
        StartError::Purged { .. } | StartError::NoSnapshot { .. } => {
            OpenError::LostSnapshot(Box::new(e), way_out(server, Some("snapshot")))
        }
        e @ StartError::Storage(_) => Box::new(e).into(),
    }
}

/// Whether the file at `path` is there with something in it.
fn holds_bytes(path: &Path) -> bool {
    std::fs::metadata(path).is_ok_and(|m| m.len() > 0)
}

/// Why the log store in `server` cannot be read.
fn unreadable(e: impl Into<Box<dyn std::error::Error + Send + Sync>>, server: &Path) -> OpenError {
    let db = server.join("raft.db");
    let why = if db.exists() && !holds_bytes(&db) {
        OpenError::Empty
    } else {
        OpenError::Store
    };
    why(db, e.into(), way_out(server, None))
}

/// Whether `store` holds a vote or a log, as openraft's `is_initialized`
/// asks, and its last log ID, which is also the purged one. A vote alone
/// counts beside a snapshot: a fresh follower can crash between storing its
/// first one and purging.
async fn initialized(
    store: &mut RedbLogStore<TypeConfig>,
) -> Result<(bool, Option<LogId<u64>>), StartError<u64>> {
    let voted = store.read_vote().await?.is_some();
    let last = store.get_log_state().await?.last_log_id;
    Ok((voted || last.is_some(), last))
}

/// Notes in `archives` those the restore entries in `store` name, committed or
/// not. Read one entry at a time: each may have [`MAX_ENTRY`] bytes.
async fn note_named(
    store: &mut RedbLogStore<TypeConfig>,
    archives: &Archives,
) -> Result<(), StartError<u64>> {
    let log = store.get_log_state().await?;
    // The purged one is not read any more.
    let first = log.last_purged_log_id.map_or(0, |id| id.index);
    let last = log.last_log_id.map_or(0, |id| id.index);
    for index in first..=last {
        for entry in store.try_get_log_entries(index..=index).await? {
            if let Some(id) = named(&entry) {
                archives.name(index, id);
            }
        }
    }
    Ok(())
}

/// Who may bootstrap a group with this server.
#[derive(Debug, Default)]
struct MayBootstrap {
    /// It founds one itself: nobody else, for as long as that takes.
    founding: bool,
    /// The last other server it let, or whose vote stopped its own start, and
    /// when.
    agreed: Option<(u64, Instant)>,
}

impl MayBootstrap {
    /// Lets server `node`, or this one itself (`None`), at `now`, unless this
    /// one founds a group or let another server within [`BOOTSTRAP_HOLD`].
    fn allow(&mut self, node: Option<u64>, now: Instant) -> bool {
        let taken = |(by, at): (u64, Instant)| node != Some(by) && now - at < BOOTSTRAP_HOLD;
        let free = !self.founding && !self.agreed.is_some_and(taken);
        if free {
            match node {
                Some(node) => self.agreed = Some((node, now)),
                None => self.founding = true,
            }
        }
        free
    }
}

/// Whether a founder may still start its group, `passed` after it began to ask.
fn in_time(passed: Duration) -> bool {
    passed + BOOTSTRAP_MARGIN < BOOTSTRAP_HOLD
}

/// A bootstrap by this server ([`RaftLog::found`]). Until it is dropped, this
/// server agrees to no other one.
#[derive(Debug)]
pub struct Founding<'a> {
    log: &'a RaftLog,
    /// Before any server was asked, so none agreed earlier.
    since: Instant,
}

impl Founding<'_> {
    /// Asks server `node` at `addr` to let this one bootstrap a group with it
    /// ([`RaftLog::allow_bootstrap`]).
    ///
    /// # Errors
    /// Why it does not.
    pub async fn ask(&self, node: u64, addr: &str) -> Result<(), String> {
        let from = self.log.node;
        let request = ronin_rpc::encode(&BootstrapRequest { node, from })?;
        let answer = self.log.asks.call(addr, METHOD_BOOTSTRAP, &request).await;
        answer.map(drop).map_err(|e| match e {
            CallError::Timeout => format!("server {addr}: no answer within {ASK_TIMEOUT:?}"),
            e => format!("server {addr}: {e}"),
        })
    }

    /// Creates and stores the group's ID, which every request carries, and
    /// starts the group with `members`, all of which agreed.
    ///
    /// # Errors
    /// Why it did not: it is in a group by now, the ID cannot be stored, or
    /// it [`may`](Self::may) not any more.
    pub async fn initialize(self, members: BTreeMap<u64, BasicNode>) -> Result<(), String> {
        let raft = &self.log.raft;
        // A leader may have added this server while it asked.
        if raft.is_initialized().await.map_err(|e| e.to_string())? {
            return Err(IN_A_GROUP.into());
        }
        self.name_group()?;
        self.start(members).await
    }

    /// Starts the group with `members`. If openraft does not allow it, another
    /// server's vote came after the last look at Raft, and no membership was
    /// stored: the ID this server made is forgotten, so that it can join that
    /// one's group (raft hardening plan Q6). After any other error a membership
    /// may be stored with it.
    async fn start(&self, members: BTreeMap<u64, BasicNode>) -> Result<(), String> {
        let started = self.log.raft.initialize(members).await;
        if let Err(RaftError::APIError(InitializeError::NotAllowed(e))) = &started {
            // The ID kept other bootstraps away; now this does, until that
            // server's log is here.
            let by = e.vote.leader_id.node_id;
            self.log.may_bootstrap().agreed = Some((by, Instant::now()));
            if let Err(e) = self.log.groups.forget() {
                stderr(&format!("raft: {e}"));
            }
        }
        started.map_err(|e| e.to_string())
    }

    /// Creates and stores the group's ID, if it still [`may`](Self::may).
    fn name_group(&self) -> Result<(), String> {
        let founded = self.log.groups.found(|| self.may());
        founded.map_err(|e| format!("creating the Raft group: {e}"))
    }

    /// Whether it may still start its group: the others stay with it for long
    /// enough ([`BOOTSTRAP_MARGIN`]), and no other server's Raft reached this
    /// one.
    fn may(&self) -> Result<(), &'static str> {
        // Every request of another server's Raft leaves its vote here.
        if self.log.raft.metrics().borrow().vote != Vote::default() {
            Err("another Raft group reached this server meanwhile")
        } else if !in_time(self.since.elapsed()) {
            Err("the other servers' agreement is about to end")
        } else {
            Ok(())
        }
    }
}

impl Drop for Founding<'_> {
    fn drop(&mut self) {
        self.log.may_bootstrap().founding = false;
    }
}

/// Why a server did not take an archive ([`RaftLog::stage`]).
#[derive(Debug, thiserror::Error)]
pub enum StageError {
    /// The server at this address runs a ronin that knows no restore entry:
    /// one would halt it.
    #[error("server {0} cannot take part in a restore")]
    UnknownMethod(String),
    /// The server at this address is not done, and goes on: ask it again.
    #[error("server {0} is still taking the archive")]
    Taking(String),
    /// Any other failure.
    #[error("server {addr} does not hold the archive {archive}: {why}")]
    Failed {
        /// The server's address.
        addr: String,
        /// The archive's SHA-256, in hex.
        archive: String,
        /// Why.
        why: String,
    },
}

/// One line on stderr.
pub(crate) fn stderr(line: &str) {
    let _ = writeln!(io::stderr().lock(), "{line}");
}

/// The server's directory in `data_dir`, created and closed to other users.
fn server_dir(data_dir: &Path) -> io::Result<PathBuf> {
    let dir = data_dir.join("server");
    std::fs::create_dir_all(&dir)?;
    #[cfg(unix)]
    if let Some(line) = shut_others_out(&dir) {
        stderr(&line);
    }
    Ok(dir)
}

/// Shuts other users of the host out of the server's directory `dir`, whose
/// files hold the variables in clear; one they have no access to stays as the
/// operator set it. Returns what to tell him if that is refused.
#[cfg(unix)]
fn shut_others_out(dir: &Path) -> Option<String> {
    use std::os::unix::fs::PermissionsExt as _;
    let shut = std::fs::metadata(dir).and_then(|m| {
        if m.permissions().mode() & 0o007 != 0 {
            std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))?;
        }
        Ok(())
    });
    let why = shut.err()?;
    let dir = dir.display();
    Some(format!(
        "raft: other users of this host may read the variables in {dir}: \
         setting its mode to 0700 failed: {why}"
    ))
}

/// By whom a leader's lead was last confirmed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Confirmed {
    /// Itself, always: it is the only voter.
    Alone,
    /// A majority of the voters, which answered a request sent then.
    At(Instant),
}

impl Confirmed {
    /// What the metrics `m`, reported `now`, say; `None` when this server
    /// does not lead or no majority has answered it since its election.
    fn of(m: &RaftMetrics<u64, BasicNode>, now: Instant) -> Option<Self> {
        if m.membership_config.membership().voter_ids().eq([m.id]) {
            return Some(Self::Alone);
        }
        let ago = Duration::from_millis(m.millis_since_quorum_ack?);
        now.checked_sub(ago).map(Self::At)
    }

    /// Whether the majority it had is lost ([`QUORUM_LOST`]).
    fn lost(self) -> bool {
        match self {
            Self::Alone => false,
            Self::At(at) => at.elapsed() >= QUORUM_LOST,
        }
    }
}

/// One look of [`RaftLog::majority_lost`], `now`, at when a majority last
/// `confirmed` this server's lead and whether it `follows` another leader.
/// `leaderless` keeps since when it has been neither.
fn lost(
    leaderless: &mut Option<tokio::time::Instant>,
    confirmed: Option<Duration>,
    follows: bool,
    now: tokio::time::Instant,
) -> bool {
    if confirmed.is_none() && !follows {
        return now - *leaderless.get_or_insert(now) >= LEADER_WAIT;
    }
    *leaderless = None;
    confirmed.is_some_and(|ago| ago >= QUORUM_LOST)
}

/// The log of a server in a Raft group. See the module docs.
pub struct RaftLog {
    raft: Raft<TypeConfig>,
    machine: Machine,
    waiters: Waiters,
    node: u64,
    deps: LogDeps,
    contacts: Contacts,
    heard: Heard,
    confirmed: watch::Receiver<Option<Confirmed>>,
    groups: GroupFile,
    halt: watch::Sender<Option<String>>,
    /// This log, for a restore to go on without its caller.
    this: Weak<Self>,
    /// The address other servers reach it at.
    addr: String,
    /// The archives of restores.
    pulls: Pulls,
    /// For [`RaftLog::stage`].
    stages: Pool<TokioNet>,
    /// For [`Founding::ask`].
    asks: Pool<TokioNet>,
    may_bootstrap: Mutex<MayBootstrap>,
    /// [`RaftLogConfig::spread_wait`].
    spread_wait: Duration,
    /// Held by the restore that runs; a later one waits before it reads its
    /// archive.
    one_restore: Arc<tokio::sync::Mutex<()>>,
    /// Held by a restore from its proposal until it is applied, and by an
    /// outbox batch.
    restoring: tokio::sync::Mutex<()>,
    /// How many rounds to the majority [`RaftLog::confirmed_index`] has started.
    rounds: AtomicU64,
    /// Held by the round that runs; the number and the outcome of the last one.
    round: tokio::sync::Mutex<(u64, Committed)>,
}

/// The index that a majority confirmed as committed, `None` in an empty log.
type Committed = Result<Option<u64>, LogError>;

impl Debug for RaftLog {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RaftLog")
            .field("node", &self.node)
            .finish_non_exhaustive()
    }
}

impl RaftLog {
    /// Opens the log in `cfg.data_dir`, and starts the group with this
    /// server alone if `cfg.bootstrap` is set and nothing was initialized.
    /// Returns it with its leadership watch.
    ///
    /// # Errors
    /// [`OpenError`] when the directory, the log store, the snapshots or
    /// openraft fail.
    #[allow(clippy::too_many_lines)] // a field for each part
    pub async fn open(
        cfg: RaftLogConfig,
        deps: LogDeps,
    ) -> Result<(Arc<Self>, watch::Receiver<Leadership>), OpenError> {
        let dir = server_dir(&cfg.data_dir)?;
        let config = cfg.raft()?;
        let db = dir.join("raft.db");
        let group = dir.join("raft-group");
        // No crash leaves this: `raft.db` is synced below, before any group
        // is stored. Checked before the store creates the file.
        if group.try_exists()? && !db.try_exists()? {
            return Err(OpenError::LostLog(db, way_out(&dir, Some("raft.db"))));
        }
        let mut store = RedbLogStore::open(&db).map_err(|e| unreadable(e, &dir))?;
        let read = initialized(&mut store).await;
        let (initialized, last_log) = read.map_err(|e| unreadable(e, &dir))?;
        let mut state = StateStore::new();
        node_pools::bootstrap(&mut state);
        let (lead, leadership) = watch::channel(None);
        let waiters = Waiters::default();
        let mut machine = Machine::open(
            dir.join("snapshots"),
            cfg.node,
            state,
            waiters.clone(),
            deps.leader.clone(),
            leadership.clone(),
            Arc::clone(&deps.events),
        )?;
        let applied = machine.applied_state().await.map_err(StartError::from);
        let (applied, _) = applied.map_err(Box::new)?;
        if !initialized && applied.is_some() {
            return Err(OpenError::LostLog(db, way_out(&dir, Some("raft.db"))));
        }
        let groups = if last_log.is_some() || applied.is_some() {
            GroupFile::open(&dir)?
        } else {
            // Of a bootstrap that stored no membership (raft safety plan Q1,
            // raft hardening plan Q6): it would count once a log is stored.
            match std::fs::remove_file(&group) {
                Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e.into()),
                _ => GroupFile::new(&dir),
            }
        };
        machine = machine.with_group(groups.clone());
        let archives = Archives::open(&dir, deps.limits)?;
        let noted = note_named(&mut store, &archives).await;
        noted.map_err(|e| unreadable(e, &dir))?;
        machine.archives = Some(archives.clone());
        // `raft.db`, `snapshots`, `restores` and `server` itself are there for good
        // before anything relies on them, and the group file is gone.
        for dir in [&dir, &cfg.data_dir] {
            std::fs::File::open(dir)?.sync_all()?;
        }
        // Nothing changes the machine before `Raft::new` returned.
        let paired = durable::pair(store, machine.clone()).await;
        let (store, durable) = paired.map_err(|e| unpaired(e, &dir))?;
        // No check of the log against the snapshots is left to refuse this
        // start, and nothing is proposed yet.
        if let Some(line) = archives.tidy(applied.is_some())? {
            stderr(&line);
        }
        let connector = RpcConnector::default()
            .with_contacts(cfg.contacts.clone())
            .with_group(groups.group().clone());
        let raft = Raft::new(
            cfg.node,
            Arc::new(config),
            StreamNetworkFactory::new(connector).with_max_frame(MAX_FRAME),
            store,
            durable,
        )
        .await
        .map_err(Box::new)?;
        if cfg.bootstrap && !raft.is_initialized().await.map_err(Box::new)? {
            groups.found(|| Ok(()))?;
            let members = BTreeMap::from([(cfg.node, BasicNode::new(&cfg.addr))]);
            raft.initialize(members).await.map_err(Box::new)?;
        }
        let halt = watch::Sender::new(None);
        let (confirm, confirmed) = watch::channel(None);
        let (metrics, log_halt) = (raft.metrics(), halt.clone());
        let (told, leader) = (waiters.clone(), deps.leader.clone());
        let judged = confirmed.clone();
        // Before a majority answers for the first time the timers are new.
        leader.judge_majority(move || judged.borrow().is_some_and(Confirmed::lost));
        let follow = follow_leadership(metrics, last_log, lead, confirm, log_halt, told, leader);
        tokio::spawn(follow);
        let log = Arc::new_cyclic(|this| Self {
            raft,
            machine,
            waiters,
            node: cfg.node,
            deps,
            contacts: cfg.contacts,
            heard: Heard::default(),
            confirmed,
            pulls: Pulls::new(archives, groups.group().clone()),
            groups,
            halt,
            this: this.clone(),
            addr: cfg.addr,
            stages: Pool::new(TokioNet, pool_config(STAGE_TIMEOUT)),
            asks: Pool::new(TokioNet, pool_config(ASK_TIMEOUT)),
            may_bootstrap: Mutex::default(),
            spread_wait: cfg.spread_wait,
            one_restore: Arc::default(),
            restoring: tokio::sync::Mutex::default(),
            rounds: AtomicU64::new(0),
            round: tokio::sync::Mutex::new((0, Ok(None))),
        });
        let every = Duration::from_millis(cfg.heartbeat_ms);
        tokio::spawn(heartbeats(Arc::downgrade(&log), log.raft.metrics(), every));
        Ok((log, leadership))
    }

    /// When each peer last answered this server's Raft requests.
    #[must_use]
    pub fn contacts(&self) -> &Contacts {
        &self.contacts
    }

    /// When a leader last contacted this server, as its RPC listener notes
    /// it.
    #[must_use]
    pub fn heard(&self) -> &Heard {
        &self.heard
    }

    /// How long ago a majority of the voters last confirmed that this server
    /// leads: always zero for the only voter, `None` while none has since
    /// its election. Means nothing while it does not lead.
    #[must_use]
    pub fn confirmed(&self) -> Option<Duration> {
        match (*self.confirmed.borrow())? {
            Confirmed::Alone => Some(Duration::ZERO),
            Confirmed::At(at) => Some(at.elapsed()),
        }
    }

    /// Ends once this server leads and no majority has confirmed it for
    /// [`QUORUM_LOST`], or once it saw no leader for [`LEADER_WAIT`] in a
    /// row: it stepped down and none followed, or it was elected and no
    /// majority has answered it since. Never for the only voter, and not
    /// while another leader is known: that one's log settles the writes this
    /// server still waits for.
    pub async fn majority_lost(&self) {
        let mut leaderless = None;
        loop {
            let follows = {
                let metrics = self.raft.metrics();
                let leader = metrics.borrow().current_leader;
                leader.is_some_and(|l| l != self.node)
            };
            let now = tokio::time::Instant::now();
            if lost(&mut leaderless, self.confirmed(), follows, now) {
                return;
            }
            tokio::time::sleep(LOST_POLL).await;
        }
    }

    /// This server's Raft group ID (raft safety plan Q1).
    #[must_use]
    pub fn group(&self) -> &Group {
        self.groups.group()
    }

    /// The group ID and its file, for the RPC listener.
    pub(crate) fn groups(&self) -> &GroupFile {
        &self.groups
    }

    /// Takes `id` if no group is known, and stores it; true if it took it.
    /// One that cannot be stored stays known: [`RaftLog::keep_group`].
    pub fn join_group(&self, id: [u8; GROUP_LEN]) -> bool {
        self.groups.join(id, stderr)
    }

    /// Stores a group ID that could not be stored when it was taken; call
    /// it until it succeeds, it does nothing afterwards.
    pub fn keep_group(&self) {
        self.groups.keep();
    }

    /// The archives that restore entries still in this server's log name.
    #[must_use]
    pub fn named_archives(&self) -> Vec<ArchiveId> {
        let purged = self.raft.metrics().borrow().purged;
        self.pulls
            .archives
            .named(purged.map_or(0, |id| id.index + 1))
    }

    /// The part of an archive that `req` asks for, at most 4 MiB. Reads the
    /// disk.
    ///
    /// # Errors
    /// Why there is none.
    pub fn archive_part(&self, req: &ArchiveRequest) -> Result<Vec<u8>, String> {
        let part = self.pulls.archives.part(&req.sha256, req.offset, PART);
        part.map_err(|e| format!("archive {}: {e}", hex(&req.sha256)))
    }

    /// Takes the archive `id` from the server at `from`, unless this one
    /// holds it undamaged; it is decoded either way. It joins a pull that runs,
    /// and tries itself if that one fails. The pull goes on when the caller goes
    /// away, and after [`STAGE_TURN`]: ask again then.
    ///
    /// # Errors
    /// Why this server does not hold it; [`STILL_TAKING`] after [`STAGE_TURN`].
    pub async fn pull_turn(&self, id: ArchiveId, from: &str) -> Result<(), String> {
        let pulled = self.pulls.pull(id, from, Need::Leader, Duration::MAX);
        let pulled = tokio::time::timeout(STAGE_TURN, pulled).await;
        pulled.unwrap_or_else(|_| Err(STILL_TAKING.into()))
    }

    /// For the RPC listener.
    pub(crate) fn pulls(&self) -> &Pulls {
        &self.pulls
    }

    /// Has server `node` at `addr` pull the archive `id` from this one, and
    /// waits until it holds it, decoded, or its turn is over. The other server
    /// goes on after that, and when this call is given up.
    ///
    /// # Errors
    /// [`StageError`] when it does not hold it, or not yet.
    pub async fn stage(&self, id: ArchiveId, node: u64, addr: &str) -> Result<(), StageError> {
        let failed = |why| StageError::Failed {
            addr: addr.to_owned(),
            archive: hex(&id.sha256),
            why,
        };
        let request = StageRequest {
            node,
            group: self.group().get(),
            archive: id,
            from: self.addr.clone(),
        };
        let request = ronin_rpc::encode(&request).map_err(failed)?;
        match self.stages.call(addr, METHOD_STAGE, &request).await {
            Ok(_) => Ok(()),
            Err(CallError::Remote(why)) if why == unknown_method(METHOD_STAGE).text => {
                Err(StageError::UnknownMethod(addr.to_owned()))
            }
            Err(CallError::Remote(why)) if why == STILL_TAKING => {
                Err(StageError::Taking(addr.to_owned()))
            }
            Err(e) => Err(failed(e.to_string())),
        }
    }

    /// Lets server `node` bootstrap a group with this one, and for
    /// [`BOOTSTRAP_HOLD`] no other.
    ///
    /// # Errors
    /// Why it may not: this server is in a group, founds one, or let another
    /// server.
    pub fn allow_bootstrap(&self, node: u64) -> Result<(), String> {
        self.agree(Some(node), Instant::now())
    }

    /// Begins to bootstrap a group from this server.
    ///
    /// # Errors
    /// As [`RaftLog::allow_bootstrap`].
    pub fn found(&self) -> Result<Founding<'_>, String> {
        let since = Instant::now();
        self.agree(None, since)?;
        Ok(Founding { log: self, since })
    }

    /// Lets server `node`, or this one itself (`None`), bootstrap a group.
    fn agree(&self, node: Option<u64>, now: Instant) -> Result<(), String> {
        // Held over both checks: a founder that is done has its group.
        let mut may = self.may_bootstrap();
        let metrics = self.raft.metrics();
        let member = metrics.borrow().membership_config.nodes().next().is_some();
        // Its own ID alone is that of a bootstrap that failed: it tries again.
        if member || (node.is_some() && self.group().get().is_some()) {
            return Err(IN_A_GROUP.into());
        }
        if may.allow(node, now) {
            Ok(())
        } else {
            Err("another server is about to bootstrap a group with it".into())
        }
    }

    fn may_bootstrap(&self) -> MutexGuard<'_, MayBootstrap> {
        self.may_bootstrap
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// This server's Raft node ID.
    #[must_use]
    pub fn node(&self) -> u64 {
        self.node
    }

    /// Proposes a new group ID through the log when the group is
    /// initialized and knows none, as one of R2b does. Every server takes
    /// the first one applied, the leader too (raft safety plan Q1).
    pub fn propose_group(&self) -> BoxFuture<'_, Result<(), LogError>> {
        Box::pin(async move {
            let initialized = self.raft.is_initialized().await;
            let initialized = initialized.map_err(|e| LogError::Halted(e.to_string()))?;
            if self.group().get().is_some() || !initialized {
                return Ok(());
            }
            let entry = Entry {
                kind: GROUP_KIND,
                ignore_unknown: true,
                now: 0,
                proposer: None,
                payload: Uuid::new_v4().into_bytes().to_vec(),
            };
            self.raft
                .client_write(entry)
                .await
                .map(drop)
                .map_err(|e| unwritten(&e))
        })
    }

    /// Makes the group's signing key, if its state has none, and writes it
    /// through the log (ADR-0018). Whether the state has one now: a server that
    /// does not lead cannot write it.
    pub async fn make_signing_key(&self) -> bool {
        if self.reader().snapshot().signing_key().is_some() {
            return true;
        }
        // It takes from 30 to over 100 ms.
        let made = task::spawn_blocking(|| SigningKey::generate()?.pkcs8()).await;
        let Ok(Ok(key)) = made else { return false };
        self.write(Write::SigningKey(key.into())).await.is_ok()
    }

    /// Gives the group its signing key whenever this server leads by
    /// `leadership` and finds none; a failure is tried again after
    /// [`KEY_PAUSE`]. Two leaders after each other may both write one: the
    /// first entry counts. A state that has a key keeps one through every
    /// restore (`install_restored`), so a leader looks once in its term. Ends
    /// with the log.
    pub async fn keep_signing_key(&self, mut leadership: watch::Receiver<Leadership>) {
        while leadership.wait_for(Option::is_some).await.is_ok() {
            if !self.make_signing_key().await {
                tokio::time::sleep(KEY_PAUSE).await;
            } else if leadership.changed().await.is_err() {
                return;
            }
        }
    }

    /// The Raft group's handle, for membership and metrics.
    #[must_use]
    pub fn raft(&self) -> &Raft<TypeConfig> {
        &self.raft
    }

    /// Waits until the membership is known, then answers whether this
    /// server is its only voter: one that leads on its own. A server in a
    /// group of several must not wait to lead before it serves its peers.
    /// Never completes for a log nobody initialized.
    pub async fn sole_voter(&self) -> bool {
        let mut metrics = self.raft.metrics();
        let known = metrics
            .wait_for(|m| {
                m.membership_config
                    .membership()
                    .voter_ids()
                    .next()
                    .is_some()
            })
            .await;
        known.is_ok_and(|m| m.membership_config.membership().voter_ids().eq([self.node]))
    }

    /// Stops this server's Raft, then answers every writer still waiting.
    pub async fn shutdown(&self) {
        // A Raft that stopped already has nothing more to stop.
        let _ = self.raft.shutdown().await;
        self.waiters.fail_all(&LogError::Halted(SHUT_DOWN.into()));
    }

    /// Takes the leader's writes and commits them until `stop` is
    /// cancelled or the log halts, as `LocalLog::run_outbox` does; a write
    /// that fails halts it, unless leadership moved on or it is a worker's or
    /// a launch and too large (module docs).
    ///
    /// # Errors
    /// [`LogError::Halted`] once the log halted, or the write that failed.
    pub async fn run_outbox(self: Arc<Self>, stop: CancellationToken) -> Result<(), LogError> {
        let mut named = BTreeSet::new();
        loop {
            let (outbox, generation) = tokio::select! {
                () = stop.cancelled() => return Ok(()),
                reason = halted(&self.halt) => return Err(LogError::Halted(reason)),
                taken = self.deps.leader.next_outbox_of_generation() => taken,
            };
            // Under the restore's turn, so no restore comes between: a batch
            // taken before the leader started over is dropped (as in
            // `LocalLog`).
            let _turn = self.restoring.lock().await;
            let current = self.deps.leader.read(Leader::generation) == generation;
            let writes = commit::writes_of(outbox, &*self.deps.ids);
            for write in writes.into_iter().filter(|_| current) {
                let Some(write) = self.deps.leader.still_due(write) else {
                    continue;
                };
                let droppable = droppable(&write);
                match self.write(write).await {
                    Ok(_) => {
                        if let Some((Dropped::Launch(_), what)) = droppable {
                            named.remove(&what);
                        }
                    }
                    // The next leader writes its own.
                    Err(LogError::NotLeader(_)) => break,
                    Err(e) => {
                        if let (LogError::TooLarge(_), Some((dropped, what))) = (&e, droppable) {
                            if let Some(line) = unwritable(&mut named, what, &e) {
                                stderr(&line);
                            }
                            self.deps.leader.with(|l| match dropped {
                                Dropped::Worker(ticket) => l.failed(ticket),
                                Dropped::Launch(launch) => l.abandon_launch(&launch),
                            });
                            continue;
                        }
                        self.halt(e.to_string());
                        return Err(e);
                    }
                }
            }
        }
    }

    /// Halts the log for `reason`; the first reason stays.
    pub fn halt(&self, reason: impl Into<String>) {
        halt(&self.halt, reason.into());
    }

    /// Completes with the reason once the log or its machine halts. A
    /// single server has nothing to bring a halted machine back (FSM-2).
    pub async fn halted(&self) -> String {
        let mut machine = self.machine.halts();
        tokio::select! {
            reason = halted(&self.halt) => reason,
            Ok(reason) = machine.wait_for(Option::is_some) => reason.clone().unwrap_or_default(),
        }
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

    /// Closes its event broker: every open event stream ends, and later
    /// ones end at once. Commits go on.
    pub fn close_events(&self) {
        self.deps.events.close();
    }

    /// Why a write or a restore is refused before it starts: the log's
    /// halt, or the machine's.
    fn refusal(&self) -> Option<String> {
        self.halt.borrow().clone().or(self.machine.halted())
    }

    /// Proposes `entry` as this server's own, and waits for its outcome.
    async fn propose(&self, mut entry: Entry) -> Outcome {
        let (seq, mut outcome) = self.waiters.register();
        let mut halts = self.machine.halts();
        entry.proposer = Some(Proposal {
            node: self.node,
            seq,
        });
        // The machine answers before openraft does, and also when
        // openraft never will (a snapshot install covered the entry).
        tokio::select! {
            biased;
            answered = &mut outcome => {
                answered.unwrap_or_else(|_| Err(LogError::Halted(SHUT_DOWN.into())))
            }
            Err(e) = self.raft.client_write(entry) => {
                self.waiters.take(seq);
                Err(unwritten(&e))
            }
            // A machine that panicked in its apply answers nobody.
            Ok(reason) = halts.wait_for(Option::is_some) => {
                self.waiters.take(seq);
                let halted = LogError::Halted(reason.clone().unwrap_or_default());
                // It may have answered just before it halted.
                outcome.try_recv().unwrap_or(Err(halted))
            }
        }
    }

    /// The restore of `archive` (module docs); its state index.
    async fn restore_through_log(
        self: Arc<Self>,
        archive: Box<dyn Read + Send>,
    ) -> Result<u64, RestoreError> {
        let one = self.one_restore().await?;
        let id = self.take_upload(archive).await?;
        self.commit_one(id, one).await
    }

    /// Takes the upload `archive`; only in the turn of a restore.
    async fn take_upload(&self, archive: Box<dyn Read + Send>) -> Result<ArchiveId, RestoreError> {
        // Before it takes all of it; proposing checks it again.
        if let Some(reason) = self.refusal() {
            return Err(LogError::Halted(reason).into());
        }
        let archives = self.pulls.archives.clone();
        let held = task::spawn_blocking(move || archives.hold(archive)).await;
        held.map_err(|_| LogError::Halted(RESTORE_PANICKED.into()))?
    }

    /// The turn of a restore. The one before may wait for its commit without
    /// end: whoever waits behind it is answered once the majority is lost, too.
    async fn one_restore(&self) -> Result<OwnedMutexGuard<()>, RestoreError> {
        tokio::select! {
            biased;
            one = Arc::clone(&self.one_restore).lock_owned() => Ok(one),
            () = self.majority_lost() => Err(RestoreError::MajorityLost),
        }
    }

    /// The state's index, once a majority of the voters confirmed that this
    /// server leads and the state has what was committed then: every write
    /// acknowledged before the call, through whichever server (raft restore
    /// plan Q6). The majority is asked again for up to [`LEADER_WAIT`] while
    /// this server leads: each time it has 300 ms, which a slow disk or link
    /// can exceed. The state has no limit here: an apply can take longer, such
    /// as that of a large restore.
    ///
    /// Each round dials every voter, so many calls share one: a call that comes
    /// while one runs takes the outcome of the next, which so has all that was
    /// committed when the call came. Without a majority it may wait for both.
    ///
    /// # Errors
    /// [`LogError::NotLeader`] when this server does not lead, or no majority
    /// says so; [`LogError::Halted`], also once the log halts or stops.
    pub async fn confirmed_index(&self) -> Result<u64, LogError> {
        let committed = self.committed().await?;
        let raft = self.raft.wait(None);
        tokio::select! {
            biased;
            applied = raft.applied_index_at_least(committed, "the index") => {
                applied.map_err(|_| LogError::Halted(SHUT_DOWN.into()))?;
            }
            reason = self.halted() => return Err(LogError::Halted(reason)),
        }
        // A halted machine skips entries, and openraft counts them as applied.
        if let Some(reason) = self.refusal() {
            return Err(LogError::Halted(reason));
        }
        Ok(self.reader().snapshot().index())
    }

    /// The outcome of a round that started after this call.
    async fn committed(&self) -> Committed {
        let before = self.rounds.load(Ordering::SeqCst);
        let mut round = self.round.lock().await;
        if round.0 <= before {
            let number = self.rounds.fetch_add(1, Ordering::SeqCst) + 1;
            let asked = tokio::time::timeout(LEADER_WAIT, self.ask_majority()).await;
            let outcome = asked.unwrap_or_else(|_| Err(LogError::NotLeader(String::new())));
            *round = (number, outcome);
        }
        round.1.clone()
    }

    /// Asks until a majority confirms, or this server leads no more.
    async fn ask_majority(&self) -> Committed {
        loop {
            if let Ok((committed, _)) = self.raft.get_read_log_id().await {
                return Ok(committed.map(|id| id.index));
            }
            self.leading()?;
            tokio::time::sleep(LOST_POLL).await;
        }
    }

    /// The address other servers reach this one at.
    #[must_use]
    pub fn addr(&self) -> &str {
        &self.addr
    }

    /// Restores the archive `id`, which this server holds or takes from the
    /// one at `from`, on the group it leads (module docs); its state index.
    /// From the proposal on it goes on without its caller.
    ///
    /// # Errors
    /// [`RestoreError`]; the restore may still be applied, or is already,
    /// after [`RestoreError::MajorityLost`] and [`LogError::Halted`], and only
    /// then.
    pub async fn commit_restore(
        self: Arc<Self>,
        id: ArchiveId,
        from: &str,
    ) -> Result<u64, RestoreError> {
        let one = self.one_restore().await?;
        // Before it takes a whole archive.
        self.leading()?;
        let lacks = |why| StageError::Failed {
            addr: self.addr.clone(),
            archive: hex(&id.sha256),
            why,
        };
        // Also decodes one that is here: at the apply, writes would wait, and
        // a refusal would halt.
        let pulled = self.pulls.pull(id, from, Need::Client, STAGE_TURN).await;
        pulled.map_err(lacks)?;
        self.commit_one(id, one).await
    }

    /// [`RaftLog::commit_restore`] as the `one` restore that runs.
    async fn commit_one(
        self: Arc<Self>,
        id: ArchiveId,
        one: OwnedMutexGuard<()>,
    ) -> Result<u64, RestoreError> {
        if let Err(e) = self.spread(id).await {
            drop(self.pulls.archives.unstage());
            return Err(e);
        }
        let log = Arc::clone(&self);
        let answered = CancellationToken::new();
        let gone = answered.clone();
        let restore = tokio::spawn(async move {
            let _one = one;
            let restored = tokio::select! {
                biased;
                () = gone.cancelled() => Err(RestoreError::MajorityLost),
                _turn = log.restoring.lock() => log.propose_restore(&id).await,
            };
            // Applied, it is taken already; otherwise it only takes memory.
            drop(log.pulls.archives.unstage());
            restored
        });
        tokio::select! {
            biased;
            restored = restore => restored.map_err(|_| LogError::Halted(RESTORE_PANICKED.into()))?,
            () = self.majority_lost() => {
                // One that still waits for its turn is not proposed any more
                // (raft hardening plan Q5).
                answered.cancel();
                Err(RestoreError::MajorityLost)
            }
        }
    }

    /// Has the other members take the archive `id`, again and again, until a
    /// majority of the voters holds it and each member answered once or had
    /// [`ANSWER_WAIT`] for it. The members are those of each moment: one added
    /// after the last look is left to the gate, like one that is still at it.
    async fn spread(self: &Arc<Self>, id: ArchiveId) -> Result<(), RestoreError> {
        let until = Instant::now() + self.spread_wait;
        let mut enough = None;
        let mut holding = BTreeSet::from([self.node]);
        let mut answered = holding.clone();
        let mut asked = JoinSet::new();
        // By address: a member that came back at another one is asked there.
        let mut asking = HashMap::new();
        loop {
            self.leading()?;
            let membership = Arc::clone(&self.raft.metrics().borrow().membership_config);
            let members = membership.membership();
            for (&node, BasicNode { addr }) in members.nodes() {
                let member = (node, addr.clone());
                if holding.contains(&node) || asking.values().any(|m| *m == member) {
                    continue;
                }
                let (log, addr) = (Arc::clone(self), addr.clone());
                let again = answered.contains(&node);
                let request = asked.spawn(async move {
                    if again {
                        tokio::time::sleep(STAGE_PAUSE).await;
                    }
                    log.stage(id, node, &addr).await
                });
                asking.insert(request.id(), member);
            }
            let majority = |set: &BTreeSet<u64>| 2 * set.intersection(&holding).count() > set.len();
            if members.get_joint_config().iter().all(majority) {
                let since: Instant = *enough.get_or_insert_with(Instant::now);
                let all = members.nodes().all(|(node, _)| answered.contains(node));
                if all || since.elapsed() >= ANSWER_WAIT {
                    return Ok(());
                }
            } else if Instant::now() >= until {
                return Err(RestoreError::NoMajority);
            }
            let ended = next_answer(&mut asked).await;
            let ended = ended.and_then(|(id, staged)| Some((asking.remove(&id)?, staged)));
            let Some(((node, _), staged)) = ended else {
                continue;
            };
            answered.insert(node);
            match staged {
                Some(Ok(())) => drop(holding.insert(node)),
                Some(Err(old @ StageError::UnknownMethod(_))) => return Err(old.into()),
                // The server says why itself, if it did not take it.
                Some(Err(StageError::Taking(_) | StageError::Failed { .. })) | None => {}
            }
        }
    }

    /// Proposes the entry that restores the archive `id`.
    async fn propose_restore(&self, id: &ArchiveId) -> Result<u64, RestoreError> {
        self.leading()?;
        let payload = kiyome_codec::to_vec(id)
            .map_err(|e| LogError::from(CommitError::Failed(e.to_string())))?;
        let entry = Entry {
            kind: RESTORE_KIND,
            ignore_unknown: false,
            now: 0,
            proposer: None,
            payload,
        };
        match self.propose(entry).await {
            Ok((index, _)) => Ok(index),
            // openraft says so before the entry is in its log and after, when
            // it may be in another's or in the snapshot installed here.
            Err(LogError::NotLeader(_)) => Err(RestoreError::MajorityLost),
            Err(e) => Err(e.into()),
        }
    }

    /// Fails unless this server leads and its log runs: nothing it was to do
    /// has begun.
    fn leading(&self) -> Result<(), LogError> {
        if let Some(reason) = self.refusal() {
            return Err(LogError::Halted(reason));
        }
        if self.raft.metrics().borrow().state == ServerState::Leader {
            Ok(())
        } else {
            Err(LogError::NotLeader(String::new()))
        }
    }
}

/// The next of the requests `asked` that ends, and its answer, unless it
/// panicked; nothing if none does within [`LOST_POLL`].
async fn next_answer<T: 'static>(asked: &mut JoinSet<T>) -> Option<(task::Id, Option<T>)> {
    if asked.is_empty() {
        // The set would answer at once, again and again.
        tokio::time::sleep(LOST_POLL).await;
    }
    let next = tokio::time::timeout(LOST_POLL, asked.join_next_with_id()).await;
    match next.ok()?? {
        Ok((id, answer)) => Some((id, Some(answer))),
        Err(panicked) => Some((panicked.id(), None)),
    }
}

/// Keeps `lead` at `Some(term)` while the metrics show this server
/// leading and having applied an entry of its own, the blank one it starts
/// its term with, so every earlier commit is applied, and `resumed`, the
/// last entry in its log at the start; at `None` otherwise and once the Raft
/// stops. It changes only when leadership does. Keeps
/// `confirm` at what each report says of its majority, and tells `leader` when
/// one that was lost is back. A Raft that stops on
/// an error or a panic halts the log with it (raft hardening plan Q1), and
/// answers `waiters`.
async fn follow_leadership(
    mut metrics: watch::Receiver<RaftMetrics<u64, BasicNode>>,
    resumed: Option<LogId<u64>>,
    lead: watch::Sender<Leadership>,
    confirm: watch::Sender<Option<Confirmed>>,
    log_halt: watch::Sender<Option<String>>,
    waiters: Waiters,
    leader: LeaderHandle,
) {
    loop {
        let (leading, confirmed) = {
            let m = metrics.borrow_and_update();
            let own = m
                .last_applied
                .is_some_and(|id| id.leader_id == m.vote.leader_id && Some(id) >= resumed);
            let leading = (m.state == ServerState::Leader && own).then_some(m.current_term);
            (leading, Confirmed::of(&m, Instant::now()))
        };
        let was_lost = confirm.borrow().is_some_and(Confirmed::lost);
        if was_lost && confirmed.is_some_and(|c| !c.lost()) {
            leader.majority_back();
        }
        // First: a server seen to lead is confirmed.
        confirm.send_replace(confirmed);
        lead.send_if_modified(|l| std::mem::replace(l, leading) != leading);
        if metrics.changed().await.is_err() {
            lead.send_replace(None);
            // openraft sets the error before it ends, except when it panics.
            let ended = metrics.borrow().running_state.clone();
            match ended.err().unwrap_or(Fatal::Panicked) {
                Fatal::Stopped => {}
                e => {
                    let reason = format!("raft: {e}");
                    halt(&log_halt, reason.clone());
                    // openraft can lose a message sent while it ends, and never
                    // answer it. Its queue closed before the metrics ended: a
                    // later write is refused, an earlier one waits here. The
                    // calls without a waiter (`propose_group`,
                    // `is_initialized`, `with_raft_state`, `add_learner`,
                    // `change_membership`) can wait until the agent ends.
                    waiters.fail_all(&LogError::Halted(reason));
                }
            }
            return;
        }
    }
}

/// Sends a heartbeat every so often while the server of `log` leads, until its
/// Raft stops or the log is dropped. openraft's own come with its tick, too
/// rarely for a follower's contact (raft liveness plan Q5).
async fn heartbeats(
    log: Weak<RaftLog>,
    mut metrics: watch::Receiver<RaftMetrics<u64, BasicNode>>,
    every: Duration,
) {
    let mut ticks = tokio::time::interval(every);
    ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop {
        ticks.tick().await;
        let leads = metrics.wait_for(|m| m.state == ServerState::Leader).await;
        if leads.map(drop).is_err() {
            return;
        }
        let Some(log) = log.upgrade() else { return };
        // Fails only once Raft ended. After a panic the metrics go on saying
        // that it leads.
        if log.raft.trigger().heartbeat().await.is_err() {
            return;
        }
    }
}

/// A write of the outbox that the log drops when it is too large.
enum Dropped {
    /// A worker's, which waits for its ticket.
    Worker(Ticket),
    /// A periodic launch.
    Launch(Launch),
}

/// `write` as one that may be dropped, and what a line calls it: the evaluation
/// of a worker, or the job of a launch.
fn droppable(write: &Write) -> Option<(Dropped, String)> {
    let eval = |ticket: &Ticket, id: &str| (Dropped::Worker(*ticket), format!("evaluation {id}"));
    match write {
        Write::Plan(ticket, result) | Write::PlanJobOnce(ticket, result) => {
            Some(eval(ticket, &result.committed.eval_id))
        }
        Write::Evals(ticket, writes) => Some(eval(ticket, writes.eval_id()?)),
        // One each (`commit::writes_of`).
        Write::Launches(launches) => {
            let (launch, _) = launches.first()?;
            let Job {
                parent_id,
                namespace,
                ..
            } = &*launch.child;
            Some((
                Dropped::Launch(launch.clone()),
                format!("a launch of job {parent_id:?} in namespace {namespace:?}"),
            ))
        }
        _ => None,
    }
}

/// How many names [`unwritable`] remembers; one more, and it forgets them all.
const NAMED: usize = 1024;

/// The line that says that a write of `what` is too large; none when it was
/// `named` already: each delivery of an evaluation fails the same way, and each
/// launch of a job.
fn unwritable(named: &mut BTreeSet<String>, what: String, why: &LogError) -> Option<String> {
    if named.len() == NAMED {
        named.clear();
    }
    let line = format!("raft: {what} cannot be written: {why}");
    named.insert(what).then_some(line)
}

/// Why openraft did not write an entry: the leader to go to, or the error.
fn unwritten(e: &RaftError<u64, ClientWriteError<u64, BasicNode>>) -> LogError {
    match e.forward_to_leader() {
        Some(to) => LogError::NotLeader(
            to.leader_node
                .as_ref()
                .map_or_else(String::new, |n| n.addr.clone()),
        ),
        None => LogError::Halted(e.to_string()),
    }
}

impl Log for RaftLog {
    fn write(&self, write: Write) -> BoxFuture<'_, Result<(u64, Applied), LogError>> {
        Box::pin(async move {
            if let Some(reason) = self.refusal() {
                return Err(LogError::Halted(reason));
            }
            // What `LocalLog` applies a write with.
            let now = i64::try_from(self.deps.clock.now().as_nanosecond()).unwrap_or(i64::MAX);
            let entry =
                encode(&write, now, None).map_err(|e| CommitError::Failed(e.to_string()))?;
            // It may be large, and a majority may take long.
            drop(write);
            let len = frame_len(&entry).map_err(|e| CommitError::Failed(e.to_string()))?;
            if len > MAX_ENTRY {
                return Err(LogError::TooLarge(len));
            }
            self.propose(entry).await
        })
    }

    fn reader(&self) -> StateReader {
        self.machine.reader()
    }

    /// One restore at a time, through the log (module docs). A failure
    /// before its entry is proposed changes nothing.
    fn restore(&self, archive: Box<dyn Read + Send>) -> BoxFuture<'_, Result<u64, RestoreError>> {
        Box::pin(async move {
            // Gone only while the log is dropped, which the caller holds.
            let log = self.this.upgrade();
            let log = log.ok_or_else(|| LogError::Halted(SHUT_DOWN.into()))?;
            tokio::spawn(async move { log.restore_through_log(archive).await })
                .await
                .map_err(|_| LogError::Halted(RESTORE_PANICKED.into()))?
        })
    }

    fn hold(
        &self,
        archive: Box<dyn Read + Send>,
    ) -> BoxFuture<'_, Result<ArchiveId, RestoreError>> {
        Box::pin(async move {
            let _one = self.one_restore().await?;
            let id = self.take_upload(archive).await?;
            tokio::spawn(self.pulls.archives.clone().expire());
            Ok(id)
        })
    }

    fn events(&self) -> Option<Arc<EventBroker>> {
        Some(Arc::clone(&self.deps.events))
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::indexing_slicing)] // test-only

    use kiyome_core::{Env, RandomIdGen, SystemClock};
    use kiyome_raft::openraft::raft::VoteRequest;
    use kiyome_raft::openraft::{ChangeMembers, Membership, StoredMembership};
    use kiyome_rpc::{Reply, Router, serve_session};
    use kiyome_testkit::SeededRng;
    use ronin_structs::Evaluation;

    use super::*;
    use crate::LeaderConfig;
    use crate::deployments::DeploymentWrites;

    /// How long a test waits for what is about to happen.
    const WAIT: Duration = Duration::from_secs(20);

    // req: SEC-004 (raft restore Task 6: a refused change is told and stops
    // nothing; procfs refuses it even to root)
    #[cfg(target_os = "linux")]
    #[test]
    fn a_directory_that_stays_open_to_others_is_named() {
        let data = tempfile::tempdir().unwrap();
        let server = data.path().join("server");
        std::os::unix::fs::symlink("/proc/self", &server).unwrap();
        let line = format!(
            "raft: other users of this host may read the variables in {}: setting its mode to \
             0700 failed: Operation not permitted (os error 1)",
            server.display()
        );
        assert_eq!(shut_others_out(&server), Some(line));
    }

    // req: RFT-004 (a server that agreed to one bootstrap refuses every other
    // server, itself too, for 5 s from the last time it agreed; one that founds
    // a group refuses for as long as that takes)
    #[test]
    fn an_agreement_to_a_bootstrap_ends() {
        let start = Instant::now();
        let after = |ms| start + Duration::from_millis(ms);
        let mut may = MayBootstrap::default();
        assert!(may.allow(Some(1), start));
        assert!(!may.allow(Some(2), after(4_999)));
        assert!(may.allow(Some(1), after(4_999)));
        assert!(!may.allow(Some(2), after(9_998)));
        assert!(!may.allow(None, after(9_998)));
        assert!(may.allow(Some(2), after(9_999)));
        assert!(!may.allow(Some(1), after(9_999)));
        assert!(may.allow(None, after(14_999)));
        for other in [Some(1), Some(2), None] {
            assert!(!may.allow(other, after(3_600_000)), "{other:?}");
        }
    }

    // req: RFT-004 (a founder gives up 1 s before the first agreement it got
    // can end)
    #[test]
    fn a_founder_gives_up_in_time() {
        assert!(in_time(Duration::from_millis(3_999)));
        assert!(!in_time(Duration::from_secs(4)));
    }

    /// Raft node 2 on `dir`: alone in its group with `bootstrap`, else in none.
    async fn open(dir: &Path, bootstrap: bool) -> (Arc<RaftLog>, watch::Receiver<Leadership>) {
        try_open(dir, bootstrap).await.unwrap()
    }

    /// [`open`], or why it does not.
    async fn try_open(
        dir: &Path,
        bootstrap: bool,
    ) -> Result<(Arc<RaftLog>, watch::Receiver<Leadership>), OpenError> {
        let clock = Arc::new(SystemClock::new());
        let env = Env::new(
            clock.clone(),
            Arc::new(SeededRng::new(1)),
            Arc::new(RandomIdGen),
        );
        let deps = LogDeps {
            leader: LeaderHandle::new(Leader::new(LeaderConfig::default(), &env), clock.clone()),
            clock,
            ids: Arc::new(RandomIdGen),
            events: Arc::new(EventBroker::new(1, 0)),
            limits: Limits::DEFAULT,
        };
        let config = RaftLogConfig {
            data_dir: dir.to_path_buf(),
            node: 2,
            bootstrap,
            ..RaftLogConfig::default()
        };
        RaftLog::open(config, deps).await
    }

    /// Raft node 2 on `dir`, which leads its group alone, changed by `change`
    /// before anybody else has it.
    async fn lead(dir: &Path, change: impl FnOnce(&mut RaftLog)) -> Arc<RaftLog> {
        let (mut log, mut leadership) = open(dir, true).await;
        let leads = leadership.wait_for(Option::is_some);
        drop(tokio::time::timeout(WAIT, leads).await.unwrap().unwrap());
        // The heartbeats hold the log now and then.
        let mut own = loop {
            match Arc::try_unwrap(log) {
                Ok(own) => break own,
                Err(shared) => log = shared,
            }
            tokio::task::yield_now().await;
        };
        change(&mut own);
        Arc::new_cyclic(|this| RaftLog {
            this: this.clone(),
            ..own
        })
    }

    /// An archive of the state of `log`.
    fn archive_of(log: &RaftLog) -> io::Cursor<Vec<u8>> {
        let state = log.reader().snapshot();
        let meta = ronin_fsm::SnapshotMeta::new(1, 1, 0, ronin_fsm::Configuration::default(), 1);
        io::Cursor::new(crate::snapshot::save(&state, &meta, 0).unwrap())
    }

    // req: SNAP-001, API-003 (raft hardening Q5: a restore whose caller was told
    // that the majority is lost while it waited for the outbox is not proposed
    // once the majority is back)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_restore_that_was_answered_is_not_proposed() {
        let dir = tempfile::tempdir().unwrap();
        let confirm = watch::Sender::new(Some(Confirmed::Alone));
        let log = lead(dir.path(), |own| own.confirmed = confirm.subscribe()).await;
        let turn = log.restoring.lock().await;
        let restore = tokio::spawn({
            let (log, archive) = (Arc::clone(&log), archive_of(&log));
            async move { log.restore(Box::new(archive)).await }
        });
        let ago = Instant::now().checked_sub(QUORUM_LOST).unwrap();
        confirm.send_replace(Some(Confirmed::At(ago)));
        let answer = tokio::time::timeout(WAIT, restore).await.unwrap().unwrap();
        assert!(
            matches!(answer, Err(RestoreError::MajorityLost)),
            "{answer:?}"
        );
        confirm.send_replace(Some(Confirmed::Alone));
        let at = || {
            let logged = log.raft.metrics().borrow().last_log_index;
            (logged, log.reader().snapshot().index())
        };
        let before = at();
        drop(turn);
        // The next one has its turn once this one has ended.
        let next = tokio::time::timeout(WAIT, log.one_restore.lock()).await;
        drop(next.unwrap());
        assert_eq!(at(), before);
        assert!(log.pulls.archives.unstage().is_none(), "its state stays");
        log.shutdown().await;
    }

    // req: RFT-002, WIRE-001 (many questions for the index at once make two rounds to
    // the majority: one runs, and who comes meanwhile shares the next. None takes the
    // outcome of a round that had begun before it asked)
    #[tokio::test]
    async fn questions_for_the_index_share_a_round() {
        let dir = tempfile::tempdir().unwrap();
        let log = lead(dir.path(), |_| ()).await;
        let index = log.confirmed_index().await.unwrap();
        let rounds = || log.rounds.load(Ordering::SeqCst);
        assert_eq!(rounds(), 1);
        let asks = |n| {
            let mut all = tokio::task::JoinSet::new();
            for _ in 0..n {
                let log = Arc::clone(&log);
                all.spawn(async move { log.confirmed_index().await });
            }
            all
        };
        for answer in asks(1000).join_all().await {
            assert_eq!(answer, Ok(index));
        }
        assert!(rounds() <= 3, "{}", rounds());

        // One runs that had begun before they came.
        let (before, old) = (rounds(), || Err(LogError::Halted("old".into())));
        let mut running = log.round.lock().await;
        let mut all = asks(100);
        let none = tokio::time::timeout(Duration::from_millis(50), all.join_next()).await;
        assert!(none.is_err(), "{none:?}");
        *running = (before, old());
        drop(running);
        assert!(all.join_all().await.iter().all(|a| *a == Ok(index)));
        assert_eq!(rounds(), before + 1);
        log.shutdown().await;
    }

    /// Answers [`METHOD_STAGE`] with [`STILL_TAKING`] every first time, and
    /// that it holds the archive every second.
    #[derive(Clone, Default)]
    struct Slow(Arc<AtomicU64>);

    impl Router for Slow {
        fn call(
            &self,
            method: String,
            _: Vec<u8>,
            _: std::net::SocketAddr,
        ) -> impl Future<Output = Reply> + Send {
            assert_eq!(method, METHOD_STAGE);
            std::future::ready(match self.0.fetch_add(1, Ordering::Relaxed) % 2 {
                0 => Err(STILL_TAKING.into()),
                _ => Ok(ronin_rpc::encode(&()).unwrap()),
            })
        }
    }

    // req: SNAP-001, RFT-002 (raft hardening Q4: a member that vanishes while it
    // is asked to take an archive is asked again soon after it is back, and one
    // that is still at it until it is done)
    #[tokio::test]
    async fn a_member_that_vanishes_is_asked_again() {
        let dir = tempfile::tempdir().unwrap();
        let log = lead(dir.path(), |_| ()).await;
        let member = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = member.local_addr().unwrap().to_string();
        let (vanishes, gone) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let (mut mute, mut vanishes) = (Vec::new(), Some(vanishes));
            loop {
                let (mut io, peer) = member.accept().await.unwrap();
                let byte = tokio::io::AsyncReadExt::read_u8(&mut io).await.unwrap();
                // Its Raft never answers, nor does the first session.
                if byte == ronin_rpc::SESSION_BYTE {
                    let Some(vanishes) = vanishes.take() else {
                        let (io, config) = (Box::new(io), ronin_rpc::session_config());
                        tokio::spawn(serve_session(io, peer, Slow::default(), config));
                        continue;
                    };
                    vanishes.send(()).unwrap();
                }
                mute.push(io);
            }
        });
        let add = BTreeMap::from([(3, BasicNode::new(&addr))]);
        let raft = log.raft.clone();
        // It never commits: both voters must hold the archive.
        let adding = tokio::spawn(async move {
            let add = ChangeMembers::AddVoters(add);
            raft.change_membership(add, true).await
        });
        let voters = |m: &RaftMetrics<_, _>| m.membership_config.voter_ids().count() == 2;
        let added = log.raft.wait(Some(WAIT));
        added.metrics(voters, "two voters").await.unwrap();
        let id = ArchiveId {
            sha256: [7; 32],
            size: 1,
        };
        let spreading = Arc::clone(&log);
        let spreading = tokio::spawn(async move { spreading.spread(id).await });
        let asked = tokio::time::timeout(WAIT, gone).await;
        asked.expect("it is asked").unwrap();
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(20)).await;
        tokio::time::resume();
        // 25 s in all: it is asked twice more, each time a second later.
        let spread = tokio::time::timeout(Duration::from_secs(5), spreading).await;
        spread.expect("it is asked again").unwrap().unwrap();
        let taking = log.stage(id, 3, &addr).await.unwrap_err();
        let want = format!("server {addr} is still taking the archive");
        assert_eq!(taking.to_string(), want);
        adding.abort();
        log.shutdown().await;
    }

    // req: SNAP-001, RFT-002 (raft hardening Q4: a restore of an archive that the
    // leader holds does not wait for the end of a slow pull of another one)
    #[tokio::test]
    async fn a_restore_waits_behind_another_pull_for_a_turn_only() {
        let dir = tempfile::tempdir().unwrap();
        let log = lead(dir.path(), |_| ()).await;
        let id = log.hold(Box::new(archive_of(&log))).await.unwrap();
        drop(log.pulls.archives.unstage());
        // It takes the connection and never answers.
        let mute = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let other = ArchiveId {
            sha256: [7; 32],
            size: 1,
        };
        let from = mute.local_addr().unwrap().to_string();
        log.pulls.start(other, 99, &from);
        let restore = Arc::clone(&log);
        // Port 1 is closed: it is not asked for what is here.
        let restore = tokio::spawn(async move { restore.commit_restore(id, "127.0.0.1:1").await });
        tokio::time::pause();
        tokio::task::yield_now().await;
        tokio::time::advance(STAGE_TURN / 2).await;
        assert!(!restore.is_finished(), "it does not wait for its turn");
        tokio::time::advance(STAGE_TURN / 2).await;
        tokio::time::resume();
        let restored = tokio::time::timeout(Duration::from_secs(10), restore).await;
        let index = restored.expect("it waits for the other one").unwrap();
        assert_eq!(index.unwrap(), log.reader().snapshot().index());
        drop(mute);
        log.shutdown().await;
    }

    /// The leadership and the halt that [`follow_leadership`] leaves behind
    /// when the metrics of a leader end with `running_state`, and what a
    /// writer that still waits is told.
    async fn ended_with(
        running_state: Result<(), Fatal<u64>>,
    ) -> (Leadership, Option<String>, Option<Outcome>) {
        let vote = Vote::new_committed(1, 1);
        let metrics = RaftMetrics {
            running_state,
            state: ServerState::Leader,
            current_term: 1,
            vote,
            last_applied: Some(LogId::new(vote.leader_id, 1)),
            ..RaftMetrics::new_initial(1)
        };
        let (lead, leadership) = watch::channel(None);
        let log_halt = watch::Sender::new(None);
        let metrics = watch::channel(metrics).1;
        let confirm = watch::Sender::new(None);
        let waiters = Waiters::default();
        let mut outcome = waiters.register().1;
        let told = waiters.clone();
        let leader = lone_leader();
        follow_leadership(metrics, None, lead, confirm, log_halt.clone(), told, leader).await;
        let halted = log_halt.borrow().clone();
        (*leadership.borrow(), halted, outcome.try_recv().ok())
    }

    fn lone_leader() -> LeaderHandle {
        let clock = Arc::new(SystemClock::new());
        let env = Env::new(
            clock.clone(),
            Arc::new(SeededRng::new(1)),
            Arc::new(RandomIdGen),
        );
        LeaderHandle::new(Leader::new(LeaderConfig::default(), &env), clock)
    }

    // req: spec 05 §3, RFT-002 (a majority that was lost for as long as the
    // heartbeats are refused starts their timers over when it is back; a shorter
    // gap and the first answer after an election do not)
    #[tokio::test]
    async fn the_leader_is_told_that_its_majority_is_back() {
        for (before, now, told) in [
            (Some(2000), Some(0), true),
            (Some(2000), Some(2000), false),
            (Some(1000), Some(0), false),
            (None, Some(0), false),
            (Some(2000), None, false),
        ] {
            let report = |ago| RaftMetrics {
                millis_since_quorum_ack: ago,
                ..RaftMetrics::new_initial(1)
            };
            let leader = lone_leader();
            let was = Confirmed::of(&report(before), Instant::now());
            let confirm = watch::Sender::new(was);
            // Its sender is gone: one look, then the end.
            let metrics = watch::channel(report(now)).1;
            follow_leadership(
                metrics,
                None,
                watch::Sender::new(None),
                confirm,
                watch::Sender::new(None),
                Waiters::default(),
                leader.clone(),
            )
            .await;
            assert_eq!(leader.deaf(), told, "{before:?} {now:?}");
        }
    }

    // req: RFT-002 (raft hardening Q1: metrics that end without an error are
    // those of a Raft that panicked; it may have lost a write without a word)
    #[tokio::test]
    async fn a_raft_that_panics_halts_the_log() {
        let halted = String::from("raft: panicked");
        let told = Some(Err(LogError::Halted(halted.clone())));
        assert_eq!(ended_with(Ok(())).await, (None, Some(halted), told));
    }

    // req: RFT-002 (raft hardening Q1: a graceful stop is no halt; the shutdown
    // answers the writers)
    #[tokio::test]
    async fn a_raft_that_was_shut_down_halts_nothing() {
        assert_eq!(ended_with(Err(Fatal::Stopped)).await, (None, None, None));
    }

    // req: SNAP-001, RFT-003 (raft hardening Q3: a disk that fills up while an
    // upload arrives stops that restore, not the log)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_full_disk_stops_a_restore_and_no_write() {
        static LOOKS: AtomicU64 = AtomicU64::new(0);
        let dir = tempfile::tempdir().unwrap();
        // Its own archives, whose disk is full from the second look on.
        let log = lead(dir.path(), |own| {
            own.pulls.archives.free = |_| match LOOKS.fetch_add(1, Ordering::Relaxed) {
                0 => Ok(u64::MAX),
                _ => Ok(0),
            };
        });
        let log = log.await;
        let write = |id: &str| {
            let eval = Evaluation {
                id: id.into(),
                ..Evaluation::default()
            };
            log.write(Write::Deployments(DeploymentWrites {
                evals: vec![Arc::new(eval)],
                ..DeploymentWrites::default()
            }))
        };
        let (index, _) = write("before").await.unwrap();
        let upload = archive_of(&log).chain(io::repeat(0).take(20 << 20));
        let full = log.restore(Box::new(upload)).await.unwrap_err();
        assert!(
            matches!(full, RestoreError::NoSpace { free: 0, .. }),
            "{full:?}"
        );
        assert_eq!(LOOKS.load(Ordering::Relaxed), 2);
        let restores = dir.path().join("server/restores");
        assert_eq!(restores.read_dir().unwrap().count(), 0);
        assert_eq!(write("after").await.unwrap().0, index + 1);
        log.shutdown().await;
    }

    // req: RFT-002 (raft hardening Q1: openraft itself ends its metrics so: a
    // panic of its core halts the log and ends the heartbeats, a shutdown, also
    // while a write waits, or a dropped log does not)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn only_a_panic_of_openraft_halts_the_log() {
        let wait = Duration::from_secs(20);
        for (how, want) in [
            ("panic", Some("raft: panicked".to_owned())),
            ("shutdown", None),
            ("drop", None),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let (log, mut leadership) = open(dir.path(), true).await;
            let leads = leadership.wait_for(Option::is_some);
            drop(tokio::time::timeout(wait, leads).await.unwrap().unwrap());
            let mut halt = log.halt.subscribe();
            let (weak, metrics) = (Arc::downgrade(&log), log.raft.metrics());
            let beats = || heartbeats(weak.clone(), metrics.clone(), Duration::from_millis(1));
            let early = tokio::time::timeout(Duration::from_millis(50), beats()).await;
            assert!(early.is_err(), "it leads");
            match how {
                "panic" => {
                    log.raft.external_request(|_| panic!("the core of Raft"));
                    let halted = tokio::time::timeout(wait, log.halted());
                    assert_eq!(halted.await.ok(), want);
                }
                "shutdown" => {
                    // Whoever holds the leader keeps the apply waiting.
                    let (release, held) = std::sync::mpsc::channel::<()>();
                    let (holds, holding) = std::sync::mpsc::channel();
                    let leader = log.deps.leader.clone();
                    let holder = std::thread::spawn(move || {
                        leader.with(|_| {
                            holds.send(()).unwrap();
                            held.recv().unwrap_err();
                        });
                    });
                    holding.recv().unwrap();
                    let before = log.raft.metrics().borrow().last_log_index;
                    let write = tokio::spawn({
                        let log = Arc::clone(&log);
                        async move {
                            log.write(Write::Deployments(DeploymentWrites::default()))
                                .await
                        }
                    });
                    let logged = log.raft.wait(Some(wait));
                    let logged = logged.metrics(|m| m.last_log_index > before, "the write");
                    logged.await.unwrap();
                    assert!(!write.is_finished());
                    log.shutdown().await;
                    let answer = write.await.unwrap();
                    assert!(matches!(answer, Err(LogError::Halted(_))), "{answer:?}");
                    drop(release);
                    holder.join().unwrap();
                    assert_eq!(log.machine.halted(), None);
                }
                _ => {}
            }
            if how != "drop" {
                let ended = tokio::time::timeout(wait, beats()).await;
                assert!(ended.is_ok(), "{how}: the heartbeats go on");
            }
            drop(log);
            let ended = tokio::time::timeout(wait, beats()).await;
            assert!(ended.is_ok(), "{how}: the heartbeats outlive the log");
            // Ends once `follow_leadership` has, the last to hold the halt.
            let ended = async { while halt.changed().await.is_ok() {} };
            let ended = tokio::time::timeout(wait, ended).await;
            assert!(ended.is_ok(), "{how}: the metrics do not end");
            assert_eq!(*halt.borrow(), want, "{how}");
        }
    }

    // req: RFT-004 (another server's Raft can reach a founder between its look
    // at Raft and the moment its group's ID is stored: it keeps no ID)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_founder_that_another_group_reached_keeps_no_id() {
        let dir = tempfile::tempdir().unwrap();
        let (log, _) = open(dir.path(), false).await;
        let founding = log.found().unwrap();
        let vote = Vote::new(1, 9);
        log.raft.vote(VoteRequest::new(vote, None)).await.unwrap();
        let published = log.raft.wait(Some(Duration::from_secs(20)));
        published.metrics(|m| m.vote == vote, "").await.unwrap();
        let want = "creating the Raft group: another Raft group reached this server meanwhile";
        assert_eq!(founding.name_group(), Err(want.into()));
        assert_eq!(log.group().get(), None);
        assert!(!dir.path().join("server/raft-group").exists());
        log.shutdown().await;
    }

    /// Has server 9's vote reach the founder after its last look at Raft, and
    /// `founding` start its group, which openraft refuses.
    async fn overtaken(founding: &Founding<'_>) {
        let vote = VoteRequest::new(Vote::new(1, 9), None);
        founding.log.raft.vote(vote).await.unwrap();
        let alone = BTreeMap::from([(2, BasicNode::default())]);
        let why = founding.start(alone).await.unwrap_err();
        assert!(why.starts_with("not allowed to initialize"), "{why}");
    }

    // req: RFT-004 (raft hardening Q6: a founder whose start openraft refuses
    // forgets the ID it made, so that another group can take it in; for a while
    // it agrees only with the server that reached it)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_refused_founder_forgets_its_group() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("server/raft-group");
        let (log, _) = open(dir.path(), false).await;
        let founding = log.found().unwrap();
        founding.name_group().unwrap();
        assert_ne!(log.group().get(), None);
        assert!(file.exists());
        overtaken(&founding).await;
        assert_eq!(log.group().get(), None);
        assert!(!file.exists());
        drop(founding);
        log.allow_bootstrap(8).unwrap_err();
        log.allow_bootstrap(9).unwrap();
        assert!(log.join_group([5; GROUP_LEN]));
        let stored = std::fs::read_to_string(&file).unwrap();
        assert_eq!(stored.trim(), group_hex(&[5; GROUP_LEN]));
        log.shutdown().await;
    }

    // req: RFT-004 (raft hardening Q6: an ID that cannot be deleted is forgotten
    // all the same, and the operator is told which file to delete)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_forgotten_group_whose_file_stays_is_told() {
        let undeletable = |file: &Path| {
            std::fs::remove_file(file).unwrap();
            std::fs::create_dir(file).unwrap();
        };
        let dir = tempfile::tempdir().unwrap();
        let groups = GroupFile::new(dir.path());
        groups.found(|| Ok(())).unwrap();
        let file = dir.path().join("raft-group");
        undeletable(&file);
        let why = groups.forget().unwrap_err().to_string();
        assert!(why.contains(&file.display().to_string()), "{why}");
        assert_eq!(groups.group().get(), None);

        let (log, _) = open(dir.path(), false).await;
        let founding = log.found().unwrap();
        founding.name_group().unwrap();
        undeletable(&dir.path().join("server/raft-group"));
        overtaken(&founding).await;
        assert_eq!(log.group().get(), None);
        log.shutdown().await;
    }

    // req: RFT-004 (raft hardening Q6: only the ID this server made is
    // forgotten, not that of a group which took it in while it founded one)
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_refused_founder_keeps_the_group_it_joined() {
        let dir = tempfile::tempdir().unwrap();
        let (log, _) = open(dir.path(), false).await;
        let founding = log.found().unwrap();
        assert!(log.join_group([5; GROUP_LEN]));
        founding.name_group().unwrap();
        overtaken(&founding).await;
        assert_eq!(log.group().get(), Some([5; GROUP_LEN]));
        assert!(dir.path().join("server/raft-group").exists());
        log.shutdown().await;
    }

    // req: RFT-003 (raft hardening, Task 4: a start without a snapshot that
    // covers the state, or with a log that cannot be read, says what to do, and
    // to copy first what may be the last copy)
    #[tokio::test]
    async fn a_start_without_a_covering_snapshot_says_what_to_do() {
        kiyome_raft::openraft::declare_raft_types!(
            Other:
                D = String,
                R = (),
                NodeId = char,
                Node = BasicNode,
                SnapshotData = crate::raft::ArchiveBuf,
        );

        let dir = tempfile::tempdir().unwrap();
        let server = dir.path().join("server");
        let uncovered = StartError::NoSnapshot {
            applied: LogId::default(),
            last_log: None,
            snapshot: None,
        };
        let why = unpaired(uncovered, &server).to_string();
        let start = "raft log: no stored snapshot covers the state machine";
        assert!(why.starts_with(start), "{why}");
        assert!(why.ends_with(&way_out(&server, Some("snapshot"))), "{why}");

        std::fs::create_dir(&server).unwrap();
        let db = server.join("raft.db");
        for opens in [false, true] {
            if opens {
                std::fs::remove_file(&db).unwrap();
                // Its vote does not decode.
                let mut store = RedbLogStore::<Other>::open(&db).unwrap();
                store.save_vote(&Vote::new(1, 'x')).await.unwrap();
            } else {
                std::fs::write(&db, b"no database").unwrap();
            }
            let why = try_open(dir.path(), false).await.map(drop).unwrap_err();
            let why = why.to_string();
            let start = format!("raft log store {}: ", db.display());
            assert!(why.starts_with(&start), "{why}");
            let end = format!(
                "The file may still be good: another agent may run on this directory, the disk or \
                 the access rights may be at fault, or another ronin version may read it. In a \
                 group of several servers, put no older copy in its place: it has forgotten \
                 votes. If this was the only server of its group, first copy {} elsewhere: it may \
                 hold the only copy of the state, or of the last writes. If the file is damaged, \
                 delete the whole server directory to start as a new server",
                db.display()
            );
            assert!(why.ends_with(&end), "{why}");
            assert!(db.exists());
        }
    }

    // req: RFT-002 (raft liveness Q5: an evaluation whose write is too large is
    // named once, not once a delivery)
    #[test]
    fn an_unwritable_evaluation_is_named_once() {
        let mut named = BTreeSet::new();
        let mut line = |eval: &str| {
            unwritable(
                &mut named,
                format!("evaluation {eval}"),
                &LogError::TooLarge(9),
            )
        };
        let why = "the write is too large for the Raft log (9 bytes, at most 16777216)";
        let of = |eval| Some(format!("raft: evaluation {eval} cannot be written: {why}"));
        assert_eq!(line("e1"), of("e1"));
        assert_eq!(line("e1"), None);
        assert_eq!(line("e2"), of("e2"));
        assert_eq!([line("e1"), line("e2")], [None, None]);
        // Forgotten once it named as many as it remembers.
        for i in 2..NAMED {
            assert!(line(&format!("other{i}")).is_some());
        }
        assert_eq!(line("e1"), of("e1"));
    }

    // req: RFT-002 (request limits plan, Task 3: a launch that is too large is
    // named by its job)
    #[test]
    fn a_launch_is_named_by_its_job() {
        let launch = Launch {
            child: Arc::new(Job {
                id: "p/periodic-1".into(),
                parent_id: "p".into(),
                namespace: "default".into(),
                ..Job::default()
            }),
            launch_time: jiff::Timestamp::UNIX_EPOCH,
            forced: false,
        };
        let (dropped, what) = droppable(&Write::Launches(vec![(launch, "e".into())])).unwrap();
        assert!(matches!(dropped, Dropped::Launch(_)));
        assert_eq!(what, "a launch of job \"p\" in namespace \"default\"");
    }

    // req: RFT-002 (raft restore Q7: a request that panics counts as one that
    // failed, and while nobody is asked the leader waits all the same: it must
    // not keep a runtime thread from its heartbeats)
    #[tokio::test(start_paused = true)]
    async fn a_member_whose_request_panics_is_asked_again() {
        let mut asked = JoinSet::new();
        let panics = asked.spawn(async { panic!("a stage request") }).id();
        assert_eq!(next_answer::<()>(&mut asked).await, Some((panics, None)));
        let answers = asked.spawn(async {}).id();
        assert_eq!(next_answer(&mut asked).await, Some((answers, Some(()))));
        let begun = tokio::time::Instant::now();
        assert_eq!(next_answer(&mut asked).await, None);
        assert_eq!(begun.elapsed(), LOST_POLL, "nobody is asked");
        asked.spawn(std::future::pending());
        assert_eq!(next_answer(&mut asked).await, None);
        assert_eq!(begun.elapsed(), 2 * LOST_POLL);
    }

    // req: RFT-002 (raft safety Q7: a majority's answer grows old also while
    // the metrics stand still; without one there is none, and the only voter
    // needs none)
    #[test]
    fn a_majority_is_counted_from_its_answer() {
        let voters = |ids: &[u64]| {
            let nodes = ids.iter().map(|n| (*n, BasicNode::default()));
            let nodes = nodes.collect::<BTreeMap<_, _>>();
            let members = Membership::new(vec![ids.iter().copied().collect()], nodes);
            Arc::new(StoredMembership::new(None, members))
        };
        let now = Instant::now();
        let mut m = RaftMetrics::new_initial(1);
        assert_eq!(Confirmed::of(&m, now), None);
        m.membership_config = voters(&[1, 2, 3]);
        assert_eq!(Confirmed::of(&m, now), None);
        m.millis_since_quorum_ack = Some(40);
        let at = now.checked_sub(Duration::from_millis(40)).unwrap();
        assert_eq!(Confirmed::of(&m, now), Some(Confirmed::At(at)));
        m.membership_config = voters(&[1]);
        assert_eq!(Confirmed::of(&m, now), Some(Confirmed::Alone));
        // It leads as a learner of a single voter: not its own majority.
        m.membership_config = voters(&[2]);
        assert_eq!(Confirmed::of(&m, now), Some(Confirmed::At(at)));
    }

    // req: RFT-002 (raft liveness Q4: a majority is lost 2 s after its last
    // answer, or after 5 s in a row without a leader; a leader known in
    // between starts them anew)
    #[test]
    fn a_majority_is_lost_after_two_or_five_seconds() {
        let start = tokio::time::Instant::now();
        let at = |ms| start + Duration::from_millis(ms);
        let ago = |ms| Some(Duration::from_millis(ms));
        let since = &mut None;
        assert!(!lost(since, ago(1999), false, at(0)));
        assert!(lost(since, ago(2000), false, at(0)));
        for (confirmed, follows) in [(ago(0), false), (None, true)] {
            *since = None;
            assert!(!lost(since, None, false, at(0)));
            assert!(!lost(since, None, false, at(4999)));
            assert!(!lost(since, confirmed, follows, at(5000)));
            assert!(!lost(since, None, false, at(6000)));
            assert!(!lost(since, None, false, at(10_999)));
            assert!(lost(since, None, false, at(11_000)));
        }
        assert!(!lost(since, None, true, at(60_000)));
    }

    // req: RFT-002 (raft safety Q1: a group that cannot be stored is
    // reported once, not per attempt or per peer that sends it again)
    #[test]
    fn a_failed_store_is_reported_once() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("raft-group")).unwrap();
        let lines = Mutex::new(Vec::new());
        let say = |line: &str| lines.lock().unwrap().push(line.to_owned());
        let file = GroupFile::new(dir.path());
        assert!(file.join([0x11; GROUP_LEN], say));
        assert!(!file.join([0x11; GROUP_LEN], say));
        file.keep();
        let lines = lines.lock().unwrap();
        assert_eq!(lines.len(), 2, "{lines:?}");
        assert_eq!(
            lines[0],
            "raft: joined group 11111111111111111111111111111111"
        );
        assert!(
            lines[1].starts_with("raft: cannot store the Raft group: "),
            "{lines:?}"
        );
    }
}
