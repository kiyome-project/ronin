//! The snapshot archives that restore entries name (raft restore plan Q2,
//! Q3; SNAP-001).
//!
//! An archive is kept as it was sent, in
//! `<data_dir>/server/restores/<sha256 in hex>.snap`. An entry that names it
//! is in this server's log only after its file is on disk (the gate of the
//! RPC listener), so nothing is
//! deleted while the server runs. Opening the log deletes what an
//! interrupted upload left, and each archive no entry in the log names, but
//! only when it starts from a stored snapshot: an entry leaves the log once a
//! snapshot covers it, so without one such an archive may be the last copy of
//! a state whose log was lost.
//!
//! The state decoded while the archive arrived is kept until the entry is
//! applied, for one archive at a time. Without it, after a restart for
//! example, the file is decoded again. One taken before any entry named it
//! ([`Pulls::pull`]) is kept for [`UNNAMED_FOR`] at most: its restore may never
//! be proposed, or its entry never be applied here.
//!
//! A server that lacks an archive takes it in parts from one that has it
//! ([`Pulls`]). It counts only once its size and its hash are those it was
//! asked for by.
//!
//! [`Archives::has`] looks at a file's name and size only. Whoever reads the
//! file and finds that it is not its archive renames it to `<sha256>.damaged`
//! (raft hardening plan Q2), so that the archive is taken again; a start
//! deletes it when it would delete the archive. A server that is asked to
//! take an archive it holds decodes it for that ([`Pulls::pull`]): what is
//! wrong shows before a restore is in the log, not when it is applied, which
//! halts. An archive is refused before it leaves less than [`DISK_RESERVE`]
//! free (Q3).

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::fs::{self, File};
use std::io::{self, Cursor, Read, Seek as _, SeekFrom, Write as _};
use std::os::unix::fs::MetadataExt as _;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use kiyome_rpc::{Pool, TokioNet};
use ronin_fsm::archive::{Archive, ArchiveError, read_archive_with_limits};
use ronin_fsm::{ArchiveStateError, Limits};
use ronin_rpc::{
    ArchivePart, ArchiveRequest, Group, METHOD_ARCHIVE, decode as body, encode, pool_config,
};
use ronin_state::{Decoded, StateStore};
use sha2::{Digest as _, Sha256};
use tokio::runtime::Handle;
use tokio::sync::OwnedMutexGuard;
use tokio::task::JoinHandle;
use tokio::time::Instant;
use uuid::Uuid;

use super::entry::ArchiveId;
use super::listener::REPLY_WRITE_DEADLINE;
use super::log::{SPREAD_WAIT, stderr};
use super::machine::{UNLIMITED, lock};
use crate::log::RESTORE_PANICKED;
use crate::snapshot::{NO_SPACE, RestoreError, decode_upload};

/// What an archive is taken for (request limits plan Q7).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Need {
    /// A restore that a client asks this server for, which leads: the limits of
    /// an upload hold, also for an archive that is here. Refused, it halts
    /// nobody: no log names it for this restore yet.
    Client,
    /// A restore that the leader may propose; it held the limits.
    Leader,
    /// The log's entry at this index.
    Entry(u64),
}

impl Need {
    fn entry(self) -> Option<u64> {
        match self {
            Self::Entry(index) => Some(index),
            Self::Client | Self::Leader => None,
        }
    }
}

/// A decoded archive.
#[derive(Debug)]
pub(crate) struct Staged {
    id: ArchiveId,
    /// The index of the log's entry it was taken for, if there was one.
    entry: Option<u64>,
    index: u64,
    state: Decoded,
    since: Instant,
}

/// The state decoded last, until it is applied.
#[derive(Debug, Default)]
struct Staging {
    held: Option<Staged>,
    /// The last entry of the log that is applied, or covered by a snapshot.
    applied: Option<u64>,
}

/// The archives of a server. Clones share them. See the module docs.
///
/// shortcut: each restore costs the disk space of its archive until the next
/// start; delete archives while the server runs once that is too much.
#[derive(Debug, Clone)]
pub(crate) struct Archives {
    dir: PathBuf,
    limits: Limits,
    staging: Arc<Mutex<Staging>>,
    /// The archives the log's entries name, by their index; also of entries
    /// it lost since.
    named: Arc<Mutex<BTreeMap<u64, ArchiveId>>>,
    /// Whether a file may have got its name without `dir` being synced since.
    renamed: Arc<Mutex<bool>>,
    /// The bytes free on the file system of a directory; tests replace it.
    pub(super) free: fn(&Path) -> io::Result<u64>,
}

impl Archives {
    /// The archives in `server_dir`; later ones are held within `limits`.
    pub(crate) fn open(server_dir: &Path, limits: Limits) -> io::Result<Self> {
        let dir = server_dir.join("restores");
        fs::create_dir_all(&dir)?;
        Ok(Self {
            dir,
            limits,
            staging: Arc::default(),
            named: Arc::default(),
            // By a server that crashed.
            renamed: Arc::new(Mutex::new(true)),
            free: free_space,
        })
    }

    /// Notes that the log's entry at `index` names the archive `id`.
    pub(crate) fn name(&self, index: u64, id: ArchiveId) {
        lock(&self.named).insert(index, id);
    }

    /// The archives named from the log's entry `first` on.
    pub(crate) fn named(&self, first: u64) -> Vec<ArchiveId> {
        lock(&self.named)
            .range(first..)
            .map(|(_, id)| *id)
            .collect()
    }

    /// Deletes what interrupted uploads left, and the archives, damaged ones
    /// too, that are not named by the log. Those stay on a server that did not
    /// start from a `snapshot` (module docs); returns what to tell the operator
    /// then.
    pub(crate) fn tidy(&self, snapshot: bool) -> io::Result<Option<String>> {
        let named = self.named(0);
        let of = |id: &ArchiveId| [self.path(&id.sha256), self.damaged(&id.sha256)];
        let named: Vec<_> = named.iter().flat_map(of).collect();
        let mut unnamed = kept(&self.dir)?;
        unnamed.extend(damaged(&self.dir)?);
        unnamed.retain(|path| !named.contains(path));
        let mut line = None;
        if !snapshot && !unnamed.is_empty() {
            unnamed.clear();
            line = Some(format!(
                "raft: keeping archives in {} that the log does not name: a restore that failed \
                 leaves one, but if this server lost its log, one may be the last copy of its \
                 state: then copy them elsewhere, as the first start with a stored snapshot \
                 deletes them",
                self.dir.display()
            ));
        }
        for path in unnamed.into_iter().chain(files(&self.dir, 32, "tmp")?) {
            fs::remove_file(path)?;
        }
        Ok(line)
    }

    /// Where the archive `sha256` is kept.
    pub(crate) fn path(&self, sha256: &[u8; 32]) -> PathBuf {
        self.dir.join(hex(sha256) + ".snap")
    }

    /// What a file of [`Archives::path`] that is not its archive is renamed to.
    pub(super) fn damaged(&self, sha256: &[u8; 32]) -> PathBuf {
        self.path(sha256).with_extension(DAMAGED)
    }

    /// Reads, checks and decodes `archive`, and keeps it, on disk for good;
    /// its state is staged. One that is refused leaves nothing behind; only
    /// when the last sync fails its file stays, as an earlier entry may name
    /// it too, but does not count before a sync succeeds. Blocks for as long
    /// as the archive takes to arrive and to decode.
    ///
    /// # Errors
    /// [`RestoreError`] for an archive that is not valid or over the limits,
    /// one no server could apply, and a file that cannot be written.
    pub(crate) fn hold(&self, archive: Box<dyn Read + Send>) -> Result<ArchiveId, RestoreError> {
        self.keep(archive, None)
    }

    /// Keeps the archive `id` that `archive` reads from another server, as
    /// [`Archives::hold`] does; never writes more than its size. For an entry
    /// of the log its state is staged only until that one is applied.
    ///
    /// # Errors
    /// Those of [`Archives::hold`], the limits only for [`Need::Client`], and
    /// when it is not the archive `id`.
    pub(crate) fn fetch(
        &self,
        id: &ArchiveId,
        need: Need,
        archive: impl Read,
    ) -> Result<(), RestoreError> {
        self.keep(archive, Some((id, need))).map(drop)
    }

    fn keep(
        &self,
        archive: impl Read,
        want: Option<(&ArchiveId, Need)>,
    ) -> Result<ArchiveId, RestoreError> {
        self.room(want.map_or(0, |(id, _)| id.size))?;
        // At most one state beside the one in use.
        drop(self.unstage());
        let tmp = self.dir.join(format!("{}.tmp", Uuid::new_v4().simple()));
        let held = self.receive(archive, want, &tmp);
        if held.is_err() {
            // The next start deletes it otherwise.
            let _ = fs::remove_file(&tmp);
        }
        held
    }

    /// [`Archives::keep`] by way of the temporary file `tmp`.
    fn receive(
        &self,
        archive: impl Read,
        want: Option<(&ArchiveId, Need)>,
        tmp: &Path,
    ) -> Result<ArchiveId, RestoreError> {
        let mut file = File::create_new(tmp).map_err(failed)?;
        let mut unlooked = 0;
        let write = |part: &[u8]| {
            file.write_all(part).map_err(failed)?;
            unlooked += part.len();
            if unlooked >= LOOK_EVERY {
                unlooked = 0;
                self.room(0)?;
            }
            Ok(())
        };
        let limits = self.limits_for(want.map_or(Need::Client, |(_, need)| need));
        let size = want.map_or(u64::MAX, |(id, _)| id.size);
        let (id, archive) = read(archive, write, size, limits)?;
        if want.is_some_and(|(want, _)| *want != id) {
            return Err(refused(ArchiveError::Checksum("archive")));
        }
        let index = archive.meta.index;
        // An index this high would halt every server that applies the entry,
        // or the next one.
        if index > u64::MAX / 2 {
            return Err(RestoreError::Index(index));
        }
        let state = decoded(&archive, limits)?;
        file.sync_all().map_err(failed)?;
        {
            // Under one lock: a sync between the two would not cover the name,
            // and would clear the flag.
            let mut renamed = lock(&self.renamed);
            *renamed = true;
            fs::rename(tmp, self.path(&id.sha256)).map_err(failed)?;
        }
        self.sync().map_err(failed)?;
        let entry = want.and_then(|(_, need)| need.entry());
        let mut staging = lock(&self.staging);
        // One that is applied already takes no state any more.
        if entry.is_none() || entry > staging.applied {
            staging.held = Some(Staged {
                id,
                entry,
                index,
                state,
                since: Instant::now(),
            });
        }
        Ok(id)
    }

    /// The limits an archive is read within, if any: no server refuses for its
    /// own ones what another accepted.
    fn limits_for(&self, need: Need) -> Option<Limits> {
        (need == Need::Client).then_some(self.limits)
    }

    /// Fails unless `size` bytes more leave [`DISK_RESERVE`] free. A look that
    /// fails refuses nothing: the write then says what is wrong.
    fn room(&self, size: u64) -> Result<(), RestoreError> {
        match (self.free)(&self.dir) {
            Ok(free) if free < DISK_RESERVE.saturating_add(size) => Err(RestoreError::NoSpace {
                dir: self.dir.clone(),
                free,
            }),
            _ => Ok(()),
        }
    }

    /// Syncs the directory if a file got its name since the last time.
    fn sync(&self) -> io::Result<()> {
        let mut renamed = lock(&self.renamed);
        if *renamed {
            File::open(&self.dir)?.sync_all()?;
            *renamed = false;
        }
        Ok(())
    }

    /// Whether the archive `id` is on this server's disk for good, so the log
    /// may name it.
    pub(crate) fn has(&self, id: &ArchiveId) -> bool {
        let file = fs::metadata(self.path(&id.sha256));
        file.is_ok_and(|m| m.len() == id.size) && self.sync().is_ok()
    }

    /// Up to `len` bytes of the archive `sha256` from `offset`; none from
    /// its end on.
    pub(crate) fn part(&self, sha256: &[u8; 32], offset: u64, len: usize) -> io::Result<Vec<u8>> {
        let mut file = File::open(self.path(sha256))?;
        file.seek(SeekFrom::Start(offset))?;
        let mut part = Vec::new();
        file.take(u64::try_from(len).unwrap_or(u64::MAX))
            .read_to_end(&mut part)?;
        Ok(part)
    }

    /// The index and the state of the archive `id`: the staged one, or its
    /// file decoded, which blocks for as long as that takes. A file that is not
    /// the archive `id` loses its name; one that cannot be read may be good.
    ///
    /// # Errors
    /// [`RestoreError`] when the file is missing or not the archive `id`.
    pub(crate) fn take(&self, id: &ArchiveId) -> Result<(u64, Decoded), RestoreError> {
        let staged = lock(&self.staging).held.take_if(|s| s.id == *id);
        if let Some(staged) = staged {
            return Ok((staged.index, staged.state));
        }
        self.decode(id, None)
    }

    /// [`Archives::take`] from the file, within `limits` if there are any: over
    /// them it keeps its name.
    fn decode(
        &self,
        id: &ArchiveId,
        limits: Option<Limits>,
    ) -> Result<(u64, Decoded), RestoreError> {
        let file = File::open(self.path(&id.sha256)).map_err(failed)?;
        let mut unread = false;
        let taken = read_as(id, Noted(&file, &mut unread), limits);
        if let Err(why) = &taken
            && !unread
            // It may be refused for a limit, damaged or not.
            && (limits.is_none() || is_other(id, &file))
        {
            self.set_aside(id, &file, why);
        }
        taken
    }

    /// Whether the state of the archive `id` is staged; it is kept for
    /// [`UNNAMED_FOR`] from now.
    fn staged(&self, id: &ArchiveId) -> bool {
        let mut staging = lock(&self.staging);
        let staged = staging.held.as_mut().filter(|s| s.id == *id);
        staged.map(|s| s.since = Instant::now()).is_some()
    }

    /// Has the state of the archive `id`, which this server holds, staged for a
    /// restore that may be proposed: applying it then decodes nothing. Blocks
    /// for as long as decoding the file takes, if it is not staged. For
    /// [`Need::Client`] it is decoded anew: a staged one may be over the limits.
    ///
    /// # Errors
    /// Those of [`Archives::take`], and the limits for [`Need::Client`].
    fn stage(&self, id: &ArchiveId, need: Need) -> Result<(), RestoreError> {
        if need != Need::Client && self.staged(id) {
            return Ok(());
        }
        // At most one state beside the one in use.
        drop(self.unstage());
        let (index, state) = self.decode(id, self.limits_for(need))?;
        lock(&self.staging).held = Some(Staged {
            id: *id,
            entry: None,
            index,
            state,
            since: Instant::now(),
        });
        Ok(())
    }

    /// Renames `file`, which is not its archive `id`, `why` says how, to
    /// [`Archives::damaged`], unless another one has its name by now.
    fn set_aside(&self, id: &ArchiveId, file: &File, why: &RestoreError) {
        let (path, aside) = (self.path(&id.sha256), self.damaged(&id.sha256));
        let named = || Ok::<_, io::Error>((file.metadata()?, fs::metadata(&path)?));
        let moved = {
            // As in `receive`, whose rename cannot come between.
            let mut renamed = lock(&self.renamed);
            if !named().is_ok_and(|(a, b)| (a.dev(), a.ino()) == (b.dev(), b.ino())) {
                return;
            }
            *renamed = true;
            fs::rename(&path, &aside)
        };
        let now = match moved.and_then(|()| self.sync()) {
            Ok(()) => format!("it is {} now", aside.display()),
            Err(e) => format!("renaming it failed: {e}"),
        };
        stderr(&format!(
            "raft: {} is damaged: {why}; {now}",
            path.display()
        ));
    }

    /// Takes the staged state away, for the caller to drop; its file stays.
    pub(crate) fn unstage(&self) -> Option<Staged> {
        lock(&self.staging).held.take()
    }

    /// Drops, [`UNNAMED_FOR`] from now, a state that is staged for no entry and
    /// was before; applying its restore after that decodes the file again.
    pub(crate) async fn expire(self) {
        tokio::time::sleep(UNNAMED_FOR).await;
        let old = |s: &mut Staged| s.entry.is_none() && s.since.elapsed() >= UNNAMED_FOR;
        let expired = lock(&self.staging).held.take_if(old);
        drop(expired);
    }

    /// Notes that the log is applied up to its entry `index`, and takes a
    /// state staged for an entry up to there away, for the caller to drop: a
    /// snapshot covered it, or another leader's entry took its place.
    #[must_use]
    pub(crate) fn applied(&self, index: u64) -> Option<Staged> {
        let mut staging = lock(&self.staging);
        staging.applied = Some(index);
        let past = |s: &mut Staged| s.entry.is_some_and(|entry| entry <= index);
        staging.held.take_if(past)
    }
}

/// The hash `sha256` as an archive's file is named by it.
pub(crate) fn hex(sha256: &[u8; 32]) -> String {
    let mut hex = String::with_capacity(64);
    for byte in sha256 {
        // Writing to a string never fails.
        let _ = write!(hex, "{byte:02x}");
    }
    hex
}

/// The bytes that must stay free where the archives are (provisional): the
/// Raft log is on the same disk, and halts once it cannot be written.
pub(crate) const DISK_RESERVE: u64 = 512 << 20;

/// After how many bytes of an arriving archive the free space is looked at
/// again.
const LOOK_EVERY: usize = 16 << 20;

/// What the name of a file that is not its archive ends in from then on.
const DAMAGED: &str = "damaged";

/// The bytes that anyone but root can still write to the disk of `dir`.
fn free_space(dir: &Path) -> io::Result<u64> {
    let disk = rustix::fs::statvfs(dir)?;
    Ok(disk.f_bavail.saturating_mul(disk.f_frsize))
}

/// The most bytes of an archive one [`METHOD_ARCHIVE`] answer carries.
pub(super) const PART: usize = 4 << 20;

/// How long a decoded state is kept for an entry that may never come
/// (provisional): longer than a restore waits before it proposes one.
const UNNAMED_FOR: Duration = SPREAD_WAIT.saturating_add(Duration::from_mins(1));

/// How long a pull that failed is not begun again from the same server
/// (provisional): a full disk must not keep the link busy.
const PULL_PAUSE: Duration = Duration::from_secs(5);

/// How long one call for a part may take: the time the other server has to
/// write its answer.
const PART_TIMEOUT: Duration = REPLY_WRITE_DEADLINE;

/// A pull that failed: the archive, the server's address, why and when.
#[derive(Debug)]
struct Failure {
    id: ArchiveId,
    from: String,
    why: String,
    at: Instant,
}

/// Takes archives from other servers (raft restore plan Q5, Q6), one at a
/// time. Clones share the turn.
#[derive(Debug, Clone)]
pub(crate) struct Pulls {
    pub(super) archives: Archives,
    /// This server's group, which its requests name.
    group: Group,
    pool: Arc<Pool<TokioNet>>,
    /// Held by the pull that runs; the last one, if it failed.
    turn: Arc<tokio::sync::Mutex<Option<Failure>>>,
}

impl Pulls {
    pub(crate) fn new(archives: Archives, group: Group) -> Self {
        Self {
            archives,
            group,
            pool: Arc::new(Pool::new(TokioNet, pool_config(PART_TIMEOUT))),
            turn: Arc::default(),
        }
    }

    /// Takes the archive `id` from the server at `from`, unless it is here
    /// already, or once a pull that runs has ended without it, and has its
    /// state staged. One that is here is decoded for that, and taken again if
    /// it is damaged. Goes on when its caller goes away. `need` says which
    /// limits hold.
    ///
    /// One that is here waits behind another pull for `patience` at most: then
    /// it is decoded beside it, which can cost more memory, or its state again if
    /// that pull ends before the restore is applied.
    ///
    /// # Errors
    /// Why it is not here, or cannot be read.
    pub(crate) async fn pull(
        &self,
        id: ArchiveId,
        from: &str,
        need: Need,
        patience: Duration,
    ) -> Result<(), String> {
        // Without a turn, which a pull of another archive may have for long.
        if need != Need::Client && self.archives.has(&id) && self.archives.staged(&id) {
            tokio::spawn(self.archives.clone().expire());
            return Ok(());
        }
        let turn = Arc::clone(&self.turn).lock_owned();
        tokio::pin!(turn);
        let turn = if let Ok(turn) = tokio::time::timeout(patience, turn.as_mut()).await {
            turn
        } else {
            if self.archives.has(&id) {
                let staged = self.stage(id, need).await;
                if staged.is_ok() || self.archives.has(&id) {
                    return staged;
                }
            }
            turn.await
        };
        let pulled = self.begin(turn, (id, need), from).await;
        pulled.unwrap_or_else(|_| Err(RESTORE_PANICKED.into()))
    }

    /// Begins [`Pulls::pull`] for the log's entry at `entry`, unless a pull
    /// runs.
    pub(crate) fn start(&self, id: ArchiveId, entry: u64, from: &str) {
        if let Ok(turn) = Arc::clone(&self.turn).try_lock_owned() {
            drop(self.begin(turn, (id, Need::Entry(entry)), from));
        }
    }

    /// Pulls in a task of its own, which holds the turn.
    fn begin(
        &self,
        mut failed: OwnedMutexGuard<Option<Failure>>,
        (id, need): (ArchiveId, Need),
        from: &str,
    ) -> JoinHandle<Result<(), String>> {
        let (this, from) = (self.clone(), from.to_owned());
        tokio::spawn(async move {
            if let Some(f) = failed.as_ref().filter(|f| f.id == id && f.from == from) {
                tokio::time::sleep(PULL_PAUSE.saturating_sub(f.at.elapsed())).await;
            }
            let pulled = this.take(id, need, from.clone()).await;
            if let Some(line) = note(&mut failed, id, from, pulled.clone().err()) {
                stderr(&line);
            }
            pulled
        })
    }

    /// Stages the archive `id` if it is here, and takes it from the server at
    /// `from` if it is not, or damaged. For an entry of the log it need only be
    /// here.
    async fn take(&self, id: ArchiveId, need: Need, from: String) -> Result<(), String> {
        if !self.archives.has(&id) {
            return self.fetch(id, need, from).await;
        }
        if need.entry().is_some() {
            return Ok(());
        }
        match self.stage(id, need).await {
            Err(why) if !self.archives.has(&id) => {
                let fetched = self.fetch(id, need, from.clone()).await;
                fetched.map_err(|e| format!("{why}; taking it again from {from} failed: {e}"))
            }
            staged => staged,
        }
    }

    /// [`Archives::stage`]; goes on when its caller goes away.
    async fn stage(&self, id: ArchiveId, need: Need) -> Result<(), String> {
        let archives = self.archives.clone();
        on_a_thread(move || {
            let staged = archives.stage(&id, need);
            tokio::spawn(archives.expire());
            staged
        })
        .await
    }

    async fn fetch(&self, id: ArchiveId, need: Need, from: String) -> Result<(), String> {
        let parts = Parts {
            runtime: Handle::current(),
            pool: Arc::clone(&self.pool),
            from,
            next: ArchiveRequest {
                group: self.group.get(),
                sha256: id.sha256,
                offset: 0,
            },
            part: Cursor::default(),
        };
        let archives = self.archives.clone();
        on_a_thread(move || {
            let fetched = archives.fetch(&id, need, parts);
            if need.entry().is_none() {
                tokio::spawn(archives.expire());
            }
            fetched
        })
        .await
    }
}

/// Runs `f`, which blocks, on a thread that may.
async fn on_a_thread(
    f: impl FnOnce() -> Result<(), RestoreError> + Send + 'static,
) -> Result<(), String> {
    let panicked = Err(RESTORE_PANICKED.into());
    let ended = tokio::task::spawn_blocking(move || f().map_err(|e| e.to_string())).await;
    ended.unwrap_or(panicked)
}

/// Notes in `failed` that a pull of `id` from `from` ended, `why` if it
/// failed; the line that says so, once for the same failure in a row. A disk
/// that stays full is one failure, though its free space changes.
fn note(
    failed: &mut Option<Failure>,
    id: ArchiveId,
    from: String,
    why: Option<String>,
) -> Option<String> {
    fn kind(why: &str) -> &str {
        why.split_once(NO_SPACE).map_or(why, |(before, _)| before)
    }
    let last = failed.take();
    let why = why?;
    let said = last.is_some_and(|l| (l.id, &l.from, kind(&l.why)) == (id, &from, kind(&why)));
    let hash = hex(&id.sha256);
    let line = format!("raft: cannot take the archive {hash} of a restore from {from}: {why}");
    *failed = Some(Failure {
        id,
        from,
        why,
        at: Instant::now(),
    });
    (!said).then_some(line)
}

/// Reads an archive from the server at `from`, part after part. Only on a
/// blocking thread.
struct Parts {
    runtime: Handle,
    pool: Arc<Pool<TokioNet>>,
    from: String,
    /// What it asks for next.
    next: ArchiveRequest,
    part: Cursor<Vec<u8>>,
}

impl Read for Parts {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.part.read(buf)?;
        if n > 0 {
            return Ok(n);
        }
        let request = encode(&self.next).map_err(io::Error::other)?;
        let call = self.pool.call(&self.from, METHOD_ARCHIVE, &request);
        let reply = self.runtime.block_on(call).map_err(io::Error::other)?;
        let ArchivePart(part) = body(&reply).map_err(io::Error::other)?;
        self.next.offset += u64::try_from(part.len()).unwrap_or(u64::MAX);
        self.part = Cursor::new(part);
        self.part.read(buf)
    }
}

/// The archives in `dir`, a server's `restores`.
pub(crate) fn kept(dir: &Path) -> io::Result<Vec<PathBuf>> {
    files(dir, 64, "snap")
}

/// The files in `dir`, a server's `restores`, that were not their archive.
pub(crate) fn damaged(dir: &Path) -> io::Result<Vec<PathBuf>> {
    files(dir, 64, DAMAGED)
}

/// The files in `dir` that ronin named: `digits` hex digits and `extension`.
/// Others are the operator's.
fn files(dir: &Path, digits: usize, extension: &str) -> io::Result<Vec<PathBuf>> {
    let ours = |path: &PathBuf| {
        let stem = path.file_stem().unwrap_or_default().as_encoded_bytes();
        path.extension().is_some_and(|e| e == extension)
            && stem.len() == digits
            && stem.iter().all(u8::is_ascii_hexdigit)
    };
    let mut files = Vec::new();
    for entry in fs::read_dir(dir)? {
        files.push(entry?.path());
    }
    files.retain(ours);
    Ok(files)
}

fn refused(e: ArchiveError) -> RestoreError {
    ArchiveStateError::from(e).into()
}

fn failed(e: io::Error) -> RestoreError {
    refused(e.into())
}

/// Reads `file`, and notes whether the last read of it failed.
struct Noted<'a>(&'a File, &'a mut bool);

impl Read for Noted<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.0.read(buf);
        *self.1 = n.is_err();
        n
    }
}

/// The index and the state in `file`, which must be the archive `id`.
fn read_as(
    id: &ArchiveId,
    file: impl Read,
    limits: Option<Limits>,
) -> Result<(u64, Decoded), RestoreError> {
    let (found, archive) = read(file, |_| Ok(()), id.size, limits)?;
    if found != *id {
        return Err(refused(ArchiveError::Checksum("archive")));
    }
    Ok((archive.meta.index, decoded(&archive, limits)?))
}

/// The state of `archive`, which was read within `limits`.
fn decoded(archive: &Archive, limits: Option<Limits>) -> Result<Decoded, RestoreError> {
    let state = match limits {
        Some(_) => return decode_upload(&archive.state_bin),
        None => StateStore::decode_accepted(&archive.state_bin),
    };
    Ok(state.map_err(ArchiveStateError::from)?)
}

/// Whether `file` is not the archive `id`; one that cannot be read may be.
fn is_other(id: &ArchiveId, mut file: &File) -> bool {
    let mut whole = Tee {
        from: file,
        to: |_: &[u8]| Ok(()),
        cap: u64::MAX,
        hash: Sha256::new(),
        size: 0,
        failed: None,
    };
    let hashed = file
        .rewind()
        .and_then(|()| io::copy(&mut whole, &mut io::sink()));
    hashed.is_ok() && <[u8; 32]>::from(whole.hash.finalize()) != id.sha256
}

/// The most bytes of an archive whose members fit `limits`: their sizes,
/// plus 1/8192 of them for gzip's stored blocks and 64 KiB for tar headers
/// and padding.
fn largest_archive(limits: Limits) -> u64 {
    let members = limits
        .state_bin
        .saturating_add(limits.small_member.saturating_mul(2));
    members
        .saturating_add(members / 8192)
        .saturating_add(64 * 1024)
}

/// Reads all of `from`, at most `size` bytes, as an archive within `limits`, if
/// there are any, and hands it to `to`. It stops at the first thing that is
/// wrong.
fn read(
    from: impl Read,
    to: impl FnMut(&[u8]) -> Result<(), RestoreError>,
    size: u64,
    limits: Option<Limits>,
) -> Result<(ArchiveId, Archive), RestoreError> {
    let limits = limits.unwrap_or(UNLIMITED);
    let mut copy = Tee {
        from,
        to,
        cap: size.min(largest_archive(limits)),
        hash: Sha256::new(),
        size: 0,
        failed: None,
    };
    let archive = read_archive_with_limits(&mut copy, limits).and_then(|archive| {
        // What follows the gzip stream belongs to the file, and its hash.
        io::copy(&mut copy, &mut io::sink()).map_err(ArchiveError::Gzip)?;
        Ok(archive)
    });
    // The archive reader takes any error for a broken gzip stream.
    if let Some(e) = copy.failed {
        return Err(e);
    }
    let id = ArchiveId {
        sha256: copy.hash.finalize().into(),
        size: copy.size,
    };
    Ok((id, archive.map_err(refused)?))
}

/// Reads `from`, and hashes and hands to `to` what it read, up to `cap`
/// bytes.
struct Tee<R, W> {
    from: R,
    to: W,
    cap: u64,
    hash: Sha256,
    size: u64,
    /// Why it stopped, unless reading `from` failed.
    failed: Option<RestoreError>,
}

impl<R: Read, W: FnMut(&[u8]) -> Result<(), RestoreError>> Read for Tee<R, W> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.from.read(buf)?;
        let read = buf.get(..n).unwrap_or_default();
        self.size += u64::try_from(n).unwrap_or(u64::MAX);
        let copied = if self.size > self.cap {
            Err(refused(ArchiveError::TooLarge {
                member: "archive",
                limit: self.cap,
            }))
        } else {
            (self.to)(read)
        };
        if let Err(e) = copied {
            self.failed = Some(e);
            return Err(io::Error::other("the archive is not copied further"));
        }
        self.hash.update(read);
        Ok(n)
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::indexing_slicing)] // test-only

    use std::sync::atomic::{AtomicUsize, Ordering};

    use kiyome_rpc::{Reply, Router, serve_session};
    use ronin_fsm::archive::{Configuration, SnapshotMeta, write_archive};
    use ronin_state::StateExt as _;

    use super::body as body_of;
    use super::*;

    const LIMITS: Limits = Limits {
        state_bin: 4096,
        small_member: 1024,
    };

    /// An archive at `index` of an empty state.
    fn archive(index: u64) -> Vec<u8> {
        let mut bin = Vec::new();
        let state = StateStore::new().snapshot();
        state.write_snapshot(&mut bin).unwrap();
        let meta = SnapshotMeta::new(1, index, 0, Configuration::default(), 1);
        write_archive(Vec::new(), &meta, &bin, 0).unwrap()
    }

    // req: SNAP-001, SEC-004 (an upload whose signing key cannot be read is refused
    // before anything is proposed; what another server accepted is taken)
    #[test]
    fn an_upload_with_an_unreadable_key_is_refused() {
        let mut store = StateStore::new();
        let mut txn = store.next_txn();
        txn.set_missing_signing_key(b"5ec2e7".to_vec().into());
        txn.commit();
        let meta = SnapshotMeta::new(1, 5, 0, Configuration::default(), 1);
        let sent = crate::snapshot::save_raft(&store.reader().snapshot(), &meta).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let archives = Archives::open(dir.path(), LIMITS).unwrap();
        let refused = archives.hold(Box::new(io::Cursor::new(sent.clone())));
        let refused = refused.unwrap_err();
        assert!(matches!(refused, RestoreError::SigningKey));
        let text = "snapshot archive: its signing key cannot be read";
        assert_eq!(refused.to_string(), text);
        assert_eq!(count(&archives), 0);
        let size = u64::try_from(sent.len()).unwrap();
        let sha256 = Sha256::digest(&sent).into();
        let id = ArchiveId { sha256, size };
        read_as(&id, &*sent, None).unwrap();
    }

    /// An upload that is cut off.
    struct Cut;

    impl Read for Cut {
        fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
            Err(io::ErrorKind::UnexpectedEof.into())
        }
    }

    fn count(archives: &Archives) -> usize {
        fs::read_dir(&archives.dir).unwrap().count()
    }

    // req: SNAP-001 (raft restore Q3: an archive is held once, whole, and
    // served in parts)
    #[test]
    fn a_held_archive_is_there_in_parts() {
        let dir = tempfile::tempdir().unwrap();
        let archives = Archives::open(dir.path(), LIMITS).unwrap();
        let sent = [archive(5), vec![7; 100]].concat();
        let hold = || archives.hold(Box::new(io::Cursor::new(sent.clone())));
        let id = hold().unwrap();
        assert_eq!(hold().unwrap(), id);
        assert_eq!(count(&archives), 1);
        assert!(archives.has(&id));
        let size = id.size + 1;
        assert!(!archives.has(&ArchiveId { size, ..id }));
        let sha256 = [0; 32];
        assert!(!archives.has(&ArchiveId { sha256, ..id }));

        let (first, rest) = sent.split_at(60);
        assert_eq!(archives.part(&id.sha256, 0, 60).unwrap(), first);
        assert_eq!(archives.part(&id.sha256, 60, 1 << 20).unwrap(), rest);
        assert_eq!(archives.part(&id.sha256, id.size, 60).unwrap(), b"");
        assert!(archives.part(&sha256, 0, 60).is_err());
    }

    // req: SNAP-001, FSM-2 (raft restore Q3, Q5: an archive another server
    // sends is kept only as the one that was asked for, and no byte more is
    // written; this server's own limits do not count)
    #[test]
    fn a_fetched_archive_is_the_one_asked_for() {
        let dir = tempfile::tempdir().unwrap();
        let none = Limits {
            state_bin: 0,
            small_member: 0,
        };
        let archives = Archives::open(dir.path(), none).unwrap();
        let sent = [archive(5), vec![7; 100]].concat();
        let size = u64::try_from(sent.len()).unwrap();
        let sha256 = Sha256::digest(&sent).into();
        let id = ArchiveId { sha256, size };
        let other = ArchiveId {
            sha256: [0; 32],
            size,
        };
        let longer = ArchiveId {
            size: size + 1,
            ..id
        };
        let shorter = ArchiveId {
            size: size - 1,
            ..id
        };
        let sum = "snapshot archive does not match its SHA-256 checksum";
        for (want, why) in [
            (other, sum.to_owned()),
            (longer, sum.to_owned()),
            (
                shorter,
                format!(
                    "snapshot archive is larger than the limit of {} bytes",
                    size - 1
                ),
            ),
        ] {
            let refused = archives
                .fetch(&want, Need::Leader, sent.as_slice())
                .unwrap_err();
            assert_eq!(refused.to_string(), why);
            assert_eq!(count(&archives), 0);
        }
        archives.fetch(&id, Need::Leader, sent.as_slice()).unwrap();
        assert!(archives.has(&id));
        assert!(lock(&archives.staging).held.is_some());

        // One that no disk has room for is refused before anything is read.
        let size = u64::MAX;
        let refused = archives.fetch(&ArchiveId { size, ..id }, Need::Leader, Cut);
        let refused = refused.unwrap_err();
        assert!(matches!(refused, RestoreError::NoSpace { .. }), "{refused}");
    }

    // req: SNAP-001 (raft restore Q4: a state decoded for an entry that is
    // applied meanwhile, or covered by a snapshot, does not stay in memory)
    #[test]
    fn a_state_is_staged_only_for_an_entry_ahead() {
        let dir = tempfile::tempdir().unwrap();
        let archives = Archives::open(dir.path(), LIMITS).unwrap();
        let sent = archive(5);
        let id = ArchiveId {
            sha256: Sha256::digest(&sent).into(),
            size: u64::try_from(sent.len()).unwrap(),
        };
        let fetch = |need| archives.fetch(&id, need, sent.as_slice()).unwrap();
        let staged = || lock(&archives.staging).held.is_some();
        fetch(Need::Entry(7));
        assert!(staged());
        assert!(archives.applied(6).is_none());
        assert!(staged());
        assert!(archives.applied(7).is_some());
        assert!(!staged());
        fetch(Need::Entry(7));
        assert!(!staged(), "applied while it arrived");
        fetch(Need::Entry(8));
        assert!(staged());
        // One that no entry names yet.
        fetch(Need::Leader);
        assert!(archives.applied(8).is_none());
        assert!(staged());
    }

    // req: SNAP-001 (raft restore Q4, Q6: an archive that is here is decoded
    // before its restore is proposed, once; one that cannot be is refused)
    #[test]
    fn an_archive_that_is_here_is_staged_again() {
        let dir = tempfile::tempdir().unwrap();
        let archives = Archives::open(dir.path(), LIMITS).unwrap();
        let hold = |n| {
            archives
                .hold(Box::new(io::Cursor::new(archive(n))))
                .unwrap()
        };
        let [one, two] = [1, 2].map(hold);
        archives.stage(&one, Need::Leader).unwrap();
        for id in [one, two] {
            fs::remove_file(archives.path(&id.sha256)).unwrap();
        }
        archives.stage(&one, Need::Leader).unwrap();
        assert_eq!(archives.take(&one).unwrap().0, 1, "without its file");
        assert!(archives.stage(&two, Need::Leader).is_err());
    }

    /// Serves [`METHOD_ARCHIVE`] with all of one archive.
    #[derive(Clone)]
    struct Source(Arc<Vec<u8>>);

    impl Router for Source {
        fn call(
            &self,
            _: String,
            body: Vec<u8>,
            _: std::net::SocketAddr,
        ) -> impl Future<Output = Reply> + Send {
            let req: ArchiveRequest = body_of(&body).unwrap();
            let from = usize::try_from(req.offset).unwrap();
            let part = encode(&ArchivePart(self.0[from..].to_vec())).unwrap();
            std::future::ready(Ok(part))
        }
    }

    /// The address of a server that hands out the archive `sent`.
    async fn source(sent: &[u8]) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let source = Source(Arc::new(sent.to_vec()));
        tokio::spawn(async move {
            let (mut io, peer) = listener.accept().await.unwrap();
            tokio::io::AsyncReadExt::read_u8(&mut io).await.unwrap();
            serve_session(Box::new(io), peer, source, ronin_rpc::session_config()).await
        });
        addr
    }

    /// Changes one byte in the file of the archive `id`, whose state is not
    /// staged any more.
    fn damage(archives: &Archives, id: &ArchiveId) {
        let path = archives.path(&id.sha256);
        let mut bytes = fs::read(&path).unwrap();
        *bytes.last_mut().unwrap() ^= 1;
        fs::write(path, bytes).unwrap();
        drop(archives.unstage());
    }

    // req: SNAP-001, FSM-2 (raft hardening Q2: a file that is not its archive
    // loses the name, so that the archive is taken again)
    #[test]
    fn a_damaged_archive_is_set_aside() {
        // The last byte of the first is of its gzip stream, not so that of the
        // second.
        for sent in [archive(5), [archive(5), vec![7; 100]].concat()] {
            for how in ["changed", "longer", "shorter", "no archive"] {
                let dir = tempfile::tempdir().unwrap();
                let archives = Archives::open(dir.path(), LIMITS).unwrap();
                let id = archives
                    .hold(Box::new(io::Cursor::new(sent.clone())))
                    .unwrap();
                let (path, aside) = (archives.path(&id.sha256), archives.damaged(&id.sha256));
                damage(&archives, &id);
                match how {
                    "changed" => {}
                    "longer" => fs::write(&path, [&sent[..], &[0]].concat()).unwrap(),
                    "shorter" => fs::write(&path, &sent[..sent.len() - 1]).unwrap(),
                    _ => fs::write(&path, vec![0; sent.len()]).unwrap(),
                }
                let bytes = fs::read(&path).unwrap();
                assert!(archives.take(&id).is_err(), "{how}");
                assert!(!archives.has(&id), "{how}");
                assert_eq!(fs::read(&aside).unwrap(), bytes, "{how}");
                assert_eq!(aside, path.with_extension("damaged"));
                assert!(!*lock(&archives.renamed), "the new name is synced");

                archives.fetch(&id, Need::Leader, sent.as_slice()).unwrap();
                assert!(archives.has(&id));
                drop(archives.unstage());
                assert_eq!(archives.take(&id).unwrap().0, 5);
                assert_eq!(count(&archives), 2, "{how}");
            }
        }
    }

    // req: SNAP-001 (raft hardening Q2: a file that cannot be read may be good,
    // and so may one that took the place of the damaged one)
    #[test]
    fn an_unreadable_file_is_not_damaged() {
        let dir = tempfile::tempdir().unwrap();
        let archives = Archives::open(dir.path(), LIMITS).unwrap();
        let hold = || {
            archives
                .hold(Box::new(io::Cursor::new(archive(5))))
                .unwrap()
        };
        let id = hold();
        drop(archives.unstage());
        let (path, aside) = (archives.path(&id.sha256), archives.damaged(&id.sha256));
        fs::remove_file(&path).unwrap();
        // Opens, but does not read, not even for root.
        fs::create_dir(&path).unwrap();
        assert!(archives.take(&id).is_err());
        assert_eq!((path.exists(), aside.exists()), (true, false));
        fs::remove_dir(&path).unwrap();
        assert!(archives.take(&id).is_err());
        assert!(!aside.exists());

        hold();
        let old = File::open(&path).unwrap();
        hold();
        let why = RestoreError::Index(0);
        archives.set_aside(&id, &old, &why);
        assert_eq!((archives.has(&id), aside.exists()), (true, false));
        // One that cannot be renamed stays as well.
        fs::create_dir(&aside).unwrap();
        archives.set_aside(&id, &File::open(&path).unwrap(), &why);
        assert!(archives.has(&id));
        fs::remove_dir(&aside).unwrap();
        archives.set_aside(&id, &File::open(&path).unwrap(), &why);
        assert_eq!((archives.has(&id), aside.exists()), (false, true));
    }

    // req: SNAP-001 (raft hardening Q2: a start deletes a damaged file when it
    // would delete the archive)
    #[test]
    fn damaged_files_go_with_unnamed_archives() {
        let dir = tempfile::tempdir().unwrap();
        let archives = Archives::open(dir.path(), LIMITS).unwrap();
        let [named, unnamed] = [1, 2].map(|n| {
            let id = archives
                .hold(Box::new(io::Cursor::new(archive(n))))
                .unwrap();
            damage(&archives, &id);
            assert!(archives.take(&id).is_err());
            id
        });
        let there = || [named, unnamed].map(|id| archives.damaged(&id.sha256).exists());
        let operators = archives.dir.join("backup.damaged");
        fs::write(&operators, b"x").unwrap();
        archives.name(3, named);
        assert!(archives.tidy(false).unwrap().is_some());
        assert_eq!(there(), [true, true]);
        assert_eq!(archives.tidy(true).unwrap(), None);
        assert_eq!(there(), [true, false]);
        assert_eq!(archives.tidy(false).unwrap(), None);
        // Another entry took its place in the log.
        archives.name(3, unnamed);
        archives.tidy(true).unwrap();
        assert_eq!(there(), [false, false]);
        assert!(operators.exists());
    }

    /// Counts what is read of an archive.
    struct Counted<'a, R>(R, &'a AtomicUsize);

    impl<R: Read> Read for Counted<'_, R> {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            let n = self.0.read(buf)?;
            self.1.fetch_add(n, Ordering::Relaxed);
            Ok(n)
        }
    }

    // req: SNAP-001, RFT-003 (raft hardening Q3: an upload leaves the Raft log
    // its room on the disk, and no file)
    #[test]
    fn an_upload_stops_before_the_disk_is_full() {
        /// How often there was a look, and how many of them find room.
        static LOOKS: AtomicUsize = AtomicUsize::new(0);
        static ROOM: AtomicUsize = AtomicUsize::new(usize::MAX);
        static READ: AtomicUsize = AtomicUsize::new(0);
        let dir = tempfile::tempdir().unwrap();
        let limits = Limits {
            state_bin: 64 << 20,
            ..LIMITS
        };
        let mut archives = Archives::open(dir.path(), limits).unwrap();
        archives.free = |_| {
            let look = LOOKS.fetch_add(1, Ordering::Relaxed);
            let full = look >= ROOM.load(Ordering::Relaxed);
            Ok(DISK_RESERVE - u64::from(full))
        };
        let hold = |room| {
            for (count, to) in [(&LOOKS, 0), (&READ, 0), (&ROOM, room)] {
                count.store(to, Ordering::Relaxed);
            }
            let upload = io::Cursor::new(archive(5)).chain(io::repeat(0).take(40 << 20));
            archives.hold(Box::new(Counted(upload, &READ)))
        };
        let counts = || (LOOKS.load(Ordering::Relaxed), READ.load(Ordering::Relaxed));
        for room in [0, 1, 2] {
            let refused = hold(room).unwrap_err();
            let text = format!(
                "not enough disk space in {}: 511 MiB free, 512 MiB must stay free",
                archives.dir.display()
            );
            assert_eq!(refused.to_string(), text);
            let refused = format!("{refused:?}");
            assert!(refused.contains("free: 536870911 "), "{refused}");
            assert_eq!(count(&archives), 0);
            let (looks, read) = counts();
            assert_eq!(looks, room + 1);
            // It stops at once: but for a buffer or two.
            let until = room * (16 << 20);
            assert!(
                (until..until + (1 << 20) * room.min(1) + 1).contains(&read),
                "{read}"
            );
        }
        hold(usize::MAX).unwrap();
        assert_eq!(counts().0, 3);
    }

    // req: SNAP-001, RFT-003 (raft hardening Q3: the size of an archive another
    // server has is known; a look at the disk that fails refuses nothing)
    #[test]
    fn a_pull_that_cannot_fit_reads_nothing() {
        let dir = tempfile::tempdir().unwrap();
        let mut archives = Archives::open(dir.path(), LIMITS).unwrap();
        archives.free = |_| Ok(DISK_RESERVE + 1000);
        let read = AtomicUsize::new(0);
        let fetch = |archives: &Archives, size| {
            let sha256 = [7; 32];
            let sent = Counted(io::repeat(0), &read);
            let refused = archives.fetch(&ArchiveId { sha256, size }, Need::Leader, sent);
            refused.unwrap_err()
        };
        let refused = fetch(&archives, 1001);
        assert!(matches!(refused, RestoreError::NoSpace { .. }), "{refused}");
        assert_eq!(read.load(Ordering::Relaxed), 0);
        assert_eq!(count(&archives), 0);
        assert!(matches!(fetch(&archives, 1000), RestoreError::Archive(_)));
        assert_ne!(read.load(Ordering::Relaxed), 0);
        archives.free = |_| Err(io::ErrorKind::Unsupported.into());
        assert!(matches!(fetch(&archives, 1001), RestoreError::Archive(_)));

        // Refused before it is read, it costs no state staged for another.
        let hold = |archives: &Archives, sent| archives.hold(Box::new(io::Cursor::new(sent)));
        hold(&archives, archive(5)).unwrap();
        archives.free = |_| Ok(DISK_RESERVE - 1);
        fetch(&archives, 1);
        hold(&archives, archive(6)).unwrap_err();
        assert_eq!(archives.unstage().map(|s| s.index), Some(5));

        assert!(free_space(dir.path()).unwrap() > 1 << 20);
        assert!(free_space(&dir.path().join("none")).is_err());
    }

    // req: SNAP-001, FSM-2 (raft hardening Q2: a server that is asked to take
    // an archive it holds decodes it, once, and takes a damaged one again)
    #[tokio::test]
    async fn a_held_archive_is_checked_when_asked_for() {
        let dir = tempfile::tempdir().unwrap();
        let archives = Archives::open(dir.path(), LIMITS).unwrap();
        let sent = [archive(5), vec![7; 100]].concat();
        let id = archives
            .hold(Box::new(io::Cursor::new(sent.clone())))
            .unwrap();
        let pulls = Pulls::new(archives.clone(), Group::default());
        let staged = || lock(&archives.staging).held.is_some();
        // Port 1 is closed: it is not asked for what is here.
        let closed = "127.0.0.1:1";
        drop(archives.unstage());
        // An entry of the log needs only the file.
        pulls.start(id, 7, closed);
        assert!(pulls.turn.lock().await.is_none());
        assert!(!staged());
        let tasks = || Handle::current().metrics().num_alive_tasks();
        let before = tasks();
        pulls
            .pull(id, closed, Need::Leader, Duration::MAX)
            .await
            .unwrap();
        assert!(staged());
        assert_eq!(tasks(), before + 1, "it expires once");
        // It is not decoded again, for which it would need its file.
        let file = archives.path(&id.sha256);
        fs::write(&file, vec![0; sent.len()]).unwrap();
        pulls
            .pull(id, closed, Need::Leader, Duration::MAX)
            .await
            .unwrap();

        drop(archives.unstage());
        pulls
            .pull(id, &source(&sent).await, Need::Leader, Duration::MAX)
            .await
            .unwrap();
        assert_eq!((staged(), archives.has(&id)), (true, true));
        assert_eq!(fs::read(&file).unwrap(), sent);
        assert!(archives.damaged(&id.sha256).exists());

        damage(&archives, &id);
        let why = pulls
            .pull(id, closed, Need::Leader, Duration::MAX)
            .await
            .unwrap_err();
        let sum = "snapshot archive does not match its SHA-256 checksum; taking it again from \
                   127.0.0.1:1 failed: ";
        assert!(why.starts_with(sum), "{why}");
        assert!(why.contains("refused"), "{why}");
        assert!(!archives.has(&id));

        // One that cannot be read stays, and is not taken again.
        fs::create_dir(&file).unwrap();
        let size = fs::metadata(&file).unwrap().len();
        let from = source(&sent).await;
        let why = pulls
            .pull(ArchiveId { size, ..id }, &from, Need::Leader, Duration::MAX)
            .await;
        let why = why.unwrap_err();
        assert!(why.contains("Is a directory"), "{why}");
        assert!(!why.contains("taking it again"), "{why}");
        assert!(file.is_dir());
    }

    // req: SNAP-001, RFT-002 (raft hardening Q4: while another pull has the turn,
    // an archive that is here is decoded without it after a while; one that is
    // damaged, or not here, still waits for the turn)
    #[tokio::test(start_paused = true)]
    async fn a_held_archive_waits_for_a_turn_only_so_long() {
        let dir = tempfile::tempdir().unwrap();
        let archives = Archives::open(dir.path(), LIMITS).unwrap();
        let sent = archive(5);
        let id = archives
            .hold(Box::new(io::Cursor::new(sent.clone())))
            .unwrap();
        drop(archives.unstage());
        let pulls = Pulls::new(archives.clone(), Group::default());
        let patience = Duration::from_secs(10);
        let turn = Arc::clone(&pulls.turn).lock_owned().await;
        let begun = Instant::now();
        // Port 1 is closed: it is not asked for what is here.
        let pull = async |id| {
            let pulled = pulls.pull(id, "127.0.0.1:1", Need::Leader, patience);
            let pulled = tokio::time::timeout(patience * 2, pulled).await;
            pulled.expect("it needs no turn")
        };
        pull(id).await.unwrap();
        assert_eq!(begun.elapsed(), patience);
        assert!(archives.staged(&id));

        // One that cannot be read is not taken again.
        drop(archives.unstage());
        let file = archives.path(&id.sha256);
        fs::remove_file(&file).unwrap();
        fs::create_dir(&file).unwrap();
        let size = fs::metadata(&file).unwrap().len();
        let unread = pull(ArchiveId { size, ..id }).await.unwrap_err();
        assert!(unread.contains("Is a directory"), "{unread}");
        fs::remove_dir(&file).unwrap();

        drop(turn);
        for damaged in [false, true] {
            if damaged {
                drop(archives.unstage());
                fs::write(&file, vec![0; sent.len()]).unwrap();
            }
            let turn = Arc::clone(&pulls.turn).lock_owned().await;
            let (pulls, from) = (pulls.clone(), source(&sent).await);
            let pull =
                tokio::spawn(async move { pulls.pull(id, &from, Need::Leader, patience).await });
            tokio::time::sleep(patience * 2).await;
            assert_eq!(archives.damaged(&id.sha256).exists(), damaged);
            assert!(!archives.has(&id));
            assert!(!pull.is_finished(), "beside the pull that runs");
            drop(turn);
            pull.await.unwrap().unwrap();
            assert_eq!((archives.has(&id), archives.staged(&id)), (true, true));
        }
    }

    // req: SNAP-001, FSM-2 (request limits Q7: an archive that a leader takes for
    // a client is within the limits of an upload, wherever it is; refused, one
    // that is here stays, unless it is damaged)
    #[tokio::test]
    async fn an_archive_for_a_client_is_within_the_limits_wherever_it_is() {
        let dir = tempfile::tempdir().unwrap();
        let archives = Archives::open(dir.path(), LIMITS).unwrap();
        let meta = SnapshotMeta::new(1, 5, 0, Configuration::default(), 1);
        // A record in 3 bytes.
        let over = write_archive(Vec::new(), &meta, &[0x80, 120, 0x80], 0).unwrap();
        let id_of = |sent: &[u8]| ArchiveId {
            sha256: Sha256::digest(sent).into(),
            size: u64::try_from(sent.len()).unwrap(),
        };
        let id = id_of(&over);
        let pulls = Pulls::new(archives.clone(), Group::default());
        let limit = "snapshot state.bin holds more records than the limit of 0";
        let refused = async |from: &str, patience| {
            let pulled = pulls.pull(id, from, Need::Client, patience).await;
            assert_eq!(pulled.unwrap_err(), limit);
        };
        refused(&source(&over).await, Duration::MAX).await;
        assert_eq!(count(&archives), 0);

        // Port 1 is closed: it is not asked for what is here.
        let closed = "127.0.0.1:1";
        archives.fetch(&id, Need::Leader, over.as_slice()).unwrap();
        assert!(archives.staged(&id));
        refused(closed, Duration::MAX).await;
        assert_eq!((archives.has(&id), archives.staged(&id)), (true, false));
        let turn = Arc::clone(&pulls.turn).lock_owned().await;
        refused(closed, Duration::ZERO).await;
        drop(turn);
        assert_eq!((archives.has(&id), count(&archives)), (true, 1));

        // As long as the other one, which has its place.
        let mut good = archive(5);
        good.resize(good.len().max(over.len()), 7);
        let id = id_of(&good);
        let mut other = over;
        other.resize(good.len(), 7);
        fs::write(archives.path(&id.sha256), other).unwrap();
        let from = source(&good).await;
        let pulled = pulls.pull(id, &from, Need::Client, Duration::MAX).await;
        pulled.unwrap();
        assert!(archives.damaged(&id.sha256).exists());
        assert_eq!((archives.has(&id), archives.staged(&id)), (true, true));
    }

    // req: SNAP-001 (raft restore Q4: a state taken for a restore that is never
    // proposed, or whose entry is never applied here, does not stay in memory;
    // the restore, should it still come, reads the file)
    #[tokio::test]
    async fn a_state_without_an_entry_is_dropped_after_a_while() {
        let dir = tempfile::tempdir().unwrap();
        let archives = Archives::open(dir.path(), LIMITS).unwrap();
        let sent = archive(5);
        let id = ArchiveId {
            sha256: Sha256::digest(&sent).into(),
            size: u64::try_from(sent.len()).unwrap(),
        };
        let pulls = Pulls::new(archives.clone(), Group::default());
        pulls
            .pull(id, &source(&sent).await, Need::Leader, Duration::MAX)
            .await
            .unwrap();
        let staged = || lock(&archives.staging).held.is_some();
        assert!(staged());

        tokio::time::pause();
        tokio::time::sleep(SPREAD_WAIT).await;
        assert!(staged(), "its restore may still be proposed");
        tokio::time::sleep(UNNAMED_FOR).await;
        assert!(!staged());
        assert_eq!(archives.take(&id).unwrap().0, 5);

        // One that came later, or for an entry, is not what expired.
        archives.fetch(&id, Need::Leader, sent.as_slice()).unwrap();
        let first = tokio::spawn(archives.clone().expire());
        tokio::time::sleep(SPREAD_WAIT).await;
        archives.fetch(&id, Need::Leader, sent.as_slice()).unwrap();
        first.await.unwrap();
        assert!(staged());
        archives
            .fetch(&id, Need::Entry(7), sent.as_slice())
            .unwrap();
        archives.clone().expire().await;
        assert!(staged());
    }

    // req: SNAP-001, RFT-003 (raft restore Q3: whoever syncs the directory
    // syncs every name that is noted as new)
    #[test]
    fn a_name_is_there_once_it_is_noted() {
        let dir = tempfile::tempdir().unwrap();
        let archives = Archives::open(dir.path(), LIMITS).unwrap();
        archives.sync().unwrap();
        let sent: Vec<_> = (1..=300).map(archive).collect();
        let arriving = AtomicUsize::new(0);
        std::thread::scope(|threads| {
            threads.spawn(|| {
                for (at, sent) in sent.iter().enumerate() {
                    arriving.store(at, Ordering::Relaxed);
                    archives
                        .hold(Box::new(io::Cursor::new(sent.clone())))
                        .unwrap();
                }
                arriving.store(sent.len(), Ordering::Relaxed);
            });
            // Another caller, that would sync now.
            while arriving.load(Ordering::Relaxed) < sent.len() {
                let renamed = lock(&archives.renamed);
                let at = arriving.load(Ordering::Relaxed);
                let there = sent.get(at).is_none_or(|sent| {
                    let sha256 = Sha256::digest(sent).into();
                    archives.path(&sha256).exists()
                });
                assert!((there, *renamed) != (false, true), "noted, but not there");
                drop(renamed);
                std::thread::yield_now();
            }
        });
    }

    // req: SNAP-001, RFT-003 (raft restore Q3: a file counts only once its name
    // is synced too; a server that crashed may have left one that is not)
    #[test]
    fn an_archive_counts_once_its_name_is_synced() {
        let dir = tempfile::tempdir().unwrap();
        let archives = Archives::open(dir.path(), LIMITS).unwrap();
        assert!(*lock(&archives.renamed));
        let hold = |index| archives.hold(Box::new(io::Cursor::new(archive(index))));
        let id = hold(1).unwrap();
        assert!(!*lock(&archives.renamed));
        let again = Archives::open(dir.path(), LIMITS).unwrap();
        assert!(again.has(&id));
        assert!(!*lock(&again.renamed));
    }

    // req: SNAP-001 (raft restore Q5: the archives are those of the entries
    // not purged yet)
    #[test]
    fn archives_are_named_by_index() {
        let dir = tempfile::tempdir().unwrap();
        let archives = Archives::open(dir.path(), LIMITS).unwrap();
        let [one, two] = [1, 2].map(|n| ArchiveId {
            sha256: [n; 32],
            size: 1,
        });
        archives.name(7, two);
        archives.name(5, one);
        assert_eq!(archives.named(0), [one, two]);
        assert_eq!(archives.named(5), [one, two]);
        assert_eq!(archives.named(6), [two]);
        assert_eq!(archives.named(8), []);
    }

    // req: SNAP-001 (raft restore Q5: a server that fails to take an archive
    // again and again says so once)
    #[test]
    fn a_failing_pull_is_reported_once() {
        let id = ArchiveId {
            sha256: [0xab; 32],
            size: 1,
        };
        let mut failed = None;
        let mut note = |id, from: &str, why: Option<&str>| {
            note(&mut failed, id, from.into(), why.map(str::to_owned))
        };
        let hash = "ab".repeat(32);
        let line = |from: &str, why: &str| {
            Some(format!(
                "raft: cannot take the archive {hash} of a restore from {from}: {why}"
            ))
        };
        assert_eq!(note(id, "a:1", Some("full")), line("a:1", "full"));
        assert_eq!(note(id, "a:1", Some("full")), None);
        assert_eq!(note(id, "a:1", Some("gone")), line("a:1", "gone"));
        assert_eq!(note(id, "b:1", Some("gone")), line("b:1", "gone"));
        assert_eq!(note(id, "b:1", None), None);
        assert_eq!(note(id, "b:1", Some("gone")), line("b:1", "gone"));
        let sha256 = [0xcd; 32];
        assert!(note(ArchiveId { sha256, ..id }, "b:1", Some("gone")).is_some());
        // The free space changes from one try to the next.
        let full = |mib: u64| {
            let (dir, free) = ("restores".into(), mib << 20);
            RestoreError::NoSpace { dir, free }.to_string()
        };
        assert_eq!(note(id, "a:1", Some(&full(511))), line("a:1", &full(511)));
        assert_eq!(note(id, "a:1", Some(&full(498))), None);
        // Another number elsewhere is another failure.
        for why in ["index 7", "index 8"] {
            assert_eq!(note(id, "a:1", Some(why)), line("a:1", why));
        }
    }

    // req: SNAP-001 (raft restore Q4: the state decoded on arrival is used
    // once, for its own archive only; after that the file is read)
    #[test]
    fn a_staged_state_is_taken_once() {
        let dir = tempfile::tempdir().unwrap();
        let archives = Archives::open(dir.path(), LIMITS).unwrap();
        let hold = |index| archives.hold(Box::new(io::Cursor::new(archive(index))));
        let (one, two) = (hold(1).unwrap(), hold(2).unwrap());
        // Only the last one is staged: the first is read from its file.
        assert_eq!(archives.take(&one).unwrap().0, 1);
        fs::remove_file(archives.path(&two.sha256)).unwrap();
        assert_eq!(archives.take(&two).unwrap().0, 2);
        assert!(archives.take(&two).is_err());

        let two = hold(2).unwrap();
        assert!(archives.unstage().is_some());
        assert_eq!(archives.take(&two).unwrap().0, 2);
        // One that is refused leaves no older state behind.
        let two = hold(2).unwrap();
        archives.hold(Box::new(io::empty())).unwrap_err();
        fs::remove_file(archives.path(&two.sha256)).unwrap();
        assert!(archives.take(&two).is_err());
    }

    // req: SNAP-001 (restore hardening: an upload fills neither the disk nor
    // the memory, also with what follows its gzip stream)
    #[test]
    fn an_upload_over_the_limits_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let archives = Archives::open(dir.path(), LIMITS).unwrap();
        // Its members, 1/8192 of them for gzip and 64 KiB.
        let of = |state_bin, small_member| Limits {
            state_bin,
            small_member,
        };
        assert_eq!(largest_archive(of(65_536, 1024)), 67_584 + 8 + 65_536);
        let cap = largest_archive(LIMITS);
        let good = archive(5);
        let padded = |len: u64| {
            let zeros = io::repeat(0).take(len - u64::try_from(good.len()).unwrap());
            Box::new(io::Cursor::new(good.clone()).chain(zeros))
        };
        assert_eq!(archives.hold(padded(cap)).unwrap().size, cap);
        let refused = archives.hold(padded(cap + 1)).unwrap_err();
        let want = format!("snapshot archive is larger than the limit of {cap} bytes");
        assert_eq!(refused.to_string(), want);

        let meta = SnapshotMeta::new(1, 5, 0, Configuration::default(), 1);
        let large = write_archive(Vec::new(), &meta, &[0; 4097], 0).unwrap();
        let refused = archives.hold(Box::new(io::Cursor::new(large)));
        assert_eq!(
            refused.unwrap_err().to_string(),
            "snapshot state.bin is larger than the limit of 4096 bytes"
        );
        assert_eq!(count(&archives), 1, "the first one");
    }

    // req: SNAP-001, FSM-2 (request limits Q7: an archive that would take too
    // much is refused when a client sends it, before it is in the log; one that
    // another server accepted is taken, and read again for its entry)
    #[test]
    fn an_archive_once_accepted_is_accepted_by_all() {
        let dir = tempfile::tempdir().unwrap();
        let archives = Archives::open(dir.path(), LIMITS).unwrap();
        let meta = SnapshotMeta::new(1, 5, 0, Configuration::default(), 1);
        // A record in 3 bytes.
        let sent = write_archive(Vec::new(), &meta, &[0x80, 120, 0x80], 0).unwrap();
        let refused = archives.hold(Box::new(io::Cursor::new(sent.clone())));
        assert_eq!(
            refused.unwrap_err().to_string(),
            "snapshot state.bin holds more records than the limit of 0"
        );
        assert_eq!(count(&archives), 0);
        let id = ArchiveId {
            sha256: Sha256::digest(&sent).into(),
            size: u64::try_from(sent.len()).unwrap(),
        };
        archives.fetch(&id, Need::Leader, sent.as_slice()).unwrap();
        assert!(archives.unstage().is_some());
        assert_eq!(archives.take(&id).unwrap().0, 5, "from its file");
    }

    // req: SNAP-001 (raft restore Q3: only files ronin named are deleted,
    // and without a snapshot no archive, which the operator is told)
    #[test]
    fn tidying_deletes_only_what_is_ronins_and_unnamed() {
        let dir = tempfile::tempdir().unwrap();
        let archives = Archives::open(dir.path(), LIMITS).unwrap();
        assert_eq!(archives.tidy(false).unwrap(), None);
        let id = archives
            .hold(Box::new(io::Cursor::new(archive(5))))
            .unwrap();
        let hex = "0123456789abcdef".repeat(4);
        let others = [
            "backup.snap",
            &format!("{hex}0.snap"),
            &format!("{}g.snap", &hex[1..]),
            &format!("{hex}.tmp"),
            &format!("{}.snap", &hex[32..]),
            &hex,
        ];
        let ours: [&str; 2] = [&format!("{hex}.snap"), &format!("{}.tmp", &hex[32..])];
        for name in others.iter().chain(&ours) {
            fs::write(archives.dir.join(name), b"x").unwrap();
        }
        let there = |name: &str| archives.dir.join(name).exists();

        archives.name(3, id);
        let line = archives.tidy(false).unwrap().unwrap();
        assert!(line.contains(archives.dir.to_str().unwrap()), "{line}");
        assert!(!line.contains('\n'), "{line}");
        assert_eq!(ours.map(there), [true, false]);

        assert_eq!(archives.tidy(true).unwrap(), None);
        assert!(!there(ours[0]));
        assert!(archives.has(&id));
        assert_eq!(archives.tidy(false).unwrap(), None);
        assert!(others.iter().all(|name| there(name)));
        // Another entry took its place in the log.
        archives.name(
            3,
            ArchiveId {
                size: 0,
                sha256: [0; 32],
            },
        );
        archives.tidy(true).unwrap();
        assert!(!archives.has(&id));
    }

    // req: SNAP-001, FSM-2 (an archive no server could apply is refused
    // before it is in the log, where it would halt them all; so is one cut
    // off behind its gzip stream)
    #[test]
    fn an_archive_that_cannot_be_applied_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let archives = Archives::open(dir.path(), LIMITS).unwrap();
        let highest = u64::MAX / 2;
        let refused = archives.hold(Box::new(io::Cursor::new(archive(highest + 1))));
        assert_eq!(
            refused.unwrap_err().to_string(),
            "snapshot archive: its index 9223372036854775808 is out of range"
        );
        // A state.bin that is none.
        let meta = SnapshotMeta::new(1, 5, 0, Configuration::default(), 1);
        let bad = write_archive(Vec::new(), &meta, b"\xc1", 0).unwrap();
        let refused = archives.hold(Box::new(io::Cursor::new(bad)));
        assert!(matches!(
            refused,
            Err(RestoreError::Archive(ArchiveStateError::State(_)))
        ));
        let refused = archives.hold(Box::new(io::Cursor::new(archive(5)).chain(Cut)));
        // ronin-http words this kind as the reference does.
        let why = format!("{:?}", refused.unwrap_err());
        assert!(why.contains("Gzip(Kind(UnexpectedEof))"), "{why}");
        assert_eq!(count(&archives), 0);
        let held = archives.hold(Box::new(io::Cursor::new(archive(highest))));
        assert_eq!(count(&archives), 1, "{held:?}");
    }
}
