# Raft restore (R2e: a snapshot restore that reaches every server) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Status:** done 2026-12-26. It follows R2d (`2026-12-24-raft-liveness.md`). Three tasks were added while it ran: Task 6 (a Raft snapshot keeps the autopilot configuration), Task 7 (kiyome-crates v0.14.0, and a filter costs no leader its lead) and Task 8 (tests that failed now and then). They ran before Task 5, the last one. R2f, a later plan, takes what R2d listed for R2e and this plan does not, and what this plan leaves open. Each point was checked against the code on 2026-12-26.

R2f (`2026-12-26-raft-hardening.md`) took from this list, 2026-12-26: the first two groups below, "Can stop a server" and "Restores and bootstrap", without the point on `LEFT_OUT`; the ways out of refused starts; of the points on kiyome-crates v0.15.0 the first (`gojson::decode_limited` is still not used); and of the tests the two restores at once and the restore during a Raft snapshot. The scheduler runs off the runtime's threads now, but a `regexp` constraint still has no limit in time. R2f also took what this list did not name: archive files were read on a runtime thread. The rest is open.

Can stop a server (final review):
- a damaged archive counts as held, since only its name and size are looked at: rename away a file that fails when it is staged or applied, so that it is pulled again;
- an upload or a pull can fill the disk that `raft.db` is on, a pull again every 5 s: compare the free space first; a full disk has no test;
- a panic of the Raft core does not halt the log: the agent goes on without Raft.

Restores and bootstrap (final review):
- a founder whose start openraft refuses, since a leader reached it in that moment, keeps the ID of a group that does not exist (`gossip.md`, Agreement);
- a member that vanishes during `Ronin.Stage` is not asked again for up to 11 minutes (`STAGE_TIMEOUT`), longer than the restore waits for its majority (`SPREAD_WAIT`);
- a restore that waits for the `restoring` turn, already answered as an unknown outcome, can still be proposed much later, once the majority is back;
- the texts of `LEFT_OUT` (`crates/ronin/src/warnings.rs`) are those of openraft 0.9.26: check them at each update of openraft.

Large entries and transfers:
- one entry that the link does not carry within 300 ms never arrives: 16 MiB need about 500 Mbit/s (a backlog of small entries does arrive since v0.13.0, which sends less at once after a timeout);
- an entry over 64 MiB in a log from before R2d's limit never reaches another server, and a group of several can stop; 17 to 64 MiB are not tried;
- a membership change restarts all replication in openraft, and with it a snapshot on its way or one that is complete but not acknowledged; a follower that goes down during a transfer gets the old snapshot in full first;
- drains, deployment writes and other writes of the leader that grow over 16 MiB halt the log, and the parts of a collection are bounded by count, not by bytes;
- the table of slow links in `rpc.md` is not measured again with v0.14.0, and a restore was never measured over a real network link.

Membership and operations:
- a documented way out for a group that lost its majority for good;
- a way out in the message of a start that is refused because no stored snapshot covers the state (`StartError::NoSnapshot`) or because the store cannot be read, as a missing snapshot or log has;
- a graceful leave that removes the server from Raft first, also when it stops between guard and commit;
- a `-config` file with `advertise {}` and default-interface advertise selection, which needs an HCL parser;
- forwarding the event stream;
- a crashed server that comes back on a new serf address (record 2.0.7 first);
- the stale own address of a single-voter group;
- `HoldBack::observe` with a stale membership snapshot restarting a hold-back;
- a server removed between its first snapshot and learning the group ID, which is never added again (reasoned, not seen);
- an unnamed leader taking the tag of a member rebuilt with bootstrap under its old node ID;
- a leader without a group ID that also moves a voter ends a joint configuration only once the group is named;
- both followers crash and one returns on a new port within 2 s: a readdress that cannot commit; its recovery is untested;
- `stream_byte` for Phase 2 clients; the RPC listener stopping last while forwarded writes are untracked.

Scheduler and leader work:
- many periodic launches due at once are committed one after another, and plans wait behind them (not measured);
- a finished batch job that gets a new evaluation in the middle of a large collection can run part of it again (reasoned);
- disconnects and follow-ups of an older job version keep their job in the plan's entry;
- a `regexp` constraint is evaluated without a limit in time, unlike a filter since Task 7.

Answers and messages:
- from R1: a write whose entry a snapshot install covers is answered like one without a leader, although it may be applied; and the number of a writer that goes away stays in memory until its entry is applied or such an install clears it;
- openraft's line about a voter that lost its log (`follower log is reverted`) does not name the voter;
- an empty body is refused only after the 5 s wait without a leader; 2.0.7 refuses it first;
- to record first: `POST /v1/var/:path` (405 here, 400 in 2.0.7), `GET /v1/var/a//b` without a leader, 2.0.7's limit for a request body (2 MB here, axum's default), and more of Go's JSON syntax errors.

Next kiyome-crates release (v0.15.0, once it is tagged):
- a member that leaves is not turned into a `failed` one, and a pooled session that ended before a request was sent is dialled again; the gossip and agent tests go back to the ordinary seed then;
- `gojson::decode_limited` is there since v0.14.0 and not used.

Tests:
- two restores at once through two servers; a restore while a Raft snapshot is built;
- the replication tests of `ronin-server` still free a port and bind it again (the agent's own tests do not since Task 8);
- a blocking query with exactly the index of a restore; the factor of the cap of `?pretty`; a request that panics, through the whole course of a restore; a nextest group for the two tests with a slow filter.

**Goal:** `PUT /v1/operator/snapshot` works on a running group of several servers, through any of them:
- every present server and every later one has the restored state;
- a restore is all or nothing, also when a server or the leader fails in the middle;
- a save through any server has every write acknowledged before it.

**Architecture:** the restore becomes one small, normal log entry that names the archive by its hash. A server takes that entry into its log only once it holds the archive on its disk, so the entry is as durable as if it carried the bytes: a majority has the archive before the entry commits, and so has every server that can be elected. Order, leader change and restart stay Raft's own. No change in kiyome-raft or openraft.

**Tech Stack:** Rust, openraft 0.9.26 through `kiyome_raft::openraft`, kiyome-crates v0.14.0, axum, tokio.

**Spec:** `docs/spec/04-compatibility.md` SNAP-001 and the migration playbook (step 3), `docs/spec/05-server.md` RFT-002, FSM-2, FSM-3; `docs/protocol/rpc.md`, `http-api.md`, `snapshot.md`; `docs/adr/0017-internal-raft-log.md`.

## Global Constraints

The Global Constraints of `2026-12-23-raft-safety.md` bind this plan word for word: clean room, production network, no mixed Raft groups, RFT-001, cancel-safety, privacy, gates before each commit, traceability, commits, disk. Read that section first. Added since:
- every commit is signed off (`git commit -s`);
- a new meaning of a log entry is a new kind (`raft/entry.rs`).

## Open Questions (provisional decisions)

- **Q1. Why a named archive.** Three ways were compared by experiment.
  - *The leader installs the state as its own snapshot:* unsafe. openraft counts it as committed at once; when that leader died early, two servers held different states at the same applied index, without an error.
  - *The archive in chunks through the log:* safe, but the log file grew to 2.7 times the archive and stayed so, and a follower that falls behind needs a link of about 500 Mbit/s.
  - *A small entry with a gate:* tried with three servers. 10 s without the archive cost no election and no commit; it committed 24 ms after one follower had the archive.
- **Q2. The entry.** Kind 39, `RESTORE_KIND`, not a `Write` (like `GROUP_KIND`), without `ignore_unknown`. Payload, msgpack: `ArchiveId { sha256: [u8; 32], size: u64 }`. An older server halts on it (`unknown log entry kind 39`).
- **Q3. The file.** `<data_dir>/server/restores/<sha256 in hex>.snap`, written to a temporary file, synced and renamed. The hash is over the archive as it was sent.
  - **Clean-up only at the start.** Opening the log deletes temporary files and every archive no entry in the log names, but only after every check of the start has passed: a start that is refused deletes nothing. A server that started without a stored snapshot keeps its archives and says so in one line on stderr: an entry leaves the log only once a snapshot covers it, so without one an unnamed archive may be the last copy of a state whose `raft.db` was lost (Task 2, first commit). Nothing is deleted while the server runs, so a file an entry needs cannot vanish. Cost: one archive of disk per restore until the next start (`shortcut:` comment).
- **Q4. Apply.** For log index `i`, the state index is `max(i + base, archive index + 1)`, and `base` follows from it: the same on every server. The leader starts over on the state (`establish`), as today.
  - The decoded state is kept in memory between staging and apply, for one archive. A server without it, after a restart for example, decodes the file **outside the machine's lock**: `write` and `halted` take that lock, and decoding takes seconds.
  - An archive that is missing or damaged at the apply halts the machine (FSM-2) and names the file.
- **Q5. The gate.** An `AppendEntries` that carries a restore entry whose archive this server lacks is cut before that entry, `leader_commit` included, and answered `PartialSuccess` up to there. The server starts to pull the archive from the sender's address in the membership.
  - The answer waits 100 ms, because openraft sends the rest again at once.
  - **A new server** may not find the leader in the membership it has read so far: the leader can have joined, or changed its address, after the restore. So before the leader adds a learner, it stages every archive its log still names on it (`Ronin.Stage`). While that runs the server is not added; the reconcile asks again with its next tick and joins the pull already running.
  - Every tenth held request is left unanswered. Otherwise the exchange is always in flight, the leader never purges (tried), and a server that can never take the archive would block the purge for ever.
- **Q6. The methods** (`Ronin.*`, internal, ADR-0017). Each names the server and the group it is for, checked like `Ronin.Http`, except `Ronin.Archive`: any member answers it, so it names only the group.
  - `Ronin.Archive { sha256, offset }`: up to 4 MiB of the file from `offset`.
  - `Ronin.Stage { archive, from }`: pull the archive from the address `from`, verify and decode it, store it, then answer.
  - `Ronin.Restore { archive, from }`: for the leader, from a follower that took the upload.
  - `Ronin.Index`: the leader's state index, answered only while a majority confirms its lead.
- **Q7. The course on the leader.** Hold (as today, a bad archive changes nothing and keeps its recorded text), stage on every member, go on once a majority of the voters holds it, take the `restoring` turn, propose, wait for the apply. What the archive lacks, the default scheduler and autopilot configurations, is set by every server while it applies the entry, at the same index, so no leader can be gone before it writes them (amended after the review of Task 3).
  - `SPREAD_WAIT = 10 min` (provisional) for the majority. After it: 500 `failed to restore from snapshot: no majority of the servers took the archive`, nothing changed.
  - A member that answers `unknown method` runs an older ronin and would halt on the entry: the restore is refused before it is proposed, `failed to restore from snapshot: server <address> cannot take part in a restore`.
  - After the proposal the rule for writes holds (`majority_lost`): 500 `leadership lost while committing log`. The restore may still apply. The part from the proposal on runs in its own task, so a client that goes away stops nothing halfway.
- **Q8. Through a follower.** The follower holds the upload itself and calls `Ronin.Restore`; the leader pulls the archive with `Ronin.Archive`. Nothing larger than 4 MiB crosses in one value, so the 16 MiB of a forwarded request do not matter.
- **Q9. A save through a follower** asks the leader for `Ronin.Index`, waits until its own state has it, and saves its own state. With `?stale` it answers at once. Without a leader: 500 `No cluster leader` after `LEADER_WAIT`. Recorded 2026-12-25 (`fixtures/api/probes/snapshot-followers.json`): 2.0.7 does the same.
- **Q10. Servers restored before this change** keep the old defect: a server that joins one of them silently lacks the restored state. Their data directories cannot be told apart, and no release has written one. `rpc.md` says it, with the way out: a new group from a new save, in seven steps. Corrected after the final review. "Restoring once more repairs such a server" was wrong twice: the original archive replaces every write since, and even a new save, restored in place, can leave a server that joins from the log with other indexes, since its base differs (tried 2026-12-26).
- **Q11. Memory.** Every server decodes at once and holds two states for a moment, about six times `state.bin` more (measured: 1.2 GB for 198 MB). Documented in `http-api.md`, not bounded here.

## Review Focus

- A server that joins after a restore, with the restore's entry still in the log and with it purged. (Task 2)
- A leader that dies right after proposing the restore, with the entry on no follower, on one, on two: all restored or none. (Task 3)
- A server with a full disk that can never take the archive: the others go on, and it catches up by snapshot once it can. (Task 2)
- A restart with the entry in the log but not applied. (Task 1)
- The same archive restored twice in a row. (Task 3)

---

### Task 1: The restore is a log entry

**Files:**
- Create: `crates/ronin-server/src/raft/restores.rs` (the files, the staged state)
- Modify: `crates/ronin-server/src/raft/entry.rs` (`RESTORE_KIND`, module docs), `machine.rs` (apply), `log.rs` (`open`, `restore`), `mod.rs`
- Test: `crates/ronin-server/tests/raft_log.rs`, `raft_machine.rs`

**Interfaces:**
- Produces:
  - `pub const RESTORE_KIND: u8 = 39;`
  - `pub struct ArchiveId { pub sha256: [u8; 32], pub size: u64 }` (`Serialize`, `Deserialize`, `Copy`, `Eq`, `Hash`);
  - `pub(crate) struct Archives` (cheap to clone) with `open(server_dir: &Path, limits: Limits, named: &[ArchiveId]) -> io::Result<Self>`, `hold(&self, archive: Box<dyn Read + Send>) -> Result<ArchiveId, RestoreError>` (blocking: stream, hash, verify, decode, store), `has(&self, id: &ArchiveId) -> bool`, `part(&self, sha256: &[u8; 32], offset: u64, len: usize) -> io::Result<Vec<u8>>`, `take(&self, id: &ArchiveId) -> Result<(u64, Decoded), RestoreError>` (the staged state, or the file decoded);
  - `RaftLog::restore` still refuses a group with other members in this task, but goes through the log.
- `Machine::install_restore` and the extra `build_snapshot` in `restore` go away.

- [ ] **Step 1: Write the failing tests.**
  - `a_restore_is_a_log_entry`: after a restore the last log entry before the follow-ups is of kind 39; state index and tables as `a_restored_state_survives_a_restart` expects them today.
  - `a_restore_not_applied_yet_is_applied_after_a_restart`: the entry is in the log, the server stops before the apply; after the start the state is the restored one, at the same index as on a server that did not stop.
  - `a_missing_archive_halts_the_machine` and `a_damaged_archive_halts_the_machine` (one byte changed): the reason names the file; nothing else is applied.
  - `opening_the_log_deletes_unnamed_archives`: a temporary file and an archive no entry names are gone, the named one stays.
  - `a_bad_archive_leaves_no_file_and_no_entry`: for each recorded `restore-*` error.
  - `a_decoding_apply_does_not_hold_the_machine`: while the apply decodes, `halted()` and a `reader()` answer (a test hook may slow the decoding).
  - `kind_table_is_pinned` has 39.
- [ ] **Step 2: Run them.** Expected: they fail.
- [ ] **Step 3: Implement** per Q2 to Q4.
- [ ] **Step 4: Measure** how long `establish` takes on the state of one million evaluations: writes stop for that long. Put it into the report.
- [ ] **Step 5: Docs.** Module docs of `log.rs` ("Restore") and `machine.rs` ("Index rule"), `snapshot.md` if it describes the restore.
- [ ] **Step 6: Gates, 5× the Raft tests, mutants.**
- [ ] **Step 7: Commit.** `feat(raft): a restore is a log entry that names its archive`

### Task 2: The gate, and a joiner that gets the archive

**Files:**
- Modify: `crates/ronin-rpc/src/lib.rs` (`METHOD_ARCHIVE`, `METHOD_STAGE`, their requests), `crates/ronin-server/src/raft/{listener,restores,log}.rs`, `crates/ronin/src/rpc.rs` (`Methods`), `crates/ronin/src/cluster.rs` (adding a learner)
- Modify: `docs/protocol/rpc.md`
- Test: `crates/ronin-server/tests/raft_listener.rs`, `raft_replication.rs`, `crates/ronin/tests/cluster_ops.rs`

**Interfaces:**
- Consumes: `Archives` of Task 1.
- Produces: `METHOD_ARCHIVE = "Ronin.Archive"`, `ArchiveRequest { group: Option<[u8; GROUP_LEN]>, sha256: [u8; 32], offset: u64 }`; `METHOD_STAGE = "Ronin.Stage"`, `StageRequest { node, group, archive: ArchiveId, from: String }`; `RaftLog::stage(&self, id: ArchiveId, node: u64, addr: &str) -> Result<(), StageError>`, where `StageError` tells an unknown method apart; `RaftLog::named_archives(&self) -> Vec<ArchiveId>`; `RaftLog::archive_part(&self, &ArchiveRequest) -> Result<Vec<u8>, String>`; `RaftLog::pull(&self, id: ArchiveId, from: &str) -> Result<(), String>`, which joins a pull of the same archive already running. The pool for these calls lives in `RaftLog`.

- [ ] **Step 1: Write the failing tests.**
  - `the_entry_is_taken_only_with_its_archive`: three servers, both followers without the archive and unable to pull: not committed for 5 s, longer than any election wait; term and leader unchanged; the entries before it are there. One follower gets the archive: committed within 1 s.
  - `a_server_joining_after_a_restore_has_its_state`: restore, one more write, a learner joins; same index and same bytes, also after the joiner restarts. Once with the entry in the log, once with it purged.
  - `a_server_that_never_gets_the_archive_is_caught_up_by_snapshot`: 60 writes with a snapshot threshold of 10; the leader purges, the server ends identical, the term is unchanged.
  - `a_new_leader_serves_the_archive`: the old leader and its directory are gone, the third server still pulls it.
  - `a_joiner_that_does_not_know_the_leader_gets_the_archive`: the group's only first member restores, a second server joins and becomes the leader, the first leaves; then a third joins while the restore's entry is still in the log.
  - `a_pull_that_breaks_off_starts_again`: the source goes away after the first part; no damaged file is left, a later pull succeeds.
  - In `cluster_ops.rs`, with real agents: `a_server_added_after_a_restore_has_the_jobs`.
- [ ] **Step 2: Run them.** Expected: they fail; the second one halts the joiner since Task 1.
- [ ] **Step 3: Implement** per Q5 and Q6. The cut belongs next to `check_target` in `in_group`, before `network::respond`.
- [ ] **Step 4: Docs.** `rpc.md`: the methods, the gate, Q10.
- [ ] **Step 5: Gates, 5× cluster run, mutants.**
- [ ] **Step 6: Commit.** `feat(raft): a server takes a restore only with its archive`

### Task 3: A restore on a running group

**Files:**
- Modify: `crates/ronin-server/src/raft/{log,restores}.rs`, `crates/ronin/src/rpc.rs`, `crates/ronin-http/src/snapshot.rs`
- Modify: `docs/protocol/{rpc,http-api}.md`, `docs/spec/04-compatibility.md` only if the playbook's step 3 needs a word
- Test: `crates/ronin-server/tests/raft_replication.rs`, `crates/ronin/tests/cluster_ops.rs`

**Interfaces:**
- Consumes: `RaftLog::stage`, `RaftLog::pull`, `majority_lost`.
- Produces: `RaftLog::commit_restore(self: Arc<Self>, id: ArchiveId) -> Result<u64, RestoreError>` (stage, propose, follow-ups), which Task 4 calls too; `pub const SPREAD_WAIT: Duration` of 10 min. `MULTI_SERVER_RESTORE` goes away.

- [ ] **Step 1: Write the failing tests.**
  - `a_restore_reaches_every_server`: three agents, restore through the leader's HTTP API: 200; the same jobs and the same index on all three, term unchanged.
  - `writes_around_a_restore_agree_everywhere`: writers run throughout; every write acknowledged after the restore's 200 is on all three, and all three states are identical.
  - `a_leader_lost_after_proposing_leaves_all_or_nothing`: the entry on no follower, on one, on two; after the election and the return of the old leader all three are identical, all restored or none.
  - `a_restore_survives_a_crash_at_every_step`: one server stopped after hold, append, apply and snapshot in turn; after its start all three are identical.
  - `a_restore_without_a_majority_is_answered`: before the proposal the text of Q7 (a shortened `SPREAD_WAIT`) and nothing changed; after it `leadership lost while committing log` within 3 s.
  - `an_older_server_refuses_the_restore`: a member that answers `unknown method`; the text of Q7, no entry.
  - `the_same_archive_restored_twice`: the second one replaces writes made in between.
  - `a_client_that_goes_away_stops_no_restore`: cut after the proposal; the restored state is there, the default configurations included.
- [ ] **Step 2: Run them.** Expected: they fail with today's refusal.
- [ ] **Step 3: Implement** per Q7. A learner is staged too, but counts for no majority.
- [ ] **Step 4: Measure** a restore of 100 MB on three agents: the total time, how long writes stop, the peak memory of one process. Numbers into the report and `http-api.md` (Q11).
- [ ] **Step 5: Docs.** `http-api.md`: what each failure answers, and that after the unknown outcome the operator checks the state and repeats the restore, which replaces the writes made in between.
- [ ] **Step 6: Gates, 5× cluster run, mutants.**
- [ ] **Step 7: Commit.** `feat(server): restore a snapshot on a running group`

### Task 6: A Raft snapshot keeps the whole state (runs before Task 4)

Added after Task 3, which found it: the autopilot configuration is in no snapshot archive, as in 2.0.7, but Raft's own snapshots use the same archive. After such a snapshot and a restart, or on a follower that installed one, the configuration is gone: the operator's setting is lost, `GET /v1/operator/autopilot/configuration` is a 404 on that server, and the servers differ.

**Files:**
- Modify: `crates/ronin-server/src/raft/machine.rs`, `crates/ronin-server/src/snapshot.rs`; `crates/ronin-state/src/` and `crates/ronin-fsm/src/lib.rs` as far as needed
- Modify: `docs/protocol/{rpc,http-api}.md`, `docs/protocol/snapshot.md`
- Test: `crates/ronin-server/tests/{raft_machine,raft_replication}.rs`

**Interfaces:**
- Produces: a Raft snapshot (`build_snapshot`, `persist`, `install`) that carries every part of `State` an entry can change. An operator's save (`GET /v1/operator/snapshot`) stays as it is, byte for byte, and an operator's restore still sets the defaults (Q7).

- [ ] **Step 1: Look for more of them.** Compare every field of `State` (and of the machine) with what a Raft snapshot writes; list each one the snapshot drops in the report, and carry it too if an entry can change it.
- [ ] **Step 2: Write the failing tests.**
  - `a_raft_snapshot_keeps_the_autopilot_configuration`: a write of it, a snapshot, the log purged, a restart: the same configuration with the same indexes.
  - `a_follower_that_installs_a_snapshot_has_the_autopilot_configuration`: the same on a follower that got the leader's snapshot; the whole states are identical.
  - `an_older_raft_snapshot_gets_the_default_autopilot_configuration`: a stored snapshot without one starts with the defaults, not with none.
  - `a_saved_snapshot_has_no_autopilot_configuration`: an operator's save after a write of it holds nothing the recorded archives do not hold.
- [ ] **Step 3: Run them.** Expected: the first three fail.
- [ ] **Step 4: Implement**, the smallest way that keeps the two archives apart: a member or record that only Raft's snapshots have and that `Ronin`'s own reader takes.
- [ ] **Step 5: Docs, gates, 5× cluster run, mutants.** The docs say what a build before this one does with such a snapshot.
- [ ] **Step 6: Commit.** `fix(raft): a snapshot of the group keeps the autopilot configuration`

### Task 4: Restore and save through a follower

**Files:**
- Modify: `crates/ronin-rpc/src/lib.rs` (`METHOD_RESTORE`, `METHOD_INDEX`), `crates/ronin/src/rpc.rs`, `crates/ronin-http/src/{snapshot,forward}.rs`, `crates/ronin-server/src/raft/log.rs`
- Modify: `docs/protocol/{rpc,http-api}.md`
- Test: `crates/ronin/tests/cluster_ops.rs`, `crates/ronin-http/tests/forward.rs`; a fixture under `fixtures/api/probes/`

**Interfaces:**
- Consumes: `RaftLog::commit_restore`, `RaftLog::pull`, the `Forwarder` trait.
- Produces: `RestoreRequest { node, group, archive: ArchiveId, from: String }`, `IndexRequest { node, group }`; two methods on `Forwarder`: `restore(&self, archive) -> Result<u64, String>` and `index(&self) -> Result<u64, String>`.

- [ ] **Step 1: Record.** 2.0.7 as a group of three on an internal podman network, under the isolation rules of the Global Constraints: save and restore through a follower, with a leader and without one, with and without `?stale`. Status, headers (`X-Nomad-*`, `Digest`), text, time. A throwaway script; the fixture is `fixtures/api/probes/snapshot-followers.json`. If the recording contradicts Q9, follow the recording and say so in the report.
- [ ] **Step 2: Write the failing tests.**
  - `a_restore_through_a_follower_reaches_every_server`, with an archive over 16 MiB: 200, all identical, term unchanged.
  - `a_bad_archive_through_a_follower_keeps_its_text`: the recorded `restore-*` texts, and the leader was not asked.
  - `a_restore_through_a_follower_without_a_leader`: as recorded.
  - `a_save_through_a_follower_has_every_acknowledged_write`: the follower's apply is held back; the save waits for it. With `?stale` it does not.
- [ ] **Step 3: Run them.** Expected: they fail.
- [ ] **Step 4: Implement** per Q8 and Q9.
- [ ] **Step 5: Docs, gates, 5× cluster run, mutants.**
- [ ] **Step 6: Commit.** `feat(server): restore and save a snapshot through any server`

### Task 7: kiyome-crates v0.14.0, and a filter costs no leader its lead (runs before Task 5)

Added after Task 4. The list routes and `DELETE /v1/evaluations` evaluate a filter on the runtime's threads, without an end. unsu found that 256 terms of a slow regular expression keep all threads of a leader busy until it loses its lead; ronin evaluates in the same way.

**Files:**
- Modify: `Cargo.toml`, `Cargo.lock` (the pin); `crates/ronin-http/src/{listing,evals,snapshot}.rs`; `crates/ronin-server/src/raft/log.rs`
- Modify: `docs/protocol/{http-api,rpc}.md`
- Test: `crates/ronin-http/tests/listing.rs`, `crates/ronin/tests/cluster_ops.rs`

**Interfaces:**
- Consumes: `kiyome_bexpr::Filter::matches_while`, the `blocking` helper's way of checking the runtime's flavor.
- Produces: every evaluation of a filter goes through one function with the values below.

- [ ] **Step 1: What the review of Task 4 left.** `confirmed_index` and `commit_restore` refuse on a halted log. A leader that is silent for the save's 30 s is not called "too far behind". The lead is confirmed again within `LEADER_WAIT` while the server still leads, not once with 300 ms. The 11 s test takes its wait as a parameter.
- [ ] **Step 2: Adopt v0.14.0.** The pin alone; the gates.
- [ ] **Step 3: Write the failing tests.**
  - `a_slow_filter_costs_no_election`: three agents with two runtime threads each, enough jobs, eight clients with a filter of 256 distinct terms of `[ -~][ -~]{1000}[\x01-\x05]` in at most 16 distinct patterns against the leader: the term is unchanged, and a write is answered meanwhile.
  - `a_filter_that_takes_too_long_is_ended`: 400 with the text below, for a list, `/v1/evaluations/count` and `DELETE /v1/evaluations`; the last one deletes nothing.
- [ ] **Step 4: Run them.** Expected: they fail; if the first one does not, say in the report what it took.
- [ ] **Step 5: Implement.** Off the runtime's threads (`block_in_place` where the runtime has several), at most half the machine's cores at once (at least one), and 10 s for each evaluation of a request, the wait for its turn included (provisional). After that: 400 `filter took longer than 10s`. A request without a filter waits for nothing. The limit of `parse` on a regular expression stays as it is.
- [ ] **Step 6: Docs, gates, 5× cluster run, mutants.** The text and the limits are ronin's own, not in the reference: say so.
- [ ] **Step 7: Commit,** one commit per part: `fix(raft): …` for Step 1, `build: adopt kiyome-crates v0.14.0`, `fix(http): a slow filter costs no leader its lead`

### Task 8: Four tests that fail now and then (runs before Task 5)

Added after Task 7: each failed once or twice in many runs. Two of them concern a server that joins or is replaced, so a real defect is possible.

**Files:** the tests named below; `src` only where a cause is found there.

- [ ] **Step 1: Find the cause of each,** by its failure output and by repeated runs under load, before any change:
  - `cluster_groups a_voter_replaced_at_its_address_is_cleaned_up`: no replication to the replaced server after 10 s.
  - `cluster_groups a_server_that_never_got_its_first_snapshot_is_added_again`.
  - `ronin-gossip::pool a_leaving_member_shows_left`.
  - `a_write_on_a_follower_reaches_the_leader`: compares an answer with metrics that openraft publishes later (by reading).
- [ ] **Step 2: Fix each at its cause.** A longer wait counts as a fix only if the cause shows that the old one was too short. For a defect in `src`: a test that shows it without luck. A cause in kiyome-crates is reported, not changed.
- [ ] **Step 3: The same pattern in other tests** is fixed too.
- [ ] **Step 4: Show it:** each test at least 200 times under load, the Raft, cluster and gossip tests 10 times in a row, the gates.
- [ ] **Step 5: Commit,** one commit per cause.

### Task 5: What an operator should see

**Files:**
- Modify: `crates/ronin/src/main.rs` or where the agent starts (the subscriber), `Cargo.toml`, `crates/ronin-server/src/raft/machine.rs`, `crates/ronin-rpc/src/lib.rs` (`METHOD_ELECT`'s body), `crates/ronin/src/{rpc,cluster}.rs`
- Modify: `docs/protocol/{rpc,gossip}.md`
- Test: `crates/ronin/tests/agent.rs`, `crates/ronin-server/tests/raft_machine.rs`, unit tests in `rpc.rs`

**Interfaces:**
- Produces: `ElectRequest { node: u64, group: Option<[u8; GROUP_LEN]> }`.

- [ ] **Step 1: Warnings of openraft reach stderr.** The agent installs a `tracing` subscriber that writes events of level `WARN` and above of the targets `openraft` and `kiyome_raft` to stderr, one line each: `raft: <message>`. First list which ones a healthy cluster prints during start, join, transfer and stop, and leave out by name those that mean nothing to an operator. Test: `a_voter_that_lost_its_log_is_reported` (the leader prints openraft's warning), and a healthy cluster of three prints none from start to stop.
- [ ] **Step 2: A snapshot that does not read is reported once** when the machine opens: `raft: snapshot <n>.snap does not read: <error>; using <m>.snap`. Test: `an_unreadable_newer_pair_is_kept` gets the assertion.
- [ ] **Step 3: `Ronin.Elect` names the server and the group it is for,** checked like `Ronin.Http`. An older server's empty body is refused. Test: `an_election_for_another_server_is_refused`.
- [ ] **Step 4: Docs, gates, 5× cluster run, mutants.** Set this plan's Status line to done and list what R2f takes: the rest of R2d's R2e list, and what this plan leaves open.
- [ ] **Step 5: Commit,** one commit per step: `feat(agent): show the warnings of the Raft library`, `fix(raft): report a snapshot that does not read`, `fix(rpc): an election request names its server`

## Not in this plan

The next kiyome-crates release (a single large entry sent alone, smaller batches after a timeout) is adopted in a commit of its own when it is tagged, between two tasks, with the tests of R2d Task 6.
