# Raft hardening (R2f) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Status:** Tasks 1 to 5 done 2026-12-26, in the order 1, 2, 5, 3, 4. It follows R2e (`2026-12-25-raft-restore.md`).

Exit criteria of Phase 1 (`docs/spec/11-roadmap.md`), checked 2026-12-26:

| Criterion | State | Evidence, and what is missing |
|---|---|---|
| `compat-api` ≥ 80 % for covered routes | open | 14 of the 25 recorded scenarios are replayed, and all 14 pass. Of the other 11, `filter-regexes` waits for kiyome-crates v0.16.0 (12 of its 17 filters agree); `agent` is recorded for its shape only, since hosts, addresses, IDs and the configuration differ by design; eight (`allocations`, `backlog-client`, `deployments`, `evaluations`, `jobs`, `lists`, `node_drain`, `nodes`) need a node or an allocation that runs, so a client, which ronin has only in Phase 2; `followups` reads an evaluation that shows the reference's one node, and does not wait until it is scheduled. All ten were tried against the dev agent on 2026-12-26, and none passes. Route tests of `ronin-http` compare steps of nine of them, all but `backlog-client`. Whether they count as "covered" is not decided. |
| SNAP-001 | holds | The recorded 2.0.7 snapshot restores, on one server and through any server of a group (`ronin-http/tests/snapshot.rs`, `forward.rs`, `ronin-server/tests/raft_replication.rs`). |
| SCH-004 | holds, provisional | 11 scenarios at parity, no deviations (`docs/protocol/scheduler.md`); 200 runs instead of 1000 for the random ones. What is missing is listed there, under "SCH-004 coverage": `reschedule` is not recorded, no recording settles the scores, and preemption, devices, host volumes, CSI and `spread` blocks are not covered. |
| Coverage gates | hold | `./dev cov`, in ci on every push. |

The scope of Phase 1 also names the jobspec: HCL2 (JS-001, JS-002, JS-005) is not begun. A study of 2026-12-26 found that one client can exhaust a server's memory with small requests; limits against that come next, before HCL2.

**Goal:** no failure left open by R2e's final review stops a server without a word, fills the disk of its Raft log, or keeps a restore or a bootstrap hanging.

**Architecture:** no new mechanism. Five defects are fixed where they are: the watcher of Raft's metrics, the archive store, the restore's course on the leader, and the founder's group ID. What is left of the R2d and R2e lists stays there, documented; it blocks nothing in Phase 1.

**Tech Stack:** Rust, openraft 0.9.26 through `kiyome_raft::openraft`, kiyome-crates v0.15.0 (since Task 5), rustix 1.1 (`fs`, new direct dependency, already in `Cargo.lock`).

**Spec:** `docs/spec/05-server.md` RFT-002, RFT-004, FSM-2; `docs/spec/04-compatibility.md` SNAP-001; `docs/spec/08-testing.md` §6 (disk-full); `docs/protocol/rpc.md`, `gossip.md`, `http-api.md`.

## Global Constraints

The Global Constraints of `2026-12-23-raft-safety.md` bind this plan word for word: clean room, production network, no mixed Raft groups, RFT-001, cancel-safety, privacy, gates before each commit, traceability, commits, disk. Read that section first. Added since:
- every commit is signed off (`git commit -s`), without attribution lines;
- a new meaning of a log entry is a new kind (`raft/entry.rs`); this plan adds none;
- the wire messages of `Ronin.*` do not change.

## Scope

**In:** the first two groups of R2e's list ("Can stop a server", "Restores and bootstrap"), start errors without a way out, reads of archive files on a runtime thread, and the tests for two restores at once and a restore during a Raft snapshot.

**Out, and why:**
- *Everything else on R2e's list:* known limits, each documented. None loses an acknowledged write or stops a server that runs within its limits. Phase 5 (chaos, performance) takes them up, or an earlier need does.
- *After this plan:* limits on what a client's request can grow to (see the Status line), then the HCL2 jobspec (JS-001, JS-002, JS-005), the largest part of Phase 1's scope still missing.

## Decisions (provisional)

- **Q1. A Raft that ends with a panic.** openraft sets `running_state` to an error before it ends, for a shutdown and for a failure. After a panic it does not: the metrics channel closes while `running_state` is still `Ok`. So `Ok` at the end of the channel means a panic, and the log halts with `raft: panicked`. The agent then stops as it does for every halt.
  - *Amended after the review of Task 1:* openraft runs the state machine and the building of a snapshot in tasks of their own, and a panic there does not end the core. After one in `apply` the core notices only with its next command to that task; after one in `build_snapshot` it never does, so no snapshot is built and no log is purged until a restart. So a panic in `apply`, `build_snapshot` or `install_snapshot` halts the machine itself, with `raft: <what> panicked`.
- **Q2. A damaged archive.** `has` keeps looking at name and size only: it runs for every `AppendEntries` that carries a restore entry, and hashing an archive takes seconds. Instead, whoever reads a file and finds that it is not its archive renames it to `<hash>.damaged`. From then on `has` says no, and the gate, `Ronin.Stage` and `commit_restore` pull it again. The machine still halts at the apply (FSM-2), and its message says what to do.
  - So that the damage is found before the entry is in the log, a server that is asked to take an archive it holds (`Ronin.Stage`, `commit_restore`) also has it decoded and staged, in the task that holds the pull's turn. Today it answers at once for a file of the right size, and the damage shows only at the apply. A state that is staged already is not decoded again.
  - Only a wrong hash, a wrong size or an archive that does not decode counts as damage. An I/O error does not: the file may be good.
  - A start deletes `.damaged` files under the same rule as unnamed archives, never earlier.
- **Q3. The disk.** While an archive arrives, by upload or by pull, the store looks at the free space of `restores/` before the first byte and after every 16 MiB, and stops once less than `DISK_RESERVE = 512 MiB` is free (provisional). A pull knows its size and is refused before the first byte if it cannot fit.
  - The text of the error: `not enough disk space in <dir>: <n> MiB free, 512 MiB must stay free`.
  - A failed look at the free space refuses nothing: the write itself then says what is wrong.
- **Q4. A member that vanishes while it is staged.** `Ronin.Stage` keeps its message, but the member answers after at most `STAGE_TURN = 10 s` (`still taking the archive`), and the leader waits at most 20 s (`STAGE_TIMEOUT`, before: 11 min). The pull goes on without its caller, so the leader's next request joins it. `spread` and the reconcile ask again already.
- **Q5. A restore that was answered.** Once `commit_one` has answered `leadership lost while committing log`, a restore still waiting for the `restoring` turn is not proposed any more. The answer stays the unknown outcome, since the proposal may be on its way in that moment.
- **Q6. A founder whose start openraft refuses** (`InitializeError::NotAllowed`) forgets the group ID it made: from memory and from `raft-group`. `Group` gets `clear` for it. Any other error keeps the ID, since the membership may be stored.

## Review Focus

- A graceful stop must not be taken for a panic: no halt line at `SIGTERM`, also while a write waits. (Task 1)
- An archive that is damaged on the leader itself, which no other server can send it: the restore must fail with a clear error, not wait 10 minutes. (Task 2)
- A disk that fills up during an upload leaves no temporary file, and the server goes on serving writes. (Task 2)
- A slow member that needs several turns of `Ronin.Stage` must not be pulled from twice at once, and its decoded state must not be thrown away between two turns. (Task 3)
- Another server's group must be able to take in the founder that was refused, without a restart. (Task 4)

---

### Task 1: A Raft that ends stops the agent

**Files:**
- Modify: `crates/ronin-server/src/raft/log.rs` (`follow_leadership`), `crates/ronin-server/src/raft/machine.rs` (`build_snapshot`, `get_current_snapshot`)
- Test: the unit tests of both files

**Interfaces:**
- Produces: `RaftLog::halted` completes with `raft: panicked` after a panic of the Raft core.

- [ ] **Step 1: Failing test** `a_raft_that_panics_halts_the_log` in `log.rs`: call `follow_leadership` with a `watch::Receiver<RaftMetrics<_, _>>` whose sender is dropped while `running_state` is `Ok(())`; assert `*log_halt.borrow() == Some("raft: panicked".into())` and that `lead` is `None`. Beside it `a_raft_that_was_shut_down_halts_nothing`: `running_state` is `Err(Fatal::Stopped)`, then `log_halt` stays `None`.
- [ ] **Step 2:** Run both, the first fails. Implement Q1. Run them again.
- [ ] **Step 3: Check the claim of Q1** against openraft 0.9.26 (`core/raft_core.rs`, `main`), and that `RaftLog::shutdown` never drops the core another way. Say in the report what you read.
- [ ] **Step 4:** Read the files in `get_current_snapshot`, and in `build_snapshot` on a halted machine, inside `blocking(…)`, as `persist` is. Test: the existing tests of both paths stay green on a runtime of several threads.
- [ ] **Step 5:** `docs/protocol/rpc.md` or `http-api.md`, wherever halts are described: a panic is one too. Gates, 5 runs of the Raft tests, commit.

- [ ] **Step 6 (added after the review):** the amendment of Q1. Failing tests first, with a real openraft: a panic while an entry is applied, and one while a snapshot is built, each complete `RaftLog::halted`, and a write that waits is answered. The snapshot's halt must outlive the entries applied after it.

### Task 2: Damaged archives and a full disk

**Files:**
- Modify: `crates/ronin-server/src/raft/restores.rs`, `crates/ronin-server/src/raft/machine.rs` (`restored`), `crates/ronin-server/src/raft/log.rs` (`commit_restore`, `way_out`), `Cargo.toml` and `crates/ronin-server/Cargo.toml` (rustix with `fs`), `docs/spec/09-dependencies.md`
- Test: `restores.rs`, `crates/ronin-server/tests/raft_replication.rs`

**Interfaces:**
- Produces: `const DISK_RESERVE: u64 = 512 << 20`; `RestoreError::NoSpace { dir: PathBuf, free: u64 }`. The free space comes from a function the tests can replace, held by `Archives`.

- [ ] **Step 0: First commit, left by the review of Task 1:**
  - A build that waits for the machine's lock while an apply panics must not store its snapshot: the store can be at entry N and `last_applied` at N-1, and a server that starts from that pair halts at every start. Failing test first.
  - `get_current_snapshot` gets the guard against a panic too.
  - `http-api.md`: an ordinary write that is answered with `the log halted: <why>` may be committed, like a restore.
  - A comment at `overflow_snapshots` (tests): its panic needs overflow checks, which a release build lacks.
- [ ] **Step 1: Failing tests** in `restores.rs`: `a_damaged_archive_is_set_aside` (hold an archive, change one byte in its file, drop the staged state, `take` fails, `has` is false, `<hash>.damaged` exists, `fetch` of the same archive succeeds and `has` is true again); `an_unreadable_file_is_not_damaged` (an I/O error leaves the name); `damaged_files_go_with_unnamed_archives` (`tidy(false)` keeps them, `tidy(true)` deletes them).
- [ ] **Step 2: Failing tests** `an_upload_stops_before_the_disk_is_full` (free space falls below the reserve after the first look: `NoSpace`, no file is left) and `a_pull_that_cannot_fit_reads_nothing`.
- [ ] **Step 3:** Implement Q2 and Q3; run the tests.
- [ ] **Step 3b:** `Pulls::pull` stages an archive that is here (Q2), so `commit_restore` needs no staging of its own any more. Test `a_held_archive_is_checked_when_asked_for`: the pull of a held, damaged archive takes it again from the other server.
- [ ] **Step 4: Group test** in `raft_replication.rs`, `a_damaged_archive_is_pulled_again`: three servers, damage the file of a follower that holds the archive but not the entry, restore again with the same archive, and compare the three states.
- [ ] **Step 5: Review Focus, damaged on the leader:** the upload path always writes the file anew; `commit_restore` with `from` = a follower pulls it from there. With `from` = the leader's own address, it must fail at once. Test it.
- [ ] **Step 6:** An error answer for `NoSpace` in `http-api.md` (500, text of Q3, marked as ronin's own) and in `rpc.md` §1. Gates including `deny` and `machete`, commit.

### Task 3: A restore ends in time

**Files:**
- Modify: `crates/ronin-server/src/raft/log.rs` (`STAGE_TIMEOUT`, `commit_one`), `crates/ronin/src/rpc.rs` (`METHOD_STAGE`)
- Test: `log.rs`, `crates/ronin-server/tests/raft_replication.rs`, `crates/ronin/tests/cluster_ops.rs`

**Interfaces:**
- Consumes: `Pulls::pull`, which goes on without its caller.
- Produces: `RaftLog::pull_turn(&self, id: ArchiveId, from: &str) -> Result<(), String>`, which answers `still taking the archive` after `pub const STAGE_TURN: Duration = Duration::from_secs(10)`; `STAGE_TIMEOUT = 20 s`.

- [ ] **Step 0: First commit, left by the review of Task 5:**
  - The worker runs the scheduler on a thread of the runtime (`crates/ronin-server/src/scheduler.rs`, `plan`), and a job's `regexp` constraint can keep it busy as a filter could. Run it inside `blocking(…)`. Failing test first: on a runtime with one worker thread, another task goes on while an evaluation with a slow pattern is scheduled.
  - `http-api.md`, where slow filters are described: a `regexp` constraint has no time limit; what it holds is its worker, not Raft. A dry run (`PUT /v1/job/:id/plan`) holds a blocking thread. (A budget for the pattern needs a function kiyome-bexpr does not offer yet.)
  - `ronin-http`: the comments on `TURNS` and `FILTER_WAIT` say that a turn covers a parse too; `regular_expressions_match_as_recorded` also asserts that 2.0.7 answered 200 with matches where ronin refuses; the invisible U+00A0 in `filter-regexes.toml` is written `\\u00a0`, if the recorded request stays the same.
- [ ] **Step 1: Failing test** `a_stage_answers_within_its_turn`: with a server that sends an archive's parts slower than `STAGE_TURN` (paused tokio time or a stub listener), the first call answers `still taking the archive`, a later one `Ok`, and the sender saw each offset once.
- [ ] **Step 2: Failing test** `a_member_that_vanishes_is_asked_again`: a member whose listener accepts and never answers, then comes back at the same address; `spread` gets its answer within 25 s, not 11 min (paused time).
- [ ] **Step 3: Failing test** `a_restore_that_was_answered_is_not_proposed`: hold the `restoring` turn, begin a restore, take the majority away until it answers `MajorityLost`, bring the majority back, free the turn: the state's index stays, and no entry of kind 39 is in the log.
- [ ] **Step 4:** Implement Q4 and Q5; run the tests.
- [ ] **Step 5: Tests for what R2e left untested:** `two_restores_through_two_servers` (different archives, at once: both answer, the three states are equal and are one of the two archives) and `a_restore_while_a_raft_snapshot_is_built` (`snapshot_threshold` small, writes running: the states are equal, also after a restart of each server).
- [ ] **Step 5b (left by the review of Task 2):** a `commit_restore` of an archive that the leader holds does not wait behind the pull of another one for longer than a turn.
- [ ] **Step 6:** `rpc.md` §1 (`Ronin.Stage`: turns and times). Gates, 5 runs of the Raft and cluster tests, commit.

### Task 4: A founder that was refused, and starts that say what to do

**Files:**
- Modify: `crates/ronin-rpc/src/lib.rs` (`Group`), `crates/ronin-server/src/raft/log.rs` (`GroupFile`, `Founding::initialize`, `unpaired`, `OpenError`), `docs/protocol/gossip.md` (Agreement; Lost Raft state)
- Test: `log.rs`, `crates/ronin-rpc/src/lib.rs`, `crates/ronin/tests/cluster_groups.rs`

**Interfaces:**
- Produces: `Group::clear(&self)`, called only by `GroupFile::forget(&self) -> io::Result<()>`, under the lock every setter holds.

- [ ] **Step 0: First commit, left by the review of Task 3:**
  - `crates/ronin/src/cluster.rs`: the reconcile waits 1 s, a member says `still taking the archive` after 10 s at the earliest, so its branch for `StageError::Taking` is never reached: a comment says that it guards against a change of the two times.
  - `raft/restores.rs`: a held archive decoded in its turn starts one `expire`, not two.
  - `tests/raft_replication.rs`, `a_restore_while_a_raft_snapshot_is_built`: `beside > 0` must not depend on the speed of the disk, nor count a snapshot that is only queued.
- [ ] **Step 1: Failing test** `a_refused_founder_forgets_its_group`: name the group, store a vote of another server in the Raft, `initialize` fails; `group().get()` is `None`, `raft-group` is gone, and `join` takes another ID.
- [ ] **Step 2:** Implement Q6. A `raft-group` that cannot be deleted is told on stderr with its path. The other errors of `initialize` keep the ID: test one.
- [ ] **Step 3: Group test** in `cluster_groups.rs`, `a_refused_founder_joins_the_group_that_reached_it`: no restart, no deletion by hand.
- [ ] **Step 4: Failing test** `a_start_without_a_covering_snapshot_says_what_to_do`: `StartError::NoSnapshot` carries `way_out(server, "snapshot")`, as `Purged` does. For a store that cannot be read (`StoreError`), the message names `raft.db` and the same way out.
- [ ] **Step 5:** `gossip.md`: the third point of "What this does not cover" goes; the list of refused starts gets the two new ones. Gates, 5 runs of the gossip and cluster tests, commit.

### Task 5: kiyome-crates v0.15.0, and no filter costs a server its threads

Added 2026-12-26, once v0.15.0 was tagged. It runs before Task 3.

A crafted `?filter=` keeps `kiyome_bexpr::parse` busy for up to 43 s (measured in kiyome-crates): under `(?i)` it folds each wide class before it checks a size. The lists and the evaluations parse within a filter's turn, whose 10 s do not cover parsing; `GET /v1/vars` parses on a thread of the runtime, which can cost a leader its lead.

**Files:**
- Modify: `Cargo.toml`, `Cargo.lock`, `dev` and `devenv/scripts/mutants.sh` with their tests (copied from the tag), `crates/ronin-http/src/evals.rs`, `listing.rs`, `variables.rs`, `docs/protocol/http-api.md`, `docs/protocol/gossip.md`, `docs/spec/09-dependencies.md` if it names the version
- Test: `crates/ronin-http/tests`, `fixtures/api/scenarios/conventions.toml` or a scenario beside it, `crates/ronin-gossip/tests/pool.rs`, `crates/ronin/tests/agent.rs`, `crates/ronin/tests/support/pool.rs`

**Interfaces:**
- Produces: one function in `ronin-http` that parses every filter of a client, with `kiyome_bexpr::parse_limited(filter, 256 * 1024)`, the size limit `parse` has. No other call of `parse` on a client's text is left.

- [ ] **Step 0: First commit, left by the review of Task 2** (documents and one message): "Any other is damaged" becomes "Any other `.damaged` file is damaged" in `way_out` (`raft/log.rs`) and in `gossip.md`, Lost Raft state; there the sentences about `.damaged` files move behind "What was written after it is lost".
- [ ] **Step 1:** The pin and the copied files. The gossip and agent tests go back to the ordinary seed; `gossip.md` says what a leaving member shows now. Run the gossip and agent tests 20 times.
- [ ] **Step 2: Failing tests:** the crafted filter (`Name matches "(?i)[\\p{Any}…]"`, near 64 KiB) on `/v1/jobs`, `/v1/evaluations/count`, `DELETE /v1/evaluations` and `/v1/vars` is answered within 5 s with the error of a bad filter; and on a runtime with one worker thread another request is answered meanwhile, for `/v1/vars` too.
- [ ] **Step 3:** Implement: the one function; `/v1/vars` parses off the runtime's threads and within a turn, as the lists do.
- [ ] **Step 4: Record against 2.0.7** (`fixtures/api/record.sh`: isolated network, the egress probe must pass, `down_all` afterwards): `matches` with `\d`, `\w`, `\s`, `\b` on text beyond ASCII, a class with `[` and `&&` inside, `\Q…\E`, and what the new parser refuses but Go accepts (`\101`, `\p{^L}`, `a(?i)*`, `(?ii)`, two groups of one name). Where ronin differs, `http-api.md` says so.
- [ ] **Step 5:** `http-api.md`, "a filter that takes long": parsing has a budget (about 16 wide classes or 16 KiB of patterns in one filter); one search is still not interrupted, and holds its turn: 30 to 75 s for 1 MiB of text at worst (measured in kiyome-crates). Gates, commit.

## Done when

- The five tasks are reviewed, and the final review is clean.
- `docs/superpowers/plans/2026-12-25-raft-restore.md` names in its Status line what this plan took off its list, and the reads on a runtime thread.
- The exit criteria of Phase 1 (`docs/spec/11-roadmap.md`) are checked one by one with their evidence, and this plan's Status line says which ones hold and what is missing.
