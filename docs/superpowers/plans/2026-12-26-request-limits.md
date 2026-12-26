# Request limits (L1) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Status:** planned. It follows R2f (`2026-12-26-raft-hardening.md`) and comes before the HCL2 jobspec.

**Goal:** no request of a client takes memory or time out of proportion to its size, and no accepted request leaves the group in a state that its next leader dies of.

**Architecture:** limits stand where a request comes in, before anything is multiplied: a check of the submitted JSON before the defaults are filled, `job_max_count` as Nomad documents it, a budget for a parent's children, a budget for answers as the RPC side has one. The restore gets a budget in bytes from kiyome-crates. The log's entries and what applying them does stay as they are.

**Tech Stack:** Rust, axum, serde_json, tokio semaphores (all present); kiyome-crates v0.16.0 once tagged. No new dependency.

**Spec:** `docs/spec/05-server.md`, `docs/spec/04-compatibility.md` JS-004 and SNAP-001, `docs/protocol/http-api.md`; public documentation: server block (`job_max_count`), agent `limits` block (`http_max_conns_per_client`), upgrade guide 1.11.0.

## Global Constraints

The Global Constraints of `2026-12-23-raft-safety.md` and the additions in `2026-12-26-raft-hardening.md` bind this plan word for word. Read both sections first. In addition:
- a limit that Nomad documents or that a recording shows takes Nomad's value and text; every other limit is a deviation, set far above honest use and listed in `docs/protocol/http-api.md`, "Limits" (new section): value, answer, reason;
- a check that depends on configuration or on a server's own measure is made before a write is proposed, never while an entry is applied: every server must reach the same state from the same log;
- what is in the state or the log already is never refused: a limit applies to new requests only;
- a measurement runs in a container with a memory limit, never on the bare VM.

## Scope

**In:** the eleven ways found on 2026-12-26 in which a small request becomes a large product (each task names its own; the numbers are those of that study), and the snapshot a server writes but cannot read again.

The eleven: (1) a restore counts elements, not bytes; (2) `Count` times the length of names; (3) a job's `Update` and a group's `RestartPolicy` copied into each group and task; (4) warnings repeat the group's name per task; (5) fuzzy search copies all names before it ranks; (6) periodic launches and (7) dispatches copy the parent; (8) each evaluation has metrics per group; (9) `{}` becomes a whole task with its defaults; (10) large answers held for slow readers, without a limit on connections; (11) a filter keeps every match as JSON.

**Out, and why:**
- *Allocations that each own a copy of their job, streaming `state.bin` and `/v1/node/:id/allocations`:* no client can register a node before Phase 2. First task of Phase 2's plan.
- *Entries over 16 MiB from drains and deployments, which halt the log:* need allocations; same plan.
- *The total size of the state:* it grows with what clients send, one to one. That needs ACLs or quotas, not limits.

## Decisions (provisional)

- **Q1. `job_max_count`** (server block, int, default 50000, 0 for none): the sum of the counts of a job's groups. Checked at register and scale, as documented; `system` jobs are exempt (documented), `sysbatch` as the recording shows. Also at `plan` and `validate` if the recording shows it there; if the reference does not refuse a plan, ronin does all the same, since a plan costs the same. Two scales at once may pass it together: the check reads the state before the write.
- **Q2. The shape of a job**, checked on the submitted JSON before any default is filled, in `submitted_job`, so for register, plan and validate: at most 1000 groups; at most 10 000 tasks over all groups; at most 1024 bytes for the job's ID, name and namespace and for a group's and a task's name; at most 16 MiB of copies (size of the job's `Update` × groups, plus size of each group's `RestartPolicy` × its tasks). `id_prefix_template` of a dispatch: 1024 bytes. A recorded limit of the reference that is lower wins.
- **Q3. Answers of Q2:** 400 with a plain text that names the limit and the value, for example `job has 1001 task groups, more than the 1000 this server accepts`.
- **Q4. Plans take turns**, half the cores at once like filters, with a wait of 10 s, then 503.
- **Q5. A parent's children:** the encoded size of the parent × its children that are not dead stays within 1 GiB. A dispatch over it is refused (429); a periodic launch over it is skipped with one line on stderr per parent until a launch succeeds again; a forced one is refused. A count alone would hit honest queues: a job of 2 KB may have 500 000 children, one of 1 MB may have 1000.
- **Q6. Answers:** 1 GiB for all HTTP answers held at once. A read without room gets 503; the answer of a write goes out uncharged, as on the RPC side; an answer larger than the whole budget passes when nothing else is held. A connection on which nothing could be written for 30 s is closed. At most 100 connections per client address (`limits.http_max_conns_per_client`, documented, 0 for none), loopback included. One snapshot save is built at a time.
- **Q7. The own snapshot has no limit when it is read:** a server that wrote it can read it. An archive that a client uploads keeps `Limits::DEFAULT`.
- **Q8. The restore's budget in bytes** (what kiyome-codec charges; the heap may be twice that) is the larger of 256 MiB and eight times `state.bin`, provided the measurement of an honest save (Task 1) stays below half of it; else the factor is raised to twice the measured one.

## Review Focus

- An honest large job (100 groups of 50 tasks, 10 KB of driver configuration each) registers, plans and scales as before. (Task 2)
- `null`, a number or a string where the check expects a list or an object must give the answer of today, not a new one. (Task 2)
- A job registered before the limits, over them, still runs, stops, reverts and restores. (Tasks 2, 3)
- An event stream and a blocking query live longer than 30 s without a byte written: neither may be closed for it. (Task 5)
- A page of a filtered list, reversed and with a token, is the same as before. (Task 4)

## Task 1: What it costs, and what the reference does

**Files:** Create `fixtures/api/scenarios/job-limits.toml` and its recording; `devenv/scripts/limits-measure.sh`. Modify this plan (a table under Status).

- [ ] **Step 1: Record** on the 2.0.7 reference, isolated as for `filter-regexes` (internal network, egress probe, `down_all`), without a client: register, `plan` and `validate` with `Count` 50000 and 50001 in one group and as a sum of two; the same for `system`, `sysbatch` and `batch`; a scale to 50001 and one that lifts the sum over it; a job ID, a group name and a task name of 128, 1024 and 4096 bytes; a job with 1001 groups (small ones, for the shape of the answer); a dispatch with an `id_prefix_template` of 1024 bytes; 101 idle connections from one address and a request on the 102nd (by hand, in the notes, no scenario).
- [ ] **Step 2: Measure** ronin in a container with 4 GiB (`--memory`), one agent, resident size before and at the peak: (a) an archive with 100 000, then 1 000 000 empty tasks in one job; (b) `validate` with a 10 KB `Update` and 1000, 10 000 groups; (c) `plan` with a group name of 10 KB and `Count` 1000, 2000, 4000, also the time; (d) a minimal task, a minimal group and an evaluation of 1000 groups, in memory and encoded; (e) a save of 10 000 jobs with 3 allocations each, restored: peak against the size of `state.bin`; (f) one snapshot save of that state.
- [ ] **Step 3:** Write the numbers into the table, and say for each value in Q1 to Q8 whether it stands. Change it here if not.
- [ ] **Step 4:** `./dev cargo xtask schema-check`, typos, commit.

## Task 2: Limits on a job (findings 2, 3, 4, 8, 9)

**Files:** Create `crates/ronin-jobspec/src/limits.rs`. Modify `ronin-jobspec/src/{lib,validate}.rs`, `ronin-http/src/{jobs,job_routes,writes}.rs`, `ronin-scheduler/src/names.rs`, `ronin/src/agent.rs` (configuration), `docs/protocol/http-api.md`. Test: `ronin-jobspec/tests/limits.rs`, `ronin-http/tests/job_limits.rs`, `ronin/tests/agent.rs`.

**Interfaces:**
- Produces: `ronin_jobspec::limits::check_shape(raw: &Value) -> Result<(), String>` (Q2, the text of Q3); `ronin_jobspec::limits::check_count(job: &Job, max: u64) -> Option<Problem>`; `Api::job_max_count: u64`; `ronin_jobspec::limits::MAX_NAME: usize = 1024` (Task 3 uses it).

- [ ] **Step 0: What R2f's final review left**, a commit of its own (`crates/ronin/src/agent.rs`, `docs/protocol/rpc.md`), test first where it can be tested:
  - the 3 s for requests in flight start before Raft's shutdown, which can wait for a snapshot that is being installed;
  - a halt during an ordinary stop is noticed: the reason is printed, the drain is cut as after any halt, and the exit code is not 0;
  - the first `SIGTERM` after a halt ends the process;
  - a halted server that does not lead leaves gossip before its Raft ends, so that a group of two can remove it and go on alone; if that costs more than a few lines, one sentence in `rpc.md` says that the group then waits for it as after a crash.
- [ ] **Step 1: Failing tests.** In `limits.rs`: for each limit of Q2 the value itself passes and one more fails with its text; an `Update` of 160 KB with 1000 groups fails before anything is copied, one of 1 KB passes; `null` and wrong types pass (the decoder refuses them as today). In `job_limits.rs`: register, plan and validate each refuse 1001 groups with 400; the recorded steps of `job-limits` compare equal; a scale over the sum is refused with the recorded answer and writes nothing; `system` jobs pass; with `job_max_count` 0 anything passes. In `agent.rs`: `server { job_max_count = 10 }` refuses a job of 11.
- [ ] **Step 2:** Run them, see them fail.
- [ ] **Step 3:** Implement. `check_shape` runs in `submitted_job` before `canonicalize`, `check_count` beside `validate` and in `scale` over the state's job with the new count, saturating.
- [ ] **Step 4:** `Indexes::claim` goes on from the last index it gave instead of from 0. Test: claims fill gaps in ascending order (`{0, 2}` in use gives 1, 3, 4), and 50 000 claims end within a second.
- [ ] **Step 5:** `plan` takes a turn (Q4). Test: with all turns held, a plan answers 503 after the wait (paused clock), and other routes answer meanwhile.
- [ ] **Step 6:** Tests pass; "Limits" section; gates; commit.

## Task 3: Children of a parent (findings 6, 7)

**Files:** Modify `ronin-server/src/{dispatch,periodic}.rs`, `ronin-http/src/job_routes.rs`, `docs/protocol/http-api.md`. Test: `ronin-server/tests/`, `ronin-http/tests/` beside the present dispatch and periodic tests.

**Interfaces:**
- Consumes: `limits::MAX_NAME`; `State::children(ns, id)`.
- Produces: `ronin_server::dispatch::room_for_child(state: &State, parent: &Job) -> Result<(), ChildrenFull>`, used by dispatch, launch and force.

- [ ] **Step 1: Failing tests**, with the budget as a parameter of an inner function so that no test needs 1 GiB: the child that fills the budget passes, the next is refused; a dead child does not count; a repeated idempotency token still answers its earlier child when the budget is full; a periodic launch over it is skipped, said once, and launched again after a child died; a force over it is refused; a prefix over `MAX_NAME` is a 400.
- [ ] **Step 2 to 4:** see them fail, implement, see them pass. The parent is encoded once per check; the children are counted, not encoded.
- [ ] **Step 5:** Documents, gates, commit.

## Task 4: Search and filters (findings 5, 11)

**Files:** Modify `ronin-http/src/{search,listing}.rs`. Test: their present tests, and new ones there.

- [ ] **Step 1: Failing tests.** Fuzzy search over a job of 10 000 tasks and an ID of 1 KB clones at most `LIMIT_RESULTS` matches per key (count them through the function that turns a borrowed name into a `FuzzyMatch`). `page` evaluates the filter on no more objects than it needs to find `per_page + 1` matches from the token on (count the calls of `item`), forward and reversed, and keeps no value when it answers stubs; `count_matching` keeps none.
- [ ] **Step 2:** `names` yields borrowed names and scopes; rank them, and copy only the kept ones.
- [ ] **Step 3:** `page` orders and cuts the keys first, then filters until `per_page + 1` match. An error of the filter on an object behind the page is then no longer answered: compare with the recordings of `backlog` and `lists` first; if one shows such an error, keep evaluating and only drop the values.
- [ ] **Step 4:** All recorded list and search scenarios pass unchanged; gates; commit.

## Task 5: Answers and connections (finding 10)

**Files:** Modify `ronin-http/src/{lib,snapshot}.rs`, `ronin/src/agent.rs` (`limits.http_max_conns_per_client`). Create `ronin-http/src/connections.rs`. Test: `ronin-http/tests/serve.rs`.

**Interfaces:**
- Produces: a listener that `serve` wraps around its own (`axum::serve::Listener`), which counts connections per address and closes one whose write stays pending for `WRITE_TIMEOUT = 30 s`; `ANSWER_BUDGET: usize = 1 << 30`.

- [ ] **Step 1: Failing tests**, with budget and timeout as parameters: a client that sends a request for a large answer and never reads is closed after the timeout and its budget is free again; an idle event stream and a blocking query of twice the timeout stay open; a read without room is a 503, a write is answered; connection 101 from one address gets the answer recorded or noted in Task 1, and a closed one makes room; a second save waits for the first, and a save whose client has gone frees its turn.
- [ ] **Step 2 to 4:** see them fail, implement, see them pass.
- [ ] **Step 5:** Documents, gates, commit.

## Task 6: The restore's budget and the own snapshot (findings 1, 13 in part)

Needs kiyome-crates v0.16.0, which has the budget in bytes: `Options::max_bytes`, the error `ByteBudget { limit }`, and `Budget::with_options` with `from_slice_partial_budget` for one budget over a whole restore. It charges list elements, map entries, strings and structs behind a pointer; the heap stays within about twice the limit (their measurement). It does not protect a type with `#[serde(flatten)]` or an untagged or internally tagged enum, so no decoded record may have one. The order of the tasks may change: this one can come first once the tag is there.

**Files:** Modify `Cargo.toml`, `Cargo.lock`, `ronin-state/src/{snapshot,store}.rs`, `ronin-server/src/raft/machine.rs`, `ronin-scheduler/src/constraint.rs`, `ronin-fsm/tests/archive.rs`, `docs/protocol/{http-api,snapshot}.md`.

- [ ] **Step 1: Pin v0.16.0.** `constraint.rs` compiles a job's pattern with `bexpr::compile` and a size of 256 KiB; `regular_expressions_match_as_recorded` asserts that nothing is refused, and `a_gzip_bomb_is_refused` wants `Unexpected` alone; the five differences leave `http-api.md`. Texts of decoding errors are cut at 1 KiB there: compare the documented ones.
- [ ] **Step 2: Failing tests.** The archive of 1 000 000 empty tasks from Task 1 is refused, and the server's resident size stays below 1 GiB (in the measuring container); an honest save of 10 000 jobs with 3 allocations each restores; a machine whose own snapshot is over the limits it takes from clients opens again (with small limits as a parameter).
- [ ] **Step 3:** Charge the restore in bytes (Q8), beside the budget of elements, read the own snapshot without a limit (Q7), and let a follower install what its leader sends.
- [ ] **Step 4:** Repeat the measurements (a) and (e) of Task 1, add them to the table; gates; commit.

## Done when

- All tasks and the final review are clean, and ci is green.
- The six measurements are repeated on the final tree, and no request of 2 MB raises a server by more than 1 GiB, a restore excepted: it is bounded by Q8, so by the size of its `state.bin`, which gzip can make far larger than the archive. `http-api.md` says so.
- `http-api.md`, "Limits", names every limit with its value, its answer, and whether it is Nomad's or ronin's own.
