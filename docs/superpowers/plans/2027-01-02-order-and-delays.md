# What Goes Wrong Comes Back In Order (Phase 2, M3b, second part) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Status:** planned 2027-01-02. Follows `2027-01-01-replacements-on-other-nodes.md`. The third part of M3b takes limits, streaming, the lifecycle suite and the 8 `compat-api` scenarios that wait for a client.

**Goal:** A failed allocation is replaced after the delay and by the evaluations that the reference has; a client that is away for a while is waited for as its group says, and the pair is settled when it returns; an election delays a client by seconds, not half a minute; data of an allocation moves with it.

**Architecture:** The scheduler stays a pure function: it says for each allocation what waits until when and why, and the server makes the evaluation with the trigger that belongs to it. The deployment watcher marks failed allocations, as it marks nothing now. The time of a disconnected allocation is its own, kept as an evaluation with `WaitUntil` in the state, not as a timer of the leader. New fields of log entries have a default that keeps the meaning of old entries.

**Tech Stack:** as the first part; no new dependency is expected.

**Spec:** `docs/spec/11-roadmap.md` (Phase 2), `04-compatibility.md` (WIRE-001, WIRE-004, WIRE-007), `05-server.md`, `08-testing.md` §5; `docs/protocol/rpc.md` §4 and §5; `docs/protocol/scheduler.md`, "When an allocation ends or its node is away"; `fixtures/wire/rpc/nomad-2.0.7/{allocs,rpc-errors,three-servers}.json`.

## Global Constraints

The Global Constraints of `2027-01-01-replacements-on-other-nodes.md`, and of the plans that it names, bind this plan word for word. Read them first. In addition:
- **An old log entry keeps its meaning.** What a new field switches on is off in an entry without it, and each such field has a test with an old entry.
- **No busy loop.** Every evaluation that makes another one of its kind has a delay or a limit, and a test that counts.
- **Recorded first.** Where the tables of `scheduler.md` and `rpc.md` §5 say "recording", Tasks 1 and 2 come before the code. What a recording does not settle stays as it is, and the docs say so.

## Decisions (provisional)

- **Q1. `reconnect` that fails and `max-plan-attempts`.** At the reference `reconnect` ended as `failed` in some cases and was tried again, with the same allocations in the end. ronin makes the `reconnect` evaluation, and makes `max-plan-attempts` only where its own plans are refused too often (Task 7). It does not copy a failure without a cause.
- **Q2. `best_score`** keeps ronin's rule (the higher score on its own node, the original if equal) unless Task 1 shows another one.
- **Q3. The migrate token.** How it is made is older than 2.0. A separate agent in the protocol role looks it up in the MPL source up to v1.6.5 (OQ-04, `docs/spec/02-clean-room.md`), and writes it down with test vectors; another one signs it off; who writes the code reads only that.
- **Q4. An operator's `alloc stop`** replaces at once, as now. Only the mark that the deployment watcher sets waits for the delay, if Task 1 does not show otherwise.

## Review Focus

- A task that fails at once, again and again: the delays must grow as the block says, over many replacements, and the limit of `attempts` must hold. (Tasks 1, 3)
- The leader changes while an allocation waits, for its delay or for `lost_after`: it must neither be forgotten nor start twice. (Tasks 3, 4)
- The client returns in the moment in which its time ends: one allocation of the pair must be left. (Task 4)
- A group with `lost_after` and one without on the same node. (Task 4)
- A call that waits for a leader when there is none for long: waiting calls must not pile up without a bound. (Task 6)

## Tasks

### Task 1: What is still open about failures and absences is recorded

**Files:** Modify `devenv/scripts/alloc-interop.sh` with its `.jq` and job files; `fixtures/wire/rpc/nomad-2.0.7/allocs.json`; `docs/protocol/scheduler.md`; `docs/protocol/rpc.md` §4, §5; `docs/protocol/schema/{samples,nomad-2.0.7}.toml`, `ronin-structs` (generated).

**Interfaces:** Produces the fields of `RescheduleTracker` and `AllocStates` in `ronin-structs`, under the names of the samples.

- [ ] **Step 1:** Run `again` (one client), twice: a service whose task always fails, without a running deployment, through at least four replacements with `exponential`, and with `attempts = 2`; a `batch` job with two attempts. What counts: the trackers, `LastReschedule`, each evaluation with its trigger and links, the times.
- [ ] **Step 2:** In the same run: a failed allocation of an older version while the new version waits for its canaries, with and without a reschedule that is allowed; `alloc stop` with a place for the replacement; a canary that is cancelled.
- [ ] **Step 3:** Run `away` (two clients), twice: an `unknown` allocation whose deployment ends while its client is away; an allocation replaced twice (the chain P, R, R2), and the return of the first; `max_client_disconnect`; a `batch` and a `system` job on the node that is away; two nodes that differ clearly for `best_score`.
- [ ] **Step 4:** The types from the samples; `schema-check` and `structs-gen --check` pass. The tables in `scheduler.md` have the facts, and the rows that are settled leave §5. Commit.

### Task 2: What is still open about nodes and calls is recorded

**Files:** Modify `devenv/scripts/{rpc-errors,servers-interop}.sh` with their `.jq`, their fixtures; the recording of `fixtures/api/recorded/node_eligibility.json`; `docs/protocol/{rpc,scheduler,http-api}.md`.

- [ ] **Step 1:** With made-up nodes: a registration and a heartbeat of a `down` node, in both orders; the node events of each; `Node.UpdateStatus` with an odd status and another region; `Node.Register` with the pool `all` and an ID in upper case; `Node.GetClientAllocs` with one right and one wrong token.
- [ ] **Step 2:** Over HTTP: which `system` and `sysbatch` jobs are evaluated when a node becomes `ready`, gets another class, or is made eligible with a job of another pool or with constraints that refuse it; 0 or `Index` plus one as `EvalCreateIndex`; the texts for a node that no longer fits and for a preemption.
- [ ] **Step 3:** With three servers: a heartbeat in the seconds without a leader, a leader left alone, a server that leaves in order.
- [ ] **Step 4:** Docs as in Task 1. Commit.

### Task 3: A failure is rescheduled as recorded

**Files:** Modify `crates/ronin-scheduler/src/{reschedule,reconcile,plan,generic}.rs`, `crates/ronin-server/src/{eval_writes,plan_request,deployments,commit}.rs`, `raft/entry.rs`; tests of both crates; `docs/protocol/scheduler.md`.

**Interfaces:** Produces `TRIGGER_ALLOC_RESCHEDULE = "alloc-reschedule"` with the description `created for delayed rescheduling`, and a reason on each follow-up of an `Outcome`, which Task 4 uses too.

- [ ] **Step 1: failing tests, scheduler:** an allocation marked with `Reschedule` by the watcher waits for its delay; `force_reschedule` does not; the tracker of a replacement has the events of the one before it and `LastReschedule`; delays after 1 to 5 events for each delay function, with `max_delay`.
- [ ] **Step 2: failing tests, server:** the follow-up has the trigger, the description, `PreviousEval`, and is named by `NextEval` and by `FollowupEvalID`; a failure with a running deployment is marked by the watcher, once, and replaced once; a change of leader while it waits starts one replacement; a task that fails at once makes a bounded number of evaluations in a given time.
- [ ] **Step 3:** Build both changes together: with the mark alone the delay would be lost. An entry without the new field marks nothing. Commit.

### Task 4: A client that is away

**Files:** Modify `crates/ronin-scheduler/src/{classify,reconcile,reconnect,plan}.rs`, `crates/ronin-server/src/{heartbeat,leader,nodes,commit,eval_writes}.rs`, `raft/entry.rs`; tests; `docs/protocol/{scheduler,rpc}.md`.

**Interfaces:** Consumes the reason on follow-ups. Produces `TRIGGER_MAX_DISCONNECT_TIMEOUT = "max-disconnect-timeout"` and `TRIGGER_RECONNECT = "reconnect"`.

- [ ] **Step 1: failing tests, scheduler:** the replacement of an `unknown` allocation waits for the delay of `reschedule`, and has a tracker; none while the deployment of the version runs; each allocation is `lost` after its own `lost_after`, also with `replace = false`, which is then replaced; `system` and `batch` jobs as Task 1 shows; the chain P, R, R2.
- [ ] **Step 2: failing tests, server:** `AllocStates` gets `unknown` and `running`, and is emptied with `stop`; a report of a returned allocation cancels the evaluation that its `FollowupEvalID` names (`allocs reconnected`), empties the field and makes a `reconnect` one; the node stays `disconnected` as recorded and is `down` in the end; a new leader keeps each time, since it is in the state; the time ends in the moment of the return.
- [ ] **Step 3:** A node that was `disconnected` becomes `initializing` with its first heartbeat and `ready` once its client has sent its allocations; each write makes the `node-update` evaluations of the table. Commit.

### Task 5: Nodes register, return and are refused as recorded

**Files:** Modify `crates/ronin-server/src/{nodes,commit}.rs`, `crates/ronin/src/{node_rpc,rpc}.rs`; tests; `docs/protocol/{rpc,http-api}.md`.

- [ ] **Step 1: failing tests:** each row of `rpc.md` §4 that says "to change in M3b" for `Node.Register`; the pool that is unknown is made; the node events `Node heartbeat missed`, `Node reregistered by heartbeat` and `Node re-registered`, each when recorded; a registration of a `down` node as Task 2 shows.
- [ ] **Step 2:** Eligibility and its evaluations, and a purge and its evaluations, are one write each, with a field that old entries lack; the answers' `EvalCreateIndex` as Task 2 shows. The sentence in §4 on the two writes goes. Commit.

### Task 6: An election costs seconds

**Files:** Modify `crates/ronin/src/{node_rpc,rpc}.rs`; tests there and in `crates/ronin/tests/`; `docs/protocol/rpc.md`.

- [ ] **Step 1: failing tests:** the calls that need a leader wait up to 5 s for one and are then done, at the leader and through a follower; without one the text is `No cluster leader` after 5 s; what waits is counted in the budgets that exist, and a shutdown ends it.
- [ ] **Step 2: failing tests:** no read waits longer than 5 minutes and a sixteenth; `LastContact` of a read that waited is from when it came; a read above the state answers at the end with what there is, after the leader was asked.
- [ ] **Step 3:** Build it. Measure with `ronin-3` how long a replacement waits for an election (31 s to 57 s before) and write it in `rpc.md`. Commit.

### Task 7: Plans that are refused

**Files:** Modify `crates/ronin-server/src/{applier,scheduler,deployments,drainer,commit}.rs`, `raft/entry.rs`; tests; `docs/protocol/scheduler.md`.

- [ ] **Step 1: failing tests:** a destructive stop whose replacement is refused is not applied; a stop that is dropped leaves its node's room taken for the same plan; an allocation placed on a node that has become ineligible or drains meanwhile is refused; after the last attempt a `max-plan-attempts` evaluation is `blocked` and runs later, with a limit.
- [ ] **Step 2: failing tests:** the failure of a deployment names the version that it saw, and rolls nothing back if the job has another one when it is applied; `RequireProgressBy` is set with the first placement and moves with each healthy allocation; a marked `sysbatch` allocation that ends by itself before the plan is applied stays done.
- [ ] **Step 3:** Build it. Commit.

### Task 8: Data moves along

**Files:** Create `docs/protocol/migrate-token.md` with its vectors (protocol agent, then sign-off). Then modify `crates/ronin/src/node_rpc.rs`, `crates/ronin-identity` or where the vectors point; tests; `docs/protocol/rpc.md`, `README.md`.

- [ ] **Step 1: protocol agent:** checks that the tag's licence is the MPL, reads only what makes the token and who checks it, and writes its making in words, with at least three vectors made independently and the version and file it came from. A second agent signs it off against the recorded shape in `rpc.md`. Commit.
- [ ] **Step 2: failing tests:** the vectors; `MigrateTokens` has an entry for a replacement whose group moves data, under the replacement's ID, in the answer to its own node only, and no other; none for a group without `migrate`.
- [ ] **Step 3:** Build it. Commit.

### Task 9: With real clients

**Files:** Modify `devenv/scripts/client-interop.sh` with its `.jq`, `fixtures/wire/rpc/nomad-2.0.7/client-on-ronin.json`, `docs/protocol/rpc.md`, `README.md`, `docs/spec/11-roadmap.md` if a line there is met.

- [ ] **Step 1:** Run `ronin-away`: two clients and ronin. The first is paused past its heartbeat and returns in time, returns too late, and is away while the leader changes, with `keep_original`, `keep_replacement`, `replace = false` and a short `lost_after`; a task that fails four times. At no time do two tasks of one allocation's name run on reachable clients longer than the return takes.
- [ ] **Step 2:** `ronin-moves` checks that the data of `data` is there on the other node.
- [ ] **Step 3:** All runs twice, with one build. Docs and README. Commit.

## Done when

- All tasks and the final review are clean, and ci and the nightly are green; a surviving mutant on the diff has a reason.
- `client-interop.sh ronin-away ronin-away-2` and the runs of the first part exit 0.
- No row "to change in M3b" is left in `rpc.md` and `scheduler.md`, but for those that name the third part.
- The coverage baseline is updated in a commit of its own.
