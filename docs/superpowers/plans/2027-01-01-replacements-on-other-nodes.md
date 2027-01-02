# A Replacement Runs On Another Node (Phase 2, M3b, first part) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Status:** planned 2027-01-01. Follows `2026-12-31-allocations-on-clients.md` (M3a). M3b is split in three: this plan brings a job back up on another node; the second part takes the order and the delays of what goes wrong (reschedules, `disconnect`, returning nodes, the triggers) after more recordings; the third takes limits, streaming, the lifecycle suite and the 8 `compat-api` scenarios that wait for a client.

**Goal:** When a node is drained, lost, or a task fails on it, a Go client on another node starts the replacement; a drain ends without another node too; a deployment counts its allocations.

**Architecture:** `Alloc.GetAlloc` joins the blocking read that `Node.GetClientAllocs`, `Alloc.GetAllocs` and `Alloc.SignIdentities` share (`Question`, `What` in `crates/ronin/src/node_rpc.rs`), since a client waits there until the allocation before its own has ended. `Node.GetNode` is read once. The scheduler, which stays a pure function, gets the link to the next allocation, the stop on a drained node without a place elsewhere, and the recorded texts; the counts of a deployment follow from the state at each write.

**Tech Stack:** as M3a, with kiyome-crates v0.21.0.

**Spec:** `docs/spec/11-roadmap.md` (Phase 2), `04-compatibility.md` (WIRE-001, WIRE-004, WIRE-007), `05-server.md`, `08-testing.md` §5; `docs/protocol/rpc.md` §4 and §5; `docs/protocol/scheduler.md`, "When an allocation ends or its node is away"; `fixtures/wire/rpc/nomad-2.0.7/{allocs,client-on-ronin}.json`.

## Global Constraints

The Global Constraints of `2026-12-28-node-registration.md` and `2026-12-31-allocations-on-clients.md` bind this plan word for word, and for recordings those of `2026-12-31-client-recordings.md`. Read them first. In addition:
- **One branch and one pull request for each task.** The full tests, coverage and mutants run on GitHub only; `main` gets what is green there. Locally: fmt, clippy, the static checks, the tests of the touched crates, and runs with a real client.
- **A node asks only for what it needs:** its own allocations, the one that an own allocation names as `PreviousAllocation`, and the node of that one. Anything else is answered like an unknown ID. This is ronin's own rule, and each method has a test for it.
- An answer about another allocation or node carries no identity and no `SecretID`.

## Decisions (provisional)

- **Q1. Migration of data** (`ephemeral_disk { migrate = true }`) needs a migrate token, whose making is not recorded (`rpc.md` §5). It is left for the second part. Here such a job has to start on the other node, with an empty disk if need be; `README.md` says so.
- **Q2. Native services, `Variables.Read`, `ACL.WhoAmI`** stay out, as in M3a.
- **Q3. A drained node without a place elsewhere:** the allocation is stopped all the same, and the evaluation blocks for the replacement. Recorded in Task 5 (run `drains`): `migrate.max_parallel` still bounds how many at once, and one whose replacement finds no place stays in flight. So with more allocations than that the drain waits for its deadline.
- **Q4. Texts** are changed where the table in `scheduler.md` has a recorded one. The four cases that it names as not recorded keep ronin's text until the second part.

## Review Focus

- The previous allocation is on a node that is gone for good: the replacement must start, not wait for a report that never comes. (Tasks 4, 7)
- The previous allocation was purged or collected meanwhile: the client must get an answer that lets it start. (Tasks 3, 4)
- A chain of replacements: the previous one of the previous one is not the node's business. (Task 4)
- The only node is drained and made eligible again: the blocked job must come back there. (Tasks 5, 7)
- A plan that is applied in part: no allocation may name a next one that was not written. (Task 5)

## Tasks

### Task 1: kiyome-crates v0.21.0

**Files:** Modify `Cargo.toml`, `Cargo.lock`, `dev`, `devenv/tools.toml`, `crates/ronin/tests/` (`a_large_entry_is_replicated`), `docs/spec/09-dependencies.md`.

- [ ] **Step 1:** Read the release notes of v0.19.0, v0.20.0 and v0.21.0 in kiyome-crates. Move the pins and the files that go with the tag. `pre-vote` stays off.
- [ ] **Step 2:** `a_large_entry_is_replicated` compares the sends with the moment at which the entry has first crossed whole and uses election timers of 1 to 2 s; its limit of 4 stays.
- [ ] **Step 3: test:** a Raft log cut off while it was created (`raft.db.new`) is begun anew and the server joins its group; an existing `raft.db` of 0 bytes is refused.
- [ ] **Step 4:** Measure `[profile.dev.package."*"] opt-level = 1`: clean build and test time in ci with and without. Keep it only if the sum is shorter; the numbers go in the pull request. Commit.

### Task 2: A bound for waiting Raft requests

**Files:** Modify `crates/ronin-server/src/raft/listener.rs` (`Route::Raft`), tests there.

- [ ] **Step 1:** Show by a test whether requests whose sender has given up still hold their bytes: a Raft core that does not take requests, senders that time out and send again.
- [ ] **Step 2:** If so, one budget in bytes for all Raft requests that were read and not yet answered, held until the core is done with them, not until the sender leaves. A request over it is refused before its body is read, and heartbeats (no entries) always get through. If not, the test stays and the task ends. Commit.

### Task 3: `Alloc.GetAlloc` and `Node.GetNode` are recorded

**Files:** Modify `devenv/scripts/alloc-interop.sh` with its `.jq`, `rpc-errors-calls.jq`, the fixtures; `docs/protocol/rpc.md` §4, §5; `docs/protocol/schema/{samples,nomad-2.0.7}.toml`, `roots.txt`; `ronin-structs` (generated).

**Interfaces:** Produces the request and answer types of both methods in `ronin-structs`, under the Go names that the base schema gives them.

- [ ] **Step 1:** Record with two real clients, each twice: what the second asks before it starts a replacement whose previous allocation was drained, failed, and was lost with its node; with `migrate` and without; which token, `MinQueryIndex`, `MaxQueryTime` and `AllowStale` it sends, and what ends its wait.
- [ ] **Step 2:** Record with a made-up node, for its own allocations only: `Alloc.GetAlloc` for a known one, an unknown ID, an index not above `MinQueryIndex`; `Node.GetNode` for itself and for an unknown ID.
- [ ] **Step 3:** The types from the samples; `schema-check` and `structs-gen --check` pass. `rpc.md` has both methods. Commit.

### Task 4: Both are served

**Files:** Modify `crates/ronin-rpc/src/lib.rs`, `crates/ronin/src/{node_rpc,rpc}.rs`; tests there and in `crates/ronin/tests/node_rpc.rs`; `docs/protocol/rpc.md`.

**Interfaces:** Consumes the types of Task 3. Produces `METHOD_GET_ALLOC = "Alloc.GetAlloc"`, `METHOD_GET_NODE = "Node.GetNode"`, and `What::One(String)`.

- [ ] **Step 1: failing tests, `Alloc.GetAlloc`:** an own allocation; the previous one of an own one; any other, also the previous one of the previous one, like an unknown ID; no `SignedIdentities` in the answer; the node's secret and its identity are both taken; a wait ends with a write of that allocation and not of another; it ends when the allocation is collected; a follower answers a stale read, and one that is behind does not answer "unknown" for an allocation that the leader has.
- [ ] **Step 2: failing tests, `Node.GetNode`:** itself; the node of the previous one of an own allocation; any other like an unknown ID; `SecretID` is empty in every answer.
- [ ] **Step 3:** Build both. `rpc.md`: both leave "Not served yet". Commit.

### Task 5: Links, texts, and a drain without another node

**Files:** Modify `crates/ronin-scheduler/src/{plan,reconcile,generic}.rs`, `crates/ronin-server/src/{commit,applier}.rs`; tests beside them; `docs/protocol/scheduler.md`, `rpc.md`.

- [ ] **Step 1: failing tests, links:** the replaced allocation gets `NextAllocation` in the write that places the replacement, for each reason but a stop; when the applier refuses the placement, the link is not written.
- [ ] **Step 2: failing tests, texts:** the table in `scheduler.md` row by row, with the exact words. A failed allocation becomes `stop`, without a description, when its replacement is placed. A test that demands an old text changes with it.
- [ ] **Step 3: failing tests, Q3:** one node, one healthy service, a drain with a deadline of 1 h: the allocation is stopped at once, the evaluation is `blocked`, the drain ends; the node is made eligible again and the job is placed there. With `count = 3` and `max_parallel = 1` one stops, and the others at the deadline.
- [ ] **Step 4:** Build it. `compat-sched` and `compat-api` pass; rows done become "as recorded". Commit.

### Task 6: The counts of a deployment

**Files:** Modify `crates/ronin-server/src/{deployments,commit}.rs`; tests beside them; `docs/protocol/rpc.md`.

- [ ] **Step 1: failing tests:** `PlacedAllocs`, `HealthyAllocs`, `UnhealthyAllocs` and `PlacedCanaries` of each group after a placement, a report of health, a change from healthy to unhealthy, a replacement, and the same report twice, each as in `fixtures/api/recorded/deployments.json`; all servers of a group have the same counts.
- [ ] **Step 2:** Build it in the write that changes the allocation, from the state and the entry alone. Commit.

### Task 7: The whole way with two real clients

**Files:** Modify `devenv/scripts/client-interop.sh`, `client-on-ronin.jq`, `fixtures/wire/rpc/nomad-2.0.7/client-on-ronin.json`, `README.md`, `docs/protocol/rpc.md`.

- [ ] **Step 1:** A run `ronin-moves` with two clients, which fails by itself if one of these does not hold: a drained node's service is `running` on the other; a killed client's service too, once its node is `down`; a task that fails is rescheduled and `running`; a job with `migrate = true` is `running` on the other node (Q1); the only eligible node is drained and the drain ends, and after `-enable` the job runs there again; the counts of the deployment are right.
- [ ] **Step 2:** `rpc.md` and `README.md` say what moves now and what does not. Commit.

## Done when

- All tasks and the final review are clean; ci and the nightly are green; a mutant that survives on the diff has a reason.
- `client-interop.sh ronin-moves ronin-moves-2` and the runs of M3a exit 0.
- The rows "to change in M3b" on `Alloc.GetAlloc`, `NextAllocation`, the recorded texts, the drain without another node and the counts of a deployment are gone.
- The coverage baseline is updated in a commit of its own.
