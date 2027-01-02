# Many Clients, And The Whole Life Of A Job (Phase 2, M3b, third part) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Status:** planned 2027-01-02. Follows `2027-01-02-order-and-delays.md` and ends M3b.

**Goal:** No client can take the server from the others, a cluster of ordinary size gets its answers from every server, and a declared list of scenarios shows the whole life of a job with real clients, at the reference and at ronin.

**Architecture:** What is shared by all callers of the RPC port gets a share for each address, and for each node where the node is known. A follower answers a read that is too large to pass on from its own state, once that has caught up with the leader. A plan that is too large for one log entry is cut and goes on, as after a partial commit. The scenarios are a list in one script with the server as a parameter, so that M5 runs the same list.

**Tech Stack:** as the second part; no new dependency is expected.

**Spec:** `docs/spec/01-goals-scope.md` (NFR-2), `04-compatibility.md` (WIRE-001, WIRE-004, WIRE-007), `08-testing.md` §5 and §7, `11-roadmap.md` (Phase 2); `docs/protocol/rpc.md` §4 and §5; `docs/protocol/scheduler.md`; `fixtures/api/recorded`.

## Global Constraints

The Global Constraints of `2027-01-02-order-and-delays.md`, and of the plans that it names, bind this plan word for word. Read them first. In addition:
- **A share holds an ordinary cluster.** 256 clients behind one address, each with 50 allocations, work as before. Every limit has a test for that and one for what is over it, and is named in `rpc.md` with its number.
- **A refusal is an answer or a closed stream, never a silent wait,** and a heartbeat is the last thing to be refused.
- Only one run with podman clusters at a time (Tasks 1, 2 and 8 take turns).

## Decisions (provisional)

- **Q1. The set of scenarios.** No document lists it. It is, for M3b and M5: (1) service, (2) batch, (3) update, (4) reschedule, (5) blocked job gets room, (6) drain, (7) node lost and back, (8) server lost, (9) hooks and two tasks (`prestart`, `poststart`, `poststop`, sidecar), (10) `system` and `sysbatch`, (11) periodic and dispatch, (12) canary with `auto_promote`, then `auto_revert`, (13) scale and revert, (14) restart inside an allocation, and preemption. Jobs with Nomad services, templates with variables, and ACLs are Phase 3.
- **Q2. `EvalCreateIndex`** is `Index` at ronin and `Index` plus one at the reference, by decision. The scenarios that have it name the field as volatile, and `deviations.toml` says why.
- **Q3. Open rows of `rpc.md` that only say what a client does** (943, 944, 957, 958, 960, 961, 965, 966 at a515edd7) move to M5, where ronin's own client needs them.
- **Q4. Connections.** One server takes the clients of NFR-2, 5000 nodes, so the limit of 1024 goes up; to which number is measured in Task 3. The servers of the group keep their reserve.
- **Q5. A follower answers itself only if the leader's answer is too large.** The smaller change; all other reads are as before.
- **Q6. A stored job whose `reschedule` block would be refused now** goes on as it is. Only the next registration, plan or validation refuses it.
- **Q7. Not in this part:** streaming `state.bin` and `/v1/node/:id/allocations` (nobody gains by it before nodes carry thousands of allocations), a nightly run of the scenarios (needs the runners of M6), `ACL.GetPolicies` (Phase 3).

## Review Focus

- A share that is too tight: clients behind a proxy or NAT lose their node. (Task 3)
- A client that is refused tries again at once, and the refusals cost more than the call. (Task 3)
- A plan that is cut must neither loop, nor count as refused, nor place a part of an `all_at_once` group. (Task 4)
- A follower that has not caught up must not answer with an older state. (Task 4)
- A purged client that returns with its own secret must still get its allocations, or its tasks run for ever. (Task 6)

## Tasks

### Task 1: What is still open about the server is recorded

**Files:** Modify `devenv/scripts/{node,identity,servers,alloc}-interop.sh` with their `.jq` and job files and their fixtures; `docs/protocol/{rpc,scheduler,http-api}.md`; `docs/protocol/schema/samples.toml` for new fields.

- [ ] **Step 1:** Made-up nodes: the rows of `rpc.md` §5 on when a `disconnected` node becomes `ready`, on which other changes of a registration evaluate jobs, and on `Alloc.SignIdentities` and `Alloc.GetAllocs` with a `MaxQueryTime` of 0, with one call of more than 5 minutes; a TTL shorter than the time between two heartbeats.
- [ ] **Step 2:** Clients: a canary on a node that is away; a `system` job without a running deployment on such a node; `stop_on_client_after`; a drain that finds no place for a `batch` job; a client that waits for an allocation that is purged meanwhile; a job with one group with `lost_after` and one without.
- [ ] **Step 3:** Three servers: which one signs an identity, and whether a follower takes and renews it.
- [ ] **Step 4:** Over HTTP, with 120 made-up `ready` nodes: how many entries `ScoreMetaData` has for a job with `spread`, with `affinity`, and with neither, at a count of 1, 10 and 100; the bounds for the ID of a lock and the namespace of a variable, and whether that namespace must exist.
- [ ] **Step 5:** Each run twice. The tables have the facts; the rows that are settled leave §5; the rows of Q3 say M5; the row that ronin decided for itself (P `unknown`, its replacement failed) says so. Commit.

### Task 2: The scenarios that wait for a client

**Files:** Create `devenv/scripts/compat-client.sh`; modify `devenv/scripts/compat-api.sh`, `fixtures/api/scenarios/*.toml`, `fixtures/api/deviations.toml`, `docs/spec/08-testing.md`; server files only for faults that are found.

**Interfaces:** Produces the harness of one ronin server with one or two 2.0.7 clients on an internal network, from `isolated.sh`, which Task 8 uses.

- [ ] **Step 1:** The harness, with the node's name, ID and `cpu_total_compute` as recorded.
- [ ] **Step 2:** `jobs`, `evaluations`, `lists`, `allocations`, `deployments` pass; then `nodes`, `backlog-client`, `node_drain`, `node_eligibility`; `followups` is tried. What is a fact of the machine is volatile, nothing else. Each fault of ronin gets a failing test before its cure.
- [ ] **Step 3:** All nine twice. `08-testing.md` says that they run on a host, and how. Commit.

### Task 3: A share for each caller

**Files:** Modify `crates/ronin-server/src/raft/{listener,log}.rs`, `crates/ronin-server/src/restores.rs`, `crates/ronin/src/{rpc,node_rpc}.rs`; tests; `docs/protocol/rpc.md`, `README.md`.

- [ ] **Step 1: measure:** the memory of an idle session of a client and of a waiting `Node.GetClientAllocs`, with 5000 of them; the numbers go into `rpc.md` and decide Q4.
- [ ] **Step 2: failing tests:** one address that reads slow bodies, holds waiting calls, asks for large answers or calls without a leader does not stop the heartbeat of a node at another address, nor a call of a server of the group; the waits of `Node.GetClientAllocs` count; the same with one node's secret from two addresses, where the node is known.
- [ ] **Step 3: failing tests:** renewals of one node are signed one at a time, and do not delay another node's heartbeat; `Ronin.Stage` takes an archive only from a member once the server knows a membership, and only up to a size; a refused snapshot chunk ends the transfer with an error and frees its room; a registering node can bring only a bounded number of new pools.
- [ ] **Step 4:** Build it. `client-interop.sh ronin ronin-3` with all clients behind one address. Commit.

### Task 4: What is too large for one message

**Files:** Modify `crates/ronin-http/src/{forward,answers}.rs`, `crates/ronin/src/node_rpc.rs`, `crates/ronin-server/src/{scheduler,plan_request,applier}.rs`, `crates/ronin-scheduler/src/select.rs`; tests; `docs/protocol/{rpc,http-api}.md`.

- [ ] **Step 1: failing tests:** a list of more than 16 MiB and an `Alloc.GetAllocs` of that size through a follower are answered from its own state, no older than the leader's index at the time of the question, with the same headers as the leader; a follower that does not catch up in time answers with an error.
- [ ] **Step 2: failing tests:** a plan of more than 16 MiB is cut by bytes, and the evaluation goes on until all is placed; a cut is not a refusal; a group with `all_at_once` that does not fit in one is refused whole with a text; a single allocation that is too large ends the evaluation.
- [ ] **Step 3:** `ScoreMetaData` has as many entries as Task 1 shows.
- [ ] **Step 4:** Run `measure_restore_charges` with ten events for each task; change `restore_budget` only if the densest is above 24 bytes. Write down the number. Commit.

### Task 5: Small differences

**Files:** Modify `crates/ronin-jobspec/src/validate.rs`, `crates/ronin-scheduler/src/reschedule.rs`, `crates/ronin-http/src/{nodes,lib}.rs`, `crates/{ronin,ronin-server}/tests/support/mod.rs`; tests; `docs/protocol/{scheduler,http-api}.md`, `fixtures/api/scenarios/reschedule*.toml`.

- [ ] **Step 1: failing tests:** the recorded refusals of `reschedule-deviations.json` for `attempts` with `unlimited`, and for `system` and `sysbatch`, and its warning for a low delay; they move to `reschedule.json`. A stored delay below 1 s counts as 1 s.
- [ ] **Step 2: failing test:** `PUT /v1/node/:id/evaluate` as recorded in `nodes.json`.
- [ ] **Step 3:** A server that is started again in a test keeps its port; the helper of both crates. A registration and a heartbeat that are committed twice change nothing (test). Commit.

### Task 6: A node that was purged, and what Task 1 shows

**Files:** Modify `crates/ronin-server/src/{commit,identities}.rs`, `raft/entry.rs`, `crates/ronin/src/node_rpc.rs`, `crates/ronin-state`, `crates/ronin-scheduler/src`; tests; `docs/protocol/{rpc,scheduler,snapshot}.md`.

- [ ] **Step 1: failing tests:** after a purge, a node that registers the ID with the same secret gets its allocations and stops their tasks; with another secret it is a new node without allocations and without identities for them. What is kept for this goes when the last allocation under the ID goes, survives a snapshot and a restore, and an old snapshot and an old log entry without it work as before.
- [ ] **Step 2:** The migrate tokens of an answer are not made on the async thread.
- [ ] **Step 3:** Each difference that Task 1 shows at the server gets a failing test and its cure; what is larger than a day's work goes back to the controller. The limit in "The claims" goes from `rpc.md`. Commit.

### Task 7: The cost of a commit

**Files:** Modify `crates/ronin-server/src/{deployments,drainer,leader}.rs`; a bench or an ignored test.

- [ ] **Step 1: measure** in release what the watcher and the drainer take at each commit, with 10 000 nodes and 10 000 deployments, of which 10 are active.
- [ ] **Step 2:** Above 1 ms: they look only at what the commit changed and at what is active. Below: the number goes into the module's doc, and nothing else changes. Commit.

### Task 8: The whole life of a job

**Files:** Create `devenv/scripts/lifecycle.sh` with its `.jq` and jobs, `fixtures/wire/lifecycle/nomad-2.0.7.json`; modify `docs/spec/08-testing.md`, `11-roadmap.md` if a line is met, `docs/protocol/rpc.md`, `README.md`.

**Interfaces:** `lifecycle.sh reference|ronin [SCENARIO…]`; one list of the 14 scenarios of Q1, each with its end state: statuses, descriptions, counts, events of the tasks in order.

- [ ] **Step 1:** The list and the harness; scenarios 9 to 14 at the reference, twice. Scenarios 1 to 8 take their jobs from `client-interop.sh`.
- [ ] **Step 2:** All 14 at ronin. Each fault gets a failing test in its crate before its cure; what differs by decision is in the list with its reason.
- [ ] **Step 3:** All 14 and all runs of `client-interop.sh` twice, with one build. `08-testing.md` names the set and says that the nightly run of it comes with M6. Commit.

Order: Tasks 1, 3, 4 (without its Step 3), 5 and 7 touch no file together and run side by side; 2 after 5; 6 after 1 and 3; 8 last.

## Done when

- All tasks and the final review are clean, and ci and the nightly are green; a surviving mutant on the diff has a reason.
- `lifecycle.sh ronin` passes all 14 scenarios twice, and the nine of `compat-client.sh` pass.
- No row of `rpc.md` or `scheduler.md` names M3b.
- The coverage baseline is updated in a commit of its own.
