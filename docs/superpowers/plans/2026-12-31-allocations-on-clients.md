# A Job Runs On A Go Client (Phase 2, M3a) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Status:** planned 2026-12-31. Follows `2026-12-31-client-recordings.md` (M2). M3 is split in two: this plan ends with a job that runs on a Go client and reports its end; M3b takes what goes wrong (failures with their delay, lost and returning nodes, drains, texts) and the lifecycle suite.

**Goal:** A Go client of Nomad 2.0.7 fetches its allocations from ronin, runs them, reports what became of them, and gets signed identities for itself and its tasks; the job, its summary and jobs that wait for room follow from these reports.

**Architecture:** One blocking read serves the new `Alloc.GetAllocs`. `Node.UpdateAlloc` becomes one log entry of slim updates, merged by every server while it applies the entry, with the evaluations made from a seed as for node changes. One RSA key for the group travels in the log, lives in the state and in Raft snapshots, and signs identities at whichever server is asked.

**Tech Stack:** as M1; new as a direct dependency of `ronin-identity`: `aws-lc-rs` 1.20.0, which is in `Cargo.lock` already. No `jsonwebtoken`.

**Spec:** `docs/spec/11-roadmap.md` (Phase 2), `04-compatibility.md` (WIRE-001, WIRE-004, WIRE-007), `05-server.md` (ACL-004, VAR-002), `10-security-ops.md` (SEC-004), `08-testing.md` §5; `docs/protocol/rpc.md` §4 and §5; `docs/protocol/scheduler.md`; `fixtures/wire/rpc/nomad-2.0.7/{allocs,identity,rpc-errors,three-servers}.json`.

## Global Constraints

The Global Constraints of `2026-12-28-node-registration.md` bind this plan word for word, and for recordings those of `2026-12-31-client-recordings.md`. Read both first. In addition:
- **A node acts only for its own allocations.** Every method of this plan that names an allocation treats one of another node as an unknown one. This is ronin's own rule, and each method has a test for it.
- **An identity or a key** appears in no log line, error text, event, HTTP answer, `Debug` output or operator's save. The types that hold one have no `Debug` that shows it.
- **Signing and taking of node identities land in one commit:** a client that has an identity sends it in every call, so all methods and followers must know it at the same time.
- **Log entries change** (kinds 43 and 44, a new field in the Raft snapshot): the whole group is restarted together; `rpc.md` §1, "Upgrades", names each.
- Signing runs on a blocking thread, with a bound on how many run at once, never on the thread that applies entries.

## Decisions (provisional)

- **Q1. The key** is made once by the leader, proposed as an entry (kind 44) that is applied only if the state has no key, and kept in the state and in Raft snapshots, in clear as variables and node secrets are today. It is never in an operator's save. A restore of a save keeps the running group's key. Phase 3 replaces this by the keyring; an ADR says so.
- **Q2. An identity that ran out** is taken for 60 s more, renewal included, since clocks differ. After that: `Permission denied`.
- **Q3. Limits of `Node.UpdateAlloc`:** 8 MiB for the request, 10 000 entries, 128 MiB decoded. Over a limit it is an error before the proposal, never a halt.
- **Q4. An entry for an unknown allocation, or for one of another node,** is left out and the rest is written; the answer is a success, as recorded for an unknown one.
- **Q5. A terminal client status stays.** An update may lead from `lost` or `unknown` to any status that exists; recorded are `running` and `complete` after `lost`, and `running` after `unknown`; the rest is ronin's rule. From `complete` or `failed` it leads to nothing else. That is ronin's own, stricter rule: the reference took and wrote each status that was tried after them, `running` and the other one of the two (`rpc.md` §4, recorded in Task 1). A plan never overwrites a terminal client status.
- **Q6. `IdentitySigningKeyID`** of a node is written with a registration or a status that is written anyway, or when a renewal uses another key; not at each heartbeat.
- **Q7. `Alloc.GetAlloc`, `Node.GetNode`, migration of data, native services, `ACL.WhoAmI`, `Variables.Read`:** M3b or later. A job with `provider = "nomad"` or a template that reads a variable does not run yet, and `README.md` says so.

## Review Focus

- A client that sends the same update again, or an old one after a newer, must not bring an ended allocation back to life. (Task 3)
- An allocation that ends while a plan for its job is on the way must keep its end. (Task 3)
- A job that waits for room must be placed when an allocation ends, not when a node changes. (Task 3)
- A client that got its identity from one server and asks another, or the same after a restart, must be known there. (Tasks 5, 6)
- A client away for longer than its identity lives must be able to come back, or the way it cannot must be named. (Tasks 1, 6)
- A token with another algorithm, another key ID, no signature, or claims of a task used as those of a node must be refused. (Tasks 5, 6)

## Tasks

### Task 1: The open cases, and the missing types

**Files:** Modify `devenv/scripts/rpc-errors-calls.jq`, `identity-interop.sh` or `alloc-interop.sh` with their `.jq` and fixtures; `docs/protocol/rpc.md` §4, §5; `docs/protocol/schema/{nomad-2.0.7,samples}.toml`, `roots.txt`; `ronin-structs` (generated).

**Interfaces:** Produces the types of the request and answer of `Alloc.SignIdentities`: `Identities` (`AllocID`, `WorkloadIdentifier`, `WorkloadType`, `IdentityName`, `InterpolatedWorkloadIdentifier`), `SignedIdentities` (these with `JWT`, `Expiration`), `Rejections` (these with `Reason`).

- [ ] **Step 1:** Record with made-up nodes, each twice, for the node's own allocations only: `Alloc.GetAllocs` for a known allocation whose index is not above `MinQueryIndex`, for known and unknown IDs in one list, and what ends the wait; `Node.UpdateAlloc` with an odd `ClientStatus`, after `complete` and after `failed`, and with two entries of which one is wrong; what ends the wait of `Alloc.SignIdentities`, and `MaxQueryTime` 0.
- [ ] **Step 2:** Record a real client whose identity ran out more than 60 s ago while it could not reach the server (a pool with a TTL of 60 s, its proxy paused): does it register again, and with which token? Record what `Node.Register` answers a known node for a wrong token.
- [ ] **Step 3:** The types, from the samples; `schema-check` and `structs-gen --check` pass; a golden of one recorded request and answer without a token in it.
- [ ] **Step 4:** The two counts in `rpc.md` that the last review of M2 found wrong ("one did, to a heartbeat sent 18 ms after": three, one at each server; "in one later control a `DeleteByID`": two). Rows of §5 that are answered go. Q5 is corrected if a recording refutes it. Commit.

### Task 2: `Alloc.GetAllocs`

**Files:** Modify `crates/ronin-rpc/src/lib.rs` (method name), `crates/ronin/src/node_rpc.rs`, `crates/ronin/src/rpc.rs` (router); tests there and in `crates/ronin/tests/node_rpc.rs`.

**Interfaces:** Produces `NodeRpc::get_allocs`, and one shared blocking read that `client_allocs` uses too: given a `WatchSet`, a `MinQueryIndex` and a time, it waits and tells whether to read again. Task 6 uses both.

- [ ] **Step 1: failing tests:** the allocation with its job, and `Index` the highest `ModifyIndex` of those answered; all asked ones once one is above `MinQueryIndex`; an unknown ID and an empty list as in `rpc-errors.json`; one of another node as unknown; a wrong token; a wait that ends with the write of an asked allocation and not with that of another; a follower answers a stale read; an answer larger than the reply budget is an error and the session lives.
- [ ] **Step 2:** Build it. What an answer above 16 MiB does in `kiyome-rpc` is looked up first; if the client cannot take it, the answer has as many of the asked ones as fit, at least one, and `rpc.md` says so.
- [ ] **Step 3:** `rpc.md`: rows "to change in M3" that are done become "as recorded". Commit.

### Task 3: `Node.UpdateAlloc`

**Files:** Modify `crates/ronin-server/src/{commit,nodes,events,leader,applier}.rs`, `raft/entry.rs`; `crates/ronin/src/node_rpc.rs`; `docs/protocol/rpc.md` §1, §4; tests in `crates/ronin-server/tests/{commit,raft_entry}.rs`, `crates/ronin/tests/node_rpc.rs`.

**Interfaces:** Produces `Write::ClientUpdates { node_id: String, updates: Vec<ClientUpdate>, seed: Uuid }` (kind 43), with `ClientUpdate { id, client_status, client_description, task_states, network_status, health }`, and in `Applied` the classes of nodes whose room was freed.

- [ ] **Step 1: failing tests, the merge:** only the fields of a `ClientUpdate` change; `AllocModifyIndex` stays, `ModifyIndex` moves; `Canary` survives a report of health; summary and status of the job follow (a batch job whose last allocation is `complete` is `dead`); an unknown ID moves the index of the table; the same update twice changes nothing but the indexes; Q4 and Q5 as tables of cases.
- [ ] **Step 2: failing tests, the refusals:** the texts of `rpc-errors.json` for an empty list, a wrong token, an unknown node; `node <ID> is not allowed to update allocs while in status down`, judged before the write and again at the apply; the limits of Q3.
- [ ] **Step 3: failing tests, what follows:** an `alloc-failure` evaluation in the same write for a failed allocation that may be rescheduled, by the scheduler's own `Policy`, with an ID from the seed, so that all servers make the same; at most one for each job in one write; a blocked evaluation runs when an allocation of its class ends; a plan and a preemption that arrive after a `complete` leave it `complete`.
- [ ] **Step 4:** Build it. The frame type of the event is taken from the public page on the event stream and marked provisional.
- [ ] **Step 5:** A measurement, by hand, noted in the hand-back: 500 allocations with 10 events a task in one update: size of the entry, time of the apply. "Upgrades" names kind 43. Commit.

### Task 4: Does a client run a job now?

**Files:** Modify `devenv/scripts/client-interop.sh` (`run_ronin`, which demands today that the allocation stays `pending`), `client-on-ronin.jq`, `docs/protocol/rpc.md` §5.

- [ ] **Step 1:** Run a batch job and a service with `raw_exec` on a real client against ronin: `complete` and `dead`; `running` and healthy; then a stop. `client-on-ronin.json` holds what was seen.
- [ ] **Step 2:** The row of §5 on a job without a `default` identity is answered. If the client refuses to run such a job, Task 6 is what makes it run, and this task's checks move there. Commit.

### Task 5: One key for the group

**Files:** Create the content of `crates/ronin-identity/src/lib.rs`, `docs/adr/0018-signing-key.md`. Modify `Cargo.toml`, `crates/ronin-state/src/{state,store,snapshot}.rs`, `crates/ronin-server/src/commit.rs`, `raft/{entry,log}.rs`, `leader.rs`, `docs/protocol/{rpc,snapshot}.md`, `docs/spec/09-dependencies.md`.

**Interfaces:** Produces in `ronin-identity`: `SigningKey::generate() -> Result<SigningKey>`, `SigningKey::from_pkcs8(&[u8]) -> Result<SigningKey>`, `key_id(&self) -> &str`, `sign(&self, claims: &impl Serialize) -> Result<String>`, `verify<C: DeserializeOwned>(&self, token: &str) -> Result<C>` (signature, `alg`, `kid`; the times are judged by the caller, with the time as an argument); in the state `Data::signing_key()`; `Write::SigningKey` (kind 44).

- [ ] **Step 1: failing tests, the token:** RS256 only; refused are `none`, `HS256`, another `kid`, a changed payload, a missing part, more than 16 KiB; a token checked against a public RS256 example, so that not only our own code reads it.
- [ ] **Step 2: failing tests, the key:** two proposals leave one key; three servers have the same; it is there after a restart from the log and from a snapshot, and at a server that joins by a snapshot; a restore of a save keeps it; it is not in a save, an event or `Debug`; a snapshot of the older format is read.
- [ ] **Step 3:** Build it; the leader makes the key on a blocking thread after it is established, and only if there is none. A server without a key gives no identity, and says so nowhere as an error.
- [ ] **Step 4:** The ADR, "Upgrades", §3 of `snapshot.md`, the version in `09-dependencies.md`. `deny` and `machete` pass. Commit.

### Task 6: Identities are signed and taken

**Files:** Modify `crates/ronin/src/node_rpc.rs`, `crates/ronin-server/src/nodes.rs`, `crates/ronin-rpc/src/lib.rs`, `crates/ronin/src/rpc.rs`, `docs/protocol/rpc.md`.

**Interfaces:** Consumes `SigningKey` and the shared read. Produces one function that tells which node a token stands for, or none, by its secret or its identity; all node methods use it.

- [ ] **Step 1: failing tests, the node:** the table of "How identities are renewed and signed" in `rpc.md`, row by row: who gets a new identity at a registration and a heartbeat (empty token, secret, last third, `ForceIdentityRenewal`), the claims and their spans, `NodeIdentityTTL` of the pool; a replaced identity is taken until it runs out; Q2 at 59 s and 61 s; Q6; an identity of a purged node, of a task, and of another cluster's key; a follower and a new leader take it. An empty `AuthToken` with the right `SecretID` is refused, as recorded, but by a client that never got an identity it is not: that one sends its secret as `AuthToken`.
- [ ] **Step 2: failing tests, the tasks:** `Alloc.GetAllocs` has the `default` identity of each task, signed for the answer and never stored; `SigningKeyID` of an allocation; `Alloc.SignIdentities` with its rejections, errors and the rule for `Index` in `rpc.md`; an allocation of another node is `allocation not found`.
- [ ] **Step 3:** Build signing and taking in one commit. Signatures run on blocking threads under one bound for the server.
- [ ] **Step 4:** A measurement, by hand: the time of a signature, and of an answer with 10 allocations of 10 tasks. `rpc.md`: rows done become "as recorded". Commit.

### Task 7: Drain and deployment entries stay under 16 MiB

**Files:** Modify `crates/ronin-server/src/{commit,drainer,deployments}.rs`; tests beside them.

- [ ] **Step 1: failing test:** a drain of 200 000 allocations, and a tick of deployments with as many reports of health, become entries that are each under the limit; the log goes on.
- [ ] **Step 2:** Split as `GcPlan::parts` does. Each part is right by itself: a crash between two parts leaves a state from which the next tick goes on; the decision on a deployment comes after the health that it rests on. Commit.

### Task 8: The whole way with a real client

**Files:** Modify `devenv/scripts/client-interop.sh`, `client-on-ronin.jq`, `fixtures/wire/rpc/nomad-2.0.7/client-on-ronin.json`, `README.md`, `docs/protocol/rpc.md`, the table of milestones in the plan of M1.

- [ ] **Step 1:** Runs against ronin, each of which fails by itself if it does not hold: a batch job ends and is `dead`; a service becomes healthy, is updated and stopped; a task with a second identity and a short TTL gets it renewed; a job that waited for room starts when another ends; the client is restarted and keeps its allocations; the node is purged and comes back with an identity; with three servers the leader is killed and the reports go on.
- [ ] **Step 2:** `rpc.md`: "It runs nothing yet" goes; what M3b must still change is the only thing marked so. `README.md` says what runs and what does not (Q7). Commit.

## Done when

- All tasks and the final review are clean, and ci and the nightly are green; `cargo mutants` on the diff leaves no surviving mutant without a reason.
- `client-interop.sh ronin ronin-ttl ronin-3 ronin-2 ronin-ttl-2 ronin-3-2` and `client-interop.sh null-identity calls` exit 0 with the checks of Task 8.
- No row "to change in M3" of `rpc.md` that belongs to `Alloc.GetAllocs`, `Node.UpdateAlloc`, `Alloc.SignIdentities` or the identity of a node is left, but for those that name M3b.
- The coverage baseline is updated in a commit of its own.
