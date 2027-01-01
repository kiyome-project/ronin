# Recordings For Clients (Phase 2, M2) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Status:** complete 2027-01-01 (Tasks 1–6). Task 7, the streams between servers and clients, is left for the start of M4. Follows `2026-12-28-node-registration.md` (M1, complete).

**Goal:** What a Nomad 2.0.7 server and client say to each other when something goes wrong, when a node renews its identity, with three servers, and in the streams of logs, files and exec, is recorded and written down, so that M3 and M4 build on facts.

**Architecture:** Black-box runs in isolated podman networks. Three ways to make traffic, the simplest one that reaches a fact: the HTTP recorder; a new small RPC caller that acts as a made-up node; real clients behind the recording proxy. Each run ends in a file of facts under `fixtures/` and in sentences in `docs/protocol`, which replace "provisional" where they answer it.

**Tech Stack:** bash and jq, `podman`, the pinned 2.0.7 image, `spikes/codec-msgpack` (proxy), `kiyome-rpc` through `ronin-rpc` for the caller. No new dependency.

**Spec:** `docs/spec/11-roadmap.md` (Phase 2), `02-clean-room.md`, `04-compatibility.md` (WIRE-001, WIRE-004, WIRE-007, API-007), `08-testing.md` §5; `docs/protocol/rpc.md`; `fixtures/README.md`.

## Global Constraints

The Global Constraints of `2026-12-28-node-registration.md` bind this plan, with the sections that it names. In addition:
- **Isolation.** Every container that runs an agent is started by `start_agent` of `spikes/codec-msgpack/capture/isolated.sh`, or by the compose recorders, on an internal network, without a search domain, joined by IP, with a gossip key of its own, after the egress probe has passed. A new container's name goes into `CONTAINERS`. One run at a time. Everything is removed at every exit.
- **No local target in a result.** Before a file is copied into `fixtures/` the script checks it against the local targets file as `fixtures/sched/record.sh` does, and prints no match, only that there is one.
- **Secrets.** No node secret, token, gossip key, CA key or certificate in a file of facts: they are replaced by their kind. Raw runs stay in `target/`. A task whose output is recorded has no `env` or `file` token and prints neither its environment nor `/etc/hosts`.
- **The files in `fixtures/wire/rpc/nomad-2.0.7/conns` and `snapshot.snap` are not changed:** tests use their exact bytes. `capture.sh` deletes them, so it is not run.
- **Observed or not.** `docs/protocol` says only what was seen on the wire or in an HTTP or CLI answer, not what a program's log explains. Each run that decides something is made twice, and the facts that differ are named.
- **Clean room.** Black-box only. No agent of this plan reads Nomad source of any version. What stays open goes on the list of Q5.
- A change to ronin's behaviour is no part of this plan, except where a task says so.

## Decisions (provisional)

- **Q1. TLS moves to the start of M9.** Nothing before M9 uses it. The table of milestones in the M1 plan is corrected.
- **Q2. What is committed:** one JSON file of facts for each run, made by jq from the raw run, with short excerpts of bytes as base64 where the bytes are the fact. No raw run.
- **Q3. The caller is `cargo xtask fixtures rpc-call`.** It sends one RPC, or several side by side, and prints one JSON line for each with error, answer and time. It works against ronin too, so that each answer can be compared.
- **Q4. ronin's limits stay** where the reference has none (`rpc.md` §4). The document lists them as deviations. A recorded text replaces ronin's own when the case is the same; that is work of M3, and Task 2 lists the cases.
- **Q5. MPL source** is not read here. The last task lists what no recording could show; whether a separate agent in the protocol role looks it up is decided with M3.
- **Q6. Order.** Tasks 1 to 6 are what M3 needs. Task 7, the streams, is for M4 and may run after M3 has begun.

## Tasks

### Task 1: What needs only HTTP

**Files:** Create `fixtures/api/scenarios/node_eligibility.toml`, `fixtures/api/scenarios/group_names.toml`. Record `fixtures/api/recorded/`. Modify `docs/protocol/schema/samples.toml`, `docs/protocol/http-api.md`, `docs/protocol/rpc.md` §4 ("A gap: a node that is made eligible again"), `devenv/scripts/compat-api.sh` (the list of scenarios that wait for a client).

- [ ] **Step 1: Eligibility.** With the node ineligible, register a `system`, a `sysbatch` and a `service` job; then make it eligible (a) by the eligibility route, (b) by a drain with `DrainSpec: null, MarkEligible: true`. Each once with an allocation still on the node and once without. Record the answer, the evaluations (trigger, job, node) and the allocations afterwards.
- [ ] **Step 2: Two task groups of one name,** at `/v1/validate/job`, `/v1/job/:id/plan` and `/v1/jobs`: status and text.
- [ ] **Step 3:** Record twice, compare. Correct the documents: does a system job come back to the node, and by which evaluation. The replay of `group_names` fails at ronin until the check exists: add it to `crates/ronin-jobspec/src/validate.rs` beside the check for two tasks of one name, with the recorded text, failing test first.
- [ ] **Step 4:** Gates (`compat-api` too), commit.

### Task 2: A caller, and the server's errors

**Files:** Create `xtask/src/rpc_call.rs`, `devenv/scripts/rpc-errors.sh`, `fixtures/wire/rpc/nomad-2.0.7/rpc-errors.json`. Modify `xtask/src/lib.rs`, `docs/protocol/rpc.md` §4.

**Interfaces:** Produces `cargo xtask fixtures rpc-call --addr IP:PORT --calls FILE`: FILE has one JSON object for each line, `{"name", "method", "body", "with"}`, where `with` names calls that run at the same time; the output has `{"name", "ms", "error" | "answer"}` for each, in the order of FILE.

- [ ] **Step 1: The caller,** test first, against the agent of `crates/ronin/tests/support`: an answer, an error, two calls side by side, a connection that is refused, a server that never answers (a limit of 12 minutes, set by a flag).
- [ ] **Step 2: Record,** a valid call first and then with one thing wrong:
  - `Node.Register`: another `SecretID` for a known node; the same bytes twice; no node; an ID that is no UUID; an empty secret; an odd status; an unknown pool with and without `CreateNodePool`; region "", "global" and another; 2 KiB names; 20 000 attributes; a node of 2 MiB; an attribute nested 200 levels deep.
  - `Node.UpdateStatus`, `Node.GetClientAllocs`, `Alloc.GetAllocs`, `Node.UpdateAlloc`: a wrong secret, an empty one, an unknown node. For the last two an unknown allocation, one of another node, an empty list.
  - `Node.GetClientAllocs`: `MaxQueryTime` 0, negative, 5 s and 20 min; `MinQueryIndex` 1 000 000 above the state, stale and not.
- [ ] **Step 3:** The same file of calls against ronin. A table in `rpc.md` §4: the case, the reference, ronin. Every difference is "as recorded", "limit of ronin" or "to change in M3".
- [ ] **Step 4:** Gates, commit.

### Task 3: The proxy learns streams, faults and three servers

**Files:** Modify `spikes/codec-msgpack/src/{tap.rs,bin/proxy.rs}`, `spikes/codec-msgpack/tests/tap.rs`, `spikes/codec-msgpack/capture/isolated.sh`, `devenv/scripts/client-interop.sh`. Create `spikes/codec-msgpack/capture/{server-three.hcl,client-2.hcl}`.

- [ ] **Step 1: Failing tests** of the tap:
  - a stream whose first byte is not `0x01` is logged as such in both directions, with time, direction and bytes, and the connection goes on;
  - bytes that are no msgpack end the logging of that stream, not the connection;
  - mode `fail=METHOD:TEXT` answers that method with the error TEXT, and nothing else changes;
  - `as=` takes several pairs.
- [ ] **Step 2:** `isolated.sh`: name, address, upstream and output directory of a proxy are arguments; a second client; three reference servers that advertise their own addresses, so that Raft does not run through a proxy; the check for local targets as a function that `client-interop.sh` uses too. A restarted proxy never writes over files that are there.
- [ ] **Step 3: Proof:** `client-interop.sh calls null-identity ronin ronin-3` exits 0 with the same facts as committed, but for times and counts. `podman pause` and `unpause` of a proxy, tried once: does the client's connection live on?
- [ ] **Step 4:** `spikes/codec-msgpack/run.sh`, shellcheck, commit.

### Task 4: Allocations that go wrong

**Files:** Create `devenv/scripts/alloc-interop.sh`, `spikes/codec-msgpack/capture/failing.nomad.hcl` and further jobs there, `fixtures/wire/rpc/nomad-2.0.7/allocs.json`. Modify `docs/protocol/rpc.md` §4, `docs/protocol/scheduler.md`.

For each run the facts are: each `Node.UpdateAlloc` in order (client status, task states, events with their texts, deployment status), the evaluations, the allocations with `DesiredStatus`, `DesiredDescription`, `NextAllocation`, `RescheduleTracker`, `FollowupEvalID`, and the node's events.

- [ ] **Step 1: On one client:** a task that exits 1, restart mode `fail` and `delay`; a command that does not exist; a `service` and a `batch` job with `reschedule { delay = "5s" }`; version 2 of a job that exits 1 with `auto_revert`; a job that is stopped while it runs.
- [ ] **Step 2: A node that is lost,** the proxy paused, with a second client: a job without `disconnect`; with `lost_after` and back in time; back too late; with `replace = true` and `false`. Wait for states, never for fixed times. Once with a cut in place of the pause.
- [ ] **Step 3: A client that cannot fetch:** `Alloc.GetAllocs` with an error, and hanging: how often it asks again.
- [ ] **Step 4: A drain of a job with `ephemeral_disk { migrate = true, sticky = true }`** between two clients: `MigrateTokens`, their kind only.
- [ ] **Step 5:** Each run twice; documents; gates; commit.

### Task 5: Three servers

**Files:** Create `devenv/scripts/servers-interop.sh`, `fixtures/wire/rpc/nomad-2.0.7/three-servers.json`. Modify `docs/protocol/rpc.md` §4.

- [ ] **Step 1:** A proxy for each server, the client told of one. The list `Servers` in the answers at the start and after each change; the server that the client goes to.
- [ ] **Step 2:** The leader stopped, then killed; the client's own server stopped; `HeartbeatTTL` before and after an election; both others stopped for 60 s and back.
- [ ] **Step 3:** With two of three stopped, the caller of Task 2 at the third: all four node and allocation methods, stale and not. A follower that is asked with an index above its state.
- [ ] **Step 4:** Twice; documents, with ronin's own rules beside ("Without a leader", "A server that is behind"); commit.

### Task 6: An identity is renewed

**Files:** Create `devenv/scripts/identity-interop.sh`, `fixtures/wire/rpc/nomad-2.0.7/identity.json`. Modify `docs/protocol/rpc.md` §4 ("A client without a signed node identity").

- [ ] **Step 1:** Renewal in three ways: the route `/v1/client/identity/renew`, a node pool with the shortest `node_identity_ttl` that is taken, `operator root keyring rotate`. What the server sends and in which answer, what the client sends as `AuthToken` before and after, for how long the old one is taken. Claims by name, their times as spans.
- [ ] **Step 2:** `Alloc.SignIdentities` as M3 needs it: request and answer for a job with a second identity; an unknown allocation; the same by the caller with a wrong token.
- [ ] **Step 3:** The list of Q5 in `rpc.md` §5: what Tasks 1 to 6 could not show, each with who needs it.
- [ ] **Step 4:** Twice; documents; commit.

### Task 7: Streams and calls to a client

**Files:** Create `devenv/scripts/stream-interop.sh`, `spikes/codec-msgpack/capture/streams.nomad.hcl`, `fixtures/wire/rpc/nomad-2.0.7/streams.json`, `fixtures/api/scenarios/client_*.toml`, `fixtures/cli/scenarios/cli-alloc-streams.toml`. Modify `docs/protocol/{rpc.md §2,http-api.md,cli.md}`.

- [ ] **Step 1: On the wire,** asked at the **server's** HTTP API so that it crosses the proxy: logs (plain and framed, followed or not, both origins, stdout and stderr), fs `ls`, `stat`, `cat`, `readat`, `stream`; exec without a terminal, with input, with a terminal and a new size, exit code 3, an unknown command; the client agent's monitor. For each: the type byte, the header, the frames in order, how it ends, who closes. Sizes of frames are no facts.
- [ ] **Step 2: Plain calls:** stats and checks, restart, signal, GC, host stats, metadata, identity.
- [ ] **Step 3: Errors:** an unknown allocation, file, task and signal; a stopped task; a node that is down; a caller that goes away in the middle; the client connected to another server than the one that is asked.
- [ ] **Step 4: HTTP and CLI** of the same on `reference-cluster`, the client's own HTTP address once within reach of the CLI and once not.
- [ ] **Step 5:** Twice; documents; gates; commit.

## Review Focus

- A result names a host, address or domain of the workstation's network: the script must refuse it. (Task 3)
- A token or key gets into a file of facts through a log line, an environment or an exec. (Tasks 4, 6, 7)
- A script that is stopped in the middle leaves a paused container or its network behind. (Tasks 3, 4)
- A fact that is only this run's timing is written down as a rule. (Tasks 4, 5)
- A sentence in the documents that comes from a program's log, or from memory, and not from the recording. (all)

## Done when

- Tasks 1 to 6 and the final review are clean, and ci is green. Task 7 is done before M4 begins.
- Each script runs again from a clean checkout and ends with the same facts but for those named as varying.
- No "provisional" in `rpc.md` §4 stands for a case that a run of this plan answered.
- `rpc.md` §5 lists what is still open, and M3's plan can name for each method it builds the file that shows its answers and errors.
