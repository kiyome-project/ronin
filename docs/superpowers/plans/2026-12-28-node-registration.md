# A Node Registers Safely (Phase 2, M1) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Status:** complete 2026-12-31 (planned 2026-12-28): Phase 2, M1. It follows the request limits (`2026-12-26-request-limits.md`). A client stays `ready` without a signed identity (Task 1, `rpc.md` §4), so signing was no task of this plan. Where a task was built otherwise than its text says, "As built" below it tells how.

**Measured at the end** (2026-12-31, commit af27c59, release build, on mains power):
- *A job of 2 MB with `Count` 20* takes a server from 20 MB to 572 MB at most. After a restart it has at most 199 MB, started from its own snapshot 191 MB, and after a client's restore 87 MB. The aim was a rise of less than 1 GiB.
- *The slowest evaluation* of the inputs that were looked for takes 39.5 s, and the bound of steps ends it. The aim was 60 s.
- *The real client:* `client-interop.sh ronin ronin-3 null-identity` exits 0.

**Goal:** A Go client of Nomad 2.0.7 registers with a ronin server, is `ready`, stays so, goes `down` when it stops, and keeps its drain across a restart, without a way for one job or one node to take the server down.

**Architecture:** First what must hold before the scheduler can place anything: allocations share their job, the event buffer is bounded in bytes, and the work of one evaluation is bounded. Then the RPC session speaks Nomad's framing, and three node methods are served by the leader; a follower passes them on. Each node change is one log entry with a seed, from which every server makes the same evaluations while it applies the entry.

**Tech Stack:** kiyome-crates v0.18.0 (planned with v0.17.0, whose kiyome-rpc has `StreamByte::Required` and `PoolConfig::stream_byte` already; v0.18.0 changes no Rust API and was taken between Tasks 6 and 7 for its `dev` script, which gives a container none of the host's DNS search domains), the generated types in `ronin-structs`, openraft through kiyome-raft.

**Spec:** `docs/spec/11-roadmap.md` (Phase 2), `04-compatibility.md` (WIRE-001, WIRE-004, WIRE-007), `05-server.md` §3, `06-client.md` (CLT-002, CLT-004), `10-security-ops.md`; `docs/protocol/rpc.md` §1 to §4; `fixtures/wire/rpc/nomad-2.0.7`.

## The milestones of Phase 2

| | Ends with | Needs |
|---|---|---|
| **M1** (this plan) | a Go client stays `ready` on a ronin server | - |
| **M2** recordings (`2026-12-31-client-recordings.md`), done 2027-01-01 | errors, failover, failed tasks and the renewal of identities are recorded; the streams of logs/fs/exec are left for the start of M4 | - |
| **M3a** a job runs on a Go client (`2026-12-31-allocations-on-clients.md`), done 2027-01-01 | a job runs on a Go client, which reports its end and has signed identities; entries over 16 MiB are split | M1, M2 |
| **M3b** what goes wrong with it, in three parts: `2027-01-01-replacements-on-other-nodes.md` (done 2027-01-02), `2027-01-02-order-and-delays.md` (done 2027-01-02), `2027-01-02-limits-and-lifecycle.md` | lifecycle suite; the 8 `compat-api` scenarios that wait for a client; what `rpc.md` and `scheduler.md` mark "to change in M3b" | M3a; `Alloc.GetAlloc`, so that a replacement starts on another node; failures with their delay, lost and returning nodes, a drain without another node, the counts of a deployment, the reference's texts; `state.bin` and `/v1/node/:id/allocations` streamed; limits for each node and address |
| **M4** logs, fs, exec through the servers | recorded HTTP and CLI against Go clients | M2; streams towards the peer that dialled, in kiyome-rpc |
| **M5** ronin's client with `raw_exec` | the lifecycle suite against ronin and against Go servers | M3b |
| **M6** crash and disconnect | the crash-restart suite | M5; privileged ci (OQ-08) |
| **M7** `exec` driver | driver suite | OQ-05; libseccomp in the dev image |
| **M8** `docker`, bridge network, host volumes | driver suite, port mapping | M6 |
| **M9** exit | TLS recorded; Go `api` suite at 70 %, mTLS, mixed suite each night | all |

## Global Constraints

The Global Constraints of `2026-12-23-raft-safety.md` and the additions in `2026-12-26-raft-hardening.md` and `2026-12-26-request-limits.md` bind this plan word for word. Read the three sections first. In addition:
- facts about the wire come from `docs/protocol/rpc.md`, the capture, or a new recording. What none of them shows is marked "provisional" in code and documents;
- a run with a Go client follows `fixtures/README.md`, "Network isolation", and starts no agent before the egress probe has passed. A client gets its server by IP only;
- nothing decided while an entry is applied may depend on the server's clock, configuration, cache or measure: times, evaluation IDs and refusals travel in the entry or follow from the state;
- the `SecretID` of a node appears in no answer, event, log line or error text. In tests it is a made-up value;
- log entries and framing change here. No build runs beside an older one: `rpc.md` §1, "Upgrades", names each change;
- tests of the critical crates take under 2 s each; a limit on the wall clock is at least ten times what the good code takes in a coverage build.

## Scope

**In:** the preconditions that matter as soon as a node is eligible; `Status.Ping`, `Node.Register`, `Node.UpdateStatus`, `Node.GetClientAllocs`.

**Out, and why:**
- *`Alloc.GetAllocs`, `Node.UpdateAlloc`:* M3. Until then a client is told of allocations that it cannot fetch, so they stay `pending`.
- *Splitting drain and deployment entries over 16 MiB, streaming `state.bin` and `/v1/node/:id/allocations`:* they matter under load; first tasks of M3.
- *mTLS:* M9, after its recording. Until then whoever reaches the RPC port can register nodes: Go clients join only on test networks, and `README.md` says so.
- *Signed identities:* a task of M3 (Task 1). A client that has registered again, after a purge or another refusal, sets up no Nomad service and no second identity of a task without them, until it restarts.
- *Fingerprint updates by dynamic metadata, `default_ineligible`, `drain_on_shutdown`:* client side, M5.

## Decisions (provisional)

- **Q1. Sharing a job.** `Allocation.job` is an `Option<Arc<Job>>`. When an allocation is written or decoded, its job becomes the `Arc` that the state holds for the same namespace, ID and version, if the two are equal; else that of another allocation of the node or evaluation at hand; else its own. The content never changes, only who holds it.
- **Q2. The event buffer** keeps at most 100 frames and at most 16 MiB of them, counted as their encoded size; the newest frame always stays. A decoded job takes up to 30 times its encoded size, so this bounds the heap at about 0.5 GB. A subscriber that fell behind goes on at the oldest frame, as now.
- **Q3. The work of one evaluation** is counted in steps, not in time, so that the result is the same everywhere. A step is work of about 0.1 µs in a release build, and each kind of work has a weight in steps, measured so that the worst inputs that were looked for stay at or under that. That is a measurement, not a proof: the review of Task 4 found four kinds of work with a weight far too low or none. Cheap work may count for more than it takes. Steps are counted before the work, by the one `Matcher` that serves all runs of a delivery. The bound is 500 000 000 steps, a constant that `SchedulerParams` carries. Three conditions set it: the worst input found takes under 60 s, the broker's time for a delivery; 50 000 placements with ten constraints on 5000 nodes take at most a tenth in a roomy cluster, and at most a fifth in one that they fill. When it is spent, the evaluation fails with `evaluation takes more than <n> steps`; it is not tried again. An evaluation without a new placement looks for no node, so a stop cannot fail for it.
  - *Why not one step for each check and each compiled KiB, as this said first:* such steps differ by a factor of 10 000 in time. A check of a 1 MiB text counted as much as one of a node's class, so no bound had room for ordinary jobs and kept the costly ones under 60 s. The walk over the nodes, ports, devices and preemption did not count at all.
  - *The compiled size* is not told by the crate `regex`. A pattern is compiled with limits of 1, 8, 64, 512, 4096 and 10 240 KiB until it fits one, and that one is the weight of a byte that it searches.
  - *The scheduler had to become faster first*, or its own loops would have needed most of the bound: it read all allocations of the job for each placement, shuffled all nodes for each, and reconciled in quadratic time.
- **Q4. Framing.** Every stream of a session starts with `0x01`, between ronin servers too (`StreamByte::Required`). One rule, no guessing from the first byte.
- **Q5. Registration merges.** What the client sends replaces the node but for: drain strategy, `LastDrain`, scheduling eligibility, `CreateIndex`, and events. A node that is `down` or `disconnected` and registers gets the status that it sends. The first registration sets the secret. A later one with another secret is refused (text provisional until M2), before the write and once more at the apply, since the state decides there.
- **Q6. Who may call.** `Node.UpdateStatus` and `Node.GetClientAllocs` need the node's secret, as `SecretID` or `AuthToken`, compared in constant time. An unknown node and a wrong secret give the same answer, `Permission denied`, as recorded for a purged node whose client sends its secret (Task 1). The client then registers again, first with the secret as `AuthToken`, which the reference refuses, later with an empty one. `Node.Register` is judged by the `SecretID` of the node that it carries, not by the token, so a purged node may come back at the first try.
- **Q7. `ComputedClass`** is `v1:` and a hash that ronin computes over datacenter, pool, class, attributes, metadata, drivers, devices and host volumes, without what is under `unique.`. The reference's own number is unknown; only servers compare it. The leader computes it before the write, and the entry carries it.
- **Q8. Limits.** A node is at most 1 MiB encoded, with at most 10 000 attributes and metadata together. At most 100 000 nodes are held. A `Node.Register` over a limit is an error to the client, never a halt.
- **Q9. Blocking reads.** `Node.GetClientAllocs` waits as long as `MaxQueryTime` says, 5 minutes if it says nothing (the recorded client asks for that) and 10 minutes at most, plus up to a sixteenth: the limits of the HTTP API. Its waits count in no turn of plans or filters.

## Review Focus

- A drained or ineligible node whose client restarts must stay drained or ineligible. (Task 6)
- A client that sends the same registration every few seconds, or two with one node ID and different secrets, must not fill the log or take over the node. (Task 6)
- A node that flaps between `down` and `ready` must not create an evaluation for each job each time without end: at most two are open for a job and node. One would not do, since it may be running already on a state from before the change. (Task 7)
- A leader that changes while clients heartbeat must not mark living nodes `down`. (Task 7)
- A client whose connection dies during a blocking read of 300 s must not hold a stream or a place until the end. (Task 8)

---

## Task 1: Does a Go client live without a signed identity?

**Files:** Create `devenv/scripts/client-interop.sh`, `fixtures/wire/rpc/nomad-2.0.7/null-identity.json`. Modify `spikes/codec-msgpack/src/bin/proxy.rs` (or a second binary beside it), `spikes/codec-msgpack/capture/capture.sh` (it mounts the old volume `rsmad-target`; now `ronin-target`), `docs/protocol/rpc.md` §4.

- [x] **Step 1:** The proxy gets a mode that sets `SignedIdentity` to nil in the answers of `Node.Register` and `Node.UpdateStatus` and leaves every other byte as it is. A unit test on the recorded answer: only that field differs.
- [x] **Step 2:** `client-interop.sh` runs server, proxy and client of the 2.0.7 image as `capture.sh` does: internal network, no search domain, IPs only, probe first, everything removed at every exit.
- [x] **Step 3:** Record for 5 minutes with the nil identity: does the node become and stay `ready`, which `AuthToken` do its calls carry, what does the client log, does a `raw_exec` job run and report? The same once without the change, as a control. In the control also purge the node on the server while its client runs: record the error that its next heartbeat gets, and what the client does then. Q6 uses that text.
- [x] **Step 4:** Write the answer to `rpc.md` §4 (add `Alloc.SignIdentities`, which the list omits) and the raw facts to the fixture. Look through it for host names and addresses that are not the test network's. Commit.

If the client does not stay `ready`, signing becomes a task of this plan; if only its allocations need identities, a task of M3.

## Task 2: Allocations share their job

**Files:** Modify `xtask/src/structs_gen.rs` (`FIELD_TYPES`), `crates/ronin-structs/src/generated.rs` (generated), `crates/ronin-server/src/{commit,plan_request}.rs`, `crates/ronin-state/src/store.rs`, tests that build a `Box<Job>`.

**Interfaces:** Produces `Allocation.job: Option<Arc<Job>>`, and in `ronin-state` one function that every write and decode of an allocation goes through: `fn share_job(&self, alloc: &mut Allocation)`.

- [x] **Step 1: Failing tests.** After a plan with 20 placements, after a replay of its log, and after a restore of its snapshot, all 20 allocations hold the same `Arc` as the state's version of the job (`Arc::ptr_eq`). An allocation whose job differs from the stored version keeps its own content. An allocation of an older version shares with that version while it is kept.
- [x] **Step 2:** Implement (Q1). The encoded form of entries, snapshots and answers stays byte for byte: the golden tests must not change.
- [x] **Step 3:** Measure with `devenv/scripts/limits-measure.sh`, a new case: a job of 2 MB with `Count` 20 on a node put in by a test route or a restore. The rise stays under 1 GiB, at the plan, after a restart and after a restore. Add the numbers here.
- [x] **Step 4:** Gates, commit.

**As built.** `share_job` runs at every write (`Txn::upsert_alloc`); a changed clone of the stored allocation keeps the copy that it holds, without a comparison. The decode of a snapshot shares by a table of the jobs that it has decoded so far, since allocations come before the versions of their jobs there. Two equal jobs whose maps have different orders stay two, because the order is part of the encoded form. The first plan of a job changes its status, and so its stored version: its allocations then hold one copy among them, not the state's.

**Measured** (2026-12-28, release build, `MEMORY=6g ./dev devenv/scripts/limits-measure.sh shared-job`, MB of 10^6 bytes resident, 14 to 19 before; a job of 2 MB of small objects, `Count` 20):

| | peak, before this task | peak, now | at rest, now |
|---|---:|---:|---:|
| placed | 2327 | 468 | 468 |
| started again on the log | 913 | 200 | 179 |
| each stopped and replaced (40 allocations) | 3717 | 454 | 454 |
| started again on a snapshot of its own | 1598 | 200 | 160 |
| a client's restore of its save (a job of texts, see below) | 195 | 87 | 39 |

A client cannot restore the save of the job of small objects, before this task or now: it is charged for each decoded copy, which passes 24 times `state.bin`.

## Task 3: The event buffer is bounded in bytes

**Files:** Modify `crates/ronin-server/src/events.rs`, `docs/protocol/http-api.md` ("Limits").

**Interfaces:** Produces `pub const BUFFER_BYTES: usize = 16 << 20;` and `EventBroker::new(capacity: usize, bytes: usize)`.

- [x] **Step 1: Failing tests.** With a bound of 1000 bytes: frames that together pass it push out the oldest; a single frame over it stays until the next one comes; `start` and `get` give the same frames by sequence number as before; a subscriber behind goes on at the oldest frame.
- [x] **Step 2:** Implement (Q2). The size is counted while encoding into a writer that only counts, outside the lock.
- [x] **Step 3:** Row in "Limits"; gates; commit.

**As built.** An allocation loses its job when its frame is built (`frames`), not only when it is encoded: a frame would else keep an old version of a large job that its size does not count. A frame that has no JSON, such as one with a time past the year 9999, is kept and counts as a full buffer: it pushes out those before it and leaves with the next one.

**Measured** (2026-12-28, release build, median of building and publishing the frames of one write, without subscribers, before and after): a job of 2.9 KB and its evaluation 0.3 and 2 µs; a job of 2 MB 0.3 and 470 µs; a plan with 1000 allocations of 3.3 KB each 0.6 and 3.3 ms, with 5000 of them 7.5 and 18 ms.

## Task 4: The work of an evaluation is bounded

**Files:** Modify `crates/ronin-scheduler/src/{constraint,feasible}.rs` and what carries the counter to them, `crates/ronin-server/src/scheduler.rs`, `docs/protocol/{scheduler,http-api}.md`.

**Interfaces:** Produces `SchedulerParams.max_steps: u64` and `Unsupported::TooMuchWork { limit: u64 }`; the processor fails such an evaluation through `SchedulerProcessor::fail`.

- [x] **Step 1: Measure** in a release build: 50 000 placements with ten constraints on 5000 nodes; a job with 5000 different patterns on 1000 nodes. Set the bound by Q3 and write both numbers here.

  Measured 2026-12-28 and 29, on one core of the development machine's Linux VM; before is without the three changes to the loops of the scheduler:

  | Input | Before | After | Steps |
  |---|---|---|---|
  | 50 000 placements, 5000 nodes, ten constraints on classes | 81 and 120 s | 0.6 s | 19 million |
  | the same with ten constraints on unique values | 81 s | 0.7 s | 26 million, 1/19 of the bound |
  | the same in a cluster that they fill | 86 s | 2.6 s | 90 million, 1/5.5 of the bound |
  | the same with ten short `regexp` constraints on unique values | | 4.1 s | 431 million |
  | 5000 patterns, 1000 nodes | 70 s | ends after 9.3 s | the bound |
  | 1000 groups that no node of 100 000 takes, with 5 allocations on each node that preemption looks at; the worst found | | ends after 51 s | the bound |
  | 50 000 allocations on one node, all replaced | | ends after 14 s | the bound |
  | 10 000 placements with a `spread` over 100 000 nodes | | 39 s | 442 million |

- [x] **Step 2: Failing tests** with a small bound: an evaluation over it fails with the text of Q3, writes no plan, is not delivered again, and creates no blocked evaluation; the same input gives the same number of steps twice; patterns that come from node attributes count too; `plan` answers 400 with the text.
- [x] **Step 3:** Implement. The scheduler corpus stays as it is.
- [x] **Step 4:** Documents, gates, commit.

**As built.** What a job's allocations count for is read again for each placement when it has a `spread` or a `distinct_*` constraint, so more than some 10 000 new allocations of such a job are over the bound. Keeping the counts from one placement to the next would lift that.

The review found loops without a count or with one too low: the allocations read for `distinct_*` in a `system` job, the parse of long `version` requirements, datacenter patterns, and the walk over the nodes for a stop. A pass over all loops after it found more: canaries, whose number nothing limits, ports and devices that the allocations of a node hold, the diff of a plan, and a comparison of the whole job for each group, which is now made once for each old job. The second review found charges that did not follow the work: datacenter patterns for each group and node, though one match for each datacenter is enough, and the names of groups, which each allocation was compared with. Now a datacenter is matched once, allocations are sorted by the name of their group, a placement counts its own group only, and drivers, volumes and patterns count as they are tried. All weights were measured again with nodes and allocations that no cache holds, which takes two to three times as long.

## Task 5: Nomad's framing, and a dev agent that listens

**Files:** Modify `crates/ronin-rpc/src/lib.rs`, `crates/ronin/src/{rpc,agent}.rs`, `crates/ronin-server/src/raft/listener.rs`, `docs/protocol/{rpc,cli}.md`. Test: `crates/ronin/tests/node_rpc.rs` (new).

**Interfaces:** Produces `pub const STREAM_BYTE: u8 = 0x01;` in `ronin-rpc`, used by `pool_config` and the session; `Status.Ping` in `Methods::call_charged`; a client helper in `node_rpc.rs` that later tasks call: `async fn call<Req, Rep>(&self, method: &str, req: &Req) -> Result<Rep, String>`.

- [x] **Step 1: Failing tests.** The recorded bytes of the first stream of `000.c2s` (preamble, yamux, `0x01`, `Status.Ping`) get an answer that decodes as the recorded one does; a stream without the byte is closed without an answer; a dev agent listens on its RPC port on 127.0.0.1, and `MSG_NO_RPC` is gone; two ronin servers forward and elect as before.
- [x] **Step 2:** Implement (Q4). A dev agent serves the session, but takes no Raft connection.
- [x] **Step 3:** `rpc.md` §1 "Upgrades" and `cli.md`; five cluster runs; gates; commit.

**As built.** A stream without the byte is closed, and the server says so once for each peer IP. Servers from before this and after it elect and replicate together, but forward nothing to each other, so a group is restarted as a whole. The RPC port of a dev agent has the IP of its HTTP API.

## Task 6: `Node.Register`

**Files:** Create `crates/ronin-server/src/nodes.rs` (merge, class, limits), `crates/ronin/src/node_rpc.rs` (the handlers). Modify `crates/ronin-server/src/{commit,events}.rs`, `raft/entry.rs`, `crates/ronin-http/src/nodes.rs`, `docs/protocol/{rpc,http-api}.md`.

**Interfaces:**
- Consumes `NodeRegisterRequest`, `NodeUpdateResponse`, `NodeServerInfo` from `ronin-structs`.
- Produces `pub fn merge(stored: Option<&Node>, sent: Node) -> Result<Node, NodeRefused>`, `pub fn computed_class(node: &Node) -> String`, and a new log entry `Write::RegisterNode { node, evals }`; `Write::UpsertNode` stays readable for old logs. `evals` stays empty here; Task 7 fills it.

- [x] **Step 1: Failing tests** for `merge` and `computed_class`: each field of Q5 kept; a wrong secret refused; the class stays the same when only a `unique.` attribute, the status or the order of a map changes, and differs for another driver or datacenter.
- [x] **Step 2: Failing tests over RPC:** the recorded registration is answered with `HeartbeatTTL` in 10 s to 20 s, the servers and the index; `GET /v1/node/:id` shows the node with `SecretID` empty, and so do the Node events; a drained node that registers again is still drained and ineligible; a follower passes the call on; without a leader the error is `No cluster leader`; Q8's limits are refused, and the server goes on.
- [x] **Step 3:** An unchanged registration of a node that is not `down` writes nothing and only renews the heartbeat.
- [x] **Step 4:** Implement, documents, five cluster runs, gates, commit.

**As built.** The entry carries no evaluations: `Write::RegisterNode` got a `seed` in Task 7 and lost `evals`. It also says whether the node may create its pool. `merge` runs twice, before the write and at the apply. A follower passes the call on as `Ronin.Node`, one method for all node methods. A node may be 100 levels deep, as a job; a deeper one is refused, since a log entry that nobody can read again halts every server. The tests of `merge`, `computed_class` and the calls were written with the code, not before it; those of the secret came first.

## Task 7: `Node.UpdateStatus`, heartbeats and their evaluations

**Files:** Modify `crates/ronin/src/node_rpc.rs`, `crates/ronin-server/src/{commit,nodes,leader,heartbeat}.rs`, `raft/entry.rs`, `crates/ronin-http/src/nodes.rs` (`evaluate_jobs_on` moves to `ronin-server`), `docs/protocol/rpc.md`.

**Interfaces:** Produces `pub fn evals_for_node(state: &State, node_id: &str, ids: &dyn IdGen) -> Vec<Evaluation>`, used by HTTP, the RPC handlers and the expiry; `Write::NodeStatus { node_id, status, updated_at, evals }`; `Write::Expired` gains its evaluations.

- [x] **Step 1: Failing tests.** A heartbeat with the status that the node has writes nothing and answers a TTL. `initializing` to `ready` writes the status and evaluations for the system jobs of its pool and datacenter. A node that misses its heartbeats goes `down`, and in the same entry each job with an allocation on it gets one evaluation, which replaces the allocations elsewhere. With `disconnect.lost_after` it is `disconnected` first. Flapping ten times leaves at most two open evaluations for each job and node.
- [x] **Step 2: Failing cluster test.** Three servers, a client that heartbeats through a follower; the leader stops; the node is `ready` throughout.
- [x] **Step 3:** Implement. An evaluation that the entry would double is left out at the apply, from the state alone.
- [x] **Step 4:** Documents, five cluster runs, gates, commit.

**As built.**
- *A seed instead of evaluations.* The entries are `Write::NodeStatus { node_id, secret, status, seed }` and `Write::NodesExpired { expired, seed }`, at most 500 nodes each. The evaluations are made at the apply from the state and the seed: the state can change between the leader's look and the apply, and the evaluations of many nodes would not fit in an entry. `Write::Expired` stays as it was, for old logs.
- *Two open evaluations* for a job and node, not one ("Review Focus").
- *A leader that has lost its majority* marks no node `down` and lets no lock of a variable lapse. When it has it back, all times start over.
- *Matching datacenters* at the apply has a limit in bytes of its own, not in the scheduler's steps, whose weights are tuned: the same entry must mean the same in every build.
- *A gap:* a node that is made eligible again gets no evaluation for the system jobs that it could take (`rpc.md` §4). The reference is recorded in M2, and it is built in M3.
- Only some of the tests were seen failing before the code; the others were written after it.

## Task 8: `Node.GetClientAllocs`, and a real client

**Files:** Modify `crates/ronin/src/node_rpc.rs`, `devenv/scripts/client-interop.sh`, `docs/protocol/rpc.md`, `README.md`. Create `fixtures/wire/rpc/nomad-2.0.7/client-on-ronin.json`.

- [x] **Step 1: Failing tests.** The answer has `Allocs` as allocation ID to `AllocModifyIndex` and an empty `MigrateTokens`, as recorded; a blocking call returns when an allocation of this node is written, and not for another node's; it ends at Q9's time with the same index; a caller that goes away frees its stream at once; a wrong secret and an unknown node give the same error; a stale read is answered by a follower.
- [x] **Step 2:** Implement.
- [x] **Step 3: The real client.** `client-interop.sh` with ronin as the server and the 2.0.7 client, in the isolation of Task 1: `ready` within 30 s and for 5 minutes; stopped, it is `down` after TTL and grace; started again, `ready`; drained and restarted, still drained; with three ronin servers and the leader stopped, it stays `ready`. The script exits non-zero if one of them fails.
- [x] **Step 4:** `README.md`: Go clients can register, run nothing yet, and belong on test networks only. Gates, commit.

**As built.**
- *A follower waits on its own state,* also for a read that may not be stale, and never at the leader. It asks the leader only what is answered at once: for the answer to such a read, and about a node that it lacks. It asks from its own index if that is higher than the client's. So waiting reads take no stream between servers and hold no request.
- *A leader that is behind that index* has no answer: the client gets `No cluster leader` and asks again.
- *A client with an allocation* asks again without a pause, 140 to 370 rounds a minute, because it cannot fetch it before M3.
- There is no limit of its own for the waiting reads of a node; that is for M3.

## Done when

- All tasks and the final review are clean, and ci is green; the nightly mutation run ends within its limit.
- `client-interop.sh` passes with one and with three ronin servers.
- No `SecretID` appears in any answer or event: a test searches the bodies of all node, event and snapshot-free routes for the secret of a registered node.
- A job of 2 MB with `Count` 20 raises a server by less than 1 GiB, and no evaluation holds a worker for more than 60 s, both measured here.
- `rpc.md` §4 names each method served, with what is recorded and what is provisional; "Limits" has the new rows.
