# Request limits (L1) Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Status:** Tasks 1 and 6 done 2026-12-26, Tasks 2 to 5 2026-12-27; Task 6 came before Task 2. **Complete 2026-12-28:** final review clean after one fix wave, ci green on 8cb5821. Still to be seen: that the nightly mutation run fits in its 4 hours again. It follows R2f (`2026-12-26-raft-hardening.md`) and comes before the HCL2 jobspec.

**Measured** (Task 1, 2026-12-26, tree of b812903, release build, one dev agent in a container with 4 GiB and no swap, a fresh agent for each series or request; `MEMORY=4g ./dev devenv/scripts/limits-measure.sh`). MB are 10^6 bytes of resident size: before the request, and the kernel's high-water mark during it (`VmHWM`, reset before each request). An idle agent takes 15 MB. No run was killed by its limit.

| | Request | Sent | Before | Peak | Time |
|---|---|---|---|---|---|
| (a) | restore, one job with 100 000 empty tasks | 605 B | 15 | 88 | 0.03 s |
| (a) | the same with 1 000 000 | 1.5 KB | 16 | 722 | 0.2 s |
| (b) | `validate`, `Update` of 10 KB, 1000 groups | 13 KB | 15 | 31 | 0.01 s |
| (b) | the same with 10 000 groups | 40 KB | 15 | 170 | 0.1 s |
| (c) | `plan`, group name of 10 KB, `Count` 1000 | 10 KB | 15 | 41 | 0.04 s |
| (c) | the same, `Count` 2000 | 10 KB | 15 | 66 | 0.08 s |
| (c) | the same, `Count` 4000 | 10 KB | 15 | 114 | 0.13 s |
| (c) | `plan`, group name of 16 bytes, `Count` 12 500, 25 000 | 166 B | 15 | 19, 22 | 1.1 s, 5.4 s |
| (c) | the same, `Count` 50 000 | 166 B | 15 | 27 | 27 s |
| (c) | `plan`, group name of 1024 bytes, `Count` 50 000 | 1.2 KB | 16 | 179 | 30 s |
| | `validate`, 1000 groups of 10 tasks, each `{}` | 42 KB | 15 | 71 | 0.07 s |
| | `validate`, 600 000 tasks, each `{}` | 1.8 MB | 15 | 3113 | 2.2 s |
| (e) | restore, 10 000 jobs with 3 allocations each, `state.bin` of 286 MB | 2.6 MB | 15 | 932, then 647 at rest | 0.7 s |
| (e) | the same again, over that state | 2.6 MB | 648 | 1563 | 0.8 s |
| (f) | one save of that state | | 647 | 936 | 1.0 s |
| | `GET /v1/jobs` of that state, an answer of 5.8 MB | | 1278 | 1369 | 0.1 s |
| | `GET /v1/allocations` of that state, an answer of 117 MB | | 1296 | 2536, then 2420 at rest | 0.8 s |

| (d) Object | In `state.bin` | In memory after a restore | In all, for each write, on the agent that took the writes |
|---|---|---|---|
| a task with a name and a driver (one record) | 662 B | 1.3 KB | |
| an empty task of (a) | 1 B | 0.7 KB | |
| a group of one such task (one record) | 1.5 KB | 2.5 KB | |
| an `evaluate` of a job of 1000 groups, all its evaluations | 703 KB | 1.8 MB | 3.9 MB |
| a dispatched child of a parent of 1000 tasks (662 KB encoded), two records | 1.3 MB | 2.7 MB | 1.4 MB |

**After Task 6** (2026-12-26, the same script and container):

| | Request | Sent | Before | Peak | Time |
|---|---|---|---|---|---|
| (a) | restore, one job with 100 000 empty tasks | 605 B | 16 | 88 | 0.03 s |
| (a) | the same with 300 000 | 795 B | 16 | 229 | 0.11 s |
| (a) | the same with 1 000 000: refused | 1.5 KB | 15 | 285, then 17 at rest | 0.13 s |
| (e) | restore, 10 000 jobs with 3 allocations each, `state.bin` of 286 MB | 2.6 MB | 15 | 932, then 647 at rest | 0.75 s |
| (e) | the same again, over that state | 2.6 MB | 648 | 1563 | 0.8 s |

In a container of 1 GiB the first restore of (e) passes (peak 931) and the second kills the agent. Task 1 had the first one killed there too, but the script held the save beside the agent; it lets it go now.

**After Task 2** (2026-12-27, the same script and container; cases (b) and (c)):

| | Request | Sent | Before | Peak | Time |
|---|---|---|---|---|---|
| (b) | `validate`, `Update` of 10 KB, 1000 groups | 13 KB | 15 | 31 | 0.01 s |
| (b) | the same with 3000 and 10 000 groups: refused | 40 KB | 15 | 16 | 0.00 s |
| (c) | `plan`, group name of 10 KB, any `Count`: refused | 10 KB | 15 | 16 | 0.00 s |
| (c) | `plan`, group name of 16 bytes, `Count` 12 500, 25 000 | 166 B | 15 | 19, 22 | 0.01 s, 0.02 s |
| (c) | the same, `Count` 50 000 | 166 B | 15 | 28 | 0.03 s |
| (c) | `plan`, group name of 1024 bytes, `Count` 50 000 | 1.2 KB | 15 | 179 | 0.11 s |

Lists at the limit of 100 000 objects in a job, one group and one task among them (case `lists`; each block one agent; no node):

| Request | Sent | Before | Peak | Time |
|---|---|---|---|---|
| `validate`, `Services` of `{}` | 300 KB | 17 | 82 | 0.03 s |
| `plan` with `Diff` of the same, an answer of 15 MB | 300 KB | 16 | 574 | 0.63 s |
| `validate`, `Constraints` of `{}` | 300 KB | 17 | 31 | 0.01 s |
| `plan` with `Diff` of the same, an answer of 7 MB | 300 KB | 17 | 143 | 0.14 s |
| register `Constraints` of `{}` | 300 KB | 16 | 52 | 0.03 s |
| `plan` with `Diff` of the same job again | 300 KB | 63 | 237 | 0.21 s |
| register the same job again | 300 KB | 237 | 399 | 0.16 s |
| register different `Constraints` | 1.8 MB | 16 | 173 | 0.13 s |
| `plan` with `Diff` of others, an answer of 28 MB | 1.8 MB | 193 | 694 | 0.64 s |
| register those others | 1.8 MB | 674 | 1045 | 0.35 s |

A `Config` of 250 000 objects `{"a":0}` in one task (Task 3, 2026-12-27, the same script and container; case `config`; each row a fresh agent):

| Request | Sent | Before | Peak | Time |
|---|---|---|---|---|
| `validate` | 2.0 MB | 16 | 379 | 0.19 s |
| `plan` | 2.0 MB | 16 | 400 | 0.22 s |
| register | 2.0 MB | 17 | 379, then 428 a second later | 0.24 s |

Lists of the state of (e), before and after Task 4 (2026-12-27, the same container; each row a fresh agent that restored it once, at 647 MB; the peak is what came on top):

| Request | Answered | On top before | On top after | Time before, after |
|---|---|---|---|---|
| `GET /v1/jobs` | 5.8 MB | 84 | 7 | 0.10 s, 0.06 s |
| `GET /v1/evaluations` | 6.3 MB | 81 | 7 | 0.08 s, 0.06 s |
| `GET /v1/allocations` | 117 MB | 1262, then 1146 at rest | 120, then 3 at rest | 0.8 s, 0.4 s |
| the same with a filter that all match | 117 MB | 2641 | 120 | 2.0 s, 1.0 s |
| the same filter with `per_page=10` | 39 KB | 2525 | 3 | 1.4 s, 0.02 s |
| `GET /v1/allocations` with gzip | 0.9 MB | 1263 | 120 | 0.9 s, 0.5 s |
| fuzzy search over a job of 8000 tasks and an ID of 1 KB | 215 KB | 23 | 0 | 0.03 s, 0.02 s |

So a list takes 1.0 to 1.2 times its answer, uncompressed also when it is sent compressed.

**The final tree** (after Task 5, 2026-12-27, the same script and container, all cases on the tree of 0bd723b; `lists`, `config`, `full-body` and `versions` three times each after the last change to the diffs, the highest of them). "On top" is the peak less what the agent had before. 1 GiB is 1074 MB. The last column says whether a request of 2 MB stays under it:

| Case | Heaviest request | Sent | On top | 2 MB under 1 GiB? |
|---|---|---|---|---|
| (a) `empty-tasks` | restore, 1 000 000 empty tasks: refused | 1.5 KB | 270 | a restore: excepted |
| (b) `validate-update` | `validate`, `Update` of 10 KB, 1000 groups; more groups are refused | 13 KB | 16 | yes: at most 16 MiB of copies |
| (c) `plan-count` | `plan`, group name of 1024 bytes, `Count` 50 000 | 1.2 KB | 164 | yes: both at their limit |
| `defaults` | `validate`, 1000 groups of 10 tasks, each `{}`; 600 000 tasks (1.8 MB) are refused with 22 on top | 42 KB | 56 | yes: the tasks are at their limit |
| (d) `object-sizes` | restore of 100 jobs of 1000 groups | 2.8 MB | 805 | a restore: excepted |
| (d) `children` | restore of 200 children | 2.4 MB | 799 | a restore: excepted |
| (e) `honest-save` | restore over that state | 2.6 MB | 915 | a restore: excepted |
| (f) `honest-save` | one save; the list of 30 000 allocations | | 288; 119 | no body: it follows the size of the state |
| `lists` | `plan` with `Diff`, `Services` of `{}`; register others, 1.8 MB | 300 KB | 139; 192 | yes |
| `config` | register, a `Config` of 250 000 objects | 2.0 MB | 385 | yes |
| `full-body` | `validate`; `plan`, 99 997 empty checks and a `Config` of 223 000 objects | 2.1 MB | 375; 376 | yes |
| | `plan` with `Diff` of the same, an answer of 88 MB in 1.5 s | 2.1 MB | 495 | yes |
| | `plan` with `Diff` against another stored job of 2.1 MB, in 5.2 s | 2.0 MB | 742 | yes |
| | `plan` with `Diff` of a list with a long name, just below the limit on a diff | 2.0 MB | 834 | yes: limited |
| | the same kind of plan, with chains of 85 objects in a list inside a list beside the long name; found in the review, the most of all | 2.07 MB | 1057 to 1076 | no: 2 MB over in one run of four |
| `versions` | the 6 versions of a job, each of 2 MB and unlike the one before; an answer of 139 MB | | 139 | yes |
| | the same with `diffs`: refused after 5.7 s | | 663 | yes: limited |
| | another pair (`fields`) with `diffs`: refused after 1.6 s | | 707 | yes: limited |
| | two to six versions with `diffs`, just below the limit | | 785 | yes: limited |
| `names` | register, a `Config` 90 levels deep against another one | 2.0 MB | 365 | yes |
| | register, 330 000 objects under a name of 1 MB | 2.0 MB | 179 | yes |

The older rows above stand, but for `plan` with `Diff`. Most cases send far less than 2 MB, so bodies of 2 MB were tried too, by hand but for `full-body`. That showed `plan` with `Diff` over 1 GiB on the tree of 0bd723b, up to 1.7 GB. The most on top, before and after the change (three runs after it, one to three before):

| `plan` with `Diff`, 2 MB | Before | After |
|---|---|---|
| `full-body`: empty checks and a `Config` | 1444 | 538 |
| checks with a name and a `Config` | 1145 | 485 |
| all limits of a job at once | 1091 | 397 |
| the checks and the `Config` against half of a job that differs | 1408 | 687 |
| the same against the largest job that can be registered: empty checks; checks with a name | 1749; 1566 | 834; 769 |
| a `Config` of small objects | 828 | 379 |

Where the 1444 were, live at the peak: the wire form of the job as a JSON tree 503, the diff 350, the texts by which it is sorted 107, the job 90, its copy with the next version 80, and some 275 that the parsed body had left to another thread's allocator. Now the wire form stays text and is parsed level by level, the copy does not live beside a diff, and body and plan share one thread. The answers are the same, byte for byte, in the eleven large diffs that were compared. So no limit on a diff is needed. A diff of two such jobs takes a quarter longer (4.7 s instead of 4.1 s, and 4.6 s instead of 3.8 s), one of a new job a little less than before. Up to half as many plans as there are cores run at once, each with that much. `a_plan_with_a_large_diff_keeps_its_memory` notices a later regression: a quarter of `full-body`, 120 MB of the 150 it may take, 355 before the change.

The versions of a job with their diffs broke the same limit, with a `GET` that sends nothing. Six versions are kept, so there are up to five diffs. The case `versions` reads them on an agent that has restored them: one that took the registrations has freed memory left to use again, which hides a part. On top:

| Read of 6 versions, 2 MB each | Answer | Before | After |
|---|---|---|---|
| without `diffs` | 139 MB | 486 | 139 |
| `diffs=true` | 762 MB | 3100 | 1051 |
| `diffs=true&diff_version=0` | 513 MB | 2142 | 804 |

Now the versions are read where they are, each diff is made while the answer is written and freed before the next, and a diff keeps its objects as their JSON, by which they are sorted anyway. As structs they were 420 MB for one such diff, and `diffs=true` stayed at 1376 MB. The texts lowered `plan` with `Diff` too, from 538 and 838 MB to the 495 and 742 above; the other rows of its table were not measured again. A plan with such a diff takes about a tenth longer, a registration against another stored job of 2 MB 2.2 s instead of 1.9 s. The answers are the same, byte for byte. The answer is charged to the budget of Q6, which does not count some 290 MB beside it, so a read with diffs takes the turn of a plan and answers as a plan does when it finds none. `the_versions_with_large_diffs_keep_their_memory` notices a regression: a tenth of the case, 66 MB of the 72 it may take, up to 196 before.

**A bound on a diff.** Another pair of versions still broke the limit: a `Config` with one list of 1 040 000 numbers, whose name changes each time (the pair `fields` of the case `versions`). The fields of one object stay structs until the object is written, 216 bytes each and more. And no search for the worst pair ends, since a diff repeats the name of a list for each of its items: a plan of 205 KB with a name of 5000 bytes took 3066 MB. So a diff counts what it takes while it is made. A read of versions has 768 MiB for its answer and the diff beside it, and a plan as much for its diff (`http-api.md`, "Limits"). On top, in MB, three runs each:

| Request, 2 MB each job | Without the bound (one run) | With it |
|---|---|---|
| 6 versions `checks` with `diffs` | 1044, an answer of 762 MB | 651, 651, 663: refused |
| the same with `diff_version=0` | 797, an answer of 513 MB | 655, 656, 672: refused |
| 6 versions `fields` with `diffs` | 1307, an answer of 792 MB | 706, 706, 706: refused |
| the same with `diff_version=0` | 995, an answer of 480 MB | 706, 706, 707: refused |
| 6 versions without `diffs`, `checks`; `fields` | 140; 20 | 140; 18 |
| `plan` with `Diff`, `checks`; `fields` | 619; 705 | 615; 722 |
| `plan` with `Diff`, `full-body`; against the other stored job | 494; 742 | 494; 730 |
| `plan` with `Diff`, 30 000 items with a name of 5000 bytes, 65 KB | 877 | 278: refused |
| the same with 100 000 items, 205 KB | 3066 | 283: refused |

What is counted for each field and each object: the struct with its texts, its JSON, and one copy of the JSON. The structs are free again when the copy is made, but the process does not get so many small pieces back; without them in the count, plans with names of some hundred to some thousand bytes took up to 1198 MB. Not counted is what follows the size of the two jobs: the body, their text and its parsed level. To find the worst, the length of the name was raised until the request was refused, for six kinds of plan and five of versions: 834 MB at most for a plan, 785 for a read. The review then found a plan that takes 1057 MB in three runs and 1076 in a fourth: what is not counted, the body and the parsed level, is largest for deep objects in a list inside a list. It is bounded by the body's 2 MB. A smaller limit would refuse plans of 2 MB that are answered now, so it stays.

**A registration makes no diff any more.** It made one while its entry was applied, only to see whether the job changed. Two registrations of 605 KB with such a long name killed a server with 4 GB, and the entry stays in the log. And each level of a job copied the text of all below it: 249 000 objects 90 levels deep took 9.6 s, a flat job 0.7 s. Now the first difference ends the comparison: 1.5 s and 0.3 s. Nor does it read a name once for each item under it any more. With a name of 1 MB the same 490 000 numbers again took 7.0 s, and 330 000 objects in their place 130 s; both take 0.2 s now. What remains is depth times size, with at most 100 levels: the 1.5 s. A plan decides its version the same way.

What the codec charges for the saves of Task 1 (kiyome-crates v0.16.0), and for shapes made in a test:

| Save | `state.bin` | Charged | Times |
|---|---|---|---|
| (d) 100 jobs, 1000 minimal groups of one task | 301 MB | 431 MB | 1.4 |
| (d) 100 jobs, one group of 1000 minimal tasks | 132 MB | 229 MB | 1.7 |
| (d) 200 children of a parent of 1000 tasks | 266 MB | 462 MB | 1.7 |
| (e) 10 000 jobs with 3 allocations each | 286 MB | 589 MB | 2.1 |
| (d) a job of 1000 groups evaluated 200 times | 141 MB | 597 MB | 4.2 |
| the 2.0.7 capture | 59 KB | 130 KB | 2.2 |
| jobs with 10, 100 or 1000 variables in `Env` and `Meta` | | | 3.1, 4.8, 5.1 |
| nothing but evaluations of one group, placed; not placed | | | 3.6; 7.2 to 11.3 |
| nothing but evaluations of 1000 groups with short names, not placed; placed | | | 5.2 to 5.9; 10.9 to 11.4 |

The objects of (d) are averages over 100 jobs of 1000 tasks or groups (`Count` 0), 200 evaluates and 200 dispatches, without a node. "In memory" is the growth at rest of a fresh agent that restored the save, so it may hold some freed memory too.

**Recorded** (`fixtures/api/scenarios/job-limits.toml`, 89 steps, twice with the same result), on a 2.0.7 server without a client:
- Since Task 2 the names of 4096 bytes, the 1001 groups and `scale-read` are in `job-limits-deviations.toml` (16 steps, not replayed), and `job-limits.toml` has the other 77. Both were recorded again, twice, with the same answers. The differences named below are gone but for `Events`.
- `job_max_count` is checked at register, `plan` and `validate` for `service`, `batch`, `sysbatch` and `system`, and at a scale for `service`, `batch` and `sysbatch`. The item is `total count was greater than configured job_max_count: 50001 > 50000`. Register and `plan` answer 500 with it in the usual frame, `validate` 200 with it in `Error` and `ValidationErrors`, a scale 500 with the bare text. A scale is checked before an active deployment blocks it (`scale-service-50001`).
- The documentation exempts `system` jobs; the recording does not. It makes no difference there: a `system` group with a count over 1 is refused at once, with `Job task group g has count 50000. Count cannot exceed 1 with system scheduler`. A scale of a `system` job, to 2 as to 50001, is the 400 `jobs of type "system" can only be scaled between 0 and 1`. ronin has neither check.
- The order of a job's items (the `order-…` steps): `Missing job ID` or `Invalid job type: "bad"`, a group's `ShutdownDelay must be a positive value`, the `system` count, `Task group g validation failed: …`, the priority, and the total count last. Not recorded: the ID beside the type, and `Missing job task groups` beside anything. ronin puts the group items first and `ShutdownDelay` last, and writes the type without quotes.
- Other differences the replay against ronin shows, which are no limits:
  - *`CreatedEvals` of a plan:* when a placement fails, the reference answers one evaluation, `blocked`, triggered by `queued-allocs`, with the description `created to place remaining allocations`; ronin answers `null`. Seven steps: `service-one-50000-plan`, `service-sum-50000-plan`, `batch-one-50000-plan`, `batch-sum-50000-plan`, `id-4096-plan`, `group-4096-plan`, `task-4096-plan`. For `sysbatch` both answer `null`.
  - *`Index` of a plan for a job that does not exist yet:* 0 on the reference, the state's index on ronin. `fixtures diff` does not report it.
  - *`Events` in `scale-read`:* ronin stores no scaling events and answers `null`. This stays a documented gap.
- IDs, group names and task names of 4096 bytes, 1001 groups (the plan too, by hand) and an `IdPrefixTemplate` of 1024 bytes are all accepted. No lower limit was found.
- By hand, from one address other than loopback: with 99 idle connections the next one is served; with 100 the next is answered as soon as it is open, without a request, and closed: `HTTP/1.1 429 Too Many Requests`, `Content-Type: text/plain`, `Content-Length: 81`, `Connection: close`, and the body `Your IP is issuing too many concurrent connections, please rate limit your calls` with a newline. The other 100 stay open.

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
- *Allocations that each own a copy of their job, streaming `state.bin` and `/v1/node/:id/allocations`:* no client can register a node before Phase 2. First task of Phase 2's plan. A decoded job of 2 MB takes about 60 MB, so one registration with a `Count` of 20 would leave more than 1 GiB in every server once nodes take it (read, not measured).
- *The event buffer:* it keeps 100 frames whatever their size, so replaced versions of large jobs live on in it (read, not measured). A bound in bytes belongs with the allocations above.
- *Entries over 16 MiB from drains and deployments, which halt the log:* need allocations; same plan.
- *A job with very many different `regexp` patterns:* it cannot fill the memory (100 compiled ones are kept), but each further one is compiled again for every node that a placement looks at, which can hold a scheduler worker for hours once there are nodes. A bound on the different patterns that one placement reads, and a budget for those from node attributes; same plan.
- *The total size of the state:* it grows with what clients send, one to one. That needs ACLs or quotas, not limits.

## Decisions (provisional)

- **Q1. `job_max_count`** (server block, int, default 50000, 0 for none): the sum of the counts of a job's groups. Checked at register, `plan`, `validate` and scale, for every job type, with the recorded texts, statuses and order; a scale of a `system` job has a rule of its own. Two scales at once may pass it together: the check reads the state before the write.
  - *After Task 1:* the value stands. Changed: `system` is not exempt, and ronin gets the recorded `Count cannot exceed 1 with system scheduler`, and the 400 for a scale of such a job; `plan` and `validate` are recorded, so no deviation. A count within the limit takes 27 s to plan today, from the search in `Indexes::claim`: Task 2, Step 4 is needed for the limit to help.
  - *After Task 2:* stands. The scale of a job that is over the limit already is refused only when it raises its group's count. `Api::job_max_count` and `AgentArgs::job_max_count` carry the value, but nothing reads a configuration file yet (`-config` is refused), so no operator can set it.
- **Q2. The shape of a job**, checked on the submitted JSON before any default is filled, in `submitted_job`, so for register, plan and validate: at most 1000 groups; at most 10 000 tasks over all groups; at most 1024 bytes for the job's ID, name and namespace and for a group's and a task's name; at most 16 MiB of copies (size of the job's `Update` × groups, plus size of each group's `RestartPolicy` × its tasks). At most 100 different `regexp` patterns in a job, since the scheduler keeps each compiled, up to 10 MiB, for as long as it evaluates the job. `id_prefix_template` of a dispatch: 1024 bytes. A recorded limit of the reference that is lower wins.
  - *After Task 1:* all values stand, and all are deviations: the reference accepts 4096 bytes for a job's ID and a group's and a task's name (the job's name was as long as its ID), 1001 groups and a prefix of 1024 bytes. The namespace is another matter: the reference limits a namespace's name to 128 characters (`namespaces` recording), so no longer one can exist. At one limit at a time (all of them together were not measured) a request costs about 55 MB (10 000 tasks), 25 MB (16 MiB of copies, 1.6 times their size) or 165 MB (`Count` 50 000 with a name of 1024 bytes). Not bounded by them: repeated evaluates of a job of 1000 groups, 3.9 MB each on the agent that took them. Of that 1.8 MB is there after a restore; what holds the rest, and whether GC frees it, was not measured.
  - *After Task 2:* the values stand. The names and the patterns are checked on the decoded job (`check_job`), not on the JSON: by then its size is bounded, and it needs no second reading of every type. The 16 MiB count what a copy takes in memory, not the length of its JSON: a list of `{"a":0}` takes about 90 times its text. An array where a job, a group or a task belongs is a 400 too, since the decoder takes its items for the fields in their order. *After its review:* there is no limit on the patterns of a job any more; the scheduler keeps at most 100 compiled ones instead, which also covers patterns that come from node attributes, and compiles any further one at each use. The type of a job has the 1024 bytes too, since its error repeats it. New: at most 100 000 objects in the lists of a job, groups and tasks included, without what is in a task's `Config`. A registration makes the diff with the stored job while its entry is applied, so the diff no longer costs the square of a list's length, for a job over the limits in the log neither. A body can have 2 MiB. That body limit was there before; with it the honest job of the Review Focus can have no 10 KB of configuration in each of its 5000 tasks: that is a 413, before this task too. The test has 200 bytes in each.
- **Q3. Answers of Q2:** 400 with a plain text that names the limit and the value, for example `job has 1001 task groups, more than the 1000 this server accepts`.
  - *After Task 1:* stands, for the limits of Q2 only. Q1 has the recorded answers.
- **Q4. Plans take turns**, half the cores at once like filters, with a wait of 10 s, then 503.
  - *After Task 1:* stands, once Step 4 of Task 2 is done: with plans of 27 s a wait of 10 s would refuse honest ones.
- **Q5. A parent's children:** the encoded size of the parent × its children that are not dead stays within 256 MiB. A dispatch over it is refused (429); a periodic launch over it is skipped with one line on stderr per parent until a launch succeeds again; a forced one is refused. A count alone would hit honest queues: a job of 2 KB may have 130 000 children, one of 1 MB may have 256.
  - *After Task 1:* changed from 1 GiB. A child is stored twice, as a job and as a version, and takes twice its encoded size in memory: four times the parent's after a restart from a snapshot. 1 GiB would be 4 GiB in memory and 2 GiB of `state.bin`; 256 MiB is 1 GiB and 512 MiB. It holds for each parent, not for all together.
  - *After Task 3:* the value stands. The first child always has room. The children are those the parent's summary counts, since counting 130 000 of them takes about 20 ms, and those on their way: the leader's launches and the dispatches it has taken. So many at once do not pass the budget together; only after a change of leader can as many more pass as the old leader had on its way.
- **Q6. Answers:** 1 GiB for all HTTP answers held at once. A read without room gets 503; the answer of a write goes out uncharged, as on the RPC side; an answer larger than the whole budget passes when nothing else is held. What counts is what is held: a gzip answer holds its uncompressed size until it is sent (Task 4). A connection on which nothing could be written for 30 s is closed. At most 100 connections per client address (`limits.http_max_conns_per_client`, documented, 0 for none), loopback included. One snapshot save is built at a time.
  - *After Task 1:* the values stand; the answer to connection 101 is recorded above. Whether the reference counts loopback was not tried. A save took 1.0 times its `state.bin` on top (an archive that compresses badly adds its own size), so one at a time is right. **Open:** the budget counts the bytes of an answer, but building a list takes 10 to 16 times that, and glibc keeps the memory for each of its arenas: 25 lists of 35 MB one after the other left an agent at 1237 MB instead of 207 MB, and at 549 MB with `MALLOC_ARENA_MAX=1`. Task 4 or 5 has to say what bounds it.
  - *After Task 4:* a list takes 1.0 to 1.2 times its answer and gives it back, so the bytes of the answer are the right thing to count. For a compressed answer that is its size before the compression (117 MB for 0.9 MB sent), which Task 5 has to charge until it is compressed.
  - *After Task 5:* the values stand. An answer is charged while it is written, so one without room is given up before it is complete, and at most as many are built at once as there are cores (with a filter: half of them). `plan`, `validate` and search count as reads. A `pretty` answer whose formatted text has no room is sent as it is. A forwarded answer counts on each server for what it holds there; a read without room in the leader's budget for replies is a 503 too. The error text of a refused write does not count; it has under 7 MB. Measured over loopback: a client that reads 128 KiB in each 30 s (4.4 KB/s) keeps its connection, one that reads 64 KiB does not; without the last try past tokio it had to read 1 MiB. The diff of a plan is built before its answer is charged, and takes up to some 6 times the answer ("The final tree"); those of a job's versions are built one at a time while theirs is charged. `AgentArgs::http_max_conns_per_client` carries the limit of the connections, but no operator can set it yet, as with `job_max_count`.
- **Q7. The own snapshot has no limit when it is read:** a server that wrote it can read it. An archive that a client uploads keeps `Limits::DEFAULT`.
  - *After Task 1:* stands; nothing measured speaks against it.
  - *After Task 6:* wider. No limit holds either for a leader's snapshot, for an archive taken from another server, nor for one read again for its entry: a client's archive is checked by the server it is sent to, and by the leader if that is another one, before anything is proposed. That covers all limits, not only the new one: a state of many small records could be written as a snapshot and not be read again, since it had more than one record for each 16 bytes. A leader's snapshot is no longer capped as it arrives, but a part that begins behind the end is refused, so it takes no more memory than was sent.
- **Q8. The restore's budget in bytes** (what kiyome-codec charges; the heap may be twice that) is the larger of 256 MiB and 24 times `state.bin` (before Task 6: eight times), provided the measurement of an honest save (Task 1) stays below half of it; else the factor is raised to twice the measured one.
  - *After Task 1:* stands. The worst honest ratio at rest is 2.6 times `state.bin`, for the state heavy in evaluations; the save of 10 000 jobs takes 2.2 times, and 3.2 times at the peak with `state.bin` itself. The codec charges no more than the heap, so at most about 2.6 times, below half of eight. It was not measured with the codec, whose version is not pinned yet. The 1 000 000 empty tasks take 707 MB, so at least 353 MB are charged and 256 MiB refuses them.
  - *After Task 6:* changed from eight times to 24. The codec charges more than the heap takes where a type has many small maps (an entry twice, the first one of a map six times): 4.2 times `state.bin` for the state heavy in evaluations, and up to 11.4 times for a state of nothing but evaluations. Eight times would refuse such a save; 24 is a little over twice the worst one. It costs a larger product for a crafted archive with a large `state.bin`: up to 48 times it on the heap instead of 16. Small archives stay at 256 MiB.

## Review Focus

- An honest large job (100 groups of 50 tasks, 10 KB of driver configuration each) registers, plans and scales as before. (Task 2)
- `null`, a number or a string where the check expects a list or an object must give the answer of today, not a new one. (Task 2)
- A job registered before the limits, over them, still runs, stops, reverts and restores. (Tasks 2, 3)
- An event stream and a blocking query live longer than 30 s without a byte written: neither may be closed for it. (Task 5)
- A page of a filtered list, reversed and with a token, is the same as before. (Task 4)

## Task 1: What it costs, and what the reference does

**Files:** Create `fixtures/api/scenarios/job-limits.toml` and its recording; `devenv/scripts/limits-measure.sh`. Modify this plan (a table under Status).

- [x] **Step 1: Record** on the 2.0.7 reference, isolated as for `filter-regexes` (internal network, egress probe, `down_all`), without a client: register, `plan` and `validate` with `Count` 50000 and 50001 in one group and as a sum of two; the same for `system`, `sysbatch` and `batch`; a scale to 50001 and one that lifts the sum over it; a job ID, a group name and a task name of 128, 1024 and 4096 bytes; a job with 1001 groups (small ones, for the shape of the answer); a dispatch with an `id_prefix_template` of 1024 bytes; 101 idle connections from one address and a request on the 102nd (by hand, in the notes, no scenario).
- [x] **Step 2: Measure** ronin in a container with 4 GiB (`--memory`), one agent, resident size before and at the peak: (a) an archive with 100 000, then 1 000 000 empty tasks in one job; (b) `validate` with a 10 KB `Update` and 1000, 10 000 groups; (c) `plan` with a group name of 10 KB and `Count` 1000, 2000, 4000, also the time; (d) a minimal task, a minimal group and an evaluation of 1000 groups, in memory and encoded; (e) a save of 10 000 jobs with 3 allocations each, restored: peak against the size of `state.bin`; (f) one snapshot save of that state.
- [x] **Step 3:** Write the numbers into the table, and say for each value in Q1 to Q8 whether it stands. Change it here if not.
- [x] **Step 4:** `./dev cargo xtask schema-check`, typos, commit.

## Task 2: Limits on a job (findings 2, 3, 4, 8, 9)

**Files:** Create `crates/ronin-jobspec/src/limits.rs`. Modify `ronin-jobspec/src/{lib,validate}.rs`, `ronin-http/src/{jobs,job_routes,writes}.rs`, `ronin-scheduler/src/names.rs`, `ronin/src/agent.rs` (configuration), `docs/protocol/http-api.md`. Test: `ronin-jobspec/tests/limits.rs`, `ronin-http/tests/job_limits.rs`, `ronin/tests/agent.rs`.

**Interfaces:**
- Produces: `ronin_jobspec::limits::check_shape(raw: &Value) -> Result<(), String>` (Q2, the text of Q3); `ronin_jobspec::limits::check_count(job: &Job, max: u64) -> Option<Problem>`; `Api::job_max_count: u64`; `ronin_jobspec::limits::MAX_NAME: usize = 1024` (Task 3 uses it).

- [x] **Step 0: What R2f's final review left**, a commit of its own (`crates/ronin/src/agent.rs`, `docs/protocol/rpc.md`), test first where it can be tested:
  - the 3 s for requests in flight start before Raft's shutdown, which can wait for a snapshot that is being installed;
  - a halt during an ordinary stop is noticed: the reason is printed, the drain is cut as after any halt, and the exit code is not 0;
  - the first `SIGTERM` after a halt ends the process;
  - a halted server that does not lead leaves gossip before its Raft ends, so that a group of two can remove it and go on alone; if that costs more than a few lines, one sentence in `rpc.md` says that the group then waits for it as after a crash.
- [x] **Step 1: Failing tests.** In `limits.rs`: for each limit of Q2 the value itself passes and one more fails with its text; an `Update` of 160 KB with 1000 groups fails before anything is copied, one of 1 KB passes; `null` and wrong types pass (the decoder refuses them as today). In `job_limits.rs`: register, plan and validate each refuse 1001 groups with 400; the recorded steps of `job-limits` compare equal; a scale over the sum is refused with the recorded answer and writes nothing; a `system` group with a count over 1 is refused with the recorded text, and so is a scale of a `system` job over 1; the job's items have the recorded order, and the type its quotes; with `job_max_count` 0 any count passes. `job-limits` joins the default scenarios of `compat-api.sh`, without the steps that Q2 refuses (names of 4096 bytes, 1001 groups) and without `scale-read`, for which ronin has no answer because it stores no scaling events: these move to a scenario of their own that is not replayed, since `compat-api.sh` compares whole scenarios. Split the recording or record both again, isolated as in Task 1. `existing_validation_texts_keep_their_place` (`ronin-http/tests/job_writes.rs`) reads its refusals again. In `agent.rs`: `server { job_max_count = 10 }` refuses a job of 11.
- [x] **Step 2:** Run them, see them fail.
- [x] **Step 3:** Implement. `check_shape` runs in `submitted_job` before `canonicalize`, `check_count` beside `validate` and in `scale` over the state's job with the new count, saturating. Also:
  - the item for a `system` group with a count over 1, and the 400 for a scale of a `system` job over 1, which comes before the total count (50001 gives the 400 too);
  - the recorded order of a job's items: ID or type, `ShutdownDelay`, `system` count, the group items, priority, total count. The order across several groups (all delays first, or group by group) is not recorded: ronin's choice is provisional, and the comment says so;
  - the quotes around the type: `INVALID_TYPE` in `ronin-jobspec/src/validate.rs` and `ronin-http/src/response.rs`, and the tests that hold the text without them.
- [x] **Step 4:** `Indexes::claim` goes on from the last index it gave instead of from 0. Test: claims fill gaps in ascending order (`{0, 2}` in use gives 1, 3, 4), and 50 000 claims end within a second.
- [x] **Step 5:** `plan` takes a turn (Q4). Test: with all turns held, a plan answers 503 after the wait (paused clock), and other routes answer meanwhile.
- [x] **Step 5a: `CreatedEvals` of a plan**, a commit of its own (`ronin-server` and `ronin-http`, where the plan's answer is made). Failing test first: `service-one-50000-plan`, `service-sum-50000-plan`, `batch-one-50000-plan` and `batch-sum-50000-plan` compare equal, with the `blocked` evaluation (Q2 refuses the other three named under "Recorded"); `cli-job-plan`, fifth step, has one for an existing job with a node, with `ClassEligibility` and `JobModifyIndex`; the `sysbatch` plans stay `null`; a plan that places everything answers as before. The `Index` of a plan is the stored job's `JobModifyIndex`, 0 without one, in every recorded plan; ronin answers the state's index (`ronin-server/src/job_plan.rs`, and a test there that holds it: both change). Check in `cli-job-writes` whether the header `X-Nomad-Index` goes with it. `fixtures diff` does not compare the index: test it by hand.
- [x] **Step 6:** Tests pass; "Limits" section; gates; commit.

## Task 3: Children of a parent (findings 6, 7)

**Files:** Modify `ronin-server/src/{dispatch,periodic}.rs`, `ronin-http/src/job_routes.rs`, `docs/protocol/http-api.md`. Test: `ronin-server/tests/`, `ronin-http/tests/` beside the present dispatch and periodic tests.

**Interfaces:**
- Consumes: `limits::MAX_NAME`; `State::children(ns, id)`.
- Produces: `ronin_server::dispatch::room_for_child(state: &State, parent: &Job, on_the_way: u64) -> Result<(), ChildrenFull>`, used by dispatch, launch and force.

- [x] **Step 0: What Task 2's review left**, a commit of its own:
  - `http-api.md`, "Limits", and the comment in `ronin-scheduler/src/constraint.rs`: the 100 compiled patterns hold for each matcher, and a placement has two, so it can hold 2 GiB;
  - `http-api.md`, "What stays unlimited": a list or a `Config` of small objects takes about 90 times its text. A case with 2 MB of `Config` in `limits-measure.sh` and in the table;
  - `a_halted_follower_that_comes_to_lead_gives_way` (`ronin/tests/cluster_ops.rs`) also requires that the transfer was answered with 200 and that the blocking query is still open when Raft has ended.
- [x] **Step 1: Failing tests**, with the budget as a parameter of an inner function so that no test needs 256 MiB: the child that fills the budget passes, the next is refused; a dead child does not count; a repeated idempotency token still answers its earlier child when the budget is full; a periodic launch over it is skipped, said once, and launched again after a child died; a force over it is refused; a prefix over `MAX_NAME` is a 400.
- [x] **Step 2 to 4:** see them fail, implement, see them pass. The parent is encoded once per check; the children are counted, not encoded.
- [x] **Step 5:** Documents, gates, commit.

## Task 4: Search and filters (findings 5, 11)

**Files:** Modify `ronin-http/src/{search,listing}.rs`. Test: their present tests, and new ones there.

- [x] **Step 1: Failing tests.** Fuzzy search over a job of 10 000 tasks and an ID of 1 KB clones at most `LIMIT_RESULTS` matches per key (count them through the function that turns a borrowed name into a `FuzzyMatch`). `page` evaluates the filter on no more objects than it needs to find `per_page + 1` matches from the token on (count the calls of `item`), forward and reversed, and keeps no value when it answers stubs; `count_matching` keeps none.
- [x] **Step 2:** `names` yields borrowed names and scopes; rank them, and copy only the kept ones.
- [x] **Step 3:** `page` orders and cuts the keys first, then filters until `per_page + 1` match. An error of the filter on an object behind the page is then no longer answered: compare with the recordings of `backlog` and `lists` first; if one shows such an error, keep evaluating and only drop the values.
- [x] **Step 4: List answers without a JSON tree.** Building one takes 10 to 16 times its size (Task 1), since each item becomes a `Value` first. Write the items of a page straight into the answer; a `Value` is made only for the filter, one object at a time, and dropped after it. The bytes answered stay the same. Test: the answers of the recorded scenarios; measure the list case of `limits-measure.sh` again and add it to the table (wanted: at most 4 times the answer).
  - *Done differently:* an item still becomes a `Value`, also without a filter, but only one at a time. Writing the types directly would change bytes: a `Value` sorts the keys of maps such as `Meta`, which the types keep in the client's order, and an object with a time that has no JSON is `null` in it. One item's tree is small: an evaluation of 1000 groups, 4.9 MB, took 6 MB on top. A list of stubs also made all its stubs at once; now each is made when it is written.
- [x] **Step 5:** All recorded list and search scenarios pass unchanged; gates; commit.

## Task 5: Answers and connections (finding 10)

**Files:** Modify `ronin-http/src/{lib,snapshot}.rs`, `ronin/src/agent.rs` (`limits.http_max_conns_per_client`), for Steps 0 to 0b `Cargo.toml`, `ronin/src/cluster.rs`, `ronin-server/src/raft/listener.rs` and `docs/protocol/rpc.md`. Create `ronin-http/src/connections.rs`. Test: `ronin-http/tests/serve.rs`.

**Interfaces:**
- Produces: a listener that `serve` wraps around its own (`axum::serve::Listener`), which counts connections per address and closes one whose write stays pending for `WRITE_TIMEOUT = 30 s`; `ANSWER_BUDGET: usize = 1 << 30`.

- [x] **Step 0 first: What Task 4's review left**, a commit of its own (`ronin-http/src/listing.rs`, `http-api.md`):
  - every list is built through `runtime::blocking`, not only one with a filter: as many clients as there are runtime threads can otherwise keep Raft's tasks waiting while their lists are written;
  - `http-api.md`: the 10 s of a filter include writing the page; a token that names no position gives `[]` even with an unknown field in the filter; a filter that does not parse is always a 400;
  - `a_filter_fails_only_on_what_it_reads` gets a case with `per_page` and an object behind the page that cannot be evaluated;
  - two overlong lines in the module docs.
- [x] **Step 0: A member that belongs to another group.** `a_joiner_wanted_by_two_groups_costs_one_election` (`ronin/tests/cluster_groups.rs`) failed once in ci: the fresh server adopted the other leader's group after ours had counted it as a member. Find the cause first. If only the test's 0.6 s of slack is at fault, make the test say so and repeat. If a real group can keep a voter that has joined another one, it must drop it again or never make it a voter before it has our group's ID; test first, a commit of its own.
  - *Done:* a fault in the code, not slack in the test. A server that had answered one leader joined the group of whichever leader it followed a moment later. Now it joins before it answers, and only the sender's group while the vote is still the sender's.
- [x] **Step 0a: kiyome-crates v0.17.0**, a commit of its own. The RPC listener takes 1024 connections, 256 per address, and Raft uses the same port: strangers from four addresses can keep out the leader's heartbeat, so that a follower wins an election and writes stop. `ListenerConfig::uncounted` names the servers of the own group, which are neither refused nor counted; `max_conns_per_ip` stays. Test: strangers hold every connection, and the group keeps its leader and its writes. An address decides, so say in `rpc.md` what a stranger behind a server's address can do.
- [x] **Step 0b: Depth.** Does a request nest so deep that ronin cannot decode its own answer, log entry or snapshot of it again? Test it with a job whose `Config` nests to the parser's limit: register, read, replay the log, save and restore. If one fails, limit the depth where the request comes in.
  - *Done:* the log and a snapshot are fine; the answer with diffs is not, from about 120 levels. The limit is 100 levels, a 400.
- [x] **Step 1: Failing tests**, with budget and timeout as parameters: a client that sends a request for a large answer and never reads is closed after the timeout and its budget is free again; an idle event stream and a blocking query of twice the timeout stay open; a read without room is a 503, a write is answered; connection 101 from one address gets the answer recorded or noted in Task 1, and a closed one makes room; a second save waits for the first, and a save whose client has gone frees its turn.
- [x] **Step 2 to 4:** see them fail, implement, see them pass.
- [x] **Step 5:** Documents, gates, commit.

## Task 6: The restore's budget and the own snapshot (findings 1, 13 in part)

Needs kiyome-crates v0.16.0, which has the budget in bytes: `Options::max_bytes`, the error `ByteBudget { limit }`, and `Budget::with_options` with `from_slice_partial_budget` for one budget over a whole restore. It charges list elements, map entries, strings and structs behind a pointer; the heap stays within about twice the limit (their measurement). It does not protect a type with `#[serde(flatten)]` or an untagged or internally tagged enum, so no decoded record may have one. The order of the tasks may change: this one can come first once the tag is there.

**Files:** Modify `Cargo.toml`, `Cargo.lock`, `ronin-state/src/{snapshot,store}.rs`, `ronin-server/src/raft/machine.rs`, `ronin-scheduler/src/constraint.rs`, `ronin-fsm/tests/archive.rs`, `docs/protocol/{http-api,snapshot}.md`.

- [x] **Step 1: Pin v0.16.0.** `constraint.rs` compiles a job's pattern with `bexpr::compile` and a size of 10 MiB, the default of the crate `regex`, which it had before (first done with 256 KiB, corrected in the review: eight times `\pL` in a row matched nothing any more). What is left is the budget of a filter's patterns, which also holds for jobs in the state: 17 times `\pL` in a row, or more than 16 KiB, matches no node, and a system job with it loses its allocations at its next evaluation (`http-api.md`); `regular_expressions_match_as_recorded` asserts that nothing is refused, and `a_gzip_bomb_is_refused` wants `Unexpected` alone; the five differences leave `http-api.md`. Texts of decoding errors are cut at 1 KiB there: compare the documented ones.
- [x] **Step 2: Failing tests.** The archive of 1 000 000 empty tasks from Task 1 is refused, and the server's resident size stays below 600 MB (in the measuring container; before the budget it is 722 MB, so 1 GiB would prove nothing); an honest save of 10 000 jobs with 3 allocations each restores; a machine whose own snapshot is over the limits it takes from clients opens again (with small limits as a parameter).
- [x] **Step 3:** Charge the restore in bytes (Q8), beside the budget of elements, read the own snapshot without a limit (Q7), and let a follower install what its leader sends.
- [x] **Step 4:** Repeat the measurements (a) and (e) of Task 1, add them to the table; gates; commit.

## Done when

- All tasks and the final review are clean, and ci is green.
- The six measurements are repeated on the final tree, and no request of 2 MB, nor the read of a job's versions, raises a server by more than 1 GiB, a restore excepted: it is bounded by Q8, so by the size of its `state.bin`, which gzip can make far larger than the archive. `http-api.md` says so.
  - *Met but for one contrived plan with `Diff`*, which took 1076 MB in one run of four, 2 MB over. Accepted; see the measurements.
- `http-api.md`, "Limits", names every limit with its value, its answer, and whether it is Nomad's or ronin's own.
