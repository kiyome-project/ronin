# Scheduler

What the reference scheduler decides, as far as black-box recordings show it. The recordings are
`fixtures/sched/recorded/*.json` (schema and comparison: `fixtures/sched/README.md`), made on the
`reference-sched` cluster: one server and three clients with pinned resources
(`devenv/reference/sched-client*.hcl`). Scores, the limit iterator and other algorithm details
that no recording settles stay provisional (spec 02, CR-1; scheduler plan Q1).

## Observed (nomad 2.0.7)

### Placement

- **Binpack:** a filler job holds half of `sched-client1`. A small service job in pool `default`
  then goes to `sched-client1`, the fuller of the two equal nodes, in each of 5 runs
  (`binpack.json`).
- **Spread algorithm:** the same pre-load and job with `SchedulerAlgorithm` `spread` go to
  `sched-client2`, the emptier node, in each of 5 runs (`spread-preloaded.json`).
- **Equal nodes:** one allocation on the two equal empty nodes of pool `default` lands on
  `sched-client1` in 96 and on `sched-client2` in 104 of 200 runs (`equal-nodes.json`).
- **Count 3 on two equal nodes** (`SchedulerAlgorithm` `spread`): every run places two on one
  node and one on the other, 99 times twice on `sched-client1` and 101 times twice on
  `sched-client2` in 200 runs (`spread-algorithm.json`).
- **System and sysbatch jobs:** one allocation per feasible node of the pool, here
  `sched-client1` and `sched-client2`. `QueuedAllocations` is `{"g": 0}` (`sysbatch.json`,
  `system-mixed.json`).
- **Destructive update:** the same job is registered again with new task `args`. The evaluation
  stops the old allocation (`DesiredStatus` `stop`, `DesiredDescription`
  `"alloc is being updated due to job update"`) and places one new allocation. Here it lands on the
  same node, because the job is pinned there (`destructive-update.json`, step `change`).

### Node pools and datacenters

- **Pool `all`:** a job in the built-in pool `all` is placed on nodes of every pool.
  - A service job in pool `all` with `Datacenters: ["dc2"]` goes to `sched-client2` (pool
    `default`). `sched-client3` (pool `edge`, no `raw_exec`) is not chosen
    (`pools-and-datacenters.json`, step `all-dc2`).
  - A system job in pool `all` runs on `sched-client1` and `sched-client2`. `sched-client3` lacks
    the driver and gets no allocation, and the evaluation has no `FailedTGAllocs` for it
    (`system-mixed.json`).
- **Datacenter globs:** `Datacenters: ["d*2"]` matches `dc2` (`pools-and-datacenters.json`, step
  `dc-glob`).
- **Nodes outside the job's datacenters are not candidates:** they are neither evaluated nor
  counted in `NodesInPool`.
  - The placed allocation's metrics in step `dc1` show `NodesEvaluated: 1`, `NodesInPool: 1`
    and `NodesAvailable: {"dc1": 1}`, and in step `dc-glob` the same with `{"dc2": 1}`. Pool
    `default` has two nodes, one per datacenter.
  - In step `all-dc2` (pool `all`), `NodesEvaluated` and `NodesInPool` are 2 and
    `NodesAvailable` is `{"dc2": 2}`: both `dc2` nodes, not `sched-client1` in `dc1`.
    `sched-client3` is filtered as `missing drivers`.
  - A job in `dc3`, which has no node, fails with `NodesEvaluated`, `NodesFiltered` and
    `NodesInPool` all 0 and `NodesAvailable: {}` (step `dc3`).

  Source: `pools-and-datacenters.json`.

### Failed placements (`FailedTGAllocs`)

- **Every failed placement:**
  - The evaluation is `complete`.
  - `QueuedAllocations` counts the unplaced allocations.
  - `BlockedEval` names a blocked evaluation.
  - `NodesAvailable` counts the evaluated nodes per datacenter.
- **Constraint keys:** a failed constraint is counted under `"<LTarget> <Operand> <RTarget>"`.
  - For example, `{"${meta.rack} = r9": 2}`, with `ClassFiltered` per node class
    `{"alpha": 1, "beta": 1}` (`constraints.json`, step `unsatisfiable`).
- **Missing driver:** a node without a task's driver is counted under the `ConstraintFiltered` key
  `"missing drivers"` and under its node class in `ClassFiltered`.
  - A job in pool `edge`, where `sched-client3` has no `raw_exec`, shows `NodesEvaluated: 1`,
    `NodesFiltered: 1`, `ClassFiltered: {"edge": 1}` and
    `ConstraintFiltered: {"missing drivers": 1}` (`pools-and-datacenters.json`, step `edge`).
  - No recording shows a driver that is detected but unhealthy. ronin counts it as
    `missing drivers` too; that is provisional.
- **`distinct_hosts`:** a node that already holds an allocation of the group is counted under the
  `ConstraintFiltered` key `"distinct_hosts"` and under its node class.
  - Count 3 on two nodes places two allocations. The third fails with `NodesEvaluated: 2`,
    `NodesFiltered: 2`, `ClassFiltered: {"alpha": 1, "beta": 1}` and
    `ConstraintFiltered: {"distinct_hosts": 2}` (`distinct-hosts.json`).
- **Exhaustion:** a job that needs 4096 MB, on nodes with 2048 MB, fails with:
  - `NodesExhausted: 2`;
  - `ClassExhausted: {"alpha": 1, "beta": 1}`;
  - `DimensionExhausted: {"memory": 2}`;
  - `NodesInPool: 2`;
  - `QueuedAllocations: {"g": 1}`.

  Source: `full-cluster.json`.

### When an allocation ends or its node is away

Recorded with `devenv/scripts/alloc-interop.sh`, twice (`fixtures/wire/rpc/nomad-2.0.7/allocs.json`; what the clients send is in `rpc.md` §4, "Allocations that go wrong"). The names are those of the jobs there.

**`DesiredStatus` and `DesiredDescription`** of an allocation that is not wanted any more, as far as recorded:

| Reason | Reference | ronin | Seen in |
|---|---|---|---|
| failed, and rescheduled | `stop`, without a description, when the replacement is placed | as recorded | `again-*`, `reverted-late` |
| failed, not rescheduled | stays `run` | as recorded | `exits`, `no-command` |
| its node is `down`; or `disconnected` and the job has no `disconnect`; or its `lost_after` is over | `alloc is lost since its node is down`, `ClientStatus` `lost` | as recorded | `down-plain`, `back-plain`, `back-short`, `late-*` |
| its node is `disconnected`, within `lost_after` | stays `run`; `ClientStatus` `unknown`, and as `ClientDescription` `alloc is unknown since its node is disconnected` | as recorded | `back-*` |
| the node is back and the original is kept: the replacement | `alloc not needed due to disconnected client reconnect` | as recorded | `back-original`, `back-longest`, `cut-original`, `back-best` the second time |
| the node is back and the replacement is kept: the original | `alloc not needed due to job update` | as recorded | `back-replacement`, `back-best` the first time |
| another version, also a reverted one | `alloc is being updated due to job update` | as recorded | `reverted*` |
| failed, and another version | the same, at once and with `DestructiveUpdate` 1, also if `reschedule` allows none any more | as recorded. Inferred: one that still waits for its delay, and a `batch` job, are updated at once too; where no update may start, for a canary or a failed deployment, `reschedule` decides | `reverted`, `replacement`; `reverted-late`, `replacement 2` |
| the job is stopped | `alloc not needed due to job update` | as recorded | `stopped`, `waits` |
| its node is drained | `alloc is being migrated` | as recorded, with another node or without | `migrating`, `drains` |
| `alloc stop` | `alloc is being migrated`; recorded only without a place for the replacement | as recorded | `returns`, `stopped` |
| its node is drained, and the job is a `system` or `sysbatch` one | `alloc not needed as node is tainted` | as recorded; the same after `alloc stop`, which is not recorded for them | `systems`; `fixtures/api/recorded/node_eligibility.json`, `e-sb-allocs`, `f-sb-allocs` |
| the group's count is lower | `alloc not needed due to job update` | as recorded | `fixtures/cli/recorded/cli-phase1-flags.json`, `status-web-web2` |

Not recorded is the reference's text for a node that no longer fits the job, a preemption and a canary that is cancelled. ronin's are provisional: `node no longer meets the job's constraints`, `preempted to make room for a higher priority allocation` and `canceled`.

- **Links.** The replacement has `PreviousAllocation`; the one that it replaces gets `NextAllocation` in the same write, for each reason but a stop. The link alone moves the `ModifyIndex` of that one, not its `AllocModifyIndex`, and it stays when the original is kept after a reconnect. ronin does as recorded. If one is replaced a second time the newest wins at ronin; that was not recorded. A replacement that had to wait for room after a drain has no `PreviousAllocation`, and the drained one no `NextAllocation` (`drains`).
- **`FollowupEvalID`** names the evaluation that waits: `alloc-reschedule`, or `max-disconnect-timeout` for an `unknown` allocation that is not to be replaced before. It stays when that evaluation is done, and is emptied when the client reports the allocation as `running` again.
- **`RescheduleTracker`** of the replacement has one event, and `LastReschedule` `ok`, after a failure and after a disconnect; there is none for one that takes the place of a `lost` allocation, a migrated or an updated one. No allocation that was rescheduled had a tracker itself, so whether the events add up was not recorded. ronin writes a tracker after a failure only, not for the replacement of an `unknown` allocation, and it writes no `LastReschedule`: its type, from the 1.6.5 schema, has only `Events`, and none of the samples behind `schema/nomad-2.0.7.toml` has an allocation with a tracker. Both are to change in M3b, which needs such a sample.
- **`AllocStates`** gets `unknown` when the node is disconnected and `running` with an evaluation after the return. It is empty again once the allocation has the `DesiredStatus` `stop`. ronin writes none (to change in M3b).

**Evaluations** by their trigger:

| Trigger | Made by | What it does |
|---|---|---|
| `alloc-failure` | the write of a `Node.UpdateAlloc` in which an allocation has `failed` that may be rescheduled; none if it may not | for the `batch` job it makes the `alloc-reschedule`; for the services, whose deployment still ran, nothing. A service without a running deployment was not recorded. ronin makes it too, one for each job in a write, for services with a running deployment as well |
| `deployment-watcher` | the deployment watcher: with a change of health, and with a deployment that fails, a reverted one too. None with one that succeeds, which ends with the plan of the evaluation that the change of health made, or is cancelled | for the failed services it is this one that makes the `alloc-reschedule`, after `DesiredTransition.Reschedule` was set |
| `alloc-reschedule`, `created for delayed rescheduling` | the evaluation before it (`PreviousEval`), which names it as `NextEval`; `pending` with `WaitUntil` | places the replacement, and stops an original that has failed |
| `node-update` | the node goes `down` or `disconnected`; it becomes `initializing` or `ready` after `disconnected`: for each job with an allocation there that has not ended | `lost` and replaced, or `unknown`; after the return it stops the one that is not kept |
| `max-disconnect-timeout`, `created for delayed disconnect timeout` | the `node-update` for each `unknown` allocation; `WaitUntil` is `lost_after` later | makes the allocation `lost`, and places a replacement if there is none |
| `reconnect` | the write of a `Node.UpdateAlloc` in which an `unknown` allocation is not `unknown` any more | writes that the original is back |
| `max-plan-attempts`, status `blocked`, `created due to placement conflicts` | a `reconnect` that ended as `failed`, `maximum attempts reached (5)` | tries the same again, or ends as `canceled`, or as `failed` with another one after it: see below |
| `node-drain` | the drainer, after it has set `DesiredTransition.Migrate` | stops the allocation and places the other one at once |

- **A replacement of an `unknown` allocation is a reschedule:** it is placed after the delay of the group's `reschedule` block (5 s here), counted from the evaluation, not at once. ronin places it at once (to change in M3b).
- **A failure while the deployment runs,** at the reference (`again-service`): `alloc-failure` changes nothing. The deployment watcher then sets `DesiredTransition.Reschedule`, and its evaluation still waits for the delay: it has `RescheduleLater` 1, and the replacement comes 5 s after the end of the task.
  - ronin has two differences, and both must change together in M3b. Nothing in its server sets that transition. And its scheduler replaces an allocation that has it at once (`decide` in `crates/ronin-scheduler/src/reschedule.rs`), so with the first change alone the delay would be lost.
- **When it is due:** the delay counts from the `FinishedAt` of the task (`rpc.md` §4). ronin does the same: as recorded.
- **None while a deployment runs.** Two jobs whose deployment still ran when the node went; their allocations became `unknown`, and no replacement was planned. In both the only evaluation that waits is `max-disconnect-timeout`.
  - `back-early` differs from `back-best` in two things: the deployment runs, and the allocation has no health yet.
  - `back-healthy` has the group of `back-best`, whose allocation is `healthy`, and a second group that keeps the deployment running. Neither group got a replacement, so the missing health is not what it takes. Whether a replacement comes once the deployment has ended was not recorded.
  - ronin does not look at the deployment (to change in M3b).
- **`replace = false`** (`back-alone`, `late-alone`): no replacement while it is `unknown`. When `lost_after` is over it is `lost` and replaced all the same.
- **Each allocation has its own `lost_after`:** `back-short` is `lost` after 10 s, while the node stays `disconnected` for the others. ronin waits until the node is `down`, that is for the longest (to change in M3b).
- **Which one is kept** is decided by the `node-update` for `initializing`, before the client has said anything about its allocations. `keep_original` and `longest_running` kept the original, `keep_replacement` the replacement. `best_score` kept the replacement the first time and the original the second, and the replacement in a later run; why was not recorded.
- **What the return cancels.** If the client reports the `unknown` allocation as `running`, the same write
  sets the evaluation that its `FollowupEvalID` names to `canceled`, `allocs reconnected`, also one that
  was `complete`. A `max-disconnect-timeout` beside an `alloc-reschedule` is not named there, and was
  still `pending` when the run ended, also after its job was stopped; its time, 1 h later, never came.
- **What varies.** `reconnect` ends as `complete`, or as `failed` with a `max-plan-attempts` after it; why was not recorded. Where the original stayed it failed in 7 of 13 cases, where the replacement stayed in none of 3. (In two earlier passes, which are not in the file: 10 of 11, and none of 3.) Of the 7 `max-plan-attempts` 1 was `complete` and 6 `canceled`, `canceled after more recent eval was processed` (earlier: 6 and 4). In a later run `reconnect` failed in 2 of 6 cases where the original stayed, in none of 2 where the replacement did; of the 2 `max-plan-attempts` one was `complete`, the other `failed`, with a second one after it that was `complete`. In the end the allocations were the same.
- **ronin's triggers:** the evaluation that waits for a reschedule has `alloc-failure`, without a description; there is no `alloc-reschedule`, `max-disconnect-timeout`, `reconnect` or `max-plan-attempts` (to change in M3b).
- **Not recorded:** `batch` and `system` jobs on a node that is away, canaries, `max_client_disconnect`, `stop_on_client_after`, a `batch` job that a drain cannot place elsewhere, and another version or a failed allocation whose replacement finds no room. For these last two ronin keeps the old allocation: one of an older version runs on, a failed one stays `run`. A `batch` job that a drain cannot place elsewhere is stopped at the deadline all the same, and its evaluation blocks (provisional).

### A drain without another node

Recorded twice, alike, with one client, the only node (run `drains` of `devenv/scripts/alloc-interop.sh`): the service `three` with `count = 3`, the service `one` with `count = 1`, both healthy and with a `migrate.max_parallel` of 1.

| The node | `three` | `one` |
|---|---|---|
| drains, with a deadline of 1 h | one allocation is marked and stopped at once, before a place for its replacement is found. The other two run on: in 90 s neither was marked, though the first had ended after 3 s | stopped at once |
| its drain is cancelled | one is placed, and the two stay | placed again |
| drains again, with a deadline of 30 s | one is stopped at once; the other two together after 30 s | stopped at once |
| is made eligible | three are placed | placed again |

- **The end of the drain.** With a deadline of 1 h it was still under way after 90 s, when it was cancelled. At the deadline of 30 s the event is `Node drain complete` with `deadline_reached` `true`, in the write after the marks, before the two had stopped.
- **The evaluations.** Each `node-drain` is `complete`, with the number of allocations that have no place as `QueuedAllocations`: 1, and 3 at the deadline. Each makes a `queued-allocs` one that is `blocked`, `created to place remaining allocations`. There is one for each job: with the second the first is `canceled`, `existing blocked evaluation exists for job "three"`. It places all that are missing once the node is eligible.
- **No links:** what is placed from the blocked evaluation has no `PreviousAllocation`.
- **ronin does the same,** also with a real client (run `ronin-moves` of `devenv/scripts/client-interop.sh`), but for the end of the drain: its drain is `complete` once the allocations have stopped on the client, also at the deadline. So a service with more allocations than `max_parallel` holds up a drain without a place elsewhere until its deadline, and without one for as long as nothing else changes (watched at the reference for 90 s here and for 142 s in an earlier trial, at ronin for about 7 s).
- **A deployment.** What is placed beside others of its version gets no new one, and the last one stays `successful`. Recorded for a deployment that is `successful` or still `running`; ronin does the same for a `paused` or `cancelled` one, and for a version that had none (inferred): a new one would wait for the health of all, and only the new allocations report one. The same holds for what a `lost` allocation without room leaves to place. If no allocation of the group was left there is a new deployment (`one`, and `three` after the deadline).
- **A failed or migrating allocation whose replacement the leader refuses,** because the node changed meanwhile, is not stopped at ronin: it found a place, and the scheduler tries again. Not recorded.
- **A destructive update whose replacement the leader refuses** is stopped all the same at ronin, and what then fills its place has no `PreviousAllocation`, so that a client on another node does not wait for the end of the old task. What the reference does is not recorded: provisional, and to change in M3b.

What else holds up a drain, and what comes back (run `returns`, twice, alike). Of `stopped`, `slow-stopped` and `failed-three` one allocation was stopped by `alloc stop` before, with the node `ineligible`. Then the node drained without a deadline for 75 s, the drain was cancelled, and it drained again with a deadline of 5 s:

| The service | The drain without a deadline | Comes back once the drain is cancelled | Comes back after the deadline, which stops all |
|---|---|---|---|
| `three`: 3, healthy | stops one | yes, without a deployment | all, with a deployment |
| `by-two`: the same, `migrate.max_parallel` 2 | stops two at once, and not the third | both, without a deployment | all, with a deployment |
| `short`: 2 wanted, 1 placed and healthy | stops none | nothing to come back | the one that has room |
| `slow`, `slow-three`: 1 and 3, whose health is not known yet | stops none | nothing to come back | all, in the deployment that still runs |
| `slow-stopped`: `slow-three`, with one stopped before | stops none | yes, in the deployment that still runs | all, in the same |
| `untracked`: 1, `update.max_parallel` 0; its client reports it healthy after 10 s | stops it | yes, without a deployment | yes, without a deployment |
| `stopped`: 1, stopped before | nothing to stop | yes, with a deployment | yes, with a deployment |
| `failed`: 1, its deployment failed by hand, its health not known | stops none | nothing to come back | **no** |
| `failed-three`: 3 of that kind, with one stopped before | stops none | **no** | **no** |

- **With a failed deployment nothing comes back:** the evaluation that waits ends as `complete` with nothing queued, and the node's return places nothing. ronin does the same. A new version of the job places again. Inferred at ronin: a `lost` allocation of a version whose deployment failed is not replaced either, if it finds no place at first or the leader refuses its replacement; recorded is only the one that was stopped or drained.
- **ronin does as the table says.** With a real client only `three` was run, and a healthy service with one allocation; the other rows are tests. Not recorded, and inferred at ronin: an allocation that is reported unhealthy does not hold up a drain, and with `migrate.max_parallel` above 1 one of unknown health takes one of the places and may itself be stopped.

### `system` and `sysbatch` jobs on a node that drains

Recorded twice, alike, with one client, the only node (run `systems` of `devenv/scripts/alloc-interop.sh`): the `system` job `sys`, whose task takes 20 s to stop, the service `one`, and one more job in most drains.

| The drain | The other jobs | `sys` |
|---|---|---|
| without a deadline, `sys` and `one` alone | `one` is stopped at once | marked and stopped once `one` has ended on its client |
| without a deadline, with a `batch` job that ends after 20 s | the `batch` job runs to its end | the same, once that one has ended |
| without a deadline, with a `sysbatch` job that ends after 20 s | the `sysbatch` job runs to its end | **runs on**, and the drain does not end: watched for 1 min after that end, then cancelled |
| with a deadline of 30 s, and a `sysbatch` job that runs on | `one` at once, the `sysbatch` job at the deadline | at the deadline |
| `-force`, and a `sysbatch` job that runs on | all at once | at once |
| `-ignore-system` with a deadline of 30 s, and a `sysbatch` job that runs on | as with the deadline | runs on |

- **The evaluation** `node-drain` of such a job is `complete`, with `Migrate` 1 and nothing queued: none blocks.
- **The end of the drain** is in the write of the marks of `sys`, so the drain is `complete` 20 s before `sys` has ended. ronin's drain is `complete` once `sys` has ended, as with the other jobs.
- **Once the node is eligible again** `sys` is placed there by the `node-update` evaluation (`rpc.md` §4), and no `sysbatch` job is. The new allocation names the drained one as `PreviousAllocation`, and that one the new one as `NextAllocation`; so its task does not start before the old one has ended, seen where the node was eligible again 5 s after the marks. At ronin a later evaluation of a `sysbatch` job that the drain stopped places it there again.
- **ronin does as the table says,** but for the `sysbatch` job that ends by itself: there `sys` is stopped too, and the drain ends. This is ronin's own: a drain is to end. With a real client `sys` was run with a drain that is cancelled, one until its deadline, and one to another node (`ronin-moves`); the rest is tested.
- **ronin's own, not recorded:** a marked allocation whose node takes new work again before it was stopped, or that an operator stopped, gets another one on its node at once, which waits for its end.

### Constraint operands

Each step of `constraints.json` places one allocation on the single node that satisfies its
constraint: `=`, `!=`, `regexp`, `version`, `set_contains` and `is_set` on client meta, and
`${node.class}`.

## The work of an evaluation

ronin's own, provisional: nothing recorded shows such a bound in the reference.

- **A job whose evaluation takes too much work fails.** What an evaluation does is counted in steps
  of about 0.1 µs, and it may take 500 000 000 of them, all runs of the scheduler for one delivery
  together. Beyond that it ends as `failed`, with
  `evaluation takes more than 500000000 steps` as its `StatusDescription`.
  - It plans nothing: no allocation is placed or stopped, and there is no blocked or follow-up
    evaluation. Nothing tries it again. The next evaluation of the job starts from zero, and fails
    again as long as the job and the cluster are what they are: so the job has to change. Until then
    it stays as it is: allocations of a lost node are not replaced, and a drain waits.
  - A stop of the job always gets through: without a new allocation to place, no node is looked for,
    and to stop allocations takes no steps.
  - `PUT /v1/job/:id/plan` answers 400 with the same text.
- **Steps are counted, not timed**, so the same input takes the same steps on every server. They are
  counted before the work. What counts:
  - each allocation of a job that is not stopped, with the length of its group's name; each older
    version of the job that one of them has, by what is compared with it; each canary, whose number
    nothing else limits;
  - for `system` and `sysbatch` the size of each group, and of the job outside of its groups;
  - each node that is looked at, with its class, its datacenter, and the allocations on it with the
    ports, devices and cores that they hold, those that the plan stops included;
  - each of the job's `Datacenters` that is tried, once for each datacenter that nodes have;
  - each check of a constraint or an affinity, and one step more for each 64 bytes of its texts;
    for `version` and the sets the product of both lengths; the requirement of a `version` or
    `semver` once more by its length whenever it is parsed;
  - for `regexp` the compilation, and each byte of the text times the compiled size of the pattern:
    1, 8, 64, 512, 4096 or 10 240 KiB, the first of them that it fits;
  - ports, devices, and each round of a preemption;
  - each placement, with the size of its group, and of the job outside of its groups;
  - with `distinct_hosts`, `distinct_property` or a `spread` all allocations of the job, once for
    each of these: for each placement again, and for `system` and `sysbatch` for each group;
  - for a plan also the sizes of the stored and the submitted job, times the depth of their JSON.
- **Ordinary jobs are far below it.** 50 000 placements on 5000 nodes with ten constraints take
  about 26 million steps, and 91 million when they fill the cluster to the last place.
- **What reaches it:** some 10 000 new allocations of one job with a `spread` or a `distinct_*`
  constraint, some 6000 with three of them; many groups without a place on very many nodes; long
  texts, or costly patterns, that are compared with each node.
  - Allocations of such a job that run already count, too, for each new one. So a very large job may
    not get its replacements, though they are few: with 100 000 allocations some 250 at once are
    too many.
- **It is not a bound on the time.** The worst input that was found took 51 s up to it, in a release
  build on the machine of the measurements. That others take longer is not ruled out, and a slower
  machine takes longer for each: the same machine in its low power mode took 105 s.

## SCH-004 coverage

SCH-004 asks for the same counts and metrics as the reference, the same nodes where randomness
plays no part, and the same node distribution (χ² over 1000 runs) where it does. The table is
the state of `fixtures/sched/recorded/` as `compat_sched_corpus` judges it. `deviations.toml`
is empty: no scenario needs a deviation, and none is pending Q1.

| Scenario | Steps | Runs | Judged as | Status |
|---|---|---|---|---|
| `binpack` | 1 | 5 | nodes exact | at parity |
| `constraints` | 8 | 1 | nodes exact | at parity |
| `destructive-update` | 2 | 1 | nodes exact | at parity |
| `distinct-hosts` | 1 | 5 | nodes exact | at parity |
| `full-cluster` | 1 | 5 | nodes exact | at parity |
| `pools-and-datacenters` | 5 | 1 | nodes exact | at parity |
| `spread-preloaded` | 1 | 5 | nodes exact | at parity |
| `sysbatch` | 1 | 5 | nodes exact | at parity |
| `system-mixed` | 1 | 5 | nodes exact | at parity |
| `equal-nodes` | 1 | 200 | χ², α = 0.01 | at parity, p = 0.76 (provisional: 200 runs) |
| `spread-algorithm` | 1 | 200 | χ², α = 0.01 | at parity, p = 0.62 (provisional: 200 runs) |
| `reschedule` | – | – | – | open: not in the corpus, recorded elsewhere (above) |

In all, 11 scenarios with 23 steps are at parity. What SCH-004 does not have yet:

- **1000 runs.** The random scenarios run 200 times, so their χ² verdict is provisional
  (`fixtures/sched/README.md`). 1000 runs would need about 11.5 MB of recordings (measured at
  200: about 3 KB per run for `equal-nodes` and 7 KB for `spread-algorithm`, compact JSON),
  against a 5 MB budget for `fixtures/sched/recorded/`.
- **Scores and the limit iterator (scheduler plan Q1).** No recording settles a score formula
  or which nodes the limit iterator visits. The corpus passes because each deterministic step
  has one plausible node set, and the random ones are judged as distributions. A scenario whose
  nodes depend on finer score differences needs a protocol doc for scores; until then its node
  difference is a `Q1:` deviation.
- **`reschedule`.** The corpus has no failed allocation. How one is rescheduled is recorded elsewhere
  ("When an allocation ends or its node is away").
- **Not covered:** preemption, devices, host volumes, CSI and `spread` blocks. These are
  candidates for the next corpus round.
