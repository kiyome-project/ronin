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

Recorded with `devenv/scripts/alloc-interop.sh`, twice (`fixtures/wire/rpc/nomad-2.0.7/allocs.json`; what the clients send is in `rpc.md` §4, "Allocations that go wrong"). The names are those of the jobs there. In the runs `again` (tasks that fail again and again) and `away` (a client that is away) each job is given as its `writes`, one after another; of the long chains of failures in `again` only the trackers are there, and the writes of `limited` stand for theirs.

**`DesiredStatus` and `DesiredDescription`** of an allocation that is not wanted any more, as far as recorded:

| Reason | Reference | ronin | Seen in |
|---|---|---|---|
| failed, and rescheduled | `stop`, without a description, when the replacement is placed, not before | as recorded | `again-*`, `reverted-late`, `limited` |
| failed, not rescheduled | stays `run` | as recorded | `exits`, `no-command`, `limited`, `canary-never` |
| its node is `down`; or `disconnected` and the job, a `service` or `batch` one, has no `disconnect`; or its `lost_after` is over. For `system` and `sysbatch` see "Other types" below | `alloc is lost since its node is down`, `ClientStatus` `lost` | as recorded for `service` and `batch` | `down-plain`, `back-plain`, `back-short`, `late-*`, `batch-plain` |
| its node is `disconnected`, within `lost_after` | stays `run`; `ClientStatus` `unknown`, and as `ClientDescription` `alloc is unknown since its node is disconnected` | as recorded | `back-*` |
| the node is back and the original is kept: the replacement | `alloc not needed due to disconnected client reconnect` | as recorded | `back-original`, `back-longest`, `cut-original`, `back-best` the second time |
| the node is back and the replacement is kept: the original | `alloc not needed due to job update` | as recorded | `back-replacement`, `back-best` the first time |
| another version, also a reverted one | `alloc is being updated due to job update` | as recorded | `reverted*` |
| failed, and another version | the same, at once and with `DestructiveUpdate` 1, also if `reschedule` allows none any more | as recorded. Inferred: one that still waits for its delay, and a `batch` job, are updated at once too; where no update may start for a failed deployment, `reschedule` decides | `reverted`, `replacement`; `reverted-late`, `replacement 2` |
| the job is stopped | `alloc not needed due to job update` | as recorded | `stopped`, `waits` |
| its node is drained | `alloc is being migrated` | as recorded, with another node or without | `migrating`, `drains` |
| failed, and another version waits for its canaries | `reschedule` decides, as without the other version; the replacement is of the old version too | as recorded | `canary-again`, `canary-never` |
| the same, and the canaries are promoted | `alloc not needed due to job update`, at once and without a replacement, also if it still waited for its delay | as recorded | `canary-again`, `canary-never` |
| a canary of a version that a newer one replaces, or whose deployment is made to fail | `alloc not needed due to job update` | as recorded. One that has ended already is not stopped and not replaced, which is inferred | `canary-newer`, `canary-failed` |
| `alloc stop` of one that runs | `alloc is being migrated`, with a place for the replacement and without | as recorded | `returns`, `stopped`; `stop-running` |
| `alloc stop` of one that has failed | nothing changes: see "`alloc stop`" below | the same | `stop-waiting`, `stop-never` |
| its node is drained, and the job is a `system` or `sysbatch` one | `alloc not needed as node is tainted` | as recorded; the same after `alloc stop`, which is not recorded for them | `systems`; `fixtures/api/recorded/node_eligibility.json`, `e-sb-allocs`, `f-sb-allocs` |
| the group's count is lower | `alloc not needed due to job update` | as recorded | `fixtures/cli/recorded/cli-phase1-flags.json`, `status-web-web2` |

From the runs `jobs` and `texts` of `devenv/scripts/node-interop.sh` (made-up nodes, each twice; `fixtures/wire/rpc/nomad-2.0.7/nodes.json`):

- **A preemption:** `DesiredStatus` is `evict`, not `stop`, and the text is `Preempted by alloc ID <ID of the one that takes its place>`; for a `service` job by a `system` and by a `service` job, and for a `batch` job by another one. The job that lost its allocation gets an evaluation `preemption`, which blocks for want of room. ronin does the same.
- **A node that no longer fits** has no text of its own:
  - *The node changes* (its class, so that the constraint of the job refuses it, or its datacenter): `service`, `batch` and `system` jobs are evaluated, and nothing is stopped. The allocation runs on. Not tried with a `sysbatch` job, which is not even evaluated. ronin does the same, and keeps that of a `sysbatch` job too if its job is evaluated for another reason (its own).
  - *The job changes,* to a constraint that its node does not meet, with a place on another node: the old one is stopped with `alloc is being updated due to job update`, for each of the four types, and the other node gets one. ronin does the same.
  - *The same without a place anywhere:* the allocation of a `service` or `batch` job stays `run`, with a blocked `queued-allocs`; that of a `system` or `sysbatch` job is stopped with that text. ronin does the same.

- **Links.** The replacement has `PreviousAllocation`; the one that it replaces gets `NextAllocation` in the same write, for each reason but a stop. The link alone moves the `ModifyIndex` of that one, not its `AllocModifyIndex`, and it stays when the original is kept after a reconnect. ronin does as recorded. If a replacement is replaced itself, each names the next one only: the first keeps the link to its own replacement, also when that one has failed and a third runs (`chain-*`). That one allocation is replaced twice was not seen; at ronin the newest wins. A replacement that had to wait for room after a drain has no `PreviousAllocation`, and the drained one no `NextAllocation` (`drains`).
- **`FollowupEvalID`** names the evaluation that waits: `alloc-reschedule`, or `max-disconnect-timeout` for an `unknown` allocation that is not to be replaced before. It stays when that evaluation is done, and is emptied when the client reports the allocation as `running` again.
- **`RescheduleTracker`** of a replacement has the events of the one before it, the oldest first, and one more for itself: `RescheduleTime`, when it was placed; `PrevAllocID` and `PrevNodeID`, the one that it replaces; `Delay`, what `reschedule` gave.
  - **Without a limit** (`unlimited`) it has 6 events at most, the newest (`constant`, `capped`, `exponential`, `fibonacci`).
  - **With `attempts`** it has those of the last `interval`, and then no limit of 6: `counted` has 8 with `attempts = 8`, `spaced`, with `attempts = 3`, an `interval` of 30 s and about 21 s from one to the next, never more than 2, and so it never gives up.
  - **`LastReschedule`** is `ok` in each replacement. An allocation that was due and found no room gets a tracker itself, with `no placement` and, as it had no events, an empty list (`no-room`); one that had some was not seen. It stays `run` and `failed` until there is room, and the replacement then has `ok` and the later time. One whose attempts are used up gets nothing: no other `LastReschedule`, no `FollowupEvalID`, no evaluation (`limited`, `counted`, `batch`, `stop-counts`).
  - **There is none** for one that takes the place of a `lost` allocation, of a migrated or an updated one, or of one that `alloc stop` stopped. An updated one that had events itself does not hand them on (`reverted-late`, `replacement 2`). None of the others had any, so whether those would be handed on was not seen.
  - ronin does as recorded, also for the replacement of an `unknown` allocation. One that found no room and had events keeps them beside `no placement`; that is inferred.
- **`AllocStates`** gets `unknown` when the node is disconnected and `running` with an evaluation after the return. It is empty again once the allocation has the `DesiredStatus` `stop`. `Field` is 0, `Value` the status, `Time` when. ronin does the same. If the node goes away again before an evaluation has written `running`, or while the allocation waits to be updated, so that none writes it, ronin adds a second `unknown`: the time of each absence counts from its own start (ronin's own, not recorded). One that an earlier build of ronin called `unknown` has none, and its time counts from its `ModifyTime`.

**Evaluations** by their trigger:

| Trigger | Made by | What it does |
|---|---|---|
| `alloc-failure` | the write of a `Node.UpdateAlloc` in which an allocation has `failed` that may be rescheduled; none if it may not | for a `batch` job, and for a service without a running deployment, it makes the `alloc-reschedule`, or places at once if little is left of the delay; for a service whose deployment still runs, nothing. ronin makes it too, one for each job in a write |
| `deployment-watcher` | the deployment watcher: with a change of health, and with a deployment that fails, a reverted one too. None with one that succeeds, which ends with the plan of the evaluation that the change of health made, or is cancelled | for the failed services it is this one that makes the `alloc-reschedule`, after `DesiredTransition.Reschedule` was set |
| `alloc-reschedule`, `created for delayed rescheduling` | the evaluation before it (`PreviousEval`), which names it as `NextEval`; `pending` with `WaitUntil` | places the replacement, and stops an original that has failed |
| `node-update` | the node goes `down` or `disconnected`; it becomes `initializing` or `ready` after `disconnected`: for each `service` and `batch` job with an allocation there that has not ended, and for each `system` job that takes the node, with an allocation there or without; for no `sysbatch` job (`rpc.md` §4, "Nodes that register, go down and return") | `lost` and replaced, or `unknown`, also for a `system` job without `disconnect`; after the return it stops the one that is not kept, and makes the one of such a `system` job `lost`. ronin does as recorded |
| `max-disconnect-timeout`, `created for delayed disconnect timeout` | the `node-update` for each `unknown` allocation; `WaitUntil` is `lost_after` later | makes the allocation `lost`, and places a replacement if there is none |
| `reconnect` | the write of a `Node.UpdateAlloc` in which an `unknown` allocation is not `unknown` any more | writes that the original is back |
| `max-plan-attempts`, status `blocked`, `created due to placement conflicts` | a `reconnect` that ended as `failed`, `maximum attempts reached (5)`, for a `batch` job `(2)` | tries the same again, or ends as `canceled`, or as `failed` with another one after it: see below. ronin makes it where its own plans are refused, for any trigger ("Plans that are refused") |
| `node-drain` | the drainer, after it has set `DesiredTransition.Migrate` | stops the allocation and places the other one at once |

- **A replacement of an `unknown` allocation is a reschedule:** it is placed after the delay of the group's `reschedule` block (5 s here), counted from the evaluation, not at once. ronin does the same. Not recorded, and ronin's own: a policy whose attempts are used up, or none, gives no replacement before the allocation is `lost`.
- **A failure without a running deployment,** as a sequence. It is the same for a service without deployments (`limited`), one whose deployment was successful (`deployed`), one whose new version waits for its canaries (`canary-again`) and a `batch` job (`batch`):
  1. The write of the `Node.UpdateAlloc` sets `failed`, and makes `alloc-failure`, `pending`.
  2. The scheduler writes `alloc-reschedule`, `pending`, `created for delayed rescheduling`, with `alloc-failure` as `PreviousEval` and `WaitUntil` the end of the task plus the delay.
  3. Its plan gives the failed allocation the `FollowupEvalID` of that one. `alloc-failure` gets it as `NextEval`, and is `complete` with `RescheduleLater` 1; `Ignore` counts this allocation and the others that stay. There is no `DesiredTransition`.
  4. At `WaitUntil` `alloc-reschedule` runs. One plan places the replacement, stops the failed one and links the two; then it is `complete`, with `Place` 1 and `Stop` 1. Without room it makes a blocked `queued-allocs` in between, which does the same later (`no-room`).
  5. If the replacement fails it starts again at 1, until the attempts are used up: then the write of step 1 makes no evaluation. It also ends when the next delay is longer than the interval, see below.
- **With a delay of 1 s** there is no `alloc-reschedule`: `alloc-failure` places the replacement itself, less than half a second after the end of the task. With 2 s there is one. Where between the two it changes was not recorded. At ronin `alloc-failure` places it if 1 s or less is left. What replaces an allocation whose node is away was recorded only with a delay of 5 s. There ronin always makes an `alloc-reschedule`, also for 1 s: the replacement comes as soon as there is room, or with the next plan if one is refused, and not only once `lost_after` is over.
- **How the delays grow:** from the `Delay` of the last events, not from their number, so they go on once old events are gone. "The last events" are those in the tracker of the failed allocation. `exponential` doubles the last one (1 s to 64 s, and 128 s with 6 events in the list), `fibonacci` adds the last two (1, 1, 2, 3, 5, 8, 13, 21, 34 s), `constant` stays; none goes over `max_delay` (`fibonacci-capped`: 5, 8, 8, 8 s with a `max_delay` of 8 s).
  - **When events have left the interval** `exponential` doubles the last one that is left, also if it is the only one (`exponential-drops`, `exponential-drops-all`). `fibonacci` adds the last two that are left; if there is only one, the next delay is `delay` again, whatever that one was: 3 s after one of 24 s (`fibonacci-drops`), and 3 s each time where there is never more than one (`fibonacci-drops-all`).
  - **With `attempts`, a delay longer than the `interval` ends it,** though attempts are left: with 30 s one of 24 s was placed (`fibonacci-drops`) and one of 32 s was not (`exponential-drops-all`), with 40 s one of 32 s was and one of 64 s was not (`exponential-drops`). Here the failure does make an `alloc-failure`, but it is `complete` with `Ignore` 1, without an `alloc-reschedule`, and the allocation stays `run` and `failed`. A delay of just the interval was not recorded. ronin places after one of just the interval, which is its own choice. After a longer one it does as recorded, with the `alloc-failure` too. So a block with `attempts` and an `interval` of 0 never reschedules; such a block is refused (below), but a job from before that check may have one.
  - **They start again** with the first delay if the last one was `max_delay` and the allocation ran for long enough after it. With a `max_delay` of 8 s one that ran for 6 s waited 8 s again, each time (`capped-6`), and one that ran for 10 s or more only 1 s, then 2 s, 4 s (`capped-10`, `capped`). With `fibonacci` they are 1, 1, 2, 3 s after it (`fibonacci-10`): the delay of 8 s before is not added to the first. Where between 6 s and 10 s it changes was not recorded, nor from when it counts: the start of the task, or the time when the allocation was placed. In `exponential`, where `max_delay` was not reached, one ran for more than 70 s after a delay of 64 s, and the next delay was 128 s.
  - ronin does the same. Inferred is that it starts again if the allocation ran for `max_delay` or longer, from the first start of a task to the last end of one; not if its client did not say both.
- **What a `reschedule` block may say** (`fixtures/api/recorded/reschedule.json`, 114 answers of register and `/v1/validate/job`, and the seven blocks of the run `again`). The errors come in this order:
  1. `Interval must be a non zero value if Attempts > 0`, for an `interval` of 0; then, with `unlimited` and `attempts` together, `Reschedule Policy with Attempts = 3, Interval = 15s, and Unlimited = true is ambiguous` and `If Attempts >0, Unlimited cannot also be set to true`.
  2. `Delay cannot be less than 1s (got 0s)`.
  3. `Invalid delay function "sometimes", must be one of ["constant" "exponential" "fibonacci"]`, for an empty one too.
  4. `Max Delay cannot be less than 1s (got 5s)`, where the time in brackets is the `delay`, not the `max_delay`; then `Max Delay cannot be less than Delay 5s (got 0s)`. Neither with `constant`.
  5. `Interval cannot be less than 15s (got 14s)`.
  6. If the attempts do not fit into the interval, and 2 to 4 gave no error: `Nomad can only make 1 attempts in 15s with initial delay 10s and delay function "constant"`, for the other functions `… initial delay 10s, delay function "exponential", and delay ceiling 1h0m0s`; then `Set the interval to at least 30s to accommodate 3 attempts`.
  - *1 counts only with `attempts`, 5 and 6 only without `unlimited`;* and a block that reschedules nothing (`attempts` of 0 without `unlimited`) is taken whatever else it says. Negative values of both count as 0: that is inferred, as the file has none.
  - *A `system` or `sysbatch` job* may have no block, not even an empty one: `System or sysbatch jobs should not have a reschedule policy`, and nothing else is said about it. Such a job is read back with `null`, which is none.
  - *A warning* comes with `unlimited` and a low `delay`, also beside errors: `Group "grp" has warnings: 1 error occurred:`, and in the next line `* Reschedule policy has unlimited attempts enabled and a low delay; reschedule thrashing possible`. A delay is low below 5 s: 1, 2, 4 and 4.999 s warn, 5, 6 and 9 s do not, for `service` and `batch`, by register and `/v1/validate/job` alike (`job-warnings`, with `constant`; the other functions were not recorded with 1 s to 9 s). Below 1 s the block is refused too. It comes before the warnings about services (`both`). ronin does the same; with several groups it puts those of all blocks first, which is inferred from one group.
  - *What is missing* has the default of the job's type. So `attempts` alone is refused for a `service` job, whose default is `unlimited`, and `unlimited = true` alone for a `batch` job, whose default has one attempt; and `delay_function = "exponential"` alone is refused for a `batch` job, whose `max_delay` is 0.
  - *The time that attempts need* is not the sum of their delays. With `constant` it is that many delays. With the others the `n`th attempt needs the `n`th delay, as long as that is not over `max_delay`: with 10 s and `exponential` 10, 20, 40, 80 s, with `fibonacci` 10, 10, 20, 30, 50 s. From the first delay that is over it each attempt needs one `max_delay` more: with `exponential` more than the last delay before, so with a `max_delay` of 25 s 10, 20, 45, 70 s; with `fibonacci` counted from 0, so 10, 10, 20, 25, 50, 75 s. With `exponential` the interval has to be longer than that, with the others it may be just as long. The rule is inferred; it gives each recorded answer, and did so for 140 blocks with random values, which are not in the file.
  - ronin does the same, with the same texts, when a job is registered, validated or planned (since 2027-01-02). A job that is stored already is not checked again and goes on as it is, but a delay below 1 s counts as 1 s (ronin's own). Since what is left of a delay is not waited for if it is 1 s or less, that bounds only delays that grow: a `constant` one is still replaced at once.
  - *What ronin leaves out is an overflow.* If the time that the attempts need is longer than 64 bits of nanoseconds (with `exponential` its `n`th delay without a `max_delay`, so 31 attempts with 10 s, 30 with 30 s), ronin does not compare it with the interval. The reference goes on with a wrong number: it refuses some of these blocks (`Set the interval to at least -10s`; the two of `reschedule-deviations.json`) and takes others, as ronin does (`exp-31-in-86400s-by-30s-to-3600s` and `con-1000000000-in-15s-by-10s-to-3600s` of `reschedule.json`).
- **`alloc stop`** sets `DesiredTransition.Migrate`, with an evaluation `alloc-stop`.
  - One that runs is replaced at once, with the link but without a tracker, whatever the delay (`stop-running`, 1 min).
  - For one that has failed and waits for its delay that evaluation changes nothing; the replacement comes when the delay is over (`stop-waiting`, 1 min). One that is not rescheduled stays as it is (`stop-never`).
  - It uses up no attempt: with `attempts = 1`, stopped once, the next failure was still rescheduled (`stop-counts`).
- **A failure while the deployment runs,** at the reference (`again-service`, and `rolling` with three failures: 5 s, 10 s, 20 s): `alloc-failure` changes nothing. The deployment watcher then sets `DesiredTransition.Reschedule`, and its evaluation still waits for the delay: it has `RescheduleLater` 1, and the replacement comes 5 s after the end of the task.
  - ronin does the same: until the watcher has set it the scheduler leaves the allocation alone, and then the delay counts as without a deployment. Not recorded, and ronin's own:
    - a paused deployment holds nothing back, since the watcher does not look at it;
    - a failed canary that waits for the promotion is rescheduled so too, as a canary;
    - what has failed and was not healthy before holds its place of `max_parallel` until its replacement is healthy;
    - a deployment fails with `Failed due to unhealthy allocations` as soon as an unhealthy allocation has failed for good, be it for `attempts` (recorded) or for a delay longer than the `interval`. One that failed for good without having been called unhealthy does not: then the progress deadline decides;
    - an allocation that fails just as its deployment ends may be left without the mark. The watcher, a new leader's too, then makes one more `deployment-watcher` evaluation of the job, unless a follow-up waits;
    - in the event stream the mark is an `AllocationUpdateDesiredStatus`, with its evaluation, as at the reference. Only if the same entry also changes a deployment or a health that was set by hand, all its events are `DeploymentStatusUpdate`. An entry of an earlier build is called the same if it is applied again.
- **When it is due:** the delay counts from the `FinishedAt` of the task (`rpc.md` §4). ronin does the same: as recorded.
- **None if a deployment ran when the node went.** Their allocations became `unknown`, and no replacement was planned: the only evaluation that waits is `max-disconnect-timeout`.
  - `back-early` differs from `back-best` in two things: the deployment runs, and the allocation has no health yet.
  - `back-healthy` has the group of `back-best`, whose allocation is `healthy`, and a second group that keeps the deployment running. Neither group got a replacement, so the missing health is not what it takes.
  - **Nor does one come once the deployment has ended,** while the client was still away: made to fail, with the allocation healthy or not (`healthy-failed`, `open-failed`), or successful, through another group or by a call that says that the `unknown` allocation is healthy (`healthy-succeeded`, `open-succeeded`). The evaluation `deployment-watcher` of that end had `Ignore` 1, and so had another one that `job eval` made after it. More than 20 s later, with a delay of 5 s, there was none. What is left is the end of `lost_after`; this is inferred, since no run waited for it here.
  - ronin does the same. What it goes by is the evaluation that `FollowupEvalID` names: the one that finds the allocation on a node that went asks for an `alloc-reschedule` only if no deployment of the job's version runs, and a later one places a replacement only if it names one whose time has come, or one that is gone since, collected or deleted (not with `replace = false`). One that was deleted leads to a replacement also if a deployment had held it back. So it is in the state, and a new leader knows it too.
  - An allocation that an earlier build of ronin called `unknown` names none: it gets a `max-disconnect-timeout` with the next evaluation of its job, and no replacement before that. Without an evaluation it is `lost` when its node goes `down`, which is once its time is over and no other allocation waits.
- **`replace = false`** (`back-alone`, `late-alone`): no replacement while it is `unknown`. When `lost_after` is over it is `lost` and replaced all the same.
- **Each allocation has its own `lost_after`:** `back-short` is `lost` after 10 s, while the node stays `disconnected` for the others. ronin does the same. Its own: what counts is the version of the job that the allocation has.
- **A replacement that fails while the client is away** (`chain-*`: P is `unknown`, R has failed, R2 runs) is replaced as any other, with both events in the tracker of R2. When P is back `reconcile` does not decide: the `node-update` for `initializing`, which settles a pair, changes nothing, with `Ignore` 2. Then P is `running`, one too many runs, and one is stopped with `alloc not needed due to job update`. In the two passes that was R2, with `keep_original` and with `keep_replacement`; in an earlier one, which is not in the file, it was P, with both. What decides was not recorded. ronin differs, and keeps its own rule: `reconcile` applies through the chain, to P and R2, since the choice of the reference varied.
- **`max_client_disconnect`** alone does nothing in 2.0.7. The JSON of `nomad job run -output` has `MaxClientDisconnect` with 1 h, and `Disconnect` nil. Sent by the CLI, and sent as that JSON over `PUT /v1/jobs`, the job has nil for both at the server, and the answer has no warning (run `old-word`).
  - On a node that other jobs keep `disconnected` such an allocation is `lost` and replaced at once (`old-word` in `away`). If there are no others the node goes `down`, not `disconnected`, and the allocation is `lost` (run `old-word`, both jobs).
  - So it is the server that drops the field, whoever sends it, and a job that needs the time has to say `disconnect { lost_after }`. Both words in one job were not tried.
  - ronin does the same: it drops the field when a job is registered or planned, and a job that has it in the state already is treated as without. Only the log entries of earlier builds still read it, which would have waited for it.
- **Other types on the node that is away:**
  - `batch`: without `disconnect` it is `lost` and replaced at once (`batch-plain`). With it, it is `unknown`, and there is an `alloc-reschedule` as for a service; but when its time comes it changes nothing, and no replacement is placed (`batch-waits`). ronin does the same.
  - `system`: `unknown`, also without `disconnect`, and there is no evaluation that waits. The deployment of both jobs still ran when the node went, and ended with that plan; without one it was not recorded. Without `disconnect` the `node-update` for `initializing` makes it `lost`, and the one for `ready` places another one there, with a link and without a tracker (`system-plain`). With it, it is kept (`system-waits`). ronin does the same, and whether a deployment runs does not count. Its own: with `disconnect` it is `lost` once its time is over, with the next evaluation of the job. None waits for that while the node is away. If the node is `ready` and its client has not reported the allocation, the next evaluation of the job asks for a `max-disconnect-timeout`.
  - `sysbatch`: no evaluation, and the allocation stays `running`, with `disconnect` and without (`sysbatch-*`). ronin does the same, and such an allocation does not keep its node `disconnected` (its own).
  - All of them on a node that other jobs keep `disconnected`.
  - **On a node that is `down`,** without `disconnect` (run `jobs` of `node-interop.sh`): those of `batch` and `system` jobs are `lost` at once, as those of a service. That of a `sysbatch` job stays `run` and `running`, without an evaluation, also after the node was purged. At ronin it stays so too when the node goes `down`, until an evaluation of its job for another reason makes it `lost`. A purge makes it `lost` at once, as it does those of all types (ronin's own): no node is left that runs it.
- **Which one is kept** is decided by the `node-update` for `initializing`, before the client has said anything about its allocations. `keep_original` and `longest_running` kept the original, `keep_replacement` the replacement.
  - **`best_score`** kept the one with the higher `NormScore` on its own node in `Metrics.ScoreMetaData`. With an affinity for client-1 that was the original (`likes-1`, 0.57 to 0.07), with one for client-2 the replacement (`likes-2`, 0.07 to 0.56), both times. `back-best` agrees: 0.053 to 0.069 the first time, when the replacement stayed, and 0.053 to 0.035 the second. In two earlier passes, which are not in the file, both had the same score, and the original stayed. This is ronin's rule.
- **What the return cancels.** If the client reports the `unknown` allocation as `running`, the same write
  sets the evaluation that its `FollowupEvalID` names to `canceled`, `allocs reconnected`, also one that
  was `complete`. ronin does the same with any status that the client reports, which was not recorded: an
  allocation that is back as `failed` waits for the delay of its failure, and the end of `lost_after`
  must not pass for that. If several allocations wait for one evaluation it stays until the last of them is
  back, and a `max-disconnect-timeout` stays as long as any allocation of the job that is wanted is `unknown`:
  one that also waits for its replacement does not name it. A `max-disconnect-timeout` beside an `alloc-reschedule` is not named there, and was
  still `pending` when the run ended, also after its job was stopped; its time, 1 h later, never came.
- **Why `reconnect` fails:** as far as seen, because it runs while the node is still `initializing`. The made-up nodes of `node-interop.sh` (run `returns`, five `batch` jobs, `replace = false`) reported their allocations and sent no heartbeat until the scheduler had nothing to do. Each `reconnect` then ended as `failed`, `maximum attempts reached (2)`, and its `max-plan-attempts` was `blocked`. The heartbeat that made the node `ready` released it, and it ended as `complete`. With a client both come within a moment, so either may be first: in the events of `away` and `lost` those that had `failed` had begun before the node was `ready`, or about then. That a plan for a node that is not `ready` is refused is inferred from this, and only where the original stays: in the run `lost` the `reconnect` of `back-replacement`, which keeps the replacement, ended as `complete` while the node was still `initializing`, both times. In the run `away` of `node-interop.sh` one allocation of a node was reported while it was `initializing`, and its `reconnect` failed; the other one once the node was `ready`, and that one was `complete`. ronin has the `reconnect`, which does not fail, as its plan places nothing and only a new allocation can be refused, and so no `max-plan-attempts` after it; in the end the allocations are the same.
- **What varies.** `reconnect` ends as `complete`, or as `failed` with a `max-plan-attempts` after it (see above). Where the original stayed it failed in 7 of 13 cases, where the replacement stayed in none of 3. (In two earlier passes, which are not in the file: 10 of 11, and none of 3.) Of the 7 `max-plan-attempts` 1 was `complete` and 6 `canceled`, `canceled after more recent eval was processed` (earlier: 6 and 4). In a later run `reconnect` failed in 2 of 6 cases where the original stayed, in none of 2 where the replacement did; of the 2 `max-plan-attempts` one was `complete`, the other `failed`, with a second one after it that was `complete`. In the end the allocations were the same.
- **ronin's triggers:** failed allocations that are due within a second after the first share its evaluation, at the time of the first; that is ronin's own, as no recording has two failures at once. Each end of a `lost_after` has its own, as an allocation is lost at that time and no moment before. If several allocations wait for different times `NextEval` names the evaluation of the first.
- **The evaluation that waits is asked for again** if it is gone, has ended, or comes later than the delay is over, as after a shorter `delay` with a new version. That is ronin's own too. One that comes earlier replaces the allocation all the same. One that an earlier build left waiting, as `alloc-failure` and without a description, runs at its time.
- **A failed allocation whose replacement finds no room** stays `run` at ronin too, with a blocked evaluation and the tracker that says `no placement`. It is due from then on, also if its `reschedule` block has a longer `delay` later, but not if that allows no replacement any more (ronin's own). One that is away gets no such tracker.
- **Not recorded:** canaries on a node that is away, `stop_on_client_after`, a `batch` job that a drain cannot place elsewhere, and another version whose allocation finds no room. For this last one ronin keeps the old allocation, which runs on. A `batch` job that a drain cannot place elsewhere is stopped at the deadline all the same, and its evaluation blocks (provisional).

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
- **A replacement that the leader refuses:** see "Plans that are refused" below.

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

## Plans that are refused

Workers plan on their own view of the state, so the leader checks each plan before it is written, and each server checks it once more as it applies the entry. What the reference checks was not recorded; only what follows from too many refusals is ("When an allocation ends or its node is away", `max-plan-attempts`). All of this is ronin's own.

- **New allocations** are refused on a node that is gone, not `ready`, ineligible or drains, or has no room for them, and all those of a job that was stopped meanwhile. A node that refuses one refuses all that the plan has for it. This holds for each type of job: the scheduler gives no type a new allocation on an ineligible node. What is there already is not refused for its node: an update in place, a stop, and the marks `unknown` and back.
- **What a new allocation replaces** is stopped only together with it: after an update, a drain, `alloc stop`, a failure, or the end of `lost_after`, and so is one that it preempts. If the new one is refused, the old one runs on, and the next plan replaces it with the same `PreviousAllocation`. So a client on another node always waits for the end of the old task.
- **Applied in any case** is a stop without a replacement (the job was stopped, `count` is lower), and that of an allocation that is lost with its node, which is `down` or gone. What then fills its place has no `PreviousAllocation`.
- **No node gets more than it has room for.** Room that an allocation would have freed stays taken if its stop is dropped, and that can refuse another new allocation of the same plan. Two plans that were made from the same state are checked one after the other.
- **One that has ended by itself since the plan was made stays done:** an allocation of a `batch` or `sysbatch` job that is `complete` or `failed` is not stopped then, and the replacement is left out. But if the job has another version by now, that one runs: for a `sysbatch` job always, for a `batch` job if the allocation has failed.
- **`distinct_hosts` and `distinct_property` hold, too.** If a live allocation of the job stays because its stop is dropped, the plan places nothing beside it that may break such a constraint: with `distinct_hosts` nothing on its node, with `distinct_property` nothing at all, of the job or, if the constraint is in the group, of the group. One that has ended is not counted. The next plan counts what is there.
- **With `all_at_once`** one refusal refuses all new allocations, and what they would have replaced runs on. What belongs to none of them is applied as in any other plan: a stop without a replacement, an update in place, a mark.
- **An update of a `system` or `sysbatch` job** keeps its pace: an evaluation makes no `rolling-update` evaluation if the job has one that waits and is due no later than the new one would be, and `max_parallel` counts for all plans of an evaluation together. So if another evaluation of the job replaces allocations while one waits, the next batch comes when that one is due, which can be sooner than `stagger` after it. Two wait only if the later version of the job has a shorter `stagger`: it holds at once, and the older evaluation stays until it is due.
- **After a refusal** the worker waits for the state that the plan was checked against and plans again. An evaluation has 5 plans, one of a `batch` job 2, as recorded; those of `system` and `sysbatch` jobs were not recorded and have 5. After the last one the evaluation is `failed`, `maximum attempts reached (5)` or `(2)`, and its `BlockedEval` names a new one, `max-plan-attempts`, which was written just before (the texts as recorded).
- **When that one runs:** 30 s after it was made, whatever changes before; a new leader keeps the time. So a job whose plans are always refused makes 5 plans in 30 s, and one `max-plan-attempts` after the other. At the reference one ran as soon as its node was `ready`; whether anything else releases it was not seen. A job has one blocked evaluation at most: a newer one replaces it, and an evaluation of the job that places everything cancels it, `canceled after more recent eval was processed`, as recorded.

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
