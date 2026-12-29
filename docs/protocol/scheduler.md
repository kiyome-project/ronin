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
- **It is not a bound on the time.** The worst input that was found took 49 s up to it, in a release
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
| `reschedule` | – | – | – | open: needs a capture sequence for failed allocations |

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
- **`reschedule`.** It needs a capture sequence for failed allocations: fail one, then record the
  evaluation that replaces it.
- **Not covered:** preemption, devices, host volumes, CSI and `spread` blocks. These are
  candidates for the next corpus round.
