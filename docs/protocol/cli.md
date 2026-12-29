# CLI

Status: Phase 1 baseline for the global options, errors, hints and the list commands (`status`, `job status`, `eval list`, `node status`), and the recorded job reads (`job status <id>`, `job inspect`, `job history`, `job allocs`, `job deployments`, `alloc status`, `eval status`; C2, built). The job writes (`job validate`, `job plan`, `job run` and its monitor, `job eval`, `job scale`, `job revert`, `job stop`, `job dispatch`, `job periodic force`; C3, built). The node commands (`node status <id>`, `node eligibility`, `node drain` and its monitor; C4, built). `operator raft` and `status <identifier>` (C5, built). The Phase 1 flags of the public command pages that the earlier scenarios leave out (C6): recorded and built, the job, eval and `status` ones in C6 Task 22, the node ones in Task 23. What a cluster shows (C6 Task 24): recorded on three servers and two clients, and built. Later commands follow in the same form: scenario, recording, then this document.

## Sources (CR-1, CR-2)

| Source | Licence | Used for |
|---|---|---|
| Nomad CLI documentation, https://developer.hashicorp.com/nomad/commands | public docs | Command names, flag names and their meaning |
| Recordings of the `nomad` 2.0.7 CLI against the 2.0.7 reference agent: `fixtures/cli/recorded/*.json`, made by `fixtures/cli/record.sh` from `fixtures/cli/scenarios/*.toml` | observed | Everything under "Observed" |

Help and usage text is outside compatibility (CR-6): ronin writes its own. A recorded step marked `usage = true` keeps the reference's usage text only as evidence of flag names; a replay compares its stderr and exit code, not its stdout.

Citations name a recording step as `<scenario>/<step>`, e.g. `cli-lists/eval-list-json`.

## Recording procedure

- `record.sh` runs on the host. For each scenario it restarts the `reference` compose profile after the egress probe (`fixtures/README.md`, "Network isolation"), waits for a ready node, and starts the recording proxy (`cargo xtask fixtures cli-proxy`) in the dev container with port 4747 published (`PUBLISH=4747:4747 ./dev …`).
- The reference CLI runs inside the profile's relay container (`nomad-reference-cli` or `nomad-cluster-cli`, no agent; `podman exec`, no tty) with `NOMAD_ADDR=http://host.containers.internal:4747`, so every request passes the proxy, which forwards it unchanged to the agent on `:4646` and logs the exchange. Steps with `address_override = true` bring their own address instead.
- Before a step, the proxy runs the step's `setup` API calls (API scenario steps, with their `wait` rules) directly against the agent; they are not recorded. The list steps of `cli-lists` run only after the jobs' allocations run and their evaluations are complete; the two jobs are registered one after the other, because the second evaluation's `SnapshotIndex` otherwise races the first job's writes.
- `cargo xtask fixtures cli-assemble` joins the proxy log with each step's stdout, stderr and exit code and normalises them (`normalize_cli` in `xtask/src/cli_fixtures.rs`). A replay must apply the same rules to ronin's output, after putting its own address in place of `<cli-addr>`:
  - The CLI's own address (`NOMAD_ADDR`, the proxy's `http://host.containers.internal:4747`) becomes `<cli-addr>` in stdout and stderr, except in steps with `address_override`.
  - UUIDs become `<uuid:N>` by first appearance, and an 8-character prefix of a known UUID `<id8:N>` with the same N.
  - Times keep their width and format. An RFC 3339 time (not Go's zero time) shows `2000-01-01T00:00:00`, then `.999999999` if it had a fraction (Go drops trailing zeros, so the fraction's length follows the value), then its offset unchanged (`Z`, `+05:30`). Unix nanoseconds (19 digits) show `1000000000000000000`. Bodies therefore stay valid JSON.
  - IPv4 addresses outside 127.0.0.0/8, with or without a port (after `:`, or `%3A` in a query), keep their width: every digit becomes `0` (`10.89.5.2` → `00.00.0.0`, so the `Address` column keeps its width; `address=10.89.240.11%3A4647` → `address=00.00.000.00%3A0000`). Loopback addresses stay as they are. The node's address was `10.89.5.2` in every recording so far.
  - `15s ago` forms become `<ago>`.
  - The members of Go maps, the objects under a key in the scenario's `map_keys` (`Drivers`, `Attributes`, `QueuedAllocations`, `DesiredTGUpdates`), are sorted by key, in bodies and in stdout, keeping the text of every key and value, because Go writes map keys in random order (see `-json` below). Every other object, a struct's, keeps its key order as printed.
  - A scenario's `[normalize] volatile_keys` apply to JSON bodies (`stats` of `/v1/agent/self`; `Pids` of `/v1/client/allocation/<id>/stats`, keyed by process ID). `cli-nodes` masks only the members of `stats` that change (its timings, counters and indexes, as `fixtures/api/scenarios/agent.toml` does) and keeps the rest, `stats.client.node_id` included.
  - Arguments with captured values: a step's argument `${name}` (or `${name:8}`, the first 8 characters) is a value a setup call captured (an allocation or evaluation ID the agent picked). The recording keeps the argument normalised like stdout (`<uuid:N>`, `<id8:N>`), and a replay restores it. Since C6 Task 24 every argument is normalised so, also one written out (the fixed node IDs and addresses of `cli-cluster`); recordings assembled before keep their literal arguments, which hold no ID or address. UUIDs are numbered over the whole recording before anything is normalised, so a short ID that shows before its full form (an argument, a `prefix=` query) maps too.
  - Lists the agent orders by a random ID: in bodies, an array of objects whose `ID` is a UUID is sorted by `CreateIndex`, ascending; one without `CreateIndex` by `ID` (the raft configuration's `Servers`, listed in a different order per run) (`/v1/job/<id>/allocations`, `/evaluations`, `/deployments`, `/v1/evaluations` list them by ID). The CLI's own output keeps its order, which is a fact (below: newest first).
  - Measured values: numbers under a scenario's `measured_keys` (`AllocationTime`, `RSS`) become `0` in bodies and in `-json` stdout; the text derived from them becomes `<measured>`: the value of an `Allocation Time` line and a memory amount before `/` (`1.4 MiB/32 MiB` → `<measured>/32 MiB`).
  - Relative times and measured values change width, and with them the padding of their table or key block: in a block (lines between blank lines) with an `<ago>` or a `<measured>`, every run of two or more spaces becomes two (the `Task Resources` header is padded for the real memory cell, which ronin never sees). Such blocks keep their column order and texts, not their alignment; the alignment is checked in the `-verbose` steps, which print absolute times, except in blocks with a `<measured>` value (the first key block of `cli-alloc-eval/alloc-status-verbose`).
  - Go maps inside text output (the job JSON of `job history -full`, from a line `{` to the next line `}`) are sorted like `-json` output.
  - Job files: the steps of `cli-job-writes` (and later scenarios) name JSON job files, and `cli-phase1-flags/dispatch-payload` a payload file, as `/jobs/<file>`; `record.sh` copies `fixtures/cli/jobs/` there in the relay container.
  - Raft indexes (Q15): they differ between runs when the client's writes interleave differently with a step's (`cli-job-writes` drifted by one from `run-monitor` on). A scenario's `[normalize] index_keys` turn every index of the recording into its ascending rank among the recording's indexes, as a number, so that a replay serves it and the CLI sends it back unchanged: the response body members under those keys, the `x-nomad-index` header, `index=` in queries, and the indexes `job plan` prints (`Job Modify Index: <n>`, `-check-index <n>`). 0 stays 0; request bodies keep the user's numbers (`-check-index 5`). Since C6 also the same members in `-json` stdout (`"CreateIndex": 9`, indented) and the index an agent names when `-check-index` does not match (`conflicting job modify index: <n>`, in the text body and stderr; `cli-phase1-flags/job-inspect-json`, `scale-check-index`). The replay needs no rule for them. `cli-job-writes`, `cli-job-plan` and `cli-phase1-flags` set `index_keys`; the earlier recordings keep their raw indexes, which were the same in every run.
  - A periodic or dispatched child job's ID carries its launch time in Unix seconds and, dispatched, a random suffix of eight hex digits: `cron/periodic-1797800109` and `dispatch/dispatch-1797800109-f4a2a04a` show `periodic-1000000000` and `dispatch-1000000000-00000000`, also in paths and hints (`dispatch%2Fdispatch-…`).
  - The monitor's allocation lines are kept as printed; they do not follow the API body, which lists allocations by ID (random) and is stored oldest first. See "The monitor" below for the recorded order.
  - Body lists sorted by `CreateIndex` break ties by `Name` (Q18: allocations placed by one plan share a `CreateIndex`). No recorded body has such a tie yet.
  - Node values (C4, Q20): the value of an `Uptime` line (the host's uptime, from `/v1/client/stats`) and the CPU use under `Host Resource Utilization` (`379/4000 MHz` → `<measured>/4000 MHz`) become `<measured>`; in `cli-nodes` the host stats' numbers (`Uptime`, `CPUTicksConsumed`, each CPU's `Idle`, `System`, `User`, `TotalPercent`, `TotalTicks`, and `Used`, `Free`, `Available`, `UsedPercent`, `InodesUsedPercent`), the node's `StatusUpdatedAt` (Unix seconds) and the allocation's `AllocationTime` and `RSS` are `measured_keys`; the totals (`Memory.Total`, `AllocDirStats.Size`) stay. `ComputedClass` (a hash over the node's attributes) and `Pids` are volatile. The memory rule above skips the block that starts with `Allocated Resources`: its memory and disk (`32 MiB/12 GiB  300 MiB/92 GiB`) are sums over the node's allocations, not measured, so they and the block's padding are kept and checked.
  - The node attribute `os.signals` is a Go set joined with commas, in a different order per run: a comma list of `SIG…` names is sorted, in bodies, `-json` and the `-verbose` attribute block.
  - `server members -verbose` (and `-detailed`) prints each member's tags as a Go map, `key=value` pairs joined with commas in a different order per run: a comma list of `key=value` pairs that ends a line is sorted.
  - `node drain`'s monitor runs two watchers side by side, one over the node's allocations and one over the node (below). Their output lines and the proxy's log of their blocking reads race: of four runs on 2026-12-21, three printed `Drain complete for node <id>` before the allocation's `status running -> complete` and `All allocations … have stopped` lines and one after them, and the node read was logged before or after the last allocation read. So the `Drain complete` line moves after the allocation lines (`<time>: Alloc "…`, `<time>: All allocations on node …`) that directly follow it, and nowhere else: printed before `Ctrl-C to stop monitoring` or `drain strategy set`, it stays there and the replay sees it. A blocking node read (`GET /v1/node/<id>?index=…`) moves to the end of its step's exchanges, in the recorder only.
  - **The replay compares ronin's requests in the order sent and does not reorder them** (`crates/ronin-cli/tests/compat_cli.rs`). So ronin's drain monitor must be sequential: it watches the node's allocations until all have stopped and only then makes its blocking node read, from the drain answer's `Index`. Two concurrent watchers, as the reference runs, would replay in a random order.
  - `status`'s answer to a prefix that matched in several search contexts (`Multiple matches found for id …`) prints one block per context in Go map order: of ten probe runs on 2026-12-21, four printed `Jobs:` first and six `Nodes:`. The blocks after the first line are sorted.
- `cli-job-writes` runs its steps on one agent, in order; a step after a change waits in its setup until no evaluation is pending and no allocation is pending or stopping (`/v1/evaluations?filter=…`, `/v1/allocations?filter=…`, both `[]`), and `plan-unchanged` also for the successful deployment. Without the allocation wait, the stopped job's status write landed before or after `stop-purge`'s lookup depending on the run.
- `cli-nodes` runs its steps on one agent, in order; the node ID is captured by each step's setup that needs it. A step after a node change first undoes it in its setup (drain off with `MarkEligible`, eligibility `eligible`), and after a drain first waits for the node's `LastDrain.Status` to be `complete`. Recorded twice on 2026-12-21 after the rules above; both compared equal (two earlier runs, before them, are the source of the race facts). Recorded three more times on 2026-12-21 with the narrower `volatile_keys` above, the last two also with `stats` and its members in `map_keys` (the agent already sends them sorted): all three compared equal, and against the earlier recording only the `stats` objects of the seven `/v1/agent/self` answers changed.
- `cli-phase1-flags` runs its steps on one agent, in order; every step names its command page in the scenario. The node steps come first. `drain-monitor` drains the node while a batch allocation runs (a drain stops batch allocations only at its deadline, here 10 s), so the monitor sees the allocation stop; it runs before every other drain, because the agent writes a drain's node events late (`Node drain complete` got a raft index after the next step's job registration) and they raced the batch allocation's writes. The job steps keep every change of `web` in place or to one added or stopped allocation (version 1 changes the priority): a replaced allocation on the one node stops and its successor starts a few milliseconds apart, the client reported both in one write in one run and in two in the next, and the job summary's `ModifyIndex` shifted every later index by one. The `job run` flags register their own batch job `run`. Indexes the recording ranks also cover `AllocModifyIndex`, `NodeModifyIndex` and `LastAllocUpdateIndex`, which drifted by one between runs; `SnapshotIndex` is volatile (the scheduler's snapshot of `scale-detach`'s evaluation landed on a different index; no step prints it). `node status -stats` adds the rule that a `User`, `System`, `Idle`, `Available`, `Used` or `Free` line's value becomes `<measured>` (the host's CPU and memory, from `/v1/client/stats`; `Total` stays). After these rules it was recorded three times on 2026-12-21 and all three compared equal; three earlier pairs, before them, are the source of the races above.
- `cli-operator-status` runs its steps on one agent, in order. The raft steps run first, on the fresh agent. The setup of `status-job` registers the service job `web`, waits for its deployment and for the cluster to settle, and captures the node, allocation and evaluation IDs for the later prefix steps. The last step registers a batch job whose ID is the node's full ID, so that the node's 8-character prefix matches a job and a node. Recorded three times on 2026-12-21; all three compared equal. An earlier pair of runs had `status 1` in place of `status x`: in one run `1` matched two evaluations, in the other nothing, so the one-character step uses a letter that is no hex digit.
- `cli-cluster` runs on the `reference-cluster` profile (`profile = "reference-cluster"` in the scenario): servers `nomad-server1` (node ID `5e000003…`, `10.89.240.12`), `nomad-server2` (`5e000001…`, `.13`) and `nomad-server3` (`5e000002…`, `.11`), whose names, IDs and addresses sort in three different orders; clients `nomad-client1` (`cc000001…`) and `nomad-client2` (`cc000002…`, registered after the first). The IDs are written where the agents keep theirs before they start. The profile is isolated from every other network (`fixtures/README.md`, "Network isolation"): `record.sh` runs the egress probe in place of each agent, with the agent's own compose settings, before any agent starts, then waits for a leader, three voters, two ready nodes and 30 s without a node write (each client writes its node once more some seconds after it is ready; the first pair of runs differed by that write). The CLI runs in `nomad-cluster-cli`, which forwards the host's `127.0.0.1:4646` to `nomad-server1` (no IP forwarding between its networks). Which server wins the election differs per run, and with it the `X-Nomad-LastContact` of a follower's stale reads, so the steps that need it first hand leadership to `nomad-server1` (`transfer-leadership`, then a wait on `/v1/status/leader`): no step compares an election's outcome, and the `State` column is compared (CLI core plan R6). `drain-cancelled` cancels its drain from a second CLI call made 5 s into the step, past the proxy (`alongside`; its output `Node "<id>" drain strategy unset` is not part of the recording). The node MACs are fixed too (`NodeResources.NodeNetworks`). After these rules it was recorded twice on 2026-12-21 and both compared equal.
- Each scenario was recorded twice on fresh agents, and the recordings compared equal (`cargo xtask fixtures diff`), on 2026-12-20. `cli-basics` and `cli-lists` were recorded again with `Options` and `Tags` in `map_keys` (Go maps of `/v1/agent/self`), byte for byte as before. `cli-job-reads` was recorded again twice with the steps `job-status-all-json` and `job-status-all-template` added at its end; both runs compared equal, and every earlier step stayed byte for byte as before (2026-12-20). `cli-job-writes` was recorded three times on 2026-12-20; all three compared equal. `cli-job-plan` was recorded twice on 2026-12-20, after `AllocationTime` became measured and `ClassEligibility` volatile; both compared equal.

## Observed (nomad 2.0.7)

### Global options and environment

The general options, as the reference's usage text lists them (`cli-basics/unknown-flag`, stdout): `-address`, `-region`, `-namespace`, `-no-color`, `-force-color`, `-ca-cert`, `-ca-path`, `-client-cert`, `-client-key`, `-tls-server-name`, `-tls-skip-verify`, `-token`. The environment variables it names: `NOMAD_ADDR`, `NOMAD_REGION`, `NOMAD_NAMESPACE`, `NOMAD_CLI_NO_COLOR`, `NOMAD_CLI_FORCE_COLOR`, `NOMAD_CACERT`, `NOMAD_CAPATH`, `NOMAD_CLIENT_CERT`, `NOMAD_CLIENT_KEY`, `NOMAD_TLS_SERVER_NAME`, `NOMAD_SKIP_VERIFY`, `NOMAD_TOKEN`. The usage text gives the default address as `http://127.0.0.1:4646`. `status` adds `-verbose` and `-ui`.

- `NOMAD_ADDR` sets the address like `-address` (every recorded step reaches the proxy through it; `cli-basics/unsupported-scheme`).
- `NOMAD_CLI_SHOW_HINTS=0` turns hints off (`cli-basics/hints-off`).

### Exit codes and usage errors

| Invocation | Exit | Output | Step |
|---|---|---|---|
| `nomad` (no command) | 127 | usage on stdout, stderr empty | `cli-basics/no-command` |
| `nomad nope` (unknown command) | 127 | the same usage as with no command, stderr empty | `cli-basics/unknown-command` |
| `nomad job` (group, no subcommand) | 1 | the group's usage on stdout, stderr empty | `cli-basics/group-without-subcommand` |
| `nomad status -nope` | 1 | stderr `flag provided but not defined: -nope` then `Error parsing arguments: "flag provided but not defined: -nope"`; the command's usage on stdout | `cli-basics/unknown-flag` |
| runtime errors (below) | 1 | stderr | |

No request is sent for any of these.

### Go `flag` parsing

- `--verbose` is accepted like `-verbose` (`cli-basics/double-dash-flag`, `cli-lists/status-double-dash-verbose`: the same request and output as `status-verbose`).
- Flag parsing stops at the first positional argument: `nomad job status web -json` prints `This command takes either no arguments or one: <job>` and `For additional help try 'nomad status -help'` on stderr (sic: `status`, not `job status`), exit 1, and sends no request (`cli-basics/flag-after-positional`).
- `-status=bogus` is passed on as `status=bogus` without a check; the empty answer prints `No evals found`, exit 0 (`cli-lists/eval-list-bogus-status`).

### Transport errors

- Refused connection: `Error querying jobs: Get "http://127.0.0.1:1/v1/jobs": dial tcp 127.0.0.1:1: connect: connection refused`, exit 1 (`cli-basics/refused-address`).
- Unknown scheme: `Error querying jobs: Get "nope://x/v1/jobs": unsupported protocol scheme "nope"`, exit 1 (`cli-basics/unsupported-scheme`, set through `NOMAD_ADDR`).

### Requests

The client sends `User-Agent: Go-http-client/1.1` and `Accept-Encoding: gzip` (every exchange's `request_headers`).

Unrecorded, from the public API docs (https://developer.hashicorp.com/nomad/api-docs): the region goes on a request as the `region` query parameter, a namespace as the `namespace` query parameter, and an ACL token in the `X-Nomad-Token` header. No recorded step sets `-region` or `-token`. The query encoding (keys sorted, Go's query escaping) follows the recorded `namespace=%2A` and `per_page=20&prefix=web` and the public docs; other characters are unrecorded.

`-tls-server-name` / `NOMAD_TLS_SERVER_NAME` (ronin, C6, CLI core plan R4): ronin connects to the address and verifies the server certificate against the given name; the Host header and every error text keep the address. No recording uses TLS ("Rulings (C6)").

| Command | Requests | Step |
|---|---|---|
| `status` | `GET /v1/jobs`, then `GET /v1/agent/self` when a hint is printed | `cli-lists/status` |
| `job status` (no ID) | `GET /v1/jobs` (recorded with hints off only) | `cli-lists/job-status` |
| `status -namespace=*` | `GET /v1/jobs?namespace=%2A` | `cli-lists/status-all-namespaces` |
| `eval list` | `GET /v1/evaluations`, then `GET /v1/agent/self` when a hint is printed | `cli-lists/eval-list` |
| `eval list -per-page 1` | `GET /v1/evaluations?per_page=1` | `cli-lists/eval-list-per-page` |
| `eval list -job web` | `GET /v1/evaluations?job=web` | `cli-lists/eval-list-job` |
| `node status` (no ID) | `GET /v1/nodes`, then `GET /v1/agent/self` when a hint is printed | `cli-lists/node-status` |

`eval list -json -t x` and `-t '{{.Nope'` send the request before they fail (`cli-lists/eval-list-json-and-template`, `eval-list-bad-template`).

### Hints

- A hint goes to stderr after the output: two newlines, then `==> <text>: <url>` and a newline. Texts: `View and manage Nomad jobs in the Web UI` (`/ui/jobs`, `status`; `job status` is recorded with hints off only), `View evaluations in the Web UI` (`/ui/evaluations`, `eval list`), `View and manage Nomad clients in the Web UI` (`/ui/clients`, `node status`) (`cli-lists/status`, `eval-list`, `node-status`).
- **The URL's base is the CLI's address**, not anything from the agent (Q6): through the proxy it is `http://host.containers.internal:4747/ui/jobs` (recorded as `<cli-addr>/ui/jobs`), while the agent itself listens on `127.0.0.1:4646` and its `/v1/agent/self` body does not name the proxy (`cli-basics/hints-on`). The CLI still reads `GET /v1/agent/self` before printing a hint.
- No hint, and no `/v1/agent/self` request, after `-json` or `-t` output (`cli-lists/eval-list-json`, `eval-list-template`, `node-status-json`, with hints on), after `No evals found` (`cli-lists/empty-eval-list`), or with `NOMAD_CLI_SHOW_HINTS=0`. `No running jobs` does get one (`cli-lists/empty-status`).

### Empty lists

`No running jobs` (`status`, `job status`; `cli-lists/empty-status`, `empty-job-status`), `No evals found` (`cli-lists/empty-eval-list`), and `[]` for `eval list -json` (`cli-lists/empty-eval-list-json`).

### Tables

- A header row, then one row per item; columns are left-aligned and padded to the widest cell plus two spaces; the last column has no padding (`cli-lists/node-status-verbose`: addresses and times keep their width in the recording; `<uuid:N>` and `<id8:N>` do not, so the ID column is narrower than its padding there).
- Columns:
  - `status`, `job status`: `ID  Type  Priority  Status  Submit Date`; with `-namespace=*` a `Namespace` column after `ID` (`cli-lists/status-all-namespaces`). `-verbose` changes nothing for job IDs (`cli-lists/status-verbose`). Jobs come in the order of the API body, which is by ID here. `Submit Date` is an RFC 3339 time to the second in the CLI's local time zone: `Z` in the UTC container (`cli-lists/status`), `+05:30` with `TZ=Asia/Kolkata` (`cli-lists/status-time-zone`).
  - `eval list`: `ID  Priority  Triggered By  Job ID  Namespace  Node ID  Status  Placement Failures` (`cli-lists/eval-list`).
  - `node status`: `ID  Node Pool  DC  Name  Class  Drain  Eligibility  Status`; `-verbose` adds `Address` and `Version` after `Class` (`cli-lists/node-status`, `node-status-verbose`).
- IDs are shortened to their first 8 characters; `-verbose` prints them whole (`cli-lists/eval-list-verbose`, `node-status-verbose`).
- `<none>` stands for an empty Node ID (`eval list`) or node Class (`node status`).
- **`eval list` prints evaluations newest first**, the reverse of the API body, which lists them by ascending index: the table, `-json` and `-t` all show the later job's evaluation first (`cli-lists/eval-list`, `eval-list-json`, `eval-list-template`). Whether the CLI sorts by `CreateIndex` or reverses the list cannot be told from two evaluations; the job reads show sorting (see "Order and `-json`").

### `-json`

- An array indented by four spaces, with a newline at the end (`cli-lists/eval-list-json`, `node-status-json`).
- A struct's keys come in alphabetical order (the recordings keep that order: `cli-lists/eval-list-json`, `node-status-json`); a map's keys come in Go map order, which differs between runs (`Drivers` in `node-status-json`; the recordings sort the maps named in `map_keys`, see the procedure).
- Keys the API body leaves out are printed with their zero values, and a key the CLI's type lacks is dropped; both are listed per type in `docs/protocol/cli-json.toml`. For `Evaluation`, 16 keys are added (`cli-lists/eval-list-json`). For `NodeListStub`, `HostVolumes` (`{}` in the body) is dropped (`cli-lists/node-status-json`).
- `CreateTime` and `ModifyTime` stay integers (Unix nanoseconds).
- **No HTML escaping** (Q5): the job ID `a&b<c` prints as `"JobID": "a&b<c"`, not as `&` and `<` (raw stdout of `cli-lists/eval-list-json`). The agent's body has it unescaped too.

### `-t`

- Go `text/template` over the same data as `-json`: `{{range .}}{{.ID}} {{end}}` prints full IDs, newest evaluation first, with the trailing space and a newline (`cli-lists/eval-list-template`). `{{.JobID}}` prints `a&b<c` unescaped (`cli-lists/eval-list-template-job-ids`).
- `-json` with `-t`: `Both json and template formatting are not allowed`, exit 1 (`cli-lists/eval-list-json-and-template`).
- A bad template: `Error formatting the data: template: :1: unclosed action`, exit 1 (`cli-lists/eval-list-bad-template`).

### Pagination

`eval list -per-page 1` prints the table, a blank line, `Results have been paginated. To get the next page run:`, a blank line, and `nomad eval list -per-page 1 -page-token <token>`, where the token is the answer's `X-Nomad-NextToken` header (`<CreateIndex>.<ID>` of the next evaluation) (`cli-lists/eval-list-per-page`).

### Job reads (C2)

Recorded in `cli-job-reads` (service job `web` at version 1 after a re-register with another `Meta`, its two deployments successful; batch jobs `web2`, `a&b<c` and `batch`) and `cli-alloc-eval` (service job `web` and batch job `other`, one allocation each; batch job `big` that cannot be placed; batch job `stopme`, stopped).

#### Requests

Every command that takes a job ID first looks it up with `GET /v1/jobs?per_page=20&prefix=<id>`; `alloc status` with `GET /v1/allocations?prefix=<id>`, `eval status` with `GET /v1/evaluations?prefix=<id>`. The reads after the lookup under `/v1/job/` and `/v1/allocation/` carry `namespace=default` (sorted after the other parameters: `all=false&namespace=default`); the evaluation reads and the client routes carry no query but their own. The table leaves `namespace=default` out.

| Command | Requests after the lookup | Step |
|---|---|---|
| `job status <id>` | `GET /v1/job/<id>`, `/v1/job/<id>/allocations?all=false`, `/evaluations`, `/deployment`, `/summary`, then `GET /v1/agent/self` for the hint | `cli-job-reads/job-status` |
| `job status -json`, `-t` (no ID) | `GET /v1/jobs`, then per job in the list's order, in the stub's namespace: `GET /v1/job/<id>/summary`, `/allocations?all=false`, `/deployment`, `/evaluations`; no job read, no hint | `cli-job-reads/job-status-all-json`, `job-status-all-template` |
| `job status -json <id>`, `-t` | `GET /v1/job/<id>`, `/summary`, `/allocations?all=false`, `/deployment`, `/evaluations`; no hint | `cli-job-reads/job-status-json`, `job-status-template` |
| `job inspect <id>` | `GET /v1/job/<id>` | `cli-job-reads/job-inspect` |
| `job inspect -version 0 <id>` | `GET /v1/job/<id>/versions?diffs=false` | `cli-job-reads/job-inspect-version` |
| `job history <id>`, `-full`, `-json` | `GET /v1/job/<id>/versions?diffs=false` | `cli-job-reads/job-history`, `job-history-full`, `job-history-json` |
| `job history -p <id>` | `GET /v1/job/<id>/versions?diffs=true` | `cli-job-reads/job-history-p` |
| `job allocs <id>` | `GET /v1/job/<id>`, `/v1/job/<id>/allocations?all=false` (`all=true` with `-all`) | `cli-job-reads/job-allocs`, `job-allocs-all` |
| `job deployments <id>` | `GET /v1/job/<id>/deployments?all=false` | `cli-job-reads/job-deployments` |
| `job deployments -latest <id>` | `GET /v1/job/<id>/deployment` | `cli-job-reads/job-deployments-latest` |
| `alloc status <id>` | `GET /v1/allocation/<id>?namespace=default`, `GET /v1/client/allocation/<id>/checks`, `GET /v1/client/allocation/<id>/stats` (no query), then `GET /v1/agent/self` for the hint | `cli-alloc-eval/alloc-status` |
| `alloc status -short`, `-json`, `-t` | `GET /v1/allocation/<id>?namespace=default` only | `cli-alloc-eval/alloc-status-short`, `alloc-status-json`, `alloc-status-template` |
| `eval status <id>` | `GET /v1/evaluation/<id>?related=true`, `GET /v1/evaluation/<id>/allocations`, then `GET /v1/agent/self` for the hint | `cli-alloc-eval/eval-status` |
| `eval status -json`, `-t` | `GET /v1/evaluation/<id>?related=true` only | `cli-alloc-eval/eval-status-json`, `eval-status-template` |

- The lookup sends the ID as given; the read after it uses the full ID the lookup found (`alloc status <8 characters>` reads `/v1/allocation/<full id>`; `cli-alloc-eval/alloc-status`). A full ID is looked up too (`cli-alloc-eval/alloc-status-full-id`).
- **Escaping in paths:** the job ID `a&b<c` goes into the query as `prefix=a%26b%3Cc`, but into paths as `/v1/job/a&b%3Cc` (`&` as it is, `<` escaped; `cli-job-reads/job-status-escaped`).
- `job inspect`, `job history`, `job allocs` and `job deployments` print no hint and send no `/v1/agent/self`, with hints on (`cli-job-reads/job-inspect`, `job-history`, `job-allocs`, `job-deployments`). Neither do `-json`, `-t` or the lookup errors below.

#### Prefixes (Q13)

| Case | Output | Exit | Step |
|---|---|---|---|
| a job prefix that matches several jobs | stderr: `Prefix "we" matched multiple jobs`, a blank line, then the job table (`ID  Type  Priority  Status  Submit Date`) | 1 | `cli-job-reads/job-status-ambiguous` |
| a job prefix that matches none | stderr: `No job(s) with prefix or ID "nope" found` | 1 | `cli-job-reads/job-status-missing` |
| an allocation prefix that matches several (the empty prefix; the lookup sends no `prefix` then) | **stdout**: `Prefix matched multiple allocations`, a blank line, then the allocation table (`ID  Node ID  Task Group  Version  Desired  Status  Created  Modified`), newest first | **0** | `cli-alloc-eval/alloc-status-ambiguous` |
| an evaluation prefix that matches several (the empty prefix) | stderr: `Prefix matched multiple evaluations`, a blank line, then the `eval list` table, newest first | 1 | `cli-alloc-eval/eval-status-ambiguous` |
| a hex prefix that matches none | stderr: `No allocation(s) with prefix or id "0000" found`, `No evaluation(s) with prefix or id "0000" found` (`id` in lower case, unlike jobs) | 1 | `cli-alloc-eval/alloc-status-no-match`, `eval-status-no-match` |
| a prefix that is no hex (`nope`) | the agent answers 500; stderr: `Error querying allocation: Unexpected response code: 500 (alloc lookup failed: index error: Invalid UUID: encoding/hex: invalid byte: U+006E 'n')`, and `Error querying evaluation: … (eval lookup failed: …)` | 1 | `cli-alloc-eval/alloc-status-missing`, `eval-status-missing` |
| a one-character allocation ID (`e`) | stderr: `Identifier must contain at least two characters.`, no request | 1 | `cli-alloc-eval/alloc-status-one-char` |

#### `job status <id>`

- A key block: `ID`, `Name`, `Submit Date`, `Type`, `Priority`, `Datacenters`, `Namespace`, `Node Pool`, `Status`, `Periodic`, `Parameterized`, keys padded to the longest, then ` = ` (`cli-job-reads/job-status`).
- Then, each after a blank line: `Summary` (`Task Group  Queued  Starting  Running  Failed  Complete  Lost  Unknown`); `Latest Deployment` (key block `ID`, `Status`, `Description`, then a blank line, `Deployed` and `Task Group  Desired  Placed  Healthy  Unhealthy  Progress Deadline`); `Allocations` (`ID  Node ID  Task Group  Version  Desired  Status  Created  Modified`). Allocations come newest first (by `CreateIndex`), times as `<ago>` (`cli-job-reads/job-status`).
- A job without a deployment (a batch job) has no `Latest Deployment` section; `/deployment` answers `null` (`cli-job-reads/job-status-batch`, `job-status-escaped`).
- `-verbose`: full IDs; an `Evaluations` section after `Summary` (`ID  Priority  Triggered By  Status  Placement Failures`, newest first); `Allocations` gains `Eval ID` and `Node Name` and prints `Created`/`Modified` as RFC 3339 times (`cli-job-reads/job-status-verbose`).
- The hint: `View job details and metrics in the Web UI: <cli-addr>/ui/jobs/web@default` (`cli-job-reads/job-status`).
- `-json`: an array of one object with the keys `Allocations` (newest first), `Evaluations` (newest first), `LatestDeployment` and `Summary`; no `Job` (`cli-job-reads/job-status-json`). `-t` runs over that array: `{{.ID}}` fails with `Error formatting the data: template: :1:2: executing "" at <.ID>: can't evaluate field ID in type []command.JobJson`, exit 1 (`job-status-template`); `{{range .}}{{.Summary.JobID}}{{end}}` prints `web` (`job-status-template-range`).
- `job status -json` without an ID: the same aggregate, one object per job of the list, in its order (`cli-job-reads/job-status-all-json`). `-t '{{range .}}{{.ID}}{{end}}'` fails on the first item: `Error formatting the data: template: :1:13: executing "" at <.ID>: can't evaluate field ID in type command.JobJson`, exit 1 (`job-status-all-template`).

#### `job inspect`, `job history`

- `job inspect` prints `{"Job": <job>}` in the `-json` layout (four spaces, keys sorted; `cli-job-reads/job-inspect`); `-version 0` prints version 0 from the versions list (`job-inspect-version`). `-t` runs over the job itself: `{{.ID}}` prints `web` (`job-inspect-template-id`); `{{.Job.ID}}` fails with `... can't evaluate field Job in type *api.Job` (`job-inspect-template`).
- `job history`: one key block per version, newest first, separated by blank lines: `Version`, `Stable`, `Submit Date` (`cli-job-reads/job-history`). `-full` adds `Full        = JSON Job:` and the job as four-space JSON (`job-history-full`); in that JSON, Go maps such as a task's `Config` come in random order (the recording sorts them). `-p` adds `Diff        = ` (with a trailing space) and the diff, to every version but the oldest: `+/- Job: "web"`, `+/- Meta[v]: "0" => "1"`, `    Task Group: "g"`, `      Task: "t"` (`job-history-p`).
- `job history -json`: the `Versions` array of the answer, newest first (`cli-job-reads/job-history-json`).

#### `job allocs`, `job deployments`

- `job allocs`: the `Allocations` table of `job status`, newest first; `-verbose` the verbose one; `-all` sends `all=true` (`cli-job-reads/job-allocs`, `job-allocs-verbose`, `job-allocs-all`). `-json`: the allocation stubs, newest first (`job-allocs-json`).
- `job deployments`: `ID  Job ID  Job Version  Status  Description`, newest first (`cli-job-reads/job-deployments`); `-latest` prints the key block `ID`, `Job ID`, `Job Version`, `Status`, `Description`, a blank line and the `Deployed` table (`job-deployments-latest`); `-json` the deployments, newest first (`job-deployments-json`).

#### `alloc status`

- A key block: `ID` (full), `Eval ID`, `Name`, `Node ID`, `Node Name`, `Job ID`, `Job Version`, `Client Status`, `Client Description`, `Desired Status`, `Desired Description` (`<none>` when empty), `Created`, `Modified`, and for a service allocation `Deployment ID` and `Deployment Health` (`cli-alloc-eval/alloc-status`; the batch allocation of `alloc-status-stopped` has neither).
- Then per task: `Task "t" is "running"`; `Task Resources:` with `CPU  Memory  Disk  Addresses` and one row such as `0/50 MHz  <measured>/32 MiB  300 MiB  ` (used/limit from `/stats`; the row ends with two spaces); `Task Events:` (`Started At`, `Finished At` = `N/A` while running, `Total Restarts`, `Last Restart` = `N/A`); `Recent Events:` (`Time  Type  Description`, newest first, RFC 3339 times) (`cli-alloc-eval/alloc-status`).
- A stopped allocation (job stopped): `Client Status = complete`, `Desired Description = alloc not needed due to job update`, `Task "t" is "dead"`, a `Finished At` time, and the events `Killing` (`Sent interrupt. Waiting 5s before force killing`), `Terminated` (`Exit Code: 130, Signal: 2`), `Killed` (`Task successfully killed`). The client routes still answer 200 for it (`cli-alloc-eval/alloc-status-stopped`).
- `-verbose`: full IDs, absolute times, the keys `Evaluated Nodes`, `Filtered Nodes`, `Exhausted Nodes`, `Allocation Time`, `Failures` after `Deployment Health`, and a `Placement Metrics` table at the end (`Node  binpack  job-anti-affinity  node-affinity  node-reschedule-penalty  final score`) (`cli-alloc-eval/alloc-status-verbose`).
- `-short`: a key block `ID`, `Name`, `Created`, `Modified`, then `Tasks` with `Name  State  Last Event  Time  Lifecycle` (`t  running  Started  <time>  main`); no client route is read (`cli-alloc-eval/alloc-status-short`).
- `-json` prints the allocation; `-t '{{.ID}}'` the full ID (`cli-alloc-eval/alloc-status-json`, `alloc-status-template`).
- The hint: `View allocation details in the Web UI: <cli-addr>/ui/allocations/<full id>` (`cli-alloc-eval/alloc-status`).

#### `eval status`

- A key block: `ID` (short), `Create Time`, `Modify Time` (`<ago>`), `Status`, `Status Description`, `Type`, `TriggeredBy`, `Job ID`, `Namespace`, `Priority`, `Placement Failures`, `Previous Eval`, `Next Eval`, `Blocked Eval` (`<none>` when empty); then `Plan Annotations` (`Task Group  Ignore  Place  Stop  InPlace  Destructive`) and `Placed Allocations` (the allocation table) (`cli-alloc-eval/eval-status`). `Status Description` shows `complete` although the body's `StatusDescription` is empty.
- `-verbose`: full IDs, absolute times, and `Plan Annotations` gains `Migrate  Canary  Preemptions  Reschedule Now  Reschedule Later  Disconnect  Reconnect` (`cli-alloc-eval/eval-status-verbose`).
- An evaluation that could not place (`big` asks for 100000 MHz): `Placement Failures = true`, `Blocked Eval = <id8>`, a `Related Evaluations` section (`ID  Priority  Triggered By  Node ID  Status  Description`) before `Plan Annotations`, then `Failed Placements`, `Task Group "g" (failed to place 1 allocation):`, `  * Resources exhausted on 1 nodes`, `  * Dimension "cpu" exhausted on 1 nodes`, a blank line and `Evaluation "<id8>" waiting for additional capacity to place remainder`; no `Placed Allocations` (`cli-alloc-eval/eval-status-blocked`).
- `-json` prints the evaluation, filled like `eval list -json`; `-t '{{.ID}}'` the full ID (`cli-alloc-eval/eval-status-json`, `eval-status-template`).
- The hint: `View evaluation details in the Web UI: <cli-addr>/ui/evaluations?currentEval=<full id>` (`cli-alloc-eval/eval-status`).

#### Order and `-json`

- The CLI orders allocations, evaluations and deployments newest first itself, in tables and in `-json`. The saved recordings cannot show this: their bodies are stored sorted by `CreateIndex`, oldest first (Recording procedure). It was seen only in the raw proxy logs of the recording runs (`target/cli-record/`, not kept), where the agent listed them by ID, in a different order per run, while the output kept its order: steps `cli-job-reads/job-status`, `job-status-verbose`, `job-status-json`, `job-allocs-json` and `job-deployments-json` (raw bodies `[12, 20]` and `[20, 12]` by `CreateIndex` in two runs, output `[20, 12]` in both). The sort key is provisional: `CreateIndex` rises with `ModifyIndex` and `CreateTime` in every recording, so any of them fits.
- Keys the CLI adds to or drops from each type are in `docs/protocol/cli-json.toml` (C2 part).

### Job writes (C3)

Recorded in `cli-job-writes`: the JSON job files of `fixtures/cli/jobs/` (`web.json`, a bare job; `web-meta.json`, the same job wrapped in `{"Job": …}` with `Meta` `v` = `1`; `web-count.json`, count 2; `invalid.json`, no driver; `broken.json`, cut off; `fail.json`, a service job whose task exits 1 after two seconds), the service job `web` through versions 0 to 3, the batch job `a&b<c`, the parameterized batch job `dispatch` and the periodic batch job `cron` (registered by setup calls). Hints are on in every step.

#### Requests

Lookups as in "Job reads": `GET /v1/jobs?per_page=20&prefix=<id>`; the reads and writes after it carry `namespace=default`. `job validate`, `job plan` and `job run` send no lookup. No request carries a `Content-Type` header (`request_headers` of every write: `cli-job-writes/validate`, `run-detach`, `eval-detach`). `<id>` is `web` unless the step says otherwise.

| Command | Requests | Step |
|---|---|---|
| `job validate -json <file>` | `PUT /v1/validate/job`, body `{"Job": <job>, "Region": "", "Namespace": "", "SecretID": ""}` | `cli-job-writes/validate` |
| `job plan -json <file>` | `PUT /v1/job/<id>/plan` (no query), body `{"Job": <job>, "Diff": true, "PolicyOverride": false, "Region": "", "Namespace": "", "SecretID": ""}`; `-diff=false` and `-verbose` send the same body | `cli-job-writes/plan-new`, `plan-no-diff`, `plan-meta-verbose` |
| `job run -json <file>` | `PUT /v1/jobs` (no query), body `{"Submission": {"Source": <the file's text>, "Format": "json", "VariableFlags": null, "Variables": ""}, "Job": <job>, "Region": "", "Namespace": "", "SecretID": ""}`; with `-check-index 5` also `"EnforceIndex": true, "JobModifyIndex": 5`. Then `GET /v1/agent/self` for the hint, then the monitor | `cli-job-writes/run-detach`, `run-check-index`, `run-monitor` |
| `job eval <id>` | `PUT /v1/job/<id>/evaluate`, body `{"JobID": "web", "EvalOptions": {"ForceReschedule": false}, "Region": "", "Namespace": "", "SecretID": ""}`, then the monitor | `cli-job-writes/eval-detach`, `eval-monitor` |
| `job scale <id> <group> <count>` | `GET /v1/job/<id>/scale`, `PUT /v1/job/<id>/scale` with `{"Count": 2, "Target": {"Group": "g", "Job": "web"}, "Message": "submitted using the Nomad CLI", "Error": false, "Meta": null, "Region": "", "Namespace": "", "SecretID": "", "PolicyOverride": false, "JobModifyIndex": 0}`, `GET /v1/job/<id>`, then the monitor | `cli-job-writes/scale` |
| `job revert <id> <version>` | `PUT /v1/job/<id>/revert` with `{"JobID": "web", "JobVersion": 0, "EnforcePriorVersion": null, "Region": "", "Namespace": "", "SecretID": ""}`, then the monitor | `cli-job-writes/revert` |
| `job stop <id>` | `GET /v1/job/<id>`, then `DELETE /v1/job/<id>?eval_priority=0&global=false&namespace=default&no_shutdown_delay=false&purge=false` (`purge=true` with `-purge`), then the monitor (not with `-detach`) | `cli-job-writes/stop`, `stop-purge`, `stop-detach` |
| `job dispatch <id>` | the lookup with `filter=ParentID+%3D%3D+%22%22+and+ParameterizedJob+is+not+nil` before `per_page` and `prefix` (spaces as `+`), `PUT /v1/job/<id>/dispatch` with `{"JobID": "dispatch", "Payload": null, "Meta": {}, "IdPrefixTemplate": "", "Priority": 0}`, `GET /v1/agent/self`, then the monitor | `cli-job-writes/dispatch` |
| `job periodic force <id>` | the lookup with `filter=Periodic+is+not+nil`, `PUT /v1/job/<id>/periodic/force` without a body, then the monitor | `cli-job-writes/periodic-force` |

- `<job>` is the job of the file, unwrapped from `{"Job": …}` when the file has that form (`run-monitor` sends `web-meta.json`'s inner job), written with every field of the CLI's job type: 38 keys at the top, `null` for each field the file leaves out (`"Region": null`, `"Priority": null`, …), `""` for an unset task `Driver` and `User`, and Go maps (a task's `Config`) with sorted keys (`{"args": …, "command": …}`). The recorded request bodies are the reference for this encoding (`cli-job-writes/validate`, `plan-new`, `run-detach`).
- `Submission.Source` is the file's text byte for byte, wrapper and newlines included.
- A file that is not valid JSON sends no request (`cli-job-writes/run-invalid-json`).

#### The monitor (CLI-004)

- Requests: `GET /v1/evaluation/<eval>?related=true`, `GET /v1/evaluation/<eval>/allocations`; then, when the evaluation names a deployment, `GET /v1/deployment/<deployment>?stale=`, and while its status is `running`, blocking reads `GET /v1/deployment/<deployment>?index=<n>&stale=`, `<n>` the previous answer's `X-Nomad-Index`, one per deployment change, until the status is terminal (`cli-job-writes/run-monitor`, `scale`, `revert`: three reads, `running` with nothing healthy, `running` all healthy, `successful`; `run-failing`: `running`, `running` with one unhealthy, `failed`). No `wait=` parameter is sent. In every recorded step the evaluation was complete at its first read, so it was read once; what the monitor does with a pending evaluation is unrecorded.
- Output (stdout), times RFC 3339 to the second (UTC in the recordings):
  - `==> <time>: Monitoring evaluation "<eval8>"`;
  - indented by four spaces: `<time>: Evaluation triggered by job "<job>"`, `<time>: Evaluation within deployment: "<dep8>"` (when the evaluation names one), one line per allocation, `<time>: Allocation "<alloc8>" created: node "<node8>", group "<group>"` or `... modified: node ...` (`scale`: the new allocation's `created` line before the existing one's `modified` line, whatever the body's order; see below), and `<time>: Evaluation status changed: "pending" -> "complete"`, printed although the first read already showed `complete`;
  - `==> <time>: Evaluation "<eval8>" finished with status "complete"`;
  - with a deployment: `==> <time>: Monitoring deployment "<dep8>"`, then per deployment read a line of four spaces, a line with the time alone, and the deployment block of `job deployments -latest` (`ID`, `Job ID`, `Job Version`, `Status`, `Description`, a blank line, `Deployed`, `Task Group  Desired  Placed  Healthy  Unhealthy  Progress Deadline`).
  (`cli-job-writes/run-monitor`.)
- **Allocation order (provisional):** in `cli-job-writes/scale` the new allocation (`created`, higher `CreateIndex`) printed before the existing one (`modified`) in every run whose output was kept on 2026-12-20: five raw proxy logs, whose bodies listed the two in either order, one more assembled recording and a manual probe. One further run that day, whose output was not kept, printed `modified` first, with the body in the same order as in a `created`-first run. So the reference applies its own order, mostly or always `created` (newest) first, and whether that rule is `created` before `modified`, newest `CreateIndex` first, or neither (an unordered collection) is open. A re-recording of `scale` can differ in this order.
- An evaluation without a deployment ends after the `finished` line: batch jobs (`dispatch`, `periodic-force`) and a purged job (`stop-purge`, no `within deployment` line).
- A job whose deployment is already terminal (`eval-monitor`, `stop`: the evaluation names the job's successful deployment) gets one deployment read, no blocking read.
- Exit code: 0 when the deployment is `successful` or there is none; **1 when it is `failed`** (`Description = Failed due to unhealthy allocations`; `cli-job-writes/run-failing`).
- **Failed placements** (`cli-job-plan`: `run-placement-failed`, `big.json`, a batch job whose CPU ask is beyond the node; `eval-placement-failed`, `job eval big`; `run-placement-partial`, `part.json`, a service job of two allocations of which one fits, with a 10 s progress deadline; recorded twice on 2026-12-20, the two compared equal): the `finished` line ends `with status "complete" but failed to place all allocations:`, then, indented by four spaces, `<time>: Task Group "g" (failed to place 1 allocation):` and the group's lines of `eval status`'s `Failed Placements` (`  * Resources exhausted on 1 nodes`, `  * Dimension "cpu" exhausted on 1 nodes`), then `<time>: Evaluation "<blocked8>" waiting for additional capacity to place remainder` (the evaluation's `BlockedEval`). Without a deployment the monitor ends there with **exit 2** (`run-placement-failed`, `eval-placement-failed`); with one it follows the deployment as usual, here to `Status = failed`, `Failed due to progress deadline`, exit 1 (`run-placement-partial`). The public `job run` command page (developer.hashicorp.com/nomad/commands/job/run, checked 2026-12-20) gives exit 2 for placement problems and 1 for deployment failures. `web-cpu.json` was not recorded through `job run`: its deployment places nothing, so its progress deadline never starts and the reference monitor waited on the `running` deployment until interrupted (two manual runs on 2026-12-20, `job run` and `job eval`, raw output not kept).
- The hint after the monitor: `View this job in the Web UI: <cli-addr>/ui/jobs/<id>@<namespace>` on stderr for `job run` and `job dispatch`, with an extra newline at the end (`\n\n==> …\n\n`; `cli-job-writes/run-monitor`, `dispatch`); `job run -detach` ends it with one newline (`run-detach`). The dispatched job's ID is escaped in the hint (`dispatch%2Fdispatch-…`). `job eval`, `job scale`, `job revert`, `job stop` and `job periodic force` print no hint and send no `/v1/agent/self`.

#### Outputs

| Step | stdout | stderr | Exit |
|---|---|---|---|
| `validate` | `Job validation successful` | | 0 |
| `validate-invalid` | | `Job validation errors:`, then the answer's `Error` text (the agent answers 200 with `Error` and `ValidationErrors` set) and a newline | 1 |
| `run-check-index` (no such job) | | the agent's 500 text `Enforcing job modify index 5: job does not exist`, then `Job not updated` | 1 |
| `run-invalid-json` | | `Error getting job struct: Failed to parse JSON job: unexpected EOF` | 1 |
| `run-detach` | `Job registration successful`, `Evaluation ID: <full eval id>` | the hint | 0 |
| `eval-detach` | `Created eval ID: "<eval8>" ` (with a trailing space) | | 0 |
| `stop-detach` | the full evaluation ID alone | | 0 |
| `dispatch` | `Dispatched Job ID = <parent>/dispatch-<seconds>-<hex8>`, `Evaluation ID     = <eval8>`, a blank line, then the monitor | the hint | 0 |

- `job stop` and `job scale` ask nothing without a terminal (Q19; `cli-job-writes/stop`, `scale`, run without a tty, as every step is).
- Escaping: `a&b<c` goes into the lookup as `prefix=a%26b%3Cc` and into the read and the `DELETE` as `/v1/job/a&b%3Cc` (`cli-job-writes/stop-detach`).

#### `job plan`

- The diff tree, then a blank line, `Scheduler dry-run:`, `- All tasks successfully allocated.`, a blank line, `Job Modify Index: <n>`, `To submit the job with version verification run:`, a blank line, `nomad job run -check-index <n> <file>` (the file as given), a blank line and a four-line paragraph (`When running the job with the check-index flag, …`). `<n>` is the answer's `JobModifyIndex`, `0` for a new job (`cli-job-writes/plan-new`).
- **Exit 1 when the plan has changes, 0 when it has none** (`plan-unchanged`).
- Exit 255 on an error ("Error determining plan results"): public-doc sourced, from the `job plan` command page (developer.hashicorp.com/nomad/commands/job/plan), not recorded.
- Diff trees (Q17):
  - a new job: `+ Job: "web"`, `+ Task Group: "g" (1 create)`, `  + Task: "t" (forces create)` (`plan-new`);
  - an unchanged job: `Job: "web"`, `Task Group: "g" (1 ignore)`, `  Task: "t"` (`plan-unchanged`);
  - a changed job `Meta`: `+/- Job: "web"`, `+/- Meta[v]: "0" => "1"`, `    Task Group: "g" (1 create/destroy update)`, `      Task: "t"` (`plan-meta`);
  - a changed count: `+/- Job: "web"`, `+/- Task Group: "g" (1 create, 1 in-place update)`, `  +/- Count: "1" => "2" (forces create)`, `      Task: "t"` (`plan-count`).
  - The markers come from the diff's `Type` (`Added` `+`, `Deleted` `-`, `Edited` `+/-`, `None` none); the counts from the diff's `Updates` (the plan's `Annotations.DesiredTGUpdates` hold the same numbers); `(forces create)` from a field's or task's `Annotations`.
- More trees, recorded in `cli-job-plan` (its own agent: `web` of `web.json` registered by the first step's setup, then five plans that change nothing and the three writes of "Failed placements" above; recorded twice on 2026-12-20, the two compared equal; `AllocationTime` measured, the blocked evaluation's `ClassEligibility` volatile):
  - a task `Config` change (`web-args.json`): `+/- Job: "web"`, `+/- Task Group: "g" (1 create/destroy update)`, `  +/- Task: "t" (forces create/destroy update)`, `    +/- Config {`, `      +/- args[0]: "3600" => "7200"`, `          command: "/bin/sleep"`, `        }` (`plan-config`): an object opens with `Name {` at its node's field level, its fields one level deeper, unchanged (`None`) ones too, without a marker, and closes with `}` under the object's name;
  - a `Meta` key added beside an edited one (`web-meta-added.json`): `+   Meta[added]: "x"`, `+/- Meta[v]:     "0" => "1"`, `    Task Group: …` (`plan-meta-added`): an added field prints its new value alone; the names of one node's fields are padded so the values line up;
  - the `Meta` key removed (`web-no-meta.json`): `+/- Job: "web"`, `- Meta[v]: "0"`, `  Task Group: …`, `    Task: "t"` (`plan-meta-removed`): a deleted field prints its old value alone; the padding below the job line follows the widest marker below it (here `-`), not the job's own;
  - a CPU ask beyond the node (`web-cpu.json`): the `Resources` object with all its fields aligned, then the dry run `- WARNING: Failed to place all allocations.`, `  Task Group "g" (failed to place 1 allocation):`, `    * Resources exhausted on 1 nodes`, `    * Dimension "cpu" exhausted on 1 nodes`, exit 1 (`plan-placement-failed`): the group block of `eval status`'s `Failed Placements`, indented by two spaces.
- `-verbose` printed the same as without it for the `Meta` change (`plan-meta-verbose`) and the `Config` change (`cli-job-plan/plan-config-verbose`); `-diff=false` leaves out the tree and starts with `Scheduler dry-run:` (`plan-no-diff`).

### Nodes (C4)

Recorded in `cli-nodes`, on the dev reference's one node (`nomad-reference`, drivers `exec` and `raw_exec` healthy), with hints on in every step; the service job `svc` (one `raw_exec` allocation) runs for `node-status-alloc` and `drain-monitor-alloc`.

#### Requests

No node request carries `namespace`; the lookup sends no `per_page`.

| Command | Requests | Step |
|---|---|---|
| `node status <id>` | `GET /v1/nodes?prefix=<id>` (the ID as given; a full ID too), `GET /v1/node/<full id>`, `GET /v1/node/<full id>/allocations`, `GET /v1/client/stats?node_id=<full id>`, then `GET /v1/client/allocation/<alloc id>/stats` for the node's allocation (one running allocation recorded), then `GET /v1/agent/self` for the hint | `cli-nodes/node-status`, `node-status-full-id`, `node-status-alloc` |
| `node status -verbose <id>` | as `node status <id>` | `cli-nodes/node-status-verbose` |
| `node status -short <id>` | the lookup, the node, its allocations, `GET /v1/agent/self`; no client route | `cli-nodes/node-status-short` |
| `node status -json <id>`, `-t` | the lookup and `GET /v1/node/<full id>` only; no hint | `cli-nodes/node-status-json`, `node-status-template` |
| `node status -self` | `GET /v1/agent/self` first, then the lookup with `prefix=<the agent's node ID>` and the reads of `node status <id>` (six requests) | `cli-nodes/node-status-self` |
| `node eligibility -enable\|-disable <id>` | the lookup, `GET /v1/node/<full id>`, `PUT /v1/node/<full id>/eligibility` with `{"NodeID": "<full id>", "Eligibility": "eligible"}` (`"ineligible"`) | `cli-nodes/eligibility-enable`, `eligibility-disable` |
| `node drain -enable -yes -detach <id>` | the lookup, `GET /v1/node/<full id>`, `PUT /v1/node/<full id>/drain` with `{"NodeID": "<full id>", "DrainSpec": {"Deadline": 3600000000000, "IgnoreSystemJobs": false}, "MarkEligible": true, "Meta": {}}` (the default deadline is one hour; `-deadline 5s` sends `5000000000`) | `cli-nodes/drain-detach`, `drain-monitor-empty` |
| `node drain -disable -yes <id>` | as above, the body `{"NodeID": "<full id>", "DrainSpec": null, "MarkEligible": true, "Meta": {}}` | `cli-nodes/drain-disable` |
| `node drain -enable -yes <id>` (monitor) | as `-detach`, then `GET /v1/node/<full id>/allocations?stale=` and, side by side, the blocking node read `GET /v1/node/<full id>?index=<n>&stale=`, `<n>` the drain answer's `Index`; while allocations remain, blocking allocation reads `?index=<n>&stale=`, `<n>` the previous answer's `X-Nomad-Index`, one per change (three in `drain-monitor-alloc`); with none, none. No `wait=` | `cli-nodes/drain-monitor-alloc`, `drain-monitor-empty` |

#### `node status <id>`

- A key block: `ID` (full), `Name`, `Node Pool`, `Class` (`<none>`), `DC`, `Drain`, `Eligibility`, `Status`, `CSI Controllers`, `CSI Drivers` (`<none>`), `Uptime` (measured), `Host Volumes`, `Host Networks`, `CSI Volumes` (`<none>`), `Driver Status` (`exec,raw_exec`: the drivers both detected and healthy; which of the two decides is open), keys padded to the longest (`cli-nodes/node-status`; the padding shows in `node-status-short`, because the measured `Uptime` cuts it in the other steps).
- Then, each after a blank line: `Node Events` (`Time  Subsystem  Message`, newest first, RFC 3339 times); `Allocated Resources` (`CPU  Memory  Disk  Alloc Count`, `0/4000 MHz  0 B/12 GiB  0 B/92 GiB  0` empty, `50/4000 MHz  32 MiB/12 GiB  300 MiB/92 GiB  1` with `svc`; raw output); `Allocation Resource Utilization` (`CPU  Memory`, `0/4000 MHz  <memory>/12 GiB`); `Host Resource Utilization` (`CPU  Memory  Disk`, `<used>/4000 MHz  <used>/12 GiB  (overlay)`: the disk column shows only the storage volume in parentheses; `DiskStats` was `null`); `Allocations`: `No allocations placed`, or the table `ID  Node ID  Task Group  Version  Desired  Status  Created  Modified` with `<ago>` times (`cli-nodes/node-status`, `node-status-alloc`).
- The node's events in `node-status-alloc` (after the eligibility and drain steps), newest first: `Drain  Node drain complete`, `Drain  Node drain strategy set` (twice each), `Cluster  Node marked as eligible for scheduling`, `Cluster  Node marked as ineligible for scheduling`, `Cluster  Node registered`.
- The allocation CPU under `Allocation Resource Utilization` was `0` in all four runs (Q20): it is not masked, like the CPU of `alloc status`'s `Task Resources`.
- `-verbose`: the key block ends at `Uptime` (no `Host Volumes`, `Host Networks`, `CSI Volumes`, `Driver Status`); then a `Drivers` table (`Driver  Detected  Healthy  Message  Time`, every driver, detected or not, by name; `Message` `<none>` when empty); `Node Events` gains `Details` (`<none>`); after `Allocations`, an `Attributes` and a `Meta` key block, keys sorted and padded to the longest (`cli-nodes/node-status-verbose`).
- `-short`: the key block without `Uptime`, with `Drivers` in place of `Driver Status`, then `Allocations`; the hint (`cli-nodes/node-status-short`).
- `-json`: the node, filled and dropped as `cli-json.toml` says; `-t '{{.Name}}'` prints `nomad-reference` (`cli-nodes/node-status-json`, `node-status-template`).
- The hint: `View client details and metrics in the Web UI: <cli-addr>/ui/clients/<full id>`, also after `-self` and `-short` (`cli-nodes/node-status`).
- No match: stderr `No node(s) with prefix "0000" found` (`prefix`, not `prefix or ID`), exit 1, after the lookup alone (`cli-nodes/node-status-no-match`).
- `-self` takes the agent's node ID from `stats.client.node_id` of `GET /v1/agent/self` (recorded in `fixtures/api/recorded/agent.json`, scenario `agent`). `cli-nodes` keeps that key (`cli-nodes/node-status-self`).

#### `node eligibility`, `node drain`

| Step | stdout | stderr | Exit |
|---|---|---|---|
| `eligibility-disable` | `Node "<full id>" scheduling eligibility set: ineligible for scheduling` | | 0 |
| `eligibility-enable` | `Node "<full id>" scheduling eligibility set: eligible for scheduling` | | 0 |
| `eligibility-both`, `eligibility-neither` | | `Either the '-enable' or '-disable' flag must be set`, `For additional help try 'nomad node eligibility -help'`; no request | 1 |
| `drain-detach` | `Node "<full id>" drain strategy set` | | 0 |
| `drain-disable` | `Node "<full id>" drain strategy unset` | | 0 |
| `drain-no-yes` (`-enable` without `-yes`, no tty, stdin closed) | `Are you sure you want to enable drain mode for node "<full id>"? [y/N] ` (no newline) | `Failed to parse answer: EOF`; after the lookup and the node read, no `PUT` | 1 |
| `drain-both` (`-enable -disable -yes`), `drain-neither` (`-yes`) | | `Either the '-enable' or '-disable' flag must be set, unless using '-monitor'`, `For additional help try 'nomad node drain -help'`; no request | 1 |

No eligibility or drain step prints a hint or reads `/v1/agent/self`.

#### The drain monitor

- Lines on stdout, each `<time>: ` first (RFC 3339 to the second): `Ctrl-C to stop monitoring: will not cancel the node drain`, `Node "<full id>" drain strategy set`, then per allocation `Alloc "<full alloc id>" marked for migration`, `Alloc "<full alloc id>" draining`, `Alloc "<full alloc id>" status running -> complete`, then `All allocations on node "<full id>" have stopped` and `Drain complete for node <full id>` (unquoted); exit 0 (`cli-nodes/drain-monitor-alloc`). Without allocations: the first two lines, `All allocations …`, `Drain complete …` (`drain-monitor-empty`).
- With one node there is nowhere to migrate (Q21): the service allocation stops (`running -> complete`) and its replacement is not placed; the monitor waits for neither placement nor deadline. A migration to another node prints the same lines and nothing for the replacement (`cli-cluster/drain-migrate`).
- The order of `Drain complete` against the allocation lines races for a drain that completes (Recording procedure); the recording shows it last, and ronin's sequential monitor prints it last. For a drain cancelled elsewhere it is no race: the reference prints the line at the cancel (`cli-cluster/drain-cancelled`, 23 s before the allocation lines); the recording moves it last all the same. ronin prints `Drain complete` for a drain cancelled elsewhere only after a blocking allocation read comes back unchanged, which the agent holds up to its blocking wait (`ronin_api::BLOCKING_WAIT`, 300 s). In `cli-cluster/drain-cancelled` no read came back unchanged before the allocation ended, so ronin printed `Drain complete` after the allocation lines, where the reference printed it at the cancel, 23 s before them. The recorder and the replay both move that line after the allocation lines (`DRAIN_DONE`), so the replay does not see the difference (Open).

### Operator raft and `status <identifier>` (C5)

Recorded in `cli-operator-status`, on the dev reference's one server and one node, with hints on in every step.

#### Requests

| Command | Requests | Step |
|---|---|---|
| `operator raft list-peers` | `GET /v1/operator/raft/configuration`; no hint, no `/v1/agent/self` | `cli-operator-status/list-peers` |
| `operator raft list-peers -stale` | `GET /v1/operator/raft/configuration?stale=` | `cli-operator-status/list-peers-stale` |
| `operator raft remove-peer -peer-id=<id>` | `DELETE /v1/operator/raft/peer?id=<id>` | `cli-operator-status/remove-peer-unknown` |
| `operator raft transfer-leadership -peer-id=<id>` | `PUT /v1/operator/raft/transfer-leadership?id=<id>`, no body | `cli-operator-status/transfer-leadership-unknown` |
| `status <identifier>` | `PUT /v1/search` with the body `{"Prefix":"<identifier>","Context":"all","Region":"","Namespace":"","AllowStale":false,"WaitIndex":0,"WaitTime":0,"Params":null,"Headers":null,"AuthToken":"","Filter":"","PerPage":0,"NextToken":"","Reverse":false}` and a newline, no query; then, for one match, the requests of the command it dispatches to (below) | `cli-operator-status/status-job`, `status-no-match` |

#### `operator raft`

| Step | stdout | stderr | Exit |
|---|---|---|---|
| `list-peers`, `list-peers-stale` | the table `Node  ID  Address  State  Voter  RaftProtocol`, one row per server: `nomad-reference.global  <full id>  <server address>:<port>  leader  true  3` (address and port masked), columns padded to the widest cell plus two | | 0 |
| `remove-peer-unknown` (`-peer-id=nope`) | | `Error removing peer: Unexpected response code: 500 (id "nope" was not found in the Raft configuration)` | 1 |
| `remove-peer-no-flag` | | `Missing peer id required`; no request | 1 |
| `transfer-leadership-unknown` (`-peer-id=nope`) | | `Error transferring leadership to peer: Unexpected response code: 400 (id must be a uuid: uuid string is wrong length)` | 1 |
| `transfer-leadership-no-flag` | | `Error transferring leadership to peer: an address or id is required for the destination peer`; no request | 1 |
| `operator-raft`, `operator` (no subcommand; `usage`) | the group's usage | | 1 |

- The two error answers are `text/plain` bodies (500 and 400); the CLI prints them in the recorded `Unexpected response code: <code> (<body>)` form after its own prefix (`cli-operator-status/remove-peer-unknown`, `transfer-leadership-unknown`).
- The configuration's `RaftProtocol` is the string `"3"` and its `Index` is `0` (`cli-operator-status/list-peers`).
- The group usage lists, as evidence of names only (CR-6): under `operator raft` the subcommands `info`, `list-peers`, `logs`, `migrate-backend`, `remove-peer`, `state`, `transfer-leadership`; under `operator` the subcommands `api`, `autopilot`, `client-state`, `debug`, `gossip`, `metrics`, `raft`, `root`, `scheduler`, `snapshot`, `utilization` (`cli-operator-status/operator-raft`, `operator`).

#### `status <identifier>`

- One search, `"Context":"all"`, whatever the identifier; the identifier goes out as given in `Prefix` (`cli-operator-status/status-job`, `status-node`).
- One match dispatches: a job to `job status <job id>` (the exact ID `web` and the prefix `we`, both after the job lookup `GET /v1/jobs?per_page=20&prefix=<identifier>`), a node to `node status <identifier>`, an allocation to `alloc status <identifier>`, an evaluation to `eval status <identifier>`. The requests after the search, the output and the hint are those of the command alone (`cli-job-reads/job-status`, `cli-nodes/node-status-alloc`, `cli-alloc-eval/alloc-status`, `eval-status`), including `node status`'s `GET /v1/client/allocation/<id>/stats` per allocation (`cli-operator-status/status-job`, `status-job-prefix`, `status-node`, `status-alloc`, `status-eval`).
- No match: stderr `Unable to resolve ID: "<identifier>"`, exit 1, after the search alone. A one-character identifier is searched like any other: `x` matched nothing and got the same answer (`cli-operator-status/status-no-match`, `status-one-char`).
- Matches in two contexts: stderr `Multiple matches found for id "<identifier>"`, a blank line, then per context its name and a colon (`Jobs:`, `Nodes:`) and the matching IDs on the next line, the context blocks separated by a blank line; exit 1, after the search alone. Nothing is picked. The blocks come in random order (Recording procedure); the recording sorts them (`cli-operator-status/status-two-contexts`).
- The agent's answer lists the contexts it searched under `Matches` and `Truncations`. For `web`, `we` and `nope` it left out `allocs`, `deployment`, `evals` and `nodes`; for `x` and the 8-character hex prefixes they were there (`cli-operator-status/status-job`, `status-one-char`).

### Phase 1 flags (C6)

Recorded in `cli-phase1-flags`, on the dev reference's one node, with hints on. The flag names come from the public command pages (developer.hashicorp.com/nomad/commands/…, checked 2026-12-21): `node/status`, `node/eligibility`, `node/drain`, `job/status`, `job/inspect`, `job/history`, `eval/status`, `job/plan`, `job/run`, `job/revert`, `job/scale` (the group may be left out when the job has one group), `job/dispatch` (the payload is an optional `[input source]` argument, a file or `-` for stdin; `-meta` is repeatable), `job/periodic-force` and `status`. C6 Task 22 builds the job, eval and `status` steps, Task 23 the node steps (Built below).

#### Requests

| Command | Requests | Step |
|---|---|---|
| `node status -stats <prefix>` | those of `node status <prefix>` | `cli-phase1-flags/node-status-stats` |
| `node status -allocs` | `GET /v1/nodes`, then `GET /v1/node/<id>/allocations` per node, `GET /v1/agent/self` | `cli-phase1-flags/node-status-allocs` |
| `node status -os` | `GET /v1/nodes?os=true` | `cli-phase1-flags/node-status-os` |
| `node status -quiet` | `GET /v1/nodes` alone (no hint) | `cli-phase1-flags/node-status-quiet` |
| `node status -filter 'Status == "ready"'` | `GET /v1/nodes?filter=Status+%3D%3D+%22ready%22` (spaces as `+`) | `cli-phase1-flags/node-status-filter` |
| `node status -per-page 1` | `GET /v1/nodes?per_page=1` | `cli-phase1-flags/node-status-per-page` |
| `node eligibility -disable -self`, `node drain -self …` | `GET /v1/agent/self`, then the lookup with the node's full ID as the prefix (`GET /v1/nodes?prefix=<full id>`, `GET /v1/node/<id>`), then the write | `cli-phase1-flags/eligibility-self`, `drain-self` |
| `node drain -monitor <prefix>` | the node lookup, then the drain monitor's reads (`GET /v1/node/<id>/allocations?stale=`, blocking, and `GET /v1/node/<id>?index=…&stale=`); no write | `cli-phase1-flags/drain-monitor` |
| `job status -evals <job>`, `-all-allocs` | those of `job status <job>`; `-all-allocs` sends `all=true` for the allocations | `cli-phase1-flags/job-status-evals`, `job-status-all-allocs` |
| `job status -short <job>` | `GET /v1/jobs?per_page=20&prefix=<job>`, `GET /v1/job/<job>`, `GET /v1/agent/self` | `cli-phase1-flags/job-status-short` |
| `job inspect -json <job>` | those of `job inspect <job>` | `cli-phase1-flags/job-inspect-json` |
| `job history -version 0`, `-t` | those of `job history <job>` (`diffs=false`) | `cli-phase1-flags/history-version`, `history-template` |
| `job history -p -diff-version 0 <job>` | `GET /v1/job/<job>/versions?diff_version=0&diffs=true&namespace=default` | `cli-phase1-flags/history-p-diff-version` |
| `eval status -monitor <prefix>` | `GET /v1/evaluations?prefix=<prefix>`, then the monitor's reads (`GET /v1/evaluation/<id>?related=true`, its allocations, `GET /v1/deployment/<id>?stale=`); no hint | `cli-phase1-flags/eval-status-monitor` |
| `job run -json -output <file>` | none | `cli-phase1-flags/run-output` |
| `job run -json -detach -consul-namespace x`, `-vault-namespace x`, `-preserve-resources` | `PUT /v1/jobs` with the job's `ConsulNamespace` `"x"`, its `VaultNamespace` `"x"`, or `"PreserveResources": true` beside `Job` (absent otherwise); then the hint | `cli-phase1-flags/run-consul-namespace`, `run-vault-namespace`, `run-preserve-resources` |
| `job revert -detach <job> 0` | the job lookup, `PUT /v1/job/<job>/revert?namespace=default` with `{"JobID":"<job>","JobVersion":0,"EnforcePriorVersion":null,"Region":"","Namespace":"","SecretID":""}`; no hint | `cli-phase1-flags/revert-detach` |
| `job scale -detach <job> <group> <n>`, `job scale <job> <n>` | the job lookup, `GET /v1/job/<job>/scale`, `PUT /v1/job/<job>/scale` (`Target.Group` filled in from the scale status when left out), `GET /v1/job/<job>`; then the monitor unless `-detach` | `cli-phase1-flags/scale-detach`, `scale-no-group` |
| `job scale -check-index 1 …` | the same, with `"JobModifyIndex":1` in the scale body (0 without the flag; no `EnforceIndex` key) | `cli-phase1-flags/scale-check-index` |
| `job dispatch -detach <job> [<file>]`, `-meta k=v` | the parameterized job lookup, `PUT /v1/job/<job>/dispatch` with `"Payload"` the file's bytes in base64 (`null` without one) and `"Meta"` the `-meta` pairs (`{}` without); no hint | `cli-phase1-flags/dispatch-detach`, `dispatch-payload`, `dispatch-meta` |
| `job periodic force -detach <job>` | the periodic job lookup, `PUT /v1/job/<job>/periodic/force`; no hint | `cli-phase1-flags/periodic-force-detach` |
| `status -namespace=* <identifier>` | `PUT /v1/search?namespace=%2A` (the body's `Namespace` stays `""`), then the job lookup with `namespace=%2A` and the job's reads with the stub's `namespace=default`; the hint's `GET /v1/agent/self` with `namespace=%2A` | `cli-phase1-flags/status-all-namespaces` |
| `status <namespace>` | `PUT /v1/search`, then `GET /v1/namespaces?prefix=<identifier>` | `cli-phase1-flags/status-namespace` |

#### Outputs

| Step | stdout | stderr | Exit |
|---|---|---|---|
| `node-status-stats` | the view of `node status <prefix>`, then after `Host Resource Utilization` a blank line and `CPU Stats`: one key block per CPU (`CPU = cpu<n>`, `User`, `System`, `Idle`, percentages with two decimals, `0.99%`), blocks separated by a blank line; then `Memory Stats` (`Total`, `Available`, `Used`, `Free`, as `12 GiB`, `970 MiB`), then `Disk Stats` (no lines here: the client's disk is `overlay`), then `Allocations` as without the flag | the hint | 0 |
| `node-status-allocs` | the node table with a last column `Running Allocs` (`0`) | the hint | 0 |
| `node-status-os` | the node table with a column `OS` after `Class`: `<none>` here | the hint | 0 |
| `node-status-quiet` | the node's full ID, one per line | | 0 |
| `node-status-filter`, `node-status-per-page` | the node table; one node, so no pagination footer | the hint | 0 |
| `drain-monitor` | `<time>: Monitoring node "<full id>": Ctrl-C to detach monitoring`, then the drain monitor's allocation lines (`marked for migration`, `draining`, `status running -> complete`, `All allocations on node "<full id>" have stopped`) and `Drain complete for node <full id>` | | 0 |
| `eligibility-self-neither` (`-self` without `-enable` or `-disable`) | | `Either the '-enable' or '-disable' flag must be set`, `For additional help try 'nomad node eligibility -help'`; no request | 1 |
| `eligibility-self`, `drain-self`, `drain-force`, … `drain-message` | as for a node ID (`cli-nodes`) | | 0 |
| `job-status-evals` | the job view with an `Evaluations` section between `Summary` and `Latest Deployment`: `ID  Priority  Triggered By  Status  Placement Failures`, short IDs, newest first | the hint | 0 |
| `job-status-all-allocs` | the job view | the hint | 0 |
| `job-status-short` | the job's key block alone | the hint | 0 |
| `job-inspect-json` | the job alone, not wrapped in `{"Job": …}` as `job inspect` prints it (`cli-job-reads/job-inspect`); keys sorted, 4-space indent | | 0 |
| `history-version` (`-version 0`) | the block of version 0 alone | | 0 |
| `history-template` (`-t '{{len .}}'`) | `2`: the template runs over the list of versions | | 0 |
| `history-diff-version` (`-diff-version 0` without `-p`) | | `-diff-tag and -diff-version can only be used with -p`; no request | 1 |
| `history-p-diff-version` | each version's block; version 1 with `Diff        = ` and the diff against version 0 (`+/- Job: "web"`, `+/- Priority: "50" => "60"`, unchanged group and task lines); version 0 without a `Diff` line | | 0 |
| `eval-status-monitor` | the monitor output of `job run` (CLI-004) from `==> <time>: Monitoring evaluation "<id8>"` to the deployment's final table, for an evaluation already complete | | 0 |
| `plan-group` | `+/- Job: "web"`, `- Task Group: "g" (1 destroy)`, `  - Task: "t" (forces destroy)`, a blank line, `+ Task Group: "h" (1 create)`, `  + Task: "t" (forces create)`, then the dry run and the check-index text as in `cli-job-writes` | | 1 |
| `run-output` | the job file as the API job: `{"Job": {…}}` with every field of the job, `null` where unset, in the type's field order (`Region`, `Namespace`, `ID`, … not sorted), 4-space indent | | 0 |
| `run-consul-namespace`, `run-vault-namespace`, `run-preserve-resources` | `Job registration successful`, `Evaluation ID: <uuid>` (as `-detach`) | the hint | 0 |
| `revert-detach` | `Evaluation ID: <uuid>` | | 0 |
| `scale-detach` | `Job scale successful`, `Evaluation ID: <uuid>` | | 0 |
| `scale-check-index` | | `Error submitting scaling request: Unexpected response code: 500 (Enforcing job modify index 1: job exists with conflicting job modify index: <n>)` | 1 |
| `scale-no-group` | the monitor, as `cli-job-writes/scale` | | 0 |
| `dispatch-detach`, `dispatch-payload`, `dispatch-meta` | `Dispatched Job ID = <child id>`, `Evaluation ID     = <id8>` | | 0 |
| `periodic-force-detach` | `Force periodic successful`, `Evaluation ID: <uuid>` | | 0 |
| `status-web-web2` | the search matched the jobs `web` and `web2`; `status web` printed `job status web` (the exact ID) | the hint | 0 |
| `status-all-namespaces` | the same view | the hint | 0 |
| `status-namespace` (R1) | the namespace `ns1`'s key block: `Name`, `Description`, `Quota`, `Enabled Drivers`, `Disabled Drivers`, `Enabled Network Modes`, `Disabled Network Modes` (`<none>` for empty, `*` for all), aligned on `=`; one namespace, not a list | no hint | 0 |
| `status-many-ids` | | `Multiple matches found for id "<id8>"`, then `Jobs:` with the two job IDs on one line joined by `, `, and `Nodes:` with the node's ID | 1 |

- The search for `web` and for `ns1` listed only the contexts a non-hex prefix searches (`host_volumes`, `jobs`, `namespaces`, `node_pools`, `plugins`, `scaling_policy`, `vars`, `volumes`), as for `web` in C5 (`cli-phase1-flags/status-web-web2`, `status-namespace`).
- R1 (CLI core plan C6): a namespace match prints that namespace's key block, not a listing (`cli-phase1-flags/status-namespace`).
- `status-many-ids` already replayed clean against ronin's C5 `status`; the job, eval, run, write and `status` steps replay clean since C6 Task 22; the node steps since Task 23.

### Cluster (C6)

Recorded in `cli-cluster`, on three servers and two clients (Recording procedure), with hints on.

#### Requests

| Command | Requests | Step |
|---|---|---|
| `node status` with two nodes, `-quiet`, `-json` | `GET /v1/nodes` (the agent lists the nodes by ID), then the hint's `GET /v1/agent/self` (not after `-quiet` or `-json`) | `cli-cluster/node-status-list`, `node-status-quiet`, `node-status-json` |
| `node status <prefix>` matching two nodes; `node eligibility`, `node drain` the same | `GET /v1/nodes?prefix=<prefix>` alone | `cli-cluster/node-status-ambiguous`, `eligibility-ambiguous`, `drain-ambiguous` |
| `node status <one character>` | none | `cli-cluster/node-status-one-char` |
| `node drain -enable -yes -deadline 1m <prefix>`, its allocation migrating | as in `cli-nodes`: three blocking allocation reads, one blocking node read | `cli-cluster/drain-migrate` |
| `node drain` cancelled by a second CLI call | as in `cli-nodes`; one blocking allocation read, which answered when the allocation ended, and one blocking node read from the drain answer's `Index` | `cli-cluster/drain-cancelled` |
| `operator raft transfer-leadership -peer-id=<id>`, `-peer-address=<ip:port>` | `PUT /v1/operator/raft/transfer-leadership?id=<id>` (`address=<ip>%3A<port>`), no body | `cli-cluster/transfer-leadership-id`, `transfer-leadership-address` |
| `transfer-leadership` with both flags; `remove-peer -peer-address` | none | `cli-cluster/transfer-leadership-both`, `remove-peer-address` |
| `operator raft remove-peer -peer-id=<id>` of a follower | `DELETE /v1/operator/raft/peer?id=<id>`, answered 200 with an empty body | `cli-cluster/remove-peer-id` |

#### Outputs

| Step | stdout | stderr | Exit |
|---|---|---|---|
| `node-status-list`, `node-status-quiet`, `node-status-json` | the node table, the IDs, the `-json` list: newest first, `nomad-client2` (`CreateIndex` higher) before `nomad-client1`, against the agent's order by ID | the hint after the table | 0 |
| `node-status-ambiguous` (`cc`) | | `Prefix matched multiple nodes`, a blank line, then the table `ID  DC  Name  Class  Drain  Eligibility  Status` (no `Node Pool`), short IDs, newest first | 1 |
| `eligibility-ambiguous`, `drain-ambiguous` | | the same, with full IDs; no write | 1 |
| `node-status-one-char` (`c`) | | `Identifier must contain at least two characters.` | 1 |
| `drain-migrate` | the lines of `cli-nodes/drain-monitor-alloc`: `marked for migration`, `draining`, `status running -> complete`, `All allocations on node … have stopped`, `Drain complete for node …`; nothing for the replacement placed on the other node | | 0 |
| `node-status-client1`, `node-status-client2` | the views of `node status <id>`: `nomad-client1` drained (`Eligibility = ineligible`, the `Node drain …` events, the stopped allocation), `nomad-client2` with the replacement running (its allocation stats read) | the hint | 0 |
| `drain-cancelled` | `Ctrl-C to stop monitoring…`, `… drain strategy set`, then `Drain complete for node <id>` when the second call unset the drain (6 s in), the batch allocation's `status running -> complete` and `All allocations on node … have stopped` when it ended (23 s later); the monitor waited for them and exited 0. The recording shows `Drain complete` last (Recording procedure) | | 0 |
| `list-peers` | the server table, rows by node name (`nomad-server1`, `2`, `3`; the configuration listed them in another order), the leader `leader`, the others `follower` | | 0 |
| `transfer-leadership-id`, `transfer-leadership-address` | `Transferred leadership to peer with id "<id>"`, `… with address "<ip:port>"` | | 0 |
| `transfer-leadership-both` | | `Error transferring leadership to peer: cannot give both an address and id` | 1 |
| `remove-peer-address` (`usage`) | the command's usage: `remove-peer` has no `-peer-address` in 2.0.7 (the `operator raft` group usage names it) | `flag provided but not defined: -peer-address`, `Failed to parse args: flag provided but not defined: -peer-address` (not the `Error parsing arguments:` line of other commands) | 1 |
| `remove-peer-id` | `Removed peer with id "<id>"` | | 0 |

- After a successful `remove-peer -peer-id=<id>` (`cli-cluster/remove-peer-id`) the server stayed out of the configuration (30 s watched; probe).
- A `transfer-leadership` to the leader itself printed the same success text (probe; the answer's `Noop` is `true`).

### Server gossip (G1)

Recorded in `cli-server` (2026-12-22, server gossip plan G1), on the fresh dev agent, the only member of its pool, with hints on. Public pages: developer.hashicorp.com/nomad/commands/server/members, `…/server/join`, `…/server/force-leave`.

#### Requests

| Command | Requests | Step |
|---|---|---|
| `server members`, `-detailed`, `-verbose` | `GET /v1/agent/members`, then `GET /v1/status/leader?region=<region>` for the member's region, then the hint's `GET /v1/agent/self` | `cli-server/members`, `members-detailed`, `members-verbose` |
| `server members -json` | the same without the hint's request | `cli-server/members-json` |
| `server join 127.0.0.1:1` | `PUT /v1/agent/join?address=127.0.0.1%3A1`, no body | `cli-server/join-nowhere` |
| `server force-leave nope`, `-prune` | `PUT /v1/agent/force-leave?node=nope` (`&prune=1`), no body | `cli-server/force-leave-unknown`, `force-leave-prune` |

#### Outputs

| Step | stdout | stderr | Exit |
|---|---|---|---|
| `members` | `Name  Address  Port  Status  Leader  Raft Version  Build  Datacenter  Region`: the member's `Name`, `Addr`, `Port`, `Status`, `true` where its `rpc_addr:port` is the leader, then the tags `raft_vsn`, `build`, `dc`, `region` | the hint `View and manage Nomad servers in the Web UI: <addr>/ui/servers` | 0 |
| `members-detailed`, `members-verbose` | the same with `Protocol` (`ProtocolCur`) after `Leader` and `Tags` last: every tag `key=value`, joined by commas in Go map order (Recording procedure) | the hint | 0 |
| `members-json` | the `Members` list as `-json` prints it, each with the tag `Leader` (`"true"`) added | | 0 |
| `join-nowhere` | | `Error joining: failed joining: ` and the agent's `error` as it is, its blank lines kept | 1 |
| `force-leave-unknown`, `force-leave-prune` | | | 0 |

ronin builds these three commands (`crates/ronin-cli/src/commands/server.rs`); every step replays clean. Never `server join` a ronin agent into a Nomad server pool of its own region: Nomad would try to take ronin into its Raft group (ADR-0017); give ronin a distinct region, as `devenv/scripts/gossip-interop.sh` does with `ronin-interop`. Provisional (unrecorded): with several regions, the leader requests go out in region name order (the reference's order is Go map order); rows keep the agent's order (by name); a successful join prints `Joined <n> servers successfully` (the public `server join` page); `server join` without an address and `force-leave` without exactly one node print `This command takes one argument: <addr>` (`<node>`); failed requests print `Error querying servers:`, `Error querying leader:`, `Error joining:` or `Error force-leaving server:` and the error. The replay serves a masked address's masked port (`00.00.0.0:0000`) in a body as 4647, the RPC port of every recorded server, so that the leader matches `rpc_addr` and `port`; ronin's output masks it again.

## Built in ronin

C1 to C5 of the CLI core plan build these, and every recorded step above replays clean against them (`compat-cli`):

- `status` and `job status` without an ID: the job list, `No running jobs`, the `Namespace` column with `-namespace=*`, `Submit Date` in the time zone `TZ` names (empty or unknown: UTC; unset: the system's). `status -ui` is accepted and opens nothing. `job status -json`/`-t` without an ID print the per-job aggregate (C2 Task 9).
- `job status <id>`: the prefix lookup `GET /v1/jobs?per_page=20&prefix=<id>`, with the answers of "Prefixes (Q13)" for no match and several, then the job view, its `-verbose` form and the `-json`/`-t` aggregate (C2 Task 8). The lookups of allocations and evaluations are `ronin_cli::lookup` (C2 Task 7), and so is the node lookup (C4 Task 16). An exact ID wins among several matches for all four; that is recorded for jobs only (`cli-job-reads/job-status`) and unrecorded for allocations, evaluations and nodes. A one-character node prefix is refused before any request, as an allocation's is (`cli-cluster/node-status-one-char`). An ID that matches exactly in several namespaces (`-namespace=*`) is listed like an ambiguous prefix (unrecorded). A non-2xx answer reads `Unexpected response code: <code> (<body>)` everywhere.
- `job allocs` with `-verbose`, `-all`, `-json` and `-t`; `job deployments` with `-latest`, `-verbose`, `-all`, `-json` and `-t` (C2 Task 8). The reads after a lookup send the namespace of the stub it found; a stub without one sends none, so `-namespace` applies (unrecorded).
- `job inspect` with `-version` and `-t`; `job history` with `-full`, `-p` and `-json`; `alloc status` with `-short`, `-verbose`, `-json` and `-t`; `eval status` with `-verbose`, `-json` and `-t` (C2 Task 9). When a client route of `alloc status` fails, the server-side sections still print and each task's `Task Resources` is left out (unrecorded; Open below).
- Path segments keep `&` and escape `<`, as recorded (`cli-job-reads/job-status-escaped`).
- `eval list` with `-verbose`, `-json`, `-t`, `-per-page`, `-page-token`, `-filter`, `-job` and `-status`. `-page-token` and `-filter` go out as the `next_token` and `filter` query parameters of the public API docs (unrecorded).
- `node status` without an ID, with `-verbose`, `-json` and `-t`.

- `job validate -json`, `job plan -json` (with `-diff`, `-verbose`, `-policy-override`) and `job run -json` (with `-detach`, `-check-index`, `-verbose`, `-eval-priority`, `-preserve-counts`, `-policy-override`), and `run` for `job run` (C3 Task 13). Every recorded step of these commands replays clean, `run-failing` included. Without `-json` they answer the provisional `Error: HCL jobspecs are not supported yet; use -json` and send nothing (CLI core plan Q9). The job goes out with every field of the reference's types as the recorded bodies show; what the recordings do not show, the diff kinds and texts no step records, and the flags no step uses are provisional (CLI core plan Q17).
- `job stop` (and `stop`) with `-detach`, `-purge`, `-global`, `-no-shutdown-delay`, `-eval-priority`, `-yes` and `-verbose`; `job eval` with `-detach`, `-force-reschedule` and `-verbose`; `job scale <job> <group> <count>`, `job revert <job> <version>`, `job dispatch <job>` and `job periodic force <job>`, each with `-verbose` (C3 Task 14). Every recorded step of these replays clean. The flags no step uses are public-doc sourced, names and meanings: the `job stop` command page (developer.hashicorp.com/nomad/commands/job/stop) names `-global` ("Stop a multi-region job in all its regions"), `-no-shutdown-delay` (ignore the group and task `shutdown_delay`), `-eval-priority` (the priority of the evaluations the deregistration produces) and `-yes` ("Automatic yes to prompts"); the `job eval` command page (developer.hashicorp.com/nomad/commands/job/eval) names `-force-reschedule` ("force placement of failed allocations", only where the group has rescheduling enabled); checked 2026-12-20. They fill the query or body keys of their names (`-global` → `global=true`, `-force-reschedule` → `EvalOptions.ForceReschedule`), which is unrecorded; ronin never asks for confirmation, with a tty or without, as if `-yes` were given; failed requests, argument counts and numbers have provisional texts; the dispatch hint escapes the child ID's `/` as recorded, and so does `job run`'s hint now (CLI core plan Q19).
- The monitor (C3 Task 12, `ronin_cli::monitor`), behind `job run` since Task 13 and behind every job write since Task 14; `monitor_replays_recorded_steps` still runs it alone on each recorded monitor step (`crates/ronin-cli/tests/compat_cli.rs`). Its unrecorded parts are provisional (CLI core plan Q19): allocation lines newest `CreateIndex` first, `created` for an allocation whose `CreateIndex` is above the evaluation's; an answer to block on without `X-Nomad-Index` ends it with an error rather than spin; a deployment that ends other than `failed` after failed placements exits 2. It prints failed placements and exits 2 as recorded (C3 fix round, `monitor_reports_failed_placements`).
- `node status <id>` with `-verbose`, `-json`, `-t`, `-short` and `-self` (C4 Task 16; an ambiguous prefix and one character as `cli-cluster` records them since C6 Task 24), and `node eligibility` with `-enable` and `-disable`, `node drain` with `-enable`, `-disable`, `-yes`, `-detach` and `-deadline` (C4 Task 17); every recorded step of these replays clean. Their unrecorded parts are provisional (CLI core plan Q20, Q21). The drain monitor (`ronin_cli::drain`) is sequential, as "Recording procedure" says: allocation reads until none runs, then blocking node reads from the drain answer's `Index` until `DrainStrategy` is gone; an allocation's first read is its baseline, so only later changes print; an answer to block on without an index ends it with an error. A drain cancelled elsewhere while allocations run prints `Drain complete for node <full id>` and the monitor goes on until they stop, as `cli-cluster/drain-cancelled` records; ronin sees it only when a blocking allocation read changed nothing and the node (`GET /v1/node/<id>?stale=`) has no `DrainStrategy`, so it prints the line later than the reference (Open; provisional, Q21). Without `-yes` the confirmation reads stdin: `y` or `yes` (any case) drains, the end of the input answers as recorded, any other answer prints `Drain not confirmed; the node is unchanged` with exit 1, and `-disable` asks the same question with `disable`. The flags are checked before the argument count (`This command takes one argument: <node>`); failed writes print `Error setting the node's eligibility:` or `Error setting the node's drain strategy:` and the error; `-deadline` takes a Go duration and is sent as given. The other node flags of the public pages follow under C6 Task 23.
- `operator raft list-peers` with `-stale`, `remove-peer -peer-id` and `transfer-leadership` with `-peer-id` and `-peer-address` (C5 Task 19; rows by node name, the success texts, both flags and `remove-peer`'s flag errors as `cli-cluster` records them since C6 Task 24), and `status <identifier>` (C5 Task 20); every recorded step of these replays clean. One match runs the command of its context; contexts with no command yet (deployments, plugins, volumes, quotas, …) answer `Error: this command is not implemented yet`; the blocks of `Multiple matches found for id …` print sorted by context. Their unrecorded parts are provisional (CLI core plan Q22, Q23; Open below).
- The C6 Task 22 flags ("Phase 1 flags (C6)"), every recorded step of which replays clean: `job status` `-evals`, `-all-allocs` and `-short`; `job inspect -json`; `job history` `-version`, `-t` and `-diff-version` (with `-p` only, else the recorded refusal before any request); `eval status -monitor`; `job run` `-output`, `-consul-namespace`, `-vault-namespace` and `-preserve-resources`; `-detach` on `job scale`, `job revert`, `job dispatch` and `job periodic force`; `job scale -check-index` and `job scale <job> <count>` (the group from the scale status); `job dispatch` with a payload file and `-meta`; the plan's blank line between task groups; `status <identifier>` picking the identifier itself among several IDs of one context, and a namespace match's key block (R1). `job run`, `job plan` and `job validate` `-var`, `-var-file` and `-hcl2-strict` (with any value) and `job inspect` `-hcl` and `-with-vars` answer `Error: HCL jobspecs are not supported yet; use -json` before any request, `job plan` with its error exit code 255 (CLI core plan R2). Their unrecorded parts are provisional (CLI core plan Q17, Q19, Q22, Q24).
- The C6 Task 23 flags ("Phase 1 flags (C6)"), every recorded step of which replays clean: `node status` `-stats`, `-allocs`, `-os`, `-quiet`, `-filter`, `-per-page` and `-page-token` (sent as `next_token`, as for `eval list`); `node eligibility -self`; `node drain` `-self`, `-force`, `-no-deadline`, `-ignore-system`, `-keep-ineligible`, `-m`, `-meta` and `-monitor`. Provisional (CLI core plan Q24): `Running Allocs` counts the allocations whose client status is `running`; with `-verbose`, `-os`'s column comes before `Address`; the node list prints no pagination footer; `-stats` prints its sections only when `/v1/client/stats` answers (Q20), and `Disk Stats` as its heading alone; `-force` wins over `-no-deadline`, which wins over `-deadline`; `-keep-ineligible` sends `MarkEligible: false` with `-disable` too (recorded with `-enable` only); `node status <id>` ignores the list flags (`-os`, `-allocs`, `-quiet`, `-filter`, `-per-page`, `-page-token`), the list and `-short` ignore `-stats`, and a failed `-allocs` read prints `Error querying nodes:`; `-meta` pairs join the drain's `Meta`, a pair without `=` with an empty value, and `-m` wins its `message` key; `-self` with a node argument reads `This command takes one argument: <node>`; `-monitor` with `-enable` or `-disable` drains as without it; `-monitor` follows the drain from the node's `ModifyIndex`, and on a node without a drain prints the probe's `No drain strategy set` on stdout, without a time, with exit 0.

**List order (provisional key):** ronin sorts allocations, evaluations and deployments newest first by `CreateIndex`, ties by `Name` (Q18), `eval list` included (C2 Task 8; see "Order and `-json`").

## Agent flags (R2a)

`ronin agent` since the raft cluster plan (R2a). None of it is recorded: the flag names and meanings are the public `nomad agent` command and configuration pages (developer.hashicorp.com/nomad/commands/agent, `…/configuration`, `…/configuration/server_join`, read 2026-12-22); every text and default below that those pages do not give is provisional (plan Q4–Q6).

**Modes (Q4).**
- `-dev`: the development agent, as before: one server (ronin has no client) in a temporary data directory, bound to `127.0.0.1` unless `-bind` says otherwise, and its RPC port (4647) on the same address. A port that is taken fails the start. The RPC port serves the sessions of `rpc.md` §1, but no Raft connection, so no server can join its Raft group. It trusts everybody who reaches it, as the HTTP API does: such a host can replace the whole state, and have the agent fetch an archive from any address and decode it without a limit on its memory (`rpc.md` §1, "Who may call them"). So bind a dev agent beyond loopback only on a network where you trust everybody. It gossips no ronin marker tag (`gossip.md` §6). With `-dev`, `-server` is ignored.
- `-server` without `-dev`: a server agent. It needs `-data-dir`; without it the start fails with `ronin agent: -server needs -data-dir`, exit 1.
- Neither: `only -dev or -server agents are supported yet`, exit 1, before anything starts.
- `-config` is refused with `-config is not supported yet`, exit 1. There is no client mode: `-client` is not defined (`flag provided but not defined: -client`).

**Flags (Q5).** Each is parsed like Go's `flag` package (`-flag value`, `-flag=value`).

| Flag | Value | Default | Meaning |
|---|---|---|---|
| `-data-dir` | path | none | where a server keeps its state, all under `<dir>/server/`: `node-id` (the agent UUID, written on the first start, read afterwards; a malformed file fails the start, and so does a link to a file that is not there, or a missing one beside `raft.db`: `gossip.md`, Lost Raft state), `raft-group` (the Raft group's ID, `rpc.md` §1), `raft.db`, `snapshots/` and `restores/` (the archives of restores the log still names, `http-api.md`). ronin must be able to read `<dir>` itself too: it syncs that directory at each start. The files hold the variables in clear, so on Unix each start sets `<dir>/server/` to mode 0700 if users other than its owner and group have any access to it; a mode such as 0750 stays. A backup that runs as another user, not root, can then no longer read it (`snapshot.md` §3). A second agent on the same directory fails its start with an error naming the path. |
| `-bootstrap-expect` | `u32` | `0` | the servers to wait for before the first election; `0` waits to be added by a leader; `1` initializes at start. Gossiped as `expect`; `bootstrap=1` only with `1`. Every server of a group must use the same value, and only one server of a region may use `1`: each such server starts a group of its own. Two groups in one region keep apart, and their leaders warn about each other's servers (`gossip.md`, Candidates). |
| `-retry-join` | address, repeatable | none | a server's gossip address, `host:port`, or a bare IP that gets `:4648`. Servers only. |
| `-retry-interval` | Go duration | `30s` | the wait between join attempts (the `Client.ServerJoin.RetryInterval` that `/v1/agent/self` records). |
| `-retry-max` | `u32` | `0` | the join attempts before giving up; `0` retries forever. |

There is no `-advertise` and no `-join` flag. Each failed join attempt prints `ronin agent: retry-join attempt <n> failed: <error>` on stderr and the agent keeps serving. When `-retry-max` attempts failed, the agent prints one line, `ronin agent: -retry-join gave up after <n> attempts: <last error>`, on stderr, stops, and exits 1, as the public `server_join` page says of `retry_max` ("exiting with a return code of 1").

**Advertise (Q6).** A server advertises its `-bind` IP: it is the gossiped `rpc_addr` and the address of its HTTP, RPC (4647) and gossip (4648) listeners. A server binds `0.0.0.0` when no `-bind` is given; with `0.0.0.0`, `::` or no `-bind` the start fails with `ronin agent: bind address <ip> needs an advertise address; set -bind to a specific IP`, exit 1. The public pages pick the default private interface's IP there, and take another advertise address only from the configuration file's `advertise {}` block; both come with `-config` (R2b).

## Rulings (C6)

The CLI core plan's C6 rulings (controller, 2026-12-21), each with where it is applied:

- **R1** `deployment status` is not in Phase 1 (spec 11 lists `job`, `node`, `alloc status`, `eval`, `status` and `operator raft`). `status <identifier>` answers `Error: this command is not implemented yet` for deployments, plugins, volumes, quotas and variables, and so for every other context but jobs, nodes, allocations, evaluations and namespaces (node pools, host volumes, scaling policies). A namespace match prints that namespace's key block (recorded, `cli-phase1-flags/status-namespace`; built in C6 Task 22).
- **R2** HCL jobspecs are refused, by the user's decision of 2026-12-20 (CLI core plan Q9). `-var`, `-var-file` and `-hcl2-strict` on `job run` (and `run`), `job plan` and `job validate`, and `job inspect` `-hcl` and `-with-vars`, answer the same `Error: HCL jobspecs are not supported yet; use -json` before any request (`job plan` with exit 255, its exit code for every error; the others with exit 1).
- **R3** IDs and prefixes in error texts are quoted by Rust's `{:?}`, not Go's `%q`; the two differ only for control, non-printable and combining characters. Provisional; a `go_quote` comes only when a recording shows a difference.
- **R4** `-tls-server-name` is applied without a new dependency: the request URL's host becomes the name, which reqwest's `resolve` pins to the address's sockets, so the connection goes to the address and the certificate is verified against the name. A name the certificate does not hold fails; nothing falls back to an unverified connection. Plain `http` ignores the name. Provisional, as no recording uses TLS: the Host header keeps the address's `host[:port]`; an address host that does not resolve is a client error (`<address>: <cause>`) when the client is built; a name that is an IP literal or no valid host is refused when the client is built (`<name>: the TLS server name must be a host name`), as `resolve` pins domain names only; the address lookup at build time is the system's, bounded by the resolver's own timeouts, not by the request timeout (`ronin_api` tests `tls_server_name_*`).
- **R5** These stay provisional, because no recording can show them (Open):
  - relative times in hours and days (Q11): the recordings normalise every relative time to `<ago>`, so even an allocation over an hour old would not pin the format;
  - tty prompts and the Ctrl-C exit code (Q19): the recorder runs each step without a tty and sends no signal;
  - terminal width (Q7): no tty, so the reference has no width to fit;
  - an evaluation still pending at the monitor's first read: not recorded yet (every recorded evaluation was complete by then); may be recordable by pausing the broker.
- **R6** Leadership is pinned, not masked (`cli-cluster`, "Recording procedure"): each step that needs a known leader first hands leadership to `nomad-server1` and waits on `/v1/status/leader`. The `State` column of `list-peers` is compared; no election outcome is.
- **R7** These public-doc features stay refused in Phase 1 (`flag provided but not defined`; colour: accepted, none printed), each for a later CLI milestone, because each needs a recording first:
  - `-ui` on `job status`, `job run`, `job dispatch`, `alloc status`, `eval status` and `node status`;
  - `job history -diff-tag`;
  - `node eligibility -yes`;
  - `job dispatch` `-idempotency-token`, `-id-prefix-template` and `-priority`;
  - `job revert`'s version tags;
  - `job plan` `-json-output`, `-t` and `-vault-namespace`; `job validate -vault-namespace`;
  - `eval list -ui`;
  - colour: the output of `-force-color` / `NOMAD_CLI_FORCE_COLOR`, which print colour without a tty (ronin accepts both and prints none, Q7).
- **R8** The subcommands of the Phase 1 groups that ronin does not build are not in Phase 1; each is deferred to a later CLI milestone. As the public command pages list them (developer.hashicorp.com/nomad/commands, checked 2026-12-21; some may be newer than 2.0.7): `job action`, `job init`, `job promote`, `job restart`, `job scaling-events`, `job tag`; `node config`, `node identity`, `node intro`, `node meta`, and `node pool` (`apply`, `delete`, `info`, `init`, `jobs`, `list`, `nodes`); `eval delete`; `operator raft info`, `logs`, `migrate-backend` and `state`; and any other subcommand of `job`, `node`, `eval` or `operator raft` not in the table below. ronin answers each with its group's usage (`ronin job: Work with jobs.` and the built subcommands) on stdout, exit 1; unrecorded, provisional.

## Phase 1 CLI coverage

The Phase 1 commands (spec 11) at the end of C6. Steps count the recorded steps of each `cli-*` scenario (`fixtures/cli/scenarios/`); every one replays clean (`compat-cli`, `pending.toml` empty). Flags are those ronin builds, besides the global options (`cli-basics`; `-tls-server-name` by R4); a flag the public command page names but ronin refuses (`flag provided but not defined`) is listed as refused, each under R7. Subcommands of these groups that ronin does not build are listed last (R8). Provisional items are the CLI core plan's Q entries (text in "Built in ronin" and Open).

| Command | Recorded steps | Flags built | Refused, unrecorded (R7) | Provisional | Rulings |
|---|---|---|---|---|---|
| `status` | basics 6, lists 6, operator-status 8, phase1-flags 4 | `-verbose`, `-ui` (opens nothing), `-namespace=*` | | Q10, Q22 | R1, R3 |
| `job status` | basics 1, lists 2, job-reads 11, phase1-flags 3 | `-verbose`, `-json`, `-t`, `-evals`, `-all-allocs`, `-short` | `-ui` | Q2, Q11, Q13, Q14, Q18 | R3, R5, R7 |
| `job inspect` | job-reads 4, phase1-flags 1 | `-version`, `-t`, `-json` | | Q24 | R2 (`-hcl`, `-with-vars`) |
| `job history` | job-reads 4, phase1-flags 4 | `-full`, `-p`, `-json`, `-t`, `-version`, `-diff-version` | `-diff-tag` | Q24 | R7 |
| `job allocs`, `job deployments` | job-reads 4, 3 | `-verbose`, `-all`, `-json`, `-t`; `-latest` | | Q14, Q18 | |
| `job run`, `run` | job-plan 2, job-writes 5, phase1-flags 4 | `-json`, `-detach`, `-check-index`, `-verbose`, `-eval-priority`, `-preserve-counts`, `-policy-override`, `-output`, `-consul-namespace`, `-vault-namespace`, `-preserve-resources` | `-ui` | Q9, Q17, Q19, Q24 | R2 (HCL, `-var`, `-var-file`, `-hcl2-strict`), R5, R7 |
| `job plan`, `job validate` | job-plan 5, job-writes 6, phase1-flags 1; job-writes 2 | `-json`, `-diff`, `-verbose`, `-policy-override`; `-json` | `-json-output`, `-t`, `-vault-namespace`; `-vault-namespace` | Q17, Q24 | R2 (HCL, `-var`, `-var-file`, `-hcl2-strict`), R7 |
| `job stop`, `stop` | job-writes 3 | `-detach`, `-purge`, `-global`, `-no-shutdown-delay`, `-eval-priority`, `-yes`, `-verbose` | | Q19 | R5 (prompt) |
| `job eval` | job-plan 1, job-writes 2 | `-detach`, `-force-reschedule`, `-verbose` | | Q19 | |
| `job scale` | job-writes 1, phase1-flags 3 | `-detach`, `-check-index`, `-verbose`; the group optional | | Q19, Q24 | R5 (prompt) |
| `job revert` | job-writes 1, phase1-flags 1 | `-detach`, `-verbose` | version tags | Q19 | R7 |
| `job dispatch` | job-writes 1, phase1-flags 3 | `-detach`, `-meta`, `-verbose`; a payload file | `-idempotency-token`, `-id-prefix-template`, `-priority`, `-ui` | Q19, Q24 (`-` reads a file named `-`, not stdin) | R7 |
| `job periodic force` | job-writes 1, phase1-flags 1 | `-detach`, `-verbose` | | Q19 | |
| `alloc status` | alloc-eval 11 | `-short`, `-verbose`, `-json`, `-t` | `-ui` | Q11, Q12, Q13 | R3, R5, R7 |
| `eval list` | lists 12 | `-verbose`, `-json`, `-t`, `-per-page`, `-page-token`, `-filter`, `-job`, `-status` | `-ui` | Q10, Q14 | R7 |
| `eval status` | alloc-eval 8, phase1-flags 1 | `-verbose`, `-json`, `-t`, `-monitor` | `-ui` | Q13, Q19 | R3, R5 (pending evaluation), R7 |
| `node status` | lists 5, nodes 9, phase1-flags 6, cluster 7 | `-verbose`, `-json`, `-t`, `-short`, `-self`, `-stats`, `-allocs`, `-os`, `-quiet`, `-filter`, `-per-page`, `-page-token` | `-ui` | Q20, Q24 | R3, R7 |
| `node eligibility` | nodes 4, phase1-flags 2, cluster 1 | `-enable`, `-disable`, `-self` | `-yes` | Q21, Q24 | R7 |
| `node drain` | nodes 7, phase1-flags 7, cluster 3 | `-enable`, `-disable`, `-yes`, `-detach`, `-deadline`, `-self`, `-force`, `-no-deadline`, `-ignore-system`, `-keep-ineligible`, `-m`, `-meta`, `-monitor` | | Q21, Q24 | R5 (prompt) |
| `operator raft list-peers` | operator-status 2, cluster 1 | `-stale` | | Q23 | R6 |
| `operator raft remove-peer` | operator-status 2, cluster 2 | `-peer-id` | | Q23 | R6 |
| `operator raft transfer-leadership` | operator-status 2, cluster 3 | `-peer-id`, `-peer-address` | | Q23 | R6 |
| `server members` | server 4 | `-detailed`, `-verbose`, `-json`, `-t` | `-ui` | G1 (Server gossip) | |
| `server join`, `server force-leave` | server 1, 2 | `-prune` | | G1 (Server gossip) | |
| not in Phase 1: `job action`, `init`, `promote`, `restart`, `scaling-events`, `tag`; `node config`, `identity`, `intro`, `meta`, `pool …`; `eval delete`; `operator raft info`, `logs`, `migrate-backend`, `state` | | | | | R8 |

Every command: the transport and frame texts (Q3, Q10), tables (Q4), `-json` zero fill (Q5), colour (Q7, R7) and terminal width (R5); `-tls-server-name` (R4).

## Open

- Which key the CLI sorts lists by: `CreateIndex`, `ModifyIndex` and `CreateTime` rise together in every recording; ronin uses `CreateIndex`.
- `status <identifier>` (C5), seen in probes and runs that were not kept, not recorded: a one-character hex identifier that matched one allocation, evaluation or node (`f`, `8`, `6`) printed `Identifier must contain at least two characters.`, the text recorded for `alloc status` as `cli-alloc-eval/alloc-status-one-char` (ronin's `lookup::ERR_SHORT_ID`, which `status` prints here with exit 1); its exit code and any requests after it are unrecorded; one that matched a job (`w`) printed the job. The random IDs make which character matches what differ between runs, so no step can record them. A run where `1` matched two evaluations printed `Multiple matches found for id "1"`, a blank line, `Evals:` and the two IDs on one line joined by `, `. The empty identifier matched the namespace `default` alone (`Namespaces:`, `default`). Unrecorded: an error answer to the search (ronin prints the provisional `Error searching for the identifier:` and the error, exit 1); the search body with `-region` or a token (ronin sends the recorded body, Q22); a match in deployments, plugins, volumes, quotas, node pools or variables alone; truncated matches. A namespace match and more than one ID in a context are recorded since C6 (`cli-phase1-flags/status-namespace`, `status-many-ids`).
- `operator raft` (Q23), unrecorded: a failed `list-peers` (`ERR_LISTING_PEERS`); whether `list-peers` and `transfer-leadership` frame flag errors like `remove-peer` (ronin frames only `remove-peer` so).
- Whether a non-empty `HostVolumes` in a node list is printed by `node status -json`.
- Relative times (Q11): seconds and minutes appear in the C2 recordings, normalised to `<ago>`; hours and days are unrecorded (no allocation older than an hour was recorded). Provisional for good (R5).
- Colour: `-force-color` and `NOMAD_CLI_FORCE_COLOR` make the reference print colour without a tty, so colour is recordable; ronin accepts both and prints none (Q7). Not recorded yet; deferred to a later CLI milestone (R7).
- Terminal width: the recorder runs without a tty, so no step depends on it. Provisional for good (R5).
- Prompts on a tty (`job stop`, `job scale`, `node drain`) and the exit code after Ctrl-C: the recorder runs without a tty and sends no signal (Q19). Provisional for good (R5).
- ID quoting (R3): error texts quote IDs and prefixes with Rust's `{:?}`; Go's `%q` differs for control, non-printable and combining characters, which no recording holds.
- Drain cancelled elsewhere, a known difference (Q21): ronin prints `Drain complete` for a drain cancelled elsewhere only after a blocking allocation read comes back unchanged, which the agent holds up to its blocking wait (`ronin_api::BLOCKING_WAIT`, 300 s). In `cli-cluster/drain-cancelled` no read came back unchanged before the allocation ended, so ronin printed `Drain complete` after the allocation lines, where the reference printed it at the cancel, 23 s before them. The recorder and the replay both move that line after the allocation lines (`DRAIN_DONE`), so the replay does not see the difference. A service allocation behind a cancelled drain keeps ronin's monitor waiting until it stops, as the reference waited for the batch allocation; unrecorded for a service.
- Ambiguous node prefixes (Q24): the full IDs of `node status -verbose`'s listing come from a probe; the one-character refusal is recorded for `node status` and applied to `node drain` and `node eligibility` too (unrecorded there).
- Nodes (C4): a drain that never completes (`-deadline -1` with an allocation that cannot move); the node read by which ronin's sequential monitor notices a drain cancelled elsewhere (Q21); `node drain` with a tty (the prompt's answers); what `node status` prints when `/v1/client/stats` or an allocation's stats fail (Q20, provisional: the `Uptime` line and the host section are left out, and a failed allocation stats read counts as 0); a non-zero allocation CPU under `Allocation Resource Utilization`; `Host Resource Utilization` with `DiskStats` set; `node status` of a node that is down or draining. Unrecorded.
- `Driver Status` lists `exec,raw_exec`, the drivers both detected and healthy in `cli-nodes`; which of the two properties decides is open.
- Node flags that the public command pages (checked 2026-12-21) name: `node status` `-stats`, `-allocs`, `-os`, `-quiet`, `-per-page`, `-filter`, `node eligibility -self` and `node drain` `-self`, `-force`, `-no-deadline`, `-ignore-system`, `-keep-ineligible`, `-m` and `-monitor` are recorded ("Phase 1 flags (C6)") and built (C6 Task 23). Unrecorded: `node status` `-page-token` and `-ui`, `node eligibility -yes`, `node drain -meta <key>=<value>`; a `-per-page` that pages (one node); `node drain -monitor` on a node without a drain (probe 2026-12-21: `No drain strategy set`, exit 0).
- The monitor with an evaluation still pending at its first read, and with several evaluation reads (every recorded evaluation was complete at the first read; not recorded yet, may be recordable by pausing the broker, R5); an added or deleted object in a plan diff (an added task group and a deleted one with its task are recorded since C6, `cli-phase1-flags/plan-group`); what `job plan -verbose` adds (nothing for a `Meta` or `Config` change); the rule behind the monitor's order of allocation lines within one read (recorded: `created` before `modified`, which newest `CreateIndex` first fits too; one unkept run printed them the other way round); a `CreateIndex` tie in a body list (Q18).
- What `alloc status` prints when `/v1/client/allocation/<id>/checks` or `/stats` fails (Q12): the reference agent answered both even for a stopped allocation, after a client GC; not provoked. ronin prints the server-side sections and leaves out `Task Resources` without `/stats` (provisional).
- The CPU used in `Task Resources` was `0` in every recording; it is not normalised.
- Flags of the C2 commands that the public command pages (developer.hashicorp.com, `nomad/commands/job/status`, `job/inspect`, `job/history`, `alloc/status`, `eval/status`) name but ronin refuses with `flag provided but not defined`: `job status` `-evals`, `-all-allocs`, `-short`, `-ui`; `job inspect` `-json`, `-hcl`, `-with-vars`; `job history` `-version`, `-t`, `-diff-version`, `-diff-tag`; `alloc status` `-ui`; `eval status` `-monitor`, `-ui`. `-evals`, `-all-allocs`, `-short`, `job inspect -json`, `-version`, `-t`, `-diff-version` and `eval status -monitor` are recorded since C6 ("Phase 1 flags (C6)") and built (C6 Task 22); `-hcl` and `-with-vars` answer the HCL refusal (R2); `-ui` and `-diff-tag` stay unrecorded and refused (R7; `-ui` can be accepted and open nothing, as `status -ui` is; "Phase 1 CLI coverage").
- `job run` flags that the public `job run` command page (developer.hashicorp.com/nomad/commands/job/run, checked 2026-12-20) names but ronin refuses with `flag provided but not defined`: `-output`, `-var`, `-var-file`, `-hcl2-strict`, `-consul-namespace`, `-vault-namespace`, `-preserve-resources`, `-ui`. `-output`, `-consul-namespace`, `-vault-namespace` and `-preserve-resources` are recorded since C6 ("Phase 1 flags (C6)") and built (C6 Task 22); `-var`, `-var-file` and `-hcl2-strict` answer the HCL refusal (R2); `-ui` is not recorded and refused.
- The job writes of C3 Task 14 take only the flags listed under "Built in ronin"; any other flag their public command pages name is refused the same way, and so are `job dispatch`'s payload argument and `job revert`'s version tags (a version that is no number). Recorded since C6 ("Phase 1 flags (C6)") and built (C6 Task 22): `-detach` on `job scale`, `job revert`, `job dispatch` and `job periodic force`, `job scale -check-index` (an index that does not match) and without a group, and `job dispatch` with a payload file and `-meta`. Unrecorded: a matching `-check-index` on `job scale`, `job dispatch` with `-` (stdin), `-idempotency-token`, `-id-prefix-template`, `-priority`, `-ui`, and `job revert`'s version tags.
- `status <identifier>` (C6): `status default` matched the namespace `default` and the node pool `default` (probe 2026-12-21, not recorded): `Multiple matches found for id "default"`, then `Namespaces:` and `Node_pools:` blocks (the recorder's sort of these blocks only knows context names without `_`). `nomad -namespace=* status web`, the flag before the command, printed `Invalid flags before the subcommand. If these flags are for` / `the subcommand, please put them after the subcommand.` and the usage (probe, not recorded).
