# Fixtures

Recorded black-box behaviour of the reference Nomad 2.0.7 binary. These are facts captured by the
protocol team under the clean-room rules (`docs/spec/02-clean-room.md`, CR-2); they contain no
Nomad source code.

| Path | Contents |
|---|---|
| `api/scenarios/*.toml` | Request sequences with capture and normalisation rules |
| `api/recorded/*.json` | Normalised recordings from the reference agent |
| `cli/scenarios/*.toml` | CLI invocations of the reference `nomad` binary, with setup calls |
| `cli/recorded/*.json` | Normalised CLI recordings: each step's HTTP exchanges, stdout, stderr and exit code (`docs/protocol/cli.md`) |
| `cli/pending.toml` | Recorded CLI steps `compat-cli` waits on, each with the milestone that builds it; the list only shrinks |
| `cli/jobs/*` | JSON job files (and `payload.txt`, a dispatch payload) the CLI steps name as `/jobs/<file>`; `cli/record.sh` copies them into the relay container the CLI runs in |
| `sched/recorded/*.json` | Recorded scheduler scenarios for `compat-sched` (`sched/README.md`) |
| `wire/gossip/*.json` | Serf/memberlist facts observed from the reference agent (`docs/protocol/gossip.md`) |
| `wire/rpc/nomad-2.0.7/` | Raw client↔server RPC recording (`conns/NNN.c2s`, `.s2c`), a snapshot and the workload log (`docs/protocol/rpc.md`, `snapshot.md`); recorded with `spikes/codec-msgpack/capture/capture.sh` |
| `wire/rpc/nomad-2.0.7/null-identity.json` | What a 2.0.7 client does with and without a signed node identity, and after its node is purged (`docs/protocol/rpc.md` §4); recorded with `devenv/scripts/client-interop.sh` |
| `wire/rpc/nomad-2.0.7/client-on-ronin.json` | What 2.0.7 clients do with one and with three ronin servers, which jobs they run there, and how these move from one to the other (`docs/protocol/rpc.md` §4); from `devenv/scripts/client-interop.sh ronin{,-ttl,-3,-moves}{,-2}` |
| `wire/rpc/nomad-2.0.7/allocs.json` | What a 2.0.7 server and its clients do when allocations fail, once and again and again, a node is away and comes back, a client cannot fetch, data moves, and the only node drains, also with `system` and `sysbatch` jobs, and what a client asks before it starts a replacement (`docs/protocol/rpc.md` §4, `scheduler.md`); from `devenv/scripts/alloc-interop.sh` |
| `wire/rpc/nomad-2.0.7/three-servers.json` | What three 2.0.7 servers and a client do when servers stop, are killed, leave, have no leader and return (`docs/protocol/rpc.md` §4); from `devenv/scripts/servers-interop.sh` |
| `wire/rpc/nomad-2.0.7/identity.json` | How a 2.0.7 server and client renew the identity of a node and sign those of tasks, and what the server answers to made-up nodes about them and about their allocations (`docs/protocol/rpc.md` §4); from `devenv/scripts/identity-interop.sh` |
| `wire/rpc/nomad-2.0.7/nodes.json` | What a 2.0.7 server makes of made-up nodes that register, go down and return, and which evaluations and indexes follow (`docs/protocol/rpc.md` §4, `http-api.md`, `scheduler.md`); from `devenv/scripts/node-interop.sh` |
| `wire/rpc/nomad-2.0.7/rpc-errors.json` | What a 2.0.7 server and ronin answer to right and wrong calls of made-up nodes on the RPC port (`docs/protocol/rpc.md` §4); from `devenv/scripts/rpc-errors.sh` |

## Recording

```sh
fixtures/api/record.sh                           # all scenarios, each on a fresh reference agent
fixtures/api/record.sh /cache/target/rec jobs.toml   # one scenario into another directory
```

`record.sh` restarts the Nomad 2.0.7 reference agent (compose profile `reference`) before each
scenario, because state left by one scenario (e.g. a purged job's evaluations) changes later
responses. The underlying command is:

```sh
./dev cargo xtask fixtures record --target http://host.containers.internal:4646 \
    fixtures/api/scenarios/<name>.toml           # writes fixtures/api/recorded/<name>.json
```

Record twice and diff the results to check that the scenario's normalisation rules make the
recording deterministic:

```sh
./dev cargo xtask fixtures diff <first>.json <second>.json
```

## Scenario format

```toml
name = "jobs-register"                  # output file name
description = "Register a job and read it back."

[normalize]
time_keys = ["SubmitTime"]              # non-zero values become "<time>"
index_keys = ["ModifyIndex", "x-nomad-index"]   # values become "<index:N>" by ascending rank
headers = ["content-type", "x-nomad-index"]     # response headers to keep (lower case)
addresses = true                        # ip:port strings become "<addr>"
volatile_keys = ["AllocationTime"]      # values become "<volatile>" (measured, or Go map order)
volatile_patterns = ['periodic-\d+']   # matching parts of strings become "<volatile>"
# keep_uuids = true                     # otherwise UUIDs become "<uuid:N>" in order of appearance

[[step]]
name = "register"
method = "PUT"
path = "/v1/jobs"
headers = { "X-Nomad-Token" = "..." }
body = '{"Job": {}}'                     # JSON text; ${var} is substituted
expect_status = 200
capture = { eval = "/EvalID" }          # variable name -> JSON pointer into the response

[[step]]
name = "alloc-running"
path = "/v1/job/web/allocations"
wait = { pointer = "/0/ClientStatus", equals = "running" }   # repeat until it matches;
                                        # optional attempts (60) and interval_ms (500)

[[step]]
name = "evaluation"
path = "/v1/evaluation/${eval}"
```

A `stream` step reads newline-delimited JSON (`GET` only, `/v1/event/stream`). It stops once
`frames` lines other than the `{}` heartbeat have come, or after `timeout_ms`, which is no error.
The lines are recorded as `{"stream": [...]}`, and a frame's `Events` are sorted by `Topic`, `Type`
and `Key`. A status other than 200 is recorded as for any step.

```toml
[[step]]
name = "jobs"
path = "/v1/event/stream?topic=Job&index=${reg}"
path_template = true
stream = { frames = 2, timeout_ms = 1500 }   # frames is optional
```

The same scenarios replayed against ronin and compared with `fixtures diff` form the `compat-api`
suite (`docs/spec/08-testing.md` §5).

## Network isolation

The user's LAN runs a production Nomad cluster. A reference server once
joined it: a join hostname that was not yet in podman's DNS fell through to
the host's search domains. Every reference profile in `devenv/compose.yaml`
(`reference`, `reference-server`, `reference-gossip`, `reference-cluster`,
`reference-sched`) must therefore:

- put its agents on their own network with `internal: true` (no route out
  of the host), at static addresses, and on no second network (`reference`
  for the single agents, at `10.89.5.2`, the address the recordings show;
  `cluster` for the cluster and `reference-sched`, whose server takes
  `nomad-server1`'s address);
- join by static IP only, never by a name (a single agent joins nothing);
- clear search domains with `dns_search: ["."]` (podman-compose drops an
  empty list and inherits the host's domains);
- gossip with a key of its own, used nowhere else (the cluster and
  `reference-sched`; `reference-gossip` takes a fresh one per run in
  `GOSSIP_KEY` and refuses to start without it);
- publish no agent port: a relay container with no agent
  (`nomad-reference-cli`, `nomad-cluster-cli`) on a second network forwards
  the API inbound, and the recorded CLI runs in it;
- prove there is no egress before any agent starts. `fixtures/cli/record.sh`,
  `fixtures/api/record.sh`, `fixtures/sched/record.sh` and
  `devenv/scripts/snapshot-roundtrip.sh` and
  `devenv/scripts/gossip-interop.sh` start
  a profile only through `egress_start` (`fixtures/cli/egress-probe-step.sh`,
  which also holds the shared `down_all`, every profile down, and
  `reference_wait`, until a started profile can be recorded):
  the relay alone, then `fixtures/cli/egress-probe.sh` in place of each agent, with the
  agent's own compose settings (`compose run --no-deps --entrypoint
  /bin/sh <agent>`), and aborts unless every check passes: its tools exist,
  `resolv.conf` names no search domain, the only IPv4 route is the
  network's own subnet (IPv6: link-local and multicast alone), the relay
  resolves and answers (so the tools work), and neither `example.com` nor
  `1.1.1.1:53` answers, nor any local target. Local LAN targets (the
  production cluster's hosts) belong in the untracked
  `fixtures/cli/egress-targets.local`, never in a tracked file: one `host`
  (must not resolve) or `host:port` (must not connect) per line, `#`
  comments allowed; the step and the test pass them in. Output in
  `target/cli-record/<scenario>/egress-probe.txt` (`target/api-record/`,
  `target/sched-record/`, `target/snapshot-roundtrip/`,
  `target/gossip-interop/`). Then it creates every
  container with `up --no-start`, checks each created agent with `podman container
  inspect` (exactly one network, `ronin_reference` or `ronin_cluster`; DNS
  search `.`; no published port), and only then starts them with
  `up -d --no-recreate`, which starts exactly the containers it checked.
  The step also aborts when the
  profile has no agent to probe, a probe exits 0 without its exact success line
  `egress probe: no way out` (an empty or broken probe), `egress-targets.local` is there but
  cannot be read, or an agent was not created or was created with a way
  out. `fixtures/cli/egress-probe-test.sh` (on the host, no
  agent) shows the probe aborting on a normal network and without its
  tools, passing with the agents' settings in every profile (its success
  line once per Nomad service, none skipped: counted against every service
  in the rendered compose file whose image is a Nomad image, relays
  excepted, which must be the services the step probes), the created
  agents of every profile passing the check, and the step aborting for a
  profile without agents, and, against a stub `dev` and `podman`, for a
  probe without its exact success line, an unreadable targets file,
  each way out of a created agent and a Nomad service the step misses,
  and `fixtures/sched/record.sh` refusing a recording that names a local
  target;
- start a profile only through those scripts, never with a bare
  `compose up`;
- keep the forwarding container off the agents' route: it publishes on
  `127.0.0.1` only and has `net.ipv4.ip_forward=0`.

`devenv/scripts/gossip-interop.sh` also runs a ronin server agent, in the
dev image through `./dev` on `ronin_reference` (`NETWORK=`, `IP=10.89.5.3`;
`./dev` adds `--dns-search .` on `NETWORK=`), with the run's key, and
joins Nomad by IP. Before the agent starts it runs the probe with those
network settings through `egress_probe_podman` (the dev image lacks the
probe's tools), and checks the agent's container like a created agent: on
an internal network alone, at its address, DNS search `.`, no published
port, no search domain in its `resolv.conf`. The agent waits for that
check before it starts.

`vault` runs no agent and publishes on `127.0.0.1` only; there is no `consul`
profile (`spikes/consul-vault-clients/run.sh` covers Consul, with the probe). The
spike scripts that start agents with a plain `podman run`
(`spikes/codec-msgpack/capture/capture.sh`, `devenv/scripts/client-interop.sh`,
`devenv/scripts/alloc-interop.sh`, `devenv/scripts/servers-interop.sh`,
`devenv/scripts/identity-interop.sh`, `devenv/scripts/node-interop.sh` and
`devenv/scripts/rpc-errors.sh`, all through `capture/isolated.sh`,
`spikes/gossip-memberlist/reference.sh`,
`spikes/consul-vault-clients/run.sh`) create their own `--internal`
network, pass `--dns-search .` to every container, join by IP (the ronin
servers of `client-interop.sh` and `rpc-errors.sh` too, with a key of their own), and run the
probe first through `egress_probe_podman`, against a control container
and with `EGRESS_SUBNETS` naming their subnet.

## CLI recordings

```sh
fixtures/cli/record.sh                               # all CLI scenarios, each on a fresh reference agent
fixtures/cli/record.sh /work/target/cli-rec2 cli-lists.toml   # one scenario into another directory
./dev cargo xtask fixtures diff fixtures/cli/recorded/cli-lists.json target/cli-rec2/cli-lists.json
```

`record.sh` runs on the host (podman, curl, free port 4747). For each scenario it restarts the
`reference` profile (or the scenario's `profile`: `reference-cluster`), after the egress probe above
(for the cluster it waits for a leader, three voters, two ready nodes and 30 s without a node write); the CLI runs in the
profile's relay container (`nomad-reference-cli`, `nomad-cluster-cli`) and starts the recording proxy in the dev container:

```sh
PUBLISH=4747:4747 ./dev cargo xtask fixtures cli-proxy --listen 0.0.0.0:4747 \
    --upstream http://host.containers.internal:4646 --log <raw>/log.jsonl --scenario <scenario.toml>
```

The proxy forwards every request unchanged and logs each exchange as a JSON line. `PUT
/__step/<name>` runs the step's setup calls against the agent (not through the proxy, not
recorded), keeps the values the calls capture, and then starts the step in the log. It answers the
step's arguments with those values filled in, one per line, which `record.sh` saves as
`<raw>/<step>.args` for the step's command. A step whose arguments hold a captured value is logged
with them, and the recording keeps every argument normalised like stdout (`<uuid:N>`, `<id8:N>`,
addresses); a replay restores them. `GET /__ping` answers once it listens, and `PUT
/__stop` ends it. The commands `cargo xtask fixtures cli-plan <scenario.toml>` prints run each step
as `podman exec` in the relay container with `NOMAD_ADDR` pointing at the proxy, saving
`<raw>/<step>.stdout`, `.stderr` and `.exit`. `cargo xtask fixtures cli-assemble <scenario.toml>
<raw> <out.json>` joins them and normalises (`normalize_cli` in `xtask/src/cli_fixtures.rs`). It stops when the
proxy's own call to the agent failed (a logged 502 whose body starts with `cli-proxy: `, or that
text in a step's output), and it warns about each key outside `map_keys` whose object looks like a
Go map (two or more members, one not starting with a capital letter). The
raw files stay in `target/cli-record/<scenario>/`.

```toml
name = "cli-lists"                      # output file name; the same as the file's
profile = "reference"                   # the compose profile record.sh starts (default)
map_keys = ["Drivers"]                  # keys whose values are Go maps: their members are sorted
measured_keys = ["RSS"]                 # numbers that differ between runs: become 0 in bodies and
                                        # -json stdout (the text derived from them: <measured>)
[normalize]
volatile_keys = ["stats"]               # JSON body keys whose values become "<volatile>"
                                        # (also time_keys; UUIDs and addresses are always
                                        # normalised as text)
index_keys = ["ModifyIndex"]            # raft indexes: ranked over the recording (below)
[[step]]
name = "eval-list-json"                 # [A-Za-z0-9_.-]+
args = ["eval", "list", "-json"]        # after `nomad`; "${alloc}" / "${alloc:8}" is a value
                                        # (its first 8 characters) captured by a setup call
                                        # of this or an earlier step
env = { NOMAD_CLI_SHOW_HINTS = "0" }    # extra environment
usage = false                           # true: stdout is help text, outside compatibility (CR-6)
address_override = false                # true: no NOMAD_ADDR; the step brings its own address
alongside = { after = 5, args = ["node", "drain", "-address=http://10.89.240.12:4646", "-disable", "-yes", "cc000001"] }
                                        # a second CLI call, `after` seconds into the step, in
                                        # the background, past the proxy (unrecorded; literal
                                        # arguments; output in <raw>/<step>.alongside)

[[step.setup]]                          # an API scenario step, with `wait` and all
name = "settled"
path = "/v1/evaluations"
wait = { pointer = "/0/Status", equals = "complete" }
```

A recording:

```json
{"name": "cli-lists", "steps": [{"name": "eval-list-json", "args": ["eval", "list", "-json"],
  "env": {"NOMAD_CLI_SHOW_HINTS": "0"}, "usage": false,
  "exchanges": [{"method": "GET", "path": "/v1/evaluations", "query": "",
    "request_headers": {"accept-encoding": "gzip", "user-agent": "Go-http-client/1.1"},
    "status": 200, "headers": {"content-type": "application/json", "x-nomad-index": "17"},
    "body": "<text>"}],
  "stdout": "…", "stderr": "", "exit": 0}]}
```

`body` (and `request_body`, present when the request had one) is the decoded text, normalised by
the same rules as stdout and stderr, which keep widths and formats and leave the JSON valid:

| Value | Recorded as |
|---|---|
| The CLI's own address (`--address` of `cli-plan` and `cli-assemble`), in stdout and stderr of steps without `address_override` | `<cli-addr>` |
| A UUID; an 8-character prefix of a known UUID | `<uuid:N>`; `<id8:N>` (same N) |
| An RFC 3339 time other than `0001-01-01T00:00:00…` | `2000-01-01T00:00:00`, then `.999999999` if it had a fraction, then its offset as it was |
| Unix nanoseconds (19 digits starting with 1) | `1000000000000000000` |
| An IPv4 address outside 127.0.0.0/8, with or without port (after `:`, or `%3A` in a query) | every digit `0` (`00.00.0.0:0000`, `00.00.0.0%3A0000`) |
| `15s ago`, `1m5s ago`, … | `<ago>` |
| The members of an object under a key in `map_keys` (Go maps) | sorted by key; struct objects keep their order |
| A number under a key in `measured_keys`, in a body or `-json` stdout | `0` |
| An `Allocation Time` or `Uptime` line's value, and `node status -stats`'s `User`, `System`, `Idle`, `Available`, `Used` and `Free` lines' values; a memory amount before `/` (`1.4 MiB/32 MiB`), except in a block that starts with `Allocated Resources` (sums); the CPU use under `Host Resource Utilization` (`379/4000 MHz`) | `<measured>` |
| A comma list of signals (`SIGTSTP,SIGABRT,…`: the node attribute `os.signals`, a Go set) | sorted |
| `node drain`'s `<time>: Drain complete for node <id>` line, which races the allocation lines right after it | moved after those lines |
| `status`'s `Multiple matches found for id …` answer: its context blocks (`Jobs:` and its IDs, …), printed in Go map order | sorted |
| In a step's exchanges, a blocking node read (`GET /v1/node/<id>?index=…`), which races the allocation reads of `node drain`'s monitor | moved to the end of the step (recorder only: the replay compares ronin's requests in the order sent) |
| Runs of two or more spaces in a block (lines between blank lines) with an `<ago>` or a `<measured>` | two spaces |
| In a body, an array of objects whose `ID` is a UUID (listed by random ID) | sorted by `CreateIndex`, then `Name`; without `CreateIndex` by `ID` (raft servers) |
| With `index_keys`: a raft index in a response body member under those keys (and in `-json` stdout), the `x-nomad-index` header, an `index=` query value, `job plan`'s `Job Modify Index: <n>` and `-check-index <n>`, and the `conflicting job modify index: <n>` of a mismatched `-check-index` (body and stderr) | its ascending rank among the recording's indexes, a number (0 stays 0; request bodies are left alone) |
| A periodic or dispatched child job's launch time and random suffix (`periodic-1797800109`, `dispatch-1797800109-f4a2a04a`) | `periodic-1000000000`, `dispatch-1000000000-00000000` |
| A JSON block in text output (a line `{` to the next line `}`) | its Go maps sorted like `-json` output |

The monitor's allocation lines keep their order: the reference printed the `created` allocation before
the `modified` one whatever the body's order (`cli-job-writes/scale`; provisional, `docs/protocol/cli.md`).

A replay serves the bodies with each `<uuid:N>` restored to a fixed UUID (their 8-character
prefixes must differ, or every `<id8:N>` collapses to the lowest N; so a recording whose UUIDs
share their first 8 characters cannot replay; ranked indexes are served as they are and come back
unchanged in `index=`), puts its own address in place
of `<cli-addr>`, and
normalises ronin's output with the text rules of `normalize_cli` (not `sort_json`; see below). Kept
response headers: `content-type`, `x-nomad-index`, `x-nomad-knownleader`, `x-nomad-lastcontact`,
`x-nomad-nexttoken`; request headers: `user-agent`, `accept-encoding`, `x-nomad-token`,
`content-type`. `schema-check` reads the JSON bodies, mapped by `"<METHOD> <path>"` in the `[cli]`
table of `docs/protocol/schema/samples.toml`.

`./dev compat-cli` is that replay (`crates/ronin-cli/tests/compat_cli.rs`): a fake agent serves
each step's exchanges, `ronin_cli::run` runs the step's arguments with `NOMAD_ADDR` pointing at it
(steps with `address_override` in the scenario keep their own address), and stdout (not for
`usage` steps), stderr, the exit code and the requests' method, path, query and body are compared.
A request body is compared as JSON (a body that is no JSON, or none, as text), after the
scenario's `volatile_keys` and the text rules, as the recorder normalises it. Output gets the
text rules only. The recorded `-json` output has its keys sorted at every depth
(structs as printed, Go maps by `sort_json`), and ronin prints every key sorted, so the replay needs
no `sort_json`.
Steps in `cli/pending.toml` wait for the milestone named there; the replay fails once one passes.
