# ronin

A clean-room reimplementation of the Nomad workload orchestrator in Rust. The goal is compatibility with Nomad 2.0.x at the HTTP API, jobspec, CLI and client↔server wire level, with a server-rendered web UI built on Tabler and htmx 4.

> **Status: Phase 2 (clients), in development.** ronin runs as a single server or as a cluster, takes jobs and schedules them. A Nomad 2.0.7 client registers, stays `ready` and runs simple jobs. ronin has no client of its own. It is not ready for production.

ronin is an independent project. It is not affiliated with or endorsed by HashiCorp or IBM. "Nomad" is a trademark of HashiCorp, used here only to describe compatibility.

## What works, and what does not

| Area | State |
|---|---|
| Clients | A Nomad 2.0.7 client registers, stays `ready` and runs batch jobs and services, tested with `raw_exec`; ronin follows their end, health and failures, updates a service, and signs the identities of the node and its tasks. Tasks run on while the client's agent restarts and while the servers change their leader. When a node is drained or lost, its services run again on another node that has room; its `system` jobs stop last, and come back when it is eligible again. A node that is away is waited for as the `disconnect` block of the job says. A task that fails is started again after its delay, on the same node or another one. The data of `ephemeral_disk { migrate = true }` move with a job when its node is drained. Not yet: jobs with a Nomad service (`provider = "nomad"`) or a template that reads a variable. For test networks only, until there is mTLS |
| Servers | Raft cluster with a persistent log, leader forwarding, gossip membership, autopilot's dead-server cleanup, snapshot save and restore (also of Nomad 2.0.7 snapshots) |
| Scheduling | Service, batch, system and sysbatch jobs; periodic and parameterized jobs; deployments; job plans |
| HTTP API | Jobs, evaluations, allocations, nodes, deployments, variables, search, event stream, metrics and operator routes, with blocking queries and filters. [http-api.md](docs/protocol/http-api.md) has the details and the known differences |
| CLI | `job`, `node`, `alloc status`, `eval`, `status`, `server`, `operator raft`. Job files in JSON only (`-json`) |
| Next | HCL2 job files |
| Not started | ronin's own client and task drivers (Phase 2); ACLs, the keyring (rotation of the key that signs identities, its public part over HTTP), what a task may do with its identity, and the web UI's pages (Phase 3); Consul, Vault, CSI and federation (Phase 4); agent configuration files |

The [roadmap](docs/spec/11-roadmap.md) lists the phases and what each must prove. Compatibility is checked by replaying scenarios recorded against Nomad 2.0.7.

**Security:** the agent has no ACLs and no TLS yet. Let only trusted clients reach its HTTP port (4646), and only the other servers and your clients its RPC port (4647): whoever reaches that one can register nodes, and so receive jobs with what is in them. Until mTLS is there, use it on trusted networks only, and with Nomad clients on test networks only.

## Getting started

The only prerequisite is [Podman](https://podman.io/) ≥ 6.1. On macOS or Windows, start a `podman machine` with at least 8 GiB of memory. All toolchains run in the pinned dev image ([spec 13](docs/spec/13-dev-environment.md)).

```sh
./dev image pull      # pull the dev image pinned in devenv/image.lock
./dev shell           # shell inside the dev container
```

In that shell, build ronin, start a development agent and register a job:

```sh
cargo build -p ronin
alias ronin="$CARGO_TARGET_DIR/debug/ronin"
ronin agent -dev &

cat > /tmp/hello.json <<'EOF'
{"Job": {"ID": "hello", "Type": "service", "Datacenters": ["dc1"],
  "TaskGroups": [{"Name": "web", "Count": 2,
    "Tasks": [{"Name": "server", "Driver": "docker", "Config": {"image": "nginx:alpine"}}]}]}}
EOF
ronin job run -json -detach /tmp/hello.json
ronin job status hello          # two allocations queued: there is no client to run them
```

`-dev` keeps everything in memory. A server that keeps its state runs with `-server -data-dir=<dir> -bootstrap-expect=<n>`, and finds the others with `-retry-join=<address>`; `ronin agent --help` lists all flags.

## Development

```sh
./dev test            # run all tests
./dev cov             # coverage with the CI gates
./dev compat-api      # replay the recorded HTTP API scenarios
./dev compat-cli      # replay the recorded CLI scenarios
./dev --help          # all commands
```

## Repository layout

| Path | Contents |
|---|---|
| [docs/spec/](docs/spec/README.md) | The specification: scope, architecture, compatibility, testing, roadmap |
| [docs/protocol/](docs/protocol/) | How Nomad 2.0.7 behaves on the outside, and where ronin differs |
| [docs/adr/](docs/adr/) | Architecture decision records |
| `crates/` | The Cargo workspace (one crate per component, see [spec 03](docs/spec/03-architecture.md)) |
| `fixtures/` | Scenarios and recordings of Nomad 2.0.7 for the API, the CLI and the scheduler |
| `xtask/`, `xtask.toml` | Repository tooling: the shared `kiyome-xtask` gates (`cargo xtask layers`, `coverage-gate`, `exemptions`, `trace`, `similarity`, …) and ronin's own commands |
| `devenv/` | Dev environment: pinned image digest and tool versions, compose profiles, scripts |
| `dev` | The dev wrapper script, shared with kiyome-crates |

Protocol-neutral crates (`kiyome-core`, `kiyome-codec`, `kiyome-raft`, `kiyome-gossip`, …), the dev image and `./dev` live in [kiyome-crates](https://github.com/kiyome-project/kiyome-crates) and are shared with unsu ([ADR-0016](docs/adr/0016-shared-crates.md)).

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). The clean-room rules in [spec 02](docs/spec/02-clean-room.md) are mandatory.

## License

[Apache-2.0](LICENSE)
