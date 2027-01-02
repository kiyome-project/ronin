# 01 — Goals & Scope

## 1. Goals

| ID | Goal |
|---|---|
| G-1 | Existing Nomad users can point their tools (Go `api` SDK, `nomad` CLI, Terraform `nomad` provider, nomad-pack, Nomad Autoscaler, Levant, CI scripts) at ronin without changing them. |
| G-2 | Existing jobspecs run unchanged and produce equivalent placements, allocations and lifecycle behaviour. |
| G-3 | Existing Go Nomad **clients** can register with ronin servers, and ronin clients with Go servers. This enables a rolling migration of the fleet. |
| G-4 | Memory safety, predictable latency (no GC pauses), and a smaller resource footprint than Go Nomad (targets in §5). |
| G-5 | Every line is tested. Coverage is measured and gated on every PR. |
| G-6 | A fast, accessible, server-rendered UI with no SPA build chain. |

## 2. Non-goals

| ID | Non-goal |
|---|---|
| NG-1 | Nomad **Enterprise** features: resource quotas, Sentinel policies, multi-region *jobs* (the `multiregion` block), audit logging, namespace/node-pool scheduler governance, Dynamic Application Sizing / Recommendations, redundancy zones, automated upgrades, read-replica (non-voting) scale-out, FIPS builds, licensing. The API returns the same error Go OSS Nomad returns for these. |
| NG-2 | Mixed Go/Rust **server** Raft groups (consequence of D-03). |
| NG-3 | Reading or writing a Go Nomad `data_dir` (raft BoltDB/WAL, client state DB). |
| NG-4 | Byte-identical log output. Log *fields* are compatible where documented. Free-text messages are not. |
| NG-5 | Bundling HashiCorp trademarks, logos or UI assets. |
| NG-6 | The legacy (pre-workload-identity) Vault token workflow, if Nomad 2.0 has removed it. *Confirm during protocol capture (OQ-07).* |

## 3. Feature inventory (OSS parity)

The **protocol team** (see [02](02-clean-room.md)) MUST confirm this inventory against the public Nomad 2.0.7 documentation before Phase 1. Each row becomes an epic.

### 3.1 Job model
- Job types: `service`, `batch`, `system`, `sysbatch`.
- Parameterized jobs + dispatch. Periodic jobs (cron, time zones, `prohibit_overlap`).
- Groups, tasks, lifecycle hooks (`prestart`, `poststart`, `poststop`, `sidecar`).
- Constraints, affinities, spread, `distinct_hosts`, `distinct_property`.
- `update` (rolling, canary, blue/green, auto-promote, auto-revert, `progress_deadline`), `migrate`, `reschedule`, `restart`, `disconnect` (`max_client_disconnect` is taken and does nothing, as at 2.0.7), `max_run_duration` (2.0.3).
- `scaling` policies stored for an external autoscaler. Job scale API.
- Job versions, tagged versions, diff, revert, stable flag. Job submission source storage.
- Node pools. Namespaces (OSS level). Meta, environment interpolation, HCL2 variables/locals/functions.
- `actions` (run commands inside allocations).
- Preemption, with the same configuration surface and defaults as OSS.

### 3.2 Server
- Raft cluster (openraft), autopilot-like server health and dead-server cleanup.
- Eval broker, blocked evals, plan queue/applier, scheduler workers, periodic dispatcher, deployment watcher, drainer, node heartbeats, volume watcher, core GC jobs.
- Event stream (`/v1/event/stream`).
- ACL system: tokens, policies, roles, auth methods (OIDC, JWT), binding rules, one-time tokens, bootstrap. Workload identity (JWT) with JWKS endpoint and OIDC discovery.
- Variables, encrypted with keyring (root key rotation, `operator root keyring`).
- Native service discovery (`provider = "nomad"`) + checks.
- Multi-region federation, request forwarding, ACL/policy replication from the authoritative region.
- Operator APIs: raft (list-peers, remove-peer, transfer-leadership), autopilot config/health, scheduler config, snapshot save/restore/inspect, debug bundle, metrics, gossip keyring, `agent/reload`.

### 3.3 Client
- Fingerprinting (CPU, memory, disk, network, host, kernel, cgroups, NUMA topology, cloud metadata env: AWS/GCE/Azure/DigitalOcean).
- Built-in task drivers: `docker`, `exec`, `raw_exec`, `java`, `qemu`.
- External plugins over the go-plugin gRPC protocol: task drivers (e.g. `podman`, `exec2`), device plugins (e.g. `nvidia`), CSI plugins (controller/node via CSI spec).
- Networking: `host`, `bridge` (CNI), `cni/<name>`, `none`. Port mapping, static/dynamic ports, multi-interface host networks.
- Consul integration: service registration, checks, Connect sidecars (Envoy bootstrap), Consul workload identity tokens.
- Vault integration via workload identity (JWT auth).
- Templates (consul-template compatible, Go `text/template` syntax), with Nomad Variables, Consul KV/services and Vault secrets sources.
- Artifacts (go-getter compatible URL syntax: http(s), s3, gcs, git, hg; checksum, archive extraction, sandboxed).
- Volumes: host volumes, dynamic host volumes (plugins), CSI volumes, `ephemeral_disk` (sticky, migrate).
- Logs (logmon-equivalent rotation), alloc fs API, exec (websocket), signals, restart, stop.
- Disconnected-client handling, alloc reconnect, client state persistence & restore across agent restarts.
- Core/CPU reservation (`resources.cores`), memory oversubscription (`memory_max`), devices.

### 3.4 Interfaces
- HTTP API `/v1/*`, CLI, web UI, Prometheus/statsd metrics, OpenTelemetry tracing (an ronin addition).

## 4. Platform matrix

| Component | Linux x86_64 | Linux aarch64 | macOS aarch64 | Windows x86_64 |
|---|---|---|---|---|
| CLI | Phase 1 | Phase 1 | Phase 1 | Phase 1 |
| Server | Phase 1 | Phase 1 | Phase 1 (dev only) | Phase 5 |
| Client | Phase 2 (reference) | Phase 2 | Phase 5 (`raw_exec`, `docker` only) | Phase 5 |

Linux client requirements: kernel ≥ 5.15, **cgroups v2 only**. Cgroups v1 is out of scope (OQ-05).

## 5. Non-functional targets

| ID | Target | Measured by |
|---|---|---|
| NFR-1 | Server idle RSS ≤ 60 % of Go Nomad 2.0.7 for the same state (10k jobs, 50k allocs). | `bench/state-footprint` |
| NFR-2 | Scheduling throughput ≥ Go Nomad on the C1M-style benchmark (synthetic: 5k nodes, 100k allocs). | `bench/c1m` |
| NFR-3 | p99 blocking-query wake latency ≤ 50 ms at 1k concurrent watchers. | `bench/blocking` |
| NFR-4 | Client agent idle RSS ≤ 40 MiB with 0 allocs. | `bench/client-idle` |
| NFR-5 | UI pages: server render ≤ 50 ms p95 at 10k jobs. First contentful paint ≤ 1 s on a 3G-fast profile. | Playwright perf suite |
| NFR-6 | Leader failover ≤ Go Nomad's for an equivalent 3-server cluster (target < 3 s). | chaos suite |
