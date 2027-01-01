# Architecture decision records

MADR format. Index and status: [spec 12](../spec/12-decisions.md).

| ADR | Title | Status |
|---|---|---|
| [0001](0001-clean-room-process.md) | Clean-room two-team process | Accepted |
| [0002](0002-openraft.md) | openraft for consensus | Accepted |
| [0003](0003-redb-storage.md) | redb for Raft log and client state | Accepted |
| [0004](0004-gossip.md) | Serf/memberlist implementation | Accepted; superseded in part by [0016](0016-shared-crates.md) |
| [0005](0005-server-rendered-ui.md) | Server-rendered UI with askama, htmx 4 and Tabler | Accepted |
| [0006](0006-exec-isolation.md) | exec driver isolation | Accepted |
| [0007](0007-consul-vault-clients.md) | Consul and Vault clients | Accepted |
| [0008](0008-coverage-gates.md) | Coverage gates and tooling | Accepted |
| [0009](0009-naming.md) | Binary name rsmad with NOMAD_* compatibility | Superseded by [0015](0015-project-name-ronin.md) |
| [0010](0010-cgroups-v2.md) | cgroups v2 only | Accepted (OQ-05) |
| [0011](0011-podman-dev-container.md) | Podman dev container is the required toolchain | Accepted |
| [0012](0012-gotemplate-engine.md) | Go template engine | Accepted |
| [0013](0013-msgpack-codec.md) | msgpack codec | Accepted |
| [0014](0014-domain-model-generation.md) | Domain types generated from the wire schema | Accepted |
| [0015](0015-project-name-ronin.md) | Project and binary name ronin | Accepted |
| [0016](0016-shared-crates.md) | Shared crates in kiyome-crates | Accepted |
| [0017](0017-internal-raft-log.md) | Raft log and FSM message type IDs are ronin-internal | Accepted |
| [0018](0018-signing-key.md) | One signing key for the group, in the Raft log | Accepted |
