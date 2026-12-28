# ADR-0017: The Raft log and FSM message type IDs are ronin-internal

- Status: Accepted (user decision, 2026-12-21)
- Date: 2026-12-21
- Spec: [05-server.md](../spec/05-server.md) §2 (FSM-1, FSM-2), [02-clean-room.md](../spec/02-clean-room.md) §3, README D-03
- Builds on: [ADR-0002](0002-openraft.md)

## Context

FSM-1 asked for one apply function per Nomad message type "with matching type IDs, so snapshots and the internal log interoperate". `02-clean-room.md` therefore listed "FSM message type IDs" among the facts the protocol team documents in `protocol/snapshot.md`. Those IDs, the Raft log entry layout and the log payload structs have not been documented, and under the clean-room rules (CR-4) the implementation side may not supply them from memory of Nomad. This blocked the FSM and the openraft cluster.

D-03 and ADR-0002 already decided that Go and Rust **servers never share a Raft group**: ronin uses openraft, its Raft traffic is ronin-internal, and servers migrate from Go Nomad by snapshot restore (SNAP-001/002). So no Go Nomad server ever reads a ronin Raft log entry, and no ronin server reads a Go one. Only two things cross the boundary between the products:

- **Snapshots**, whose record types and payloads are documented in `protocol/snapshot.md` and tested by SNAP-001 (ronin-state's corpus tests, the compat-api `snapshot` scenario and `devenv/scripts/snapshot-roundtrip.sh`).
- **Client↔server RPC**, which is WIRE-00x and is documented in `protocol/rpc.md`. It is unaffected by this ADR.

## Decision

- **The Raft log is ronin-internal.** Its entry layout, the FSM message type IDs and the log payload encoding are ronin's own. They are stable and versioned, so that ronin servers of different versions can run a rolling upgrade. They need not match Nomad's. Until the first release this does not hold for every upgrade: one that adds a kind of entry, or that changes what servers forward to each other (`protocol/rpc.md` §1), needs all servers of the group restarted together. So does one that changes what an entry does when it is applied, which halts nobody (`protocol/rpc.md` §1, "Upgrades: the version of a registered job"). A server that is older than a kind shows it by halting with `unknown log entry kind <n>`.
- **What FSM-1 keeps.** It still asks for one pure apply function per message type over `(StateWriteTxn, Msg) → Result<Response>`. It no longer asks for Nomad's type IDs.
- **FSM-2 stays.** Unknown types carrying the ignore-unknown flag are skipped, and any other unknown type halts loudly. It now serves upgrades between ronin versions.
- **Snapshot records still match Nomad exactly.** The record types, the payloads and the archive layout stay governed by `protocol/snapshot.md`. That holds for what `operator snapshot save` writes. ronin's own Raft snapshots, which no Nomad server reads, end with one record more (amended 2026-12-25; `protocol/snapshot.md` §3).
- **Payload structs** reuse the generated wire types in `ronin-structs`, as the HTTP and snapshot code already does. No new facts about Nomad are needed.
- **What the protocol team still owns.** `protocol/snapshot.md` keeps the snapshot facts. The client↔server RPC methods and payloads (`protocol/rpc.md`) remain the protocol team's input for Phase 2 clients.

## Consequences

- The FSM and openraft-cluster milestone is unblocked without new protocol facts.
- **No mixed server groups.** Mixed Go/Rust server Raft groups stay impossible, as D-03 already said. Revisiting that would need a hashicorp/raft-compatible Raft, which is a separate decision; this ADR would then be superseded.
- **Clean room.** ronin's message type IDs are chosen freshly, not copied from Nomad, so CR-4 is not at stake.
- **Spec edits.** FSM-1 in `05-server.md` and the `protocol/snapshot.md` row in `02-clean-room.md` change to match.

## Alternatives considered

- **Wait for the protocol team to document Nomad's FSM IDs and log layout.** That blocks Phase 1 for facts that no interoperability path uses.
- **Use provisional IDs and switch to Nomad's later.** That forces a log migration for no benefit.
