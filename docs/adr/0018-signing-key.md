# ADR-0018: One signing key for the group, in the Raft log

- Status: Accepted (provisional until the keyring of Phase 3)
- Date: 2027-01-01
- Spec: [05-server.md](../spec/05-server.md) §5 (ACL-004) and §6 (VAR-002), [10-security-ops.md](../spec/10-security-ops.md) (SEC-004), [09-dependencies.md](../spec/09-dependencies.md) (DEP-5)
- Builds on: [ADR-0017](0017-internal-raft-log.md)

## Context

A client of Nomad 2.0.7 gets a signed identity for its node and for each task, a JWT signed with `RS256` (`protocol/rpc.md` §4). It sends the one of its node with later calls, to whichever server it talks to, also after a restart of that server. So all servers of a group must sign with a key that the others know, and keep it.

The keyring (root keys, their rotation, the public keys over HTTP) is work of Phase 3. Clients need identities before that.

## Decision

- **One RSA key of 2048 bits for the group.** The leader makes it when it leads and its state has none, and proposes it as a log entry of kind 44. An entry is applied only if the state has no key. So two leaders after each other can both propose one, and every server ends with the first.
- **It lives in the state,** so in the Raft log (`raft.db`) and, in ronin's own record, in Raft snapshots (`protocol/snapshot.md` §3). It is there in clear, as variables and the secrets of nodes are today.
- **It crosses between servers in clear,** in the entries of the log and in snapshots: there is no TLS between them yet.
- **It is not shown:** not in an operator's save, an event, an answer of the HTTP API, a log line or a `Debug` text.
- **Its ID follows from it:** the first half of the SHA-256 of the public key, as a UUID. Nothing stores an ID of its own, so none can disagree with its key.
- **Restores.** An operator's save has no key, and the running group keeps its own. A Raft snapshot with a key, which an operator restores after a lost Raft state, brings it along: its nodes come from the same file, and their clients hold identities signed with that key. One without a key leaves the running one.
- **`aws-lc-rs` signs, and ronin reads and writes the tokens itself** (`ronin-identity`): one algorithm, one key, three parts of base64url.

## Consequences

- Any server signs and checks with the key of its own state, without a call to another.
- Who can read `raft.db` or a Raft snapshot can sign identities for every node and task of the group. They are files to keep secret already; the directory is closed to other users.
- Until mTLS (WIRE-006, SEC-001), so can who reads the traffic between the servers, or joins the group as a server. Let only trusted networks reach the RPC port.
- **No rotation until Phase 3.** The way to another key is a new group from an operator's save. Identities that the old key signed are refused there.
- A server that has no key yet gives no identity. That is no error: the leader tries again each second.
- Servers from before this halt on the entry and, from 2026-12-25 on, refuse the snapshots (`protocol/rpc.md` §1, "Upgrades: the signing key"). Older ones keep the key and write it into each later save.
- **Phase 3 replaces this** by the keyring: several keys, active and retired ones, encrypted where they are stored, with rotation and the public keys over HTTP. The key of this ADR can become its first one; the keyring may name keys in another way.

## Alternatives considered

- **A key for each server.** Every server would need the public keys of all others, also of those that left, and a restored group would know none of them.
- **A file beside `raft.db`.** It does not reach the other servers, nor one that joins. It would need a way of its own to be copied, backed up and restored, and could be lost apart from the state.
- **Encrypting the key in the log.** The key for that would have to be kept in the same directory. That is what the keyring solves, and not before.
- **`jsonwebtoken`.** It would bring many algorithms and options of which one is allowed here. What is left without it is a few lines: two JSON objects, base64url and a signature, checked against the example of RFC 7515.
