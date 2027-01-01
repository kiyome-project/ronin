# Snapshot format

Status: draft from the Phase 0 codec spike (ADR-0013). Snapshots are the only on-disk format ronin shares with Nomad (D-04, SNAP-001).

## Sources (CR-1)

| Source | Licence | Used for |
|---|---|---|
| `nomad operator snapshot save` from the Nomad 2.0.7 capture cluster: `fixtures/wire/rpc/nomad-2.0.7/snapshot.snap` | observed | Everything below |

## 1. Archive

A gzip-compressed tar archive with three files:

| File | Contents |
|---|---|
| `meta.json` | Raft snapshot metadata (example below) |
| `state.bin` | The FSM state, §2 |
| `SHA256SUMS` | `sha256sum` format (`<hex>␠␠<name>`) over `meta.json` and `state.bin` |

`meta.json` example:

```json
{"Version":1,"ID":"2-21-1792085205684","Index":21,"Term":2,
 "Peers":"kbAxMC44OS43Ny4xMDo0NjQ3",
 "Configuration":{"Servers":[{"Suffrage":0,"ID":"<uuid>","Address":"10.89.77.10:4647"}]},
 "ConfigurationIndex":1,"Size":25902}
```

- `ID` is `<term>-<index>-<unix millis>`. `Size` is the byte length of `state.bin`.
- `Peers` is base64 of a msgpack array of peer addresses (`91 b0 "10.89.77.10:4647"`), the legacy Raft peer encoding.

## 2. `state.bin`

One msgpack value (the header; observed as an empty map `0x80`), then records until end of file:

```
[record type u8][msgpack value]
```

Record values follow the msgpack rules in `rpc.md` §3. Every record of the capture round-trips byte-identically (`kiyome-codec` corpus test).

ronin decodes the `state.bin` that a client sends within limits, header and records together: 2^28 decoded msgpack elements (`ronin_state::MAX_RESTORE_ELEMENTS`; the capture takes 4 303), and 256 MiB of memory or 24 times its size, whichever is more (`ronin_state::restore_budget`; the capture is charged 130 180 bytes for its 59 050); and at most 200 levels of objects and lists inside each other in a record. They are ronin's own, not Nomad's; the texts are in `http-api.md`, "Limits". What a server or its leader wrote, or a server of the group has accepted, is read without them.

Record types observed so far, with the stored type (checked by `cargo xtask schema-check`, `docs/protocol/schema/samples.toml`):

| Type | Stored value |
|---|---|
| 0 | Node |
| 1 | Job (current version) |
| 2 | Table index `{Key: <table name>, Value: <Raft index>}` (`allocs`, `csi_plugins`, `deployment`, `evals`, …) |
| 3 | Evaluation |
| 4 | Allocation |
| 7 | JobSummary |
| 9 | Job (each stored version) |
| 10 | Deployment |
| 13 | SchedulerConfiguration |
| 14 | ClusterMetadata |
| 22 | VariableEncrypted |
| 23 | Variable usage per namespace (`VariablesQuota`: `{Namespace, Size, CreateIndex, ModifyIndex}`) |
| 28 | NodePool |
| 29 | JobSubmission (the submitted job source) |
| 30 | RootKeyMeta |
| 64 | Namespace |

## 3. Snapshots of ronin's Raft group

ronin's own (RFT-003, FSM-3, ADR-0017), not observed: a Raft snapshot, `<data_dir>/server/snapshots/<n>.snap`, is the archive above. Its `state.bin` ends with one record more, type 255, for what an entry of the Raft log can change and no Nomad record holds. An operator's save never has that record.

- **The value** is a msgpack map of `autopilot_config` (the configuration in its JSON form, or nil), `variables` (each in its JSON form, its items in clear), `table_index` (the values of type 2 for the tables `scheduler_config`, `variables` and `job_submission`) and, since 2027-01-01, `signing_key` (the private key that signs identities, as the bytes of its PKCS#8 form, or nil; ADR-0018). Of these four a missing one reads as empty. So a build that knows this record, but not `signing_key`, refuses every such file of a later one; what one from before the record does is at the end of this section. ronin refuses a file with a key in this map, in the configuration, in a variable or in its lock that it does not know (a later build's, whose value it would lose), and one with any record after this one, a second one included.
- **Secrets.** Each node's `SecretID` is in clear in this file and in every other snapshot and save, as in one of the reference: whoever has it can register as that node. No answer of the HTTP API and no event has it. The variables are in clear in this file, as they are in the Raft log (`raft.db`) until the keyring milestone. So is the signing key: whoever has it can sign identities for any node and any task of this group, and no key replaces it before that milestone. Both also cross the network in clear: the servers send each other the entries of the log and the snapshots without TLS. Until mTLS (WIRE-006, SEC-001), whoever can read that traffic, or joins the group as a server, has them too. Both are in `server/restores` too once such a file was restored: its archive stays there at least until a later start of the server. So, on Unix, a server sets the mode of `<data_dir>/server` to 0700 at each start if users other than its owner and group have any access to it. A mode without such access, for example 0750, stays as it was set. If the change is refused, one line on stderr names the directory and why, and the start goes on. The files inside keep the mode the umask gives them, so put a copy where only you can read it, and treat it as a secret.
- **Backups.** One that runs as another user, not root, can no longer read `<data_dir>/server`. Run it as ronin's user, or set the directory to 0750 with a group that the backup's user is in.
- **An operator's restore** of such a file (`gossip.md`, Lost Raft state) takes that record too: the autopilot configuration keeps its indexes and the variables are back. If the file has a signing key, it replaces the one of the running group: the nodes come from the same file, and their clients hold identities signed with its key. What the running key signed is refused from then on. A file without one, and an operator's save, leave the running key. One whose key cannot be read is refused before anything is restored: `snapshot archive: its signing key cannot be read`. A Nomad server was not tried with it; give one a save instead.
- **A snapshot from before this record (2026-12-25)** has no autopilot configuration and no variables. A server that starts from one, or gets one from its leader, has the default autopilot configuration, with `CreateIndex` and `ModifyIndex` 1 as in a new group, and no variables. A server that still has the writes in its log keeps what they wrote. So an upgrade of a group from before this record takes more than a restart:
  - **If a build from before 2026-12-25 ever restored one of its servers**, follow the order in `rpc.md` §1 (Restores and their archives, "Limit: servers restored before this") instead of this list. It covers the upgrade, the autopilot configuration and the variables.
  - **Before the restart** into the new build, stop the writes to both, then read the autopilot configuration and the variables from the earlier one, with `?stale` from each server: after it, maybe no server has them. After the restart make the servers equal again, as the next three points say.
  - **The autopilot configuration**, if it was ever written, or the group was ever restored: a restore writes the default configuration at its own index, so that some servers have it at that index and others at 1. Write it once without `cas`. A write with `cas` compares the `ModifyIndex`, takes effect on some servers only and so drives them further apart. `CreateIndex` can stay different; nothing compares it.
  - **The variables**, if there ever were any. Read each from a server that still has it (`GET /v1/var/<path>?stale`, sent to each server); if none has, take what you read before the restart. If it is locked, release the lock with its ID first: a server that has the lock refuses the delete. Then delete the variable, and then write it. Writing alone is not enough: a server that still has the variable keeps its `CreateIndex` and `CreateTime`, and one that lost it sets new ones. Use no `cas` for the delete. The leader answers for itself: if it is one that lost the variable, the release is an error there (500), but it does take effect on the servers that have the lock.
  - **The indexes** of the tables `scheduler_config`, `job_submission` and `variables` (`X-Nomad-Index`) can differ until the next write to each table: of the scheduler configuration, of a job with its submission, of a variable.
- **A build from before this record** reads such a snapshot and keeps the record as one it does not know. It starts without an autopilot configuration (`GET /v1/operator/autopilot/configuration` is a 404) and without variables, as it always did after a snapshot. But it also writes the record into every later save and snapshot, unchanged. An operator's save then holds the variables and the signing key in clear. A later build refuses such a file if job submissions (type 29) follow the record, and otherwise takes the old values from it. So do not go back to such a build.

*Open (§2):* the record types of tables the captures have not populated yet (ACL, CSI, deployments with canaries, …), and how restore treats unknown types.
