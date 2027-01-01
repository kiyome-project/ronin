# Gossip protocol (Serf over memberlist)

Status: draft from the Phase 0 spike (ADR-0004). Covers what a member needs to join a Nomad 2.0.7 Serf pool and stay alive. Sections marked *open* are filled in Phase 1.

## Sources (CR-1)

| Source | Licence | Used for |
|---|---|---|
| `github.com/hashicorp/memberlist` v0.7.0: `net.go`, `security.go`, `label.go`, `util.go`, `state.go`, `config.go` | MPL-2.0 | Message types, framing, encryption, compression |
| `github.com/hashicorp/serf` v0.11.0: `serf/serf.go`, `serf/messages.go`, `serf/delegate.go`, `serf/config.go` | MPL-2.0 | Tag encoding, push/pull user state, protocol versions |
| Nomad 2.0.7 reference binary, `go version -m` build info | observed | Module versions: memberlist v0.7.0, serf v0.11.0, go-msgpack/v2 v2.1.5 |
| Nomad 2.0.7 reference agent (server-only), black-box join from `spikes/gossip-memberlist/reference.sh` | observed | Server tag set, merge-delegate behaviour, `fixtures/wire/gossip/` |
| Wire captures in `spikes/gossip-memberlist` runs against the Go library versions above | observed | Field order, compression on the wire |
| unsu `docs/protocol/gossip.md` §9.1 and §9.2 (kiyome-project/unsu, the sister project's protocol document) | project document | Timings, §1 |

## 1. Transport

- One port (Nomad LAN default 4648) serves both UDP (packets) and TCP (streams). The WAN pool uses 4648 as well on servers (*open*: WAN config differences).
- UDP carries pings, acks, and gossip broadcasts (`alive`, `suspect`, `dead`, user messages), often bundled as compound messages.
- TCP carries push/pull state exchanges (join and periodic anti-entropy), fallback pings, and large user messages. A stream carries one request and at most one response.

### Timings (provisional)

ronin's server pool (`ronin-gossip`, on kiyome-gossip) uses memberlist's LAN profile and Serf's library timings. Source: unsu `docs/protocol/gossip.md` §9.1 (LAN column) and §9.2, which take them from MPL-2.0 memberlist v0.7.0 and Serf v0.11.0 and from Consul 2.1.1 observations. Nomad's server profile is not observed (§7); the values stay provisional until a black-box timing probe of the 2.0.7 reference.

| memberlist (§9.1, LAN) | Value |
|---|---|
| Gossip interval | 200 ms |
| Gossip nodes per tick | 3 |
| Probe interval | 1 s |
| Probe timeout | 500 ms |
| Indirect probe peers | 3 |
| Retransmit multiplier | 4 |
| Suspicion multiplier | 4 |
| Suspicion maximum multiplier | 6 |
| Awareness maximum multiplier | 8 |
| TCP stream timeout | 10 s |
| Push/pull interval | 30 s |
| Gossip-to-the-dead window | 30 s |
| Dead node reclaim time | 30 s (unsu marks it Consul's own setting) |
| TCP fallback ping | on |
| Hand-off queue depth | 1024 |

| Serf (§9.2, library values) | Value |
|---|---|
| Broadcast timeout | 5 s |
| Leave propagate delay | 1 s (the library default; Consul sets 3 s) |
| Reap interval | 15 s |
| Reconnect interval | 30 s |
| Reconnect timeout | 24 h (the library default; Consul sets 72 h) |
| Tombstone timeout | 24 h |
| Recent intent timeout | 5 min |
| Queue check interval | 30 s |
| Query timeout multiplier | 16 |

Limits are kiyome-gossip's defaults, with `push_pull_nodes` 4096 and `push_pulls` 16, because a server pool holds servers only.

## 2. Encoding

Every message is one type byte followed by msgpack, written by go-msgpack v2's `MsgpackHandle{}` with default settings:

- **Old msgpack spec:** strings and `[]byte` are both "raw": fixraw `0xa0–0xbf`, raw16 `0xda`, raw32 `0xdb`. No `str8` (`0xd9`) and no `bin` types are written; readers should still accept them.
- **Structs are maps** keyed by Go field name, written in **alphabetical field order** (observed: push/pull header is `Join, Nodes, UserStateLen`; node state is `Addr, Incarnation, Meta, Name, Port, State, Vsn`). Decoders match keys by name, so order does not matter for interoperability, only for byte-identical output.
- Fields tagged `omitempty` are left out when zero.
- `[]uint8` (`Vsn`, `Addr`, `Meta`) is raw bytes; a nil slice is msgpack nil (`0xc0`).
- Integers use the smallest encoding (observed: port 17946 as `cd 46 1a`).

### Message types

| Value | Name | Body |
|---|---|---|
| 0 | ping | `{SeqNo u32, Node string, SourceAddr []byte?, SourcePort u16?, SourceNode string?}` (`?` = omitempty) |
| 1 | indirectPing | `{SeqNo u32, Target []byte, Port u16, Node string, Nack bool, SourceAddr?, SourcePort?, SourceNode?}` |
| 2 | ackResp | `{SeqNo u32, Payload []byte}` (Serf puts its network coordinate in `Payload`; nil is accepted) |
| 3 | suspect | `{Incarnation u32, Node string, From string}` |
| 4 | alive | `{Incarnation u32, Node string, Addr []byte, Port u16, Meta []byte, Vsn []uint8}` |
| 5 | dead | `{Incarnation u32, Node string, From string}`; `From == Node` means the node left |
| 6 | pushPull | see §4 |
| 7 | compound | see §5 |
| 8 | user | opaque delegate (Serf) payload; on a stream it is preceded by `{UserMsgLen int}` |
| 9 | compress | `{Algo u8 (0 = LZW), Buf []byte}`; `Buf` decompresses to a complete inner message (type byte first) |
| 10 | encrypt | stream framing only, see §3 |
| 11 | nackResp | `{SeqNo u32}` |
| 12 | hasCrc | packet framing only, see §5 |
| 13 | err | `{Error string}`, sent on a stream when the receiver fails to read the request |
| 244 | hasLabel | optional label header, see §5 |

Node states (`State` in push/pull): 0 alive, 1 suspect, 2 dead, 3 left.

`Vsn` is six bytes: memberlist protocol min, max, current; delegate (Serf) protocol min, max, current. Go memberlist v0.7.0 speaks 1–5 and defaults to 2. Serf v0.11.0 speaks 2–5 and defaults to 4 (observed from Nomad 2.0.7: `[1 5 2 2 5 4]`). A peer whose ranges do not overlap the local ones is rejected during push/pull merge.

## 3. Encryption

Enabled when a keyring is configured (Nomad `encrypt`, a base64 AES key of 16, 24 or 32 bytes; Nomad generates 32).

- AES-GCM, 12-byte random nonce, 16-byte tag. Payload: `[version u8][nonce 12][ciphertext+tag]`.
- Version 0 pads the plaintext with PKCS#7 to the AES block size before sealing. Version 1 has no padding. Senders use version 1 unless the memberlist protocol version is 1. Receivers accept both.
- Receivers try every key in the keyring. Senders use the primary key.
- **Packets:** the whole packet (after any label header) is encrypted. Additional authenticated data (AAD) is the label (empty when unlabelled).
- **Streams:** `[10][length u32 BE][encrypted payload]`. The AAD is the first five bytes (`10` and the length) followed by the label. The encrypted plaintext is a complete message, possibly `compress`.
- With `GossipVerifyIncoming` (default on), plaintext is rejected once a key is configured. Nomad's keyring rotation goes through Serf queries (*open*: `_serf_*` key queries).

## 4. Push/pull

The joiner (or the periodic anti-entropy initiator) opens a stream and sends:

```
[6] {Join bool, Nodes int, UserStateLen int}
    Nodes × {Addr []byte, Incarnation u32, Meta []byte, Name string, Port u16, State int, Vsn []uint8}
    UserStateLen raw bytes (delegate state, not msgpack-framed)
```

The receiver reads it, replies with its own state in the same shape (`Join` false), and merges. The initiator merges the reply. A stream response may come back as `compress` (§5) and/or `encrypt` (§3). Go compresses stream messages by default (`EnableCompression`, observed: a 94-byte push/pull sent as 117 bytes of `compress`).

Nodes in the list are merged as alive/suspect/dead broadcasts. This is how a joiner becomes known to the whole pool. The default anti-entropy interval is 30 s on LAN.

### Serf user state

`UserStateLen` bytes holding `[2]` (Serf `messagePushPullType`) followed by msgpack:

```
{EventLTime u64, Events []userEvents (nil allowed), LTime u64, LeftMembers []string, QueryLTime u64, StatusLTimes map[string]u64}
```

Serf logs and ignores a state it cannot decode. The memberlist join still succeeds.

## 5. Packet framing

Outer to inner:

1. Optional label header: `[244][len u8][label]`. Nomad does not set a label (*open*: confirm for WAN).
2. Encryption (§3) if a keyring is configured.
3. Optional checksum: `[12][crc32 IEEE BE u32]` over the rest. Senders add it when the target's protocol max is ≥ 5. Receivers verify it when present.
4. Optional `compress` (type 9) when compression shrinks the packet.
5. The message, or a compound: `[7][n u8][n × len u16 BE][parts…]`, each part a complete message.

## 6. Serf tags (node meta)

Serf protocol ≥ 3 encodes tags as `[0xff]` followed by a msgpack `map[string]string`. Meta is limited to 512 bytes. Below protocol 3 the meta is the bare role string.

### Nomad server tags (observed, Nomad 2.0.7)

Recorded in `fixtures/wire/gossip/nomad-2.0.7-server-tags.json`:

| Tag | Example | Notes |
|---|---|---|
| `role` | `nomad` | |
| `region` | `global` | |
| `dc` | `dc1` | |
| `build` | `2.0.7` | reported version (OQ-03) |
| `revision` | git SHA | |
| `id` | UUID | server node ID |
| `rpc_addr` | `10.89.3.6` | RPC advertise IP |
| `port` | `4647` | RPC port |
| `vsn` | `1` | |
| `raft_vsn` | `3` | |
| `expect` | `1` | `bootstrap_expect` |
| `bootstrap` | `1` | only when bootstrapping in dev/single-server mode |

Node names in the LAN pool are `<name>.<region>`.

**Merge filter (observed):** Nomad's LAN pool rejects a member whose tags do not describe a server, logging `Failed push/pull merge: member '<name>' is not a server`. A member with the tags `role, region, dc, build, id, rpc_addr, port, vsn, raft_vsn, expect` (without `revision` and `bootstrap`) was accepted, listed by `nomad server members` as alive, and then health-checked over RPC at `rpc_addr:port` (*open*: the exact set of required tags).

**Interop (2026-12-22):** ronin ↔ Nomad 2.0.7 server pool, encrypted, verified by `devenv/scripts/gossip-interop.sh`. A ronin agent in region `ronin-interop` joins a 2.0.7 server in region `global` by IP with a shared key; each lists the other `alive`, and Nomad lists ronin `left` after ronin stops. The tag set matches: the 2.0.7 server gossips exactly the twelve tags above, `expect` included, and `ServerTags::parse` accepts it. Observed on the way: Nomad's `server members` asks the leader of every region it sees over RPC at `rpc_addr:port`, so with ronin's region in the pool it prints `Error determining leaders` for `ronin-interop` and exits 1, after the table. Since the raft cluster plan (R2a) the script runs ronin as a server (`-server -bootstrap-expect=1`), and Nomad's `server members -detailed` lists the ronin member `alive` with `ronin=1` and `ronin_raft=1` among its tags: the extra tags do not break Nomad's merge. Its RPC listener refuses Nomad's preamble, which Nomad reports as `Unexpected response code: 500 (rpc error: EOF)` for region `ronin-interop`.

### ronin server tags (ronin-internal)

A ronin server gossips the twelve tags above and three of its own (ADR-0017, WIRE-005; raft cluster plan Q3, Q8; raft safety plan Q3). All are ronin-internal; no Nomad server writes them.

| Tag | Value | Written | Notes |
|---|---|---|---|
| `ronin` | `1` | by every `-server` agent from its start; never by a `-dev` agent | the Raft log format version; marks a ronin server, a possible member of a ronin Raft group |
| `ronin_raft` | `1` | once this server knows a Raft membership: it bootstrapped, or holds the first log entry or snapshot of the group that added it. Absent before, also when it has already stored a vote, as it does with the first heartbeat | the group has formed: a server that sees it does not bootstrap another |
| `ronin_group` | 32 lowercase hex digits, not all zero; any other value is read as absent | once this server knows its Raft group ID (from the start when it is stored, else when it founds or adopts one); absent before | the group's identity: the ID on the Raft transport (`rpc.md` §1) |

The other tags of a ronin server: `build` is the compatibility version (`2.0.7`, OQ-03), which Nomad writes too, so it cannot tell the two apart; `expect` is `-bootstrap-expect`; `bootstrap` is `1` only with `-bootstrap-expect=1`; `rpc_addr` is the advertise IP (the `-bind` IP) and `port` the bound RPC port.

**Candidates.** A member is a Raft candidate when it is `alive`, in this server's region, carries `ronin`, and its `ronin_group` is absent, equal to this server's, or this server knows no group yet. A ronin server of another group is never added or counted for a bootstrap; the leader prints one stderr line per such member, `cluster: ignoring server <name>: Raft group <hex> is not ours`. Its Raft ID is the first 8 bytes of its `id` tag (a UUID), big-endian; its Raft address is `rpc_addr:port`. A server without `ronin` is never a candidate, so a Nomad server is never bootstrapped into or added to a ronin Raft group; the leader prints one stderr line per such member of its region, `not adding <name> to Raft: it is not a ronin server (ADR-0017)`.

**Bootstrap (Q9).** Only while this server's Raft is not initialized and `-bootstrap-expect` is above 0; a restart with existing state never bootstraps again. Once a second the server counts the candidates, itself included. When they are at least `-bootstrap-expect` and it has the lowest Raft ID among them, it initializes the group with all of them, once each has agreed; every other server waits. `-bootstrap-expect=1` initializes at start. Every server of a group must use the same `-bootstrap-expect`. The bootstrapper creates the group's ID (16 random bytes) before it initializes the group; `-bootstrap-expect=1` does so at start. A server that crashed between the two has a stored ID but no Raft log; it deletes that ID at its start and gossips none, so the group still forms. A second group in the same region keeps to itself once its servers gossip `ronin_group`; servers that know no group yet are still counted as candidates. A group initialized before the ID existed (R2b) gets one through its Raft log: its leader proposes a ronin-internal entry, and every server that knows none takes the ID of the first such entry it applies. Before it proposes, a leader without an ID looks at the alive servers of its own Raft membership: if one gossips a `ronin_group`, it takes that ID (the lowest Raft ID's) and proposes nothing. It proposes only once gossip has shown every other member and none carries a `ronin_group`; a member that gossip never shows, or a failed one that carries an ID, holds the proposal back until it returns or leaves the membership. The leader prints one line per such member, `cluster: no Raft group ID yet: waiting for server <name> in gossip`. Until then the group runs without an ID, as before (raft safety plan Q1, provisional). **Late server:** while any candidate gossips `ronin_raft=1`, or a `ronin_group` while this server knows no group, a group has formed, and nobody bootstraps another; a server started later waits for the leader to add it.

**Agreement (provisional).** Gossip shows a new group only some time after it formed: its servers write `ronin_raft` with their next look at the pool, up to a second later. A server that joined in between, with the lowest Raft ID and enough candidates, could start a second group. At best that one reached no majority, and its server stayed outside until its data directory was wiped. At worst both groups worked: A starts {A, B, C}, of which only B has heard so far; D joins late, starts {D, E, A, B, C} and wins with E and C. So before it initializes a group, a server asks every other candidate over RPC (`Ronin.Bootstrap`, `rpc.md` §1).
- **Who refuses.** A server that knows a Raft membership or a group ID; one that agreed with another server within the last 5 s; and one that is starting a group itself, for as long as that takes.
- **What stops a start.** One refusal, or one candidate that gives no answer within 1 s. Then nothing is initialized, and the server asks again with its next look at the pool. stderr says why once: `ronin agent: bootstrapping with Raft peer <own name> failed: <why>`. So a candidate that is `alive` but does not answer on its RPC port, or runs a ronin from before this method, holds the bootstrap back.
- **The time limit.** The agreements last 5 s, so the server looks at its clock right before it initializes the group, once the group's ID is stored. If 4 s have passed since it began to ask, it initializes nothing, deletes that ID and starts over. The remaining second is for storing the membership, the election and the first entries, after which the others refuse by themselves; that normally takes milliseconds. It looks at its Raft again too: if another server's reached it meanwhile, it does the same.
- **A leader that reaches the founder at the last moment.** That look does not see a vote that is still being stored. Then openraft refuses the start, before it stores any membership, and stderr says `ronin agent: bootstrapping with Raft peer <own name> failed: not allowed to initialize due to current raft state: …`. The founder forgets the ID it made, in memory, in `raft-group` and in gossip, so the group that reached it takes it in, without a restart. For the next 5 s it agrees with no server but the one whose vote it stored. After any other error it keeps the ID, since the membership may be stored. If the file cannot be deleted, stderr names it: `raft: this server started no Raft group, but cannot delete its ID in <data_dir>/server/raft-group: …`. Then, or after a crash right before it was deleted, the next start deletes it: without a log or a snapshot the file does not count, whatever vote is stored.
- **What this does not cover.**
  - *A pause.* Agreements only bind for 5 s. If the server is paused between that look at its clock and the moment openraft stored the membership, or its clock stands still while it is suspended, or it cannot reach the others right after it initialized the group, then the agreements can end before the others know of the group. Another server that no longer counts it as a candidate can then start a second group.
  - *A restart.* The agreements are only in memory. A server that agrees, restarts within 5 s and then agrees with another server allows a second group.
  - *A founder that sees the other vote itself.* If its own look at its Raft stops the start, and not openraft, the 5 s above do not begin: until the leader's log arrives it can agree with any server.

**Reconcile (Q10).** Only on the leader, once a second. It adds every candidate that is no member as a learner, without waiting for it to catch up, but only once it holds the archives of the restores the log still names (`rpc.md` §1, Restores and their archives); on a later tick it promotes a learner to a voter once the learner's replicated log ID reaches the latest membership entry. A learner is never added twice. It removes every voter whose member is `left`, unless an alive candidate carries the same ID (the server came back under another name), and never itself. A server that leaves shows as `left`, also when a push/pull falls into its leave (since kiyome-gossip 0.15.0). A `failed` member, or a voter gossip no longer knows (`force-leave -prune`, reaped), is left to autopilot's dead-server cleanup: with `CleanupDeadServers` on, the leader removes a voter that has been so and unhealthy for longer than `ServerStabilizationTime`, while the voters left keep `MinQuorum` and the guard below holds (see `http-api.md`), but never one that is up or answered Raft within `ServerStabilizationTime`: after a restart this server's gossip can be empty while Raft works. The rule is judged again right before each removal. A change whose leader died halfway leaves a joint configuration behind, in which the old and the new voters both must agree; the leader ends it on the new ones, one tick after it saw it committed, unless it changes a voter anyway, which ends it too. A change that fails is retried on the next tick and reported once per peer and change until it succeeds.

**Who is added (raft safety Q3, provisional).** A candidate that is no member yet is added only if it gossips this group's known `ronin_group`, or neither `ronin_group` nor `ronin_raft`, which means it knows no Raft membership yet. That includes a server that left the configuration before its first snapshot was installed: it is added again. Any other server already belongs to some group, named or not, and is skipped; the leader prints one stderr line per such member, `cluster: not adding server <name>: it already belongs to a Raft group`. So a server that left a group before the group had an ID joins again only with its data directory wiped.

**Lost Raft state (raft safety Q1, Q11, provisional).** A server that lost part of `<data_dir>/server` must not vote or lead as if it had not: it has forgotten its vote and entries it confirmed. It does not start, and says why, when:
- `raft.db` is missing, but `raft-group` or a snapshot is there;
- `raft.db` holds no vote and no log, but a snapshot is there;
- the log was purged beyond the newest snapshot;
- the state is newer than the log, and no stored snapshot covers it;
- `raft.db` cannot be read;
- `raft.db` is a file of 0 bytes. It is not begun anew: if the server never ran, or is one of several, delete its `server` directory; if it was the only server of its group, first copy `server/snapshots` and `server/restores` elsewhere (below);
- `node-id` is missing, but `raft.db` is there.

A `raft.db` that cannot be read may still be good: another agent may run on the directory, the disk or the access rights may be at fault, or another ronin version may read it. Look at that first. If it is damaged, copy it before anything else to a place only you can read: it may hold the only copy of the state or of the last writes, and variables and the signing key in clear. In a group of several servers, an older copy of it must not take its place: it has forgotten votes and entries. For a lone server an older copy can be the only state left.

**If it was the only server of its group, `server/raft.db`, `server/snapshots` or `server/restores` may hold the last copy of the state.** First copy all three elsewhere, with their file times (`cp -Rp`). Until the first snapshot, after 8192 entries, the whole state is in `raft.db` alone, or in it and the archive of a restore; later the last writes are only there. No command loads a `raft.db` into another server: a copy is of use only back in its place, beside the `node-id` it ran with. The newest `.snap` file in `server/snapshots` is a snapshot archive, which `PUT /v1/operator/snapshot` loads into the new server (Nomad's `operator snapshot restore` makes that call). From a restore until the next snapshot, the restored state is only in its archive, the newest `.snap` file in `server/restores`, which loads the same way: take the newer of the two files. A restore that failed can leave its archive there too: if one was tried after the last good restore, the newest file may be of that one. What was written after it is lost. A `<hash>.damaged` file in `server/restores` whose SHA-256 (`sha256sum`) is its name is an archive too, one that this ronin version could not decode: rename it back to `<hash>.snap` for a version that reads it. Any other `.damaged` file is damaged. A file of `server/snapshots` holds the variables and the signing key in clear, and one of `server/restores` can, as does `raft.db`, so copy them to a place only you can read (`snapshot.md` §3). The error names `raft.db`, unless its content is what was lost, and each directory that holds such a file.

**If it was the only server of its group and lost only `node-id`,** it comes back with all its state once the file is there again, which needs the old UUID (tried 2026-12-26):
1. Stop the agent, if a supervisor keeps starting it.
2. Copy the `server` directory elsewhere, with its file times.
3. Write the UUID as the only line of `server/node-id`, in a file that ronin's user can read.
4. Start the agent.

The UUID is the `id` tag of the server in earlier output of `/v1/agent/members`, or its `ID` in that of `/v1/operator/raft/configuration` or in the `meta.json` of a snapshot saved from it (`snapshot.md` §1). Never write another server's UUID, and never a guess: the log would run under an ID it does not belong to, and nothing detects that. ronin writes the UUID to no other file of the `server` directory: the membership in `raft.db` has only the Raft ID made from its first half, and a lone server has no peer to ask. So without a noted UUID this way is closed.

A start that is refused deletes nothing in either directory. A server without a log is not refused if there is neither a snapshot nor a `raft-group` file (or a valid `raft.db` without a log beside one): it starts as a new server and keeps the archives in `server/restores`. A server deletes an archive its log does not name, or a damaged file of one (`<hash>.damaged`, `http-api.md`), only when it starts from a stored snapshot. Until then each start keeps them and says so in one line on stderr, also for an archive that a failed restore left. If the server lost its log, copy them elsewhere then: the first start after its next snapshot deletes them.

A snapshot that did not read when the server started is kept, its `<n>.json` renamed to `<n>.json.unreadable`, and stderr says once `raft: snapshot <n>.snap does not read: <why>; using <m>.snap`. If the file itself could not be read, its pair keeps its name and is tried again at the next start. To load such a snapshot elsewhere: if its `<n>.snap` does not load, take the one before. ronin never deletes such files, and does not look at them again. So once the archive `<n>.snap` was put back, or a ronin version that reads it is installed, rename `<n>.json.unreadable` back to `<n>.json` before the start. The error says that too when there is such a file.

Then, to come back, it needs the lost file, or the whole `server` directory deleted: it is then a new server with a new ID. Two cases cannot be detected, so never cause them in a group of several servers:
- An old copy of the whole `server` directory put back.
- `node-id` kept alone, without `raft.db`, `raft-group` and the snapshots: the server keeps its old ID with an empty log. Its leader refills it, so the group looks healthy, but it was not safe. The server has forgotten its vote, so it can vote twice in one term. It has also forgotten entries it had confirmed: they still count as stored on it, and if the leader dies before the refill, the others can elect a leader without them. The leader's stderr says it, but not for which server: `raft: conflict <n> < last matching <log ID>: follower log is reverted; with 'loosen-follower-log-revert' enabled, this is allowed.` It is one that has just come back, with `node-id` alone or with an old copy of its directory. The text is openraft's; what it calls allowed is the refill.

**Guard (raft safety Q4, Q5, provisional).** A change of the voters (promote, remove, readdress, cleanup, `remove-peer`, the end of a joint configuration) commits only with a majority of both the old and the new voters. The leader starts one only while the servers that are up are such majorities; the changes of one tick are judged one after another, and each again right before it starts. The old voters are the last set of the Raft membership, also when an earlier leader left a joint configuration behind. A change the guard refuses is tried again each tick and reported once per server, `cluster: not removing server <name>: no healthy majority would remain` (`not promoting` for a learner, `not finishing the membership change of` with the leader's own name for a joint configuration), and again once a tick has passed without refusing it. In these lines, and in `ronin agent: <change> Raft peer <name> failed: <error>`, `<name>` is the server's name in gossip, or its Raft ID while gossip does not know it, the ID `operator raft list-peers` then shows too. A member, voter or learner, is up while it answered one of the leader's Raft requests within the last 2 s, and the leader itself always is; gossip status and `LastContactThreshold` play no part. One exception: contact is known by address, so of members that share an address only those alive in gossip (and the leader) are up. A server that comes back with an empty data directory is a new member; it answers no request for its dead ID (`rpc.md` §1), but its contact would otherwise count for that ID too. A member that moved to a new address is not up until it is readdressed. A server that leaves gracefully still answers Raft for a moment, so of two voters the one that stays normally removes the other and goes on alone. Of two voters, one that no longer answers stays in the configuration, and the other has no quorum until it is back. Adding a learner needs no guard. The leader waits at most 10 s for each change; one that takes longer is reported once and goes on, and no other change starts until it ends.

**Readdress (raft operations Q8).** A member whose candidate gossips another `rpc_addr:port` than its membership entry, such as a server that came back on a new RPC port, is removed and added again as a learner at the new address, then promoted as above. This happens only while the guard holds, never for an ID in its remove-peer hold-back, never for an ID alive at two addresses at once, and not while the group has no ID: the member could not be added again (see "Who is added"). Such a removal is never held back itself. A leader whose own entry is stale removes itself, and the next leader adds it back. This happens when a restarted server with a current log wins an election before it is readdressed, for example because the old leader had no majority to readdress it with. The leader counts as up in the old configuration, so for itself the other voters that are up need only be at least half of the voters: in a group of two, the follower suffices. Followers never act. Only a single-voter group keeps its stale own address (provisional). After a crash, a server that comes back on a new serf address stays out until its `failed` member is reaped or force-left: the pool keeps the failed member's name at the old address, and only a `left` member's name can be reclaimed (provisional; R2f records Nomad's behaviour).

These replace the server gossip plan's provisional rule (G1 Q6) that R2 would add only members "whose `build` tag ronin wrote": both products gossip `build=2.0.7`, so the marker is `ronin`.

Never join a ronin agent into a Nomad server pool of the same region: Nomad would try to take ronin into its Raft group (ADR-0017). Use a distinct region, as the interop script does with `ronin-interop`.

## 7. Open items (Phase 1)

- ~~Serf user messages: join/leave intents, user events, queries and responses (including keyring queries), conflict resolution, relays.~~ Covered by kiyome-gossip v0.6.0 (unsu `docs/protocol/gossip.md` §12–§13).
- ~~Probing and suspicion timing (LAN and WAN profiles), indirect pings, awareness.~~ The mechanisms are covered by kiyome-gossip v0.6.0 (unsu §10). Nomad's own server timings are still *open*: ronin uses the LAN profile of §1.
- ~~LAN pool interop with a Nomad 2.0.7 server (join, member status, graceful leave, encryption).~~ Done in G1 (§6, interop).
- ~~Server tag set required by the merge filter.~~ ronin's `ServerTags::parse` requires what the 2.0.7 server gossips (§6); the exact set Nomad itself requires is still *open*.
- WAN pool: tags, name format, cross-region routing.
- Labels and `GossipVerifyIncoming/Outgoing` toggles in Nomad's configuration.
