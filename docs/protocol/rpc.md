# RPC wire protocol

Status: draft from the Phase 0 codec spike (ADR-0013). Covers the framing and msgpack rules observed on a Nomad 2.0.7 client↔server connection. Method-level request/response shapes are Phase 1 work (*open*).

## Sources (CR-1)

| Source | Licence | Used for |
|---|---|---|
| Recording of a Nomad 2.0.7 client↔server connection through a TCP proxy (`spikes/codec-msgpack/capture/capture.sh`), stored in `fixtures/wire/rpc/nomad-2.0.7/conns/` | observed | All framing facts below; the msgpack corpus |
| Recordings of a 2.0.7 client and server with and without the signed node identity (`devenv/scripts/client-interop.sh`), `fixtures/wire/rpc/nomad-2.0.7/null-identity.json` | observed | §4, a client without a signed node identity |
| Recordings of a 2.0.7 client whose servers are ronin (the same script, runs `ronin` and `ronin-3`), `fixtures/wire/rpc/nomad-2.0.7/client-on-ronin.json` | observed | §4, a client with ronin as its server |
| The same right and wrong calls of made-up nodes to a 2.0.7 server, twice, and to ronin (`devenv/scripts/rpc-errors.sh`), `fixtures/wire/rpc/nomad-2.0.7/rpc-errors.json` | observed | §4, what a server refuses |
| Recordings of three 2.0.7 servers that stop, are killed and return, with a 2.0.7 client and made-up nodes (`devenv/scripts/servers-interop.sh`), `fixtures/wire/rpc/nomad-2.0.7/three-servers.json` | observed | §4, three servers |
| `github.com/hashicorp/yamux` `spec.md` | MPL-2.0 | yamux header layout, cross-checked against the capture |
| Nomad 2.0.7 binary build info (`go version -m`) | observed | yamux v0.1.2, go-msgpack/v2 v2.1.5, net-rpc-msgpackrpc/v2 v2.0.1 |

## 1. Connection

- The client opens a TCP connection to the server's RPC port (4647) and sends a single **preamble byte**. Observed: `0x06` (multiplexed connection, version 2), sent by the 2.0.7 client agent. *Open:* the other preamble values (plain RPC, Raft, TLS upgrade, streaming), from MPL-2.0 Nomad ≤ 1.6 and further captures.
- **ronin:** `0x52` is ronin's Raft preamble byte, ronin-internal (WIRE-005, ADR-0017): a Nomad server does not speak it. After it the dialer writes the 16 bytes of its Raft group ID, all zero while it knows none, then one kiyome-raft frame (u32 big-endian length, then postcard: the tag byte 16, the Raft ID of the server it is for, the request). A server closes a frame for another ID unanswered, reporting `rpc: refused <peer>: raft request failed: frame for another node` once per peer IP. So a fresh server at an address that a leader still dials for its predecessor, or that a leader of another group dials, neither answers for the old ID nor takes that leader's log. A server that knows another non-zero ID closes the connection unanswered, reporting `rpc: refused <peer>: Raft group <hex> is not ours` once per peer IP; equal IDs, or an unknown one on either side, are served. For these two lines and the one of a stream without its byte ("Upgrades: the first byte of a stream" below) the server remembers 1024 refusals; one more, and it forgets them all, so a peer refused again is reported again (provisional). The prefix alone binds nobody: a server that knows no group adopts the sender's non-zero ID (`raft: joined group <hex>`) only once it has taken that connection's AppendEntries (`Success` or `PartialSuccess`) or its whole snapshot, and only if it then still follows the leader that sent it and that one is another member of its own effective membership. It joins before it answers. If another leader has overtaken the sender meanwhile, the sender gets no answer: a leader makes a server a voter once that one said that it holds the latest membership, so it never makes one a voter that is of no group yet and could still join another one. A vote, a conflicting append, or the first heartbeat of a foreign leader, which always succeeds, adopts nothing. The ID is stored in `<data_dir>/server/raft-group`; if that fails, the server keeps it in memory, reports `raft: cannot store the Raft group: <error>` once and retries every second. The file counts only while `raft.db` holds a vote or a log. Beside an empty `raft.db` it is left of a bootstrap that crashed: it is deleted at the start, and a bootstrapper draws a new ID. Without `raft.db` the server does not start (`gossip.md`, Lost Raft state). A file that holds no ID, or all zeros, stops the start (raft safety plan Q1, Q2, provisional). The prefix carries no version: servers from before it (R2b) and after it cannot exchange Raft requests, nor can servers from before and after the frames that name their target (kiyome-raft 0.10), so such a group is upgraded by restarting all its servers together. `0x06` opens ronin's msgpack-RPC session (§2), which serves `Status.Ping` (§4) and, between ronin servers, ronin-internal methods (WIRE-004, ADR-0017): `Ronin.Http` forwards a whole HTTP request to the leader (`{body, group, headers, leader, method, path_and_query}` → `{body, headers, status}`, bodies as one raw value, at most 16 MiB a value) and `Ronin.Elect` (`{group, node}` → `nil`) asks the server `node` to start an election, which a leader or a learner ignores (`transfer-leadership`). One for another server or group is the error `the request is for another server or Raft group`; a ronin from before 2026-12-26 sends `nil`, and neither version takes the other's request, so a transfer between them is a 500. `Ronin.Archive` and `Ronin.Stage` carry the archives of restores ("Restores and their archives" below). `Ronin.Bootstrap` (`{from, node}` → `nil`) asks the server `node` whether the server `from`, both by their Raft IDs, may bootstrap a group with it (`gossip.md`, Agreement). `from` is not checked: any host that reaches the RPC port and knows a server's Raft ID can hold back the first start of a group by asking again and again. A check would not help, as such a host can name a real candidate; once the server is in a group, the method changes nothing. Any other method is the error `unknown method <name>`. A session closes after 90 s without an open stream, and a reply that is not fully written within 30 s (flush and FIN included) is cut: its stream is reset and the session's other streams go on, so a peer that stops reading cannot pin reply buffers (both values provisional). ronin's RPC listener refuses every other byte. A dev agent has no Raft peers: it serves the session, but refuses `0x52` like an unknown byte (`cli.md`, Agent flags).
- **ronin: who a forwarded request is for** (WIRE-004; raft liveness plan Q7). A follower dials the address of the leader it last knew. A server that lost its data directory and was started again there with `-bootstrap-expect=1` leads another group at that address at once.
  - **The fields.** `leader` is the Raft node ID of the leader the request is for, `group` the sender's Raft group ID (16 bytes, as an array of integers), nil while it knows none.
  - **The check.** A server answers a request, a read too, only if `leader` is its own node ID and the groups are equal or one side knows none. Otherwise it applies nothing and answers the error `No cluster leader` at once. The sender does not repeat the request: its client gets that text as a 500.
  - **What stays open.** A follower that has not learned its group yet names none, and the node ID can be equal too: a leader that was rebuilt with `-bootstrap-expect=1` under its kept `node-id` still answers it. Such a write is acknowledged by the new group and lost.
  - **Servers from before this check (2026-12-24)** name no leader and do not look for one. What such a server forwards to a newer one is refused with the error ``missing field `leader` ``, a 500 for its client, and nothing is applied. What a newer server forwards to such a leader is answered without the check, as before. So the check holds only once all servers of a group have it: upgrade by restarting them all together.
- **ronin: a client's call for its node through a follower** (WIRE-001, WIRE-004). The follower sends the leader `Ronin.Node` (`{body, group, leader, method}`): `method` is what the client called, `body` its request as one raw value, `leader` and `group` are those of a forwarded HTTP request, with the same check and the same `No cluster leader`. The leader takes only the node methods that it serves (§4); any other, ronin's own among them, is the error `unknown method <name>`, so nothing is passed on twice. It answers what it answers a client that calls it directly, and its error reaches the client unchanged. The body has the limits of a direct call, and the answer counts to the reply budget. If the follower has not followed that leader for 5 s before the answer comes, the client is told `leadership lost while committing log`: the write may still commit. A leader that refuses the connection, as one that crashed does until the follower knows a new one, is `No cluster leader`: nothing was sent.
- **ronin: restores and their archives** (SNAP-001, RFT-002, WIRE-004; raft restore plan Q2, Q5, Q6; values provisional). A restore is one small entry of the Raft log, kind 39, that names its snapshot archive by SHA-256 and size. Applying it installs the archive's state and, at the same index, the defaults of what the archive lacks: the autopilot configuration (only a file of a Raft snapshot has one, `snapshot.md` §3), and the scheduler configuration if it has none. Those defaults are part of what the entry means, so a later build must not change them for kind 39. The group keeps its signing key, unless the archive has one (ADR-0018); when older logs were written there was none. Each server keeps the archive in `<data_dir>/server/restores`.
  - **The gate.** No server takes that entry into its log before it holds the archive, whole and synced to its disk. So a majority holds the archive before the restore commits, and so does every server that can be elected.
    - A server that lacks the archive cuts the `AppendEntries` before the entry, `leader_commit` included, and answers it `PartialSuccess` up to there, 100 ms late. It still counts as contacted, so the wait alone costs no election. The entries after the restore wait with it, and each request brings them again, as many as the link carries ("The link" below). The 100 ms count towards the 300 ms a request may take, so on a slow link the leader finds the size that fits later than for another server, and the held one calls elections sooner.
    - Meanwhile it pulls the archive from the leader, at the leader's address in its own membership.
    - Every tenth such request gets no answer: its connection is closed at once, so the leader waits 50 ms and then sends as much as before. A leader purges nothing while an exchange is under way, so a server that can never take the archive, one with a full disk for example, would otherwise stop the purge for ever. Once the entry is purged, that server gets a snapshot instead.
  - **Before the proposal** the leader has every other member take the archive with `Ronin.Stage`, a learner and one added meanwhile too, and asks one that failed, is still at it or has not answered within 20 s again 1 s later. It goes on once a majority of the voters holds it, so that writes do not wait at the gate while it crosses the network, and gives the others up to 1 s more for their first answer. Without a majority after 10 minutes, or once a member answers `unknown method Ronin.Stage`, nothing is proposed (`http-api.md`, a restore on a group of servers). A member that has not finished by then, or was added after the last look, meets the gate.
  - **`Ronin.Archive`** (`{group, offset, sha256}` → raw bytes): at most 4 MiB of the archive from `offset`, none from its end on. Any server that holds it answers, unless the groups are known and differ. The answer counts against the reply budget like a `GET`'s.
  - **`Ronin.Stage`** (`{archive: {sha256, size}, from, group, node}` → `nil`): the server `node` pulls the archive from the RPC address `from`, and answers once it holds it and has it decoded, but after 10 s at the latest: then with the error `still taking the archive`, while a pull it began goes on; one that only waited behind the pull of another archive has begun nothing yet (raft hardening plan Q4, provisional). Asked again it joins that pull, so nothing is sent or decoded twice. So a leader waits 20 s at most for an answer, and a member that vanished is asked again soon after it is back. The error is no failure, and nobody reports it; a leader from before 2026-12-26 takes it for one and asks again, too. One that it holds already it decodes as well, unless its state is still in memory, and pulls it again if the file is damaged (raft hardening plan Q2): a restore finds the damage before its entry is in the log, not at the apply, which halts. So two archives asked for in turn are each decoded anew. One for another server or group is the error `the request is for another server or Raft group`. A ronin from before this method answers `unknown method Ronin.Stage`.
  - **`Ronin.Restore`** (`{archive: {sha256, size}, from, group, node}` → the restore's state index): a restore through a follower (raft restore plan Q8). The follower reads, checks and keeps the upload as a leader does, then asks the leader `node`. That one pulls the archive from the RPC address `from`, unless it has it undamaged, decodes it, and goes on as with an upload of its own, also when the caller goes away. Errors are the texts of `PUT /v1/operator/snapshot`. One for another server or group is `No cluster leader`.
    - The follower sends it once, over a session dialled for it, and never again. A refused dial is `No cluster leader`: nothing was sent. Whatever else ends the call without the leader's answer is `leadership lost while committing log`, since the restore may still come: a session that breaks, no answer within 1 h, or 5 s in a row in which the follower does not follow that leader.
    - A leader from before this method answers `unknown method Ronin.Restore`. The client gets `failed to restore from snapshot: server <address> cannot take part in a restore`.
    - No entry names the follower's file before the restore is proposed. If the follower restarts before the leader has pulled it, the file may be deleted, and the leader refuses the restore. A follower keeps the file of a restore that failed until it starts from a stored snapshot.
  - **`Ronin.Index`** (`{group, node}` → the state's index): how far the leader's state is, for a save through a follower (raft restore plan Q9). The leader first has a majority of the voters confirm that it leads, so the index covers every write acknowledged before the call. It asks them again for up to 5 s while it leads, since each try has only 300 ms. Then it waits until its state has these writes, without a limit of its own, since the apply of a large restore can take long: a save gives up after 30 s, and its call ends with it on the leader. Without a majority, or for another server or group, it is `No cluster leader`. A leader whose log halted answers `the log halted: <why>`: its state may lack acknowledged writes. A leader from before this method answers `unknown method Ronin.Index`; the client is told to save through the leader, or with `?stale`.
  - **Who may call them.** Until mTLS (WIRE-006, SEC-001) and ACLs, these methods trust every host that reaches the RPC port, as the open HTTP API trusts every host that reaches its own. A request that names no group is taken, the node ID it must name is in gossip, and `from` may be any address. So such a host can have a server pull an archive from it (`Ronin.Stage`), and have the leader restore it (`Ronin.Restore`), which replaces the whole state. The leader restores only what is within the limits of a client's archive, but no limit holds for the memory that an archive takes on a server that is asked with `Ronin.Stage` ("A pull"): that the server a client sent it to has checked it holds for honest callers only. A host that speaks for the group on the Raft port can also send parts of a snapshot of any size, which are then decoded without a limit. So let only the servers of the group reach the port.
  - **Connections** (request limits plan, Task 5; kiyome-crates v0.17.0; values provisional). The port has room for 1024 connections, and for 256 from each address; one more is closed at once, and stderr says `rpc: refused <peer>: too many connections`, or `… too many connections from this address`. An IPv4-mapped IPv6 address counts as the IPv4 one.
    - *The group's own servers are not among the 1024.* They are the addresses in the Raft membership that this server has now, learners included, from its start on. A dev agent has no such servers and counts every connection. Before this, strangers from four addresses could take all 1024: a follower then missed the heartbeats of its leader, called elections, and writes stopped.
    - *A server that is no member yet* counts as a stranger, and so does one that came back at another address, until the group has its new one. It gets in while there is room.
    - *An address decides, not who is behind it.* A stranger that dials from a server's address, from the same machine or behind the same NAT, is not among the 1024 either, but the 256 hold for that address. If it takes them all, it shuts out this server, and nobody else; if that one leads, the others miss its heartbeats and elect again. A server that dials from another address than the one it advertises counts as a stranger.
  - **A pull** asks for part after part, each within 30 s, into a temporary file, never more than the size it was given. One is refused unasked that would leave less than 512 MiB free on the disk: `not enough disk space in <data_dir>/server/restores: <n> MiB free, 512 MiB must stay free` (raft hardening plan Q3, provisional). The free space is looked at again after every 16 MiB, and the pull ends once less is left. The file gets its name only if size and hash are right and the archive decodes. A leader that pulls it for a client (`Ronin.Restore`) reads it within the limits of `http-api.md`, "Limits", also if it has the archive already, decoded or not: nothing is proposed yet, so the refusal halts nobody, and an undamaged file stays. None of them holds for the other pulls, for `Ronin.Stage` and for an entry in the log: the server that a client sent the archive to and the leader have checked them, and an archive that one server accepted must be read by all, also by a later version with lower limits (request limits plan Q7). A server runs one pull at a time, and later requests wait for it; only a leader that is to restore an archive it holds decodes that one beside the pull of another once it has waited for 10 s. It goes on when its caller is gone. One that failed is not repeated from the same address for 5 s, and stderr says once `raft: cannot take the archive <hash> of a restore from <address>: <why>`. The decoded state is kept in memory for the entry, but for at most 11 minutes while no entry has asked for it: longer than a leader waits before it proposes. An entry that comes later has the file decoded again.
  - **A server that joins.** Before the leader adds a server, it has it take every archive that its log still names: the entries up to the restore may not name the present leader, which can have joined, or changed its address, later. The leader waits 1 s for all such servers together and asks again with each tick, but not for the archives a server has said it holds: it keeps the state of one archive only, so asked for two in turn it would decode both anew each time, and with large ones never be through within that second (what a server said is forgotten once a tick has it neither to add nor to move: it may delete the archive when it starts again); until then the server is not added, and stderr says once `cluster: waiting for server <name> to take the archives of restores`, or `ronin agent: handing the archives of restores to Raft peer <name> failed: <why>`. A member that came back at a new address is asked too, but readdressed all the same, since without contact it would call elections.
  - **Limit: servers restored before this (2026-12-25).** An earlier build restored a single server without an entry in its log. A server that later joins such a group from its log, not by a snapshot, silently lacks the restored state. The data directories cannot be told apart. The way out is a new group from a new save, before another server is added and also if some were. Never restore the old archive again: a restore replaces everything, so all that was written since would be lost. In this order (tried 2026-12-26 on a single server):
    1. *Stop the writes*, by people and by programs, and have the holders of locks on variables release them: no lock survives this. Do the rest without a pause. What the servers write on their own after the save (placements, launches, nodes marked down) is lost too. The leader decides it anew from the saved state, but does not catch up periodic launches. What this means for allocations that run on nodes was not tried.
    2. *With the earlier build, before any restart,* read the autopilot configuration (`GET /v1/operator/autopilot/configuration?stale`) and the variables (`GET /v1/vars?namespace=*&stale`, then `GET /v1/var/<path>?namespace=<namespace>&stale` for each). A save holds neither, and a restart can lose them (`snapshot.md` §3). In a group, send this and the next request to the server that was restored itself, since another may lack its state.
    3. *Take a new save* of the same server (`GET /v1/operator/snapshot`): each server saves its own state.
    4. *Stop all servers*, move the directory `<data_dir>/server` of each aside, and start this build on all of them, `-bootstrap-expect` set to their number. They form a new, empty group. Keep the old directories until the end; they hold variables in clear. A restore within them is not enough: a server that joins from the log later can count its indexes differently from the others.
    5. *Restore the new save* once, through any server.
    6. *Write the autopilot configuration and the variables again,* without `cas`. The variables have new indexes and times and no locks: who held one acquires it again.
    7. Check the jobs, allow writes again, and only then add servers.
    - *If a step fails,* go back: stop all servers, move the new directories away and the old ones to their place, and start the earlier build. Nothing was changed in the old ones since step 4. What was written to the new group is lost.
    - *If this build already runs on the old directories,* do not go back to the earlier one (`snapshot.md` §3). Do step 2 with this build and ask every server, since one may still have what another lost, and take the save of step 3 with `?stale`, so that it is that server's own state. Write again by hand what no server has any more.
  - **Upgrades: archives with extension entries.** A ronin from 2026-12-26 on (kiyome-crates v0.16.0) refuses an archive with PAX or GNU extension entries (tar types `x`, `g`, `L`, `K` and `S`), which an earlier one read. ronin's own saves have none, and one of the reference only for a file of 8 GiB or more; an archive that was packed again with another tool can have them. If such a one was restored with the earlier build, and its entry is not covered by a snapshot yet, the new build halts when it replays the entry (`http-api.md`, "a missing or damaged archive").
    - *Before the upgrade* let a snapshot cover the restore: each server takes one by itself every 8192 entries, so go on writing until every server has made two new `.snap` files in `<data_dir>/server/snapshots` since it has the restored state. One is not enough: a snapshot that began before the restore can be finished after it, without it. The archive is named in the log for up to 10,240 entries more. Until then a server of the new build that joins cannot take it, and is not added.
    - *The way back* (not tried): stop the server, rename `<data_dir>/server/restores/<hash>.damaged` back to `<hash>.snap`, since the new build renamed what it could not read, and start the earlier build on the same directory. All servers of the group go back together, and each may have such a `.damaged` file, also one that did not halt. The earlier build must be one that reads ronin's own record in a snapshot (from 2026-12-25 on); going back to one before it loses the variables and the autopilot configuration (`snapshot.md` §3). Then do the step above.
  - **Upgrades: the first byte of a stream.** From 2026-12-29 on, every stream of a session between ronin servers starts with `0x01`, as a Go client's does (§2). Servers from before this and from now on cannot talk to each other over sessions, so restart all servers of a group together (ADR-0017).
    - *What an operator sees if not.* Raft connections have no streams: the leader stays, and the log is replicated. But what goes from one kind of server to the other over a session fails with `stream closed before the reply`: a write or a consistent read through a follower and a leadership transfer are a 500 with that text, a new group does not start, and no archive of a restore is handed over. The newer server says once for each peer IP on stderr `rpc: refused <peer>: a stream starts with 0x82, not 0x01: it comes from an older ronin server, or is of a kind that is not served`. The older one says nothing.
  - **Upgrades: kind 39.** A ronin from before kind 39 halts on the entry (`unknown log entry kind 39`), so restart all servers of a group together (ADR-0017). Before that restart, follow `snapshot.md` §3 ("A snapshot from before this record"): the restart can lose all variables and the autopilot configuration. As it does not know `Ronin.Stage`, a leader whose log names an archive never adds one.
  - **Upgrades: a node's registration (2026-12-29).** `Node.Register` (§4) becomes an entry of kind 40. A ronin from before it halts on the entry (`unknown log entry kind 40`), so restart all servers of a group together before the first client registers. A follower passes the call on as `Ronin.Node`; a leader from before that method answers `unknown method Ronin.Node`, which the client is told, and nothing is written.
  - **Upgrades: a node's heartbeats (2026-12-30).** Expired heartbeats and `Node.UpdateStatus` (§4) become entries of the kinds 41 and 42. A ronin from before them halts on the entry (`unknown log entry kind 41`, or 42). A build of 2026-12-29 knows kind 40 but halts on it too (`decoding a log entry: …`): the entry has no field `evals` any more, which that build needs. So restart all servers of a group together: a leader writes kind 41 by itself as soon as a node misses its heartbeat. A leader from before `Node.UpdateStatus` answers a follower that passes one on `unknown method Node.UpdateStatus`, and nothing is written. Expired heartbeats in an older log (kind 5) are applied as before, without evaluations, and so is a registration (kind 40) from before this.
  - **Upgrades: matching datacenters (2026-12-31).** An entry of kind 40 or 42 whose jobs come near the limit of matching datacenters (§4) can make other evaluations here than in a build of 2026-12-30, which counted otherwise. Nothing halts and no line says so. It takes 15 000 patterns in the `system` and `sysbatch` jobs if the datacenter's name has 1 KiB, and hundreds of thousands if it is short, so it is rare; all servers of a group are restarted together anyway (ADR-0017).
  - **Upgrades: a node's allocations (2026-12-30).** `Node.GetClientAllocs` (§4) adds no kind of entry. A leader from before it answers a follower that passes one on `unknown method Node.GetClientAllocs`, which the client is told.
  - **Upgrades: a node's fetch (2026-12-31).** The same holds for `Alloc.GetAllocs` (§4). A follower from before it answers the client itself that it does not know the method.
  - **Upgrades: a client's reports (2026-12-31).** `Node.UpdateAlloc` (§4) becomes an entry of kind 43. A ronin from before it halts on the entry (`unknown log entry kind 43`), so restart all servers of a group together (ADR-0017) before a client runs an allocation. A leader from before it answers a follower that passes one on `unknown method Node.UpdateAlloc`, which the client is told, and nothing is written. A build from before 2027-01-01 applies the same entry otherwise, if a report carries a health that is as before: it takes the new `Timestamp`, and moves the `ModifyIndex` of the allocation's `DeploymentStatus`. Nothing halts and no line says so.
    - *Older entries that apply otherwise.* A plan (kinds 1 and 38) no longer writes `lost` or `unknown` over an allocation that is `complete` or `failed`, nor `unknown` over one that is `lost`. Earlier builds did. An allocation that is `complete` or `failed` was only there after a restore of a Nomad snapshot, as no earlier build let a client end one; one that is `lost` could be there in any group.
    - *The states of the servers can differ then,* also if all are restarted together: each takes its snapshots at indexes of its own, so one can have such a plan in its snapshot, applied by the earlier build, while another replays it with this one. Nothing halts and no line says so. What differs is the `ClientStatus` of these allocations, with the summary and the status of their jobs, until an allocation is written again or collected. Only a new group from a new save makes the servers equal for sure: steps 1 to 7 of "Limit: servers restored before this" above, where this build takes the save with `?stale` if it runs already; that was not tried for this case. Look first whether it is worth that: compare `GET /v1/allocations?namespace=*&stale` of all servers.
  - **Upgrades: the signing key (2027-01-01).** A leader whose state has no signing key makes one and writes it as an entry of kind 44, by itself and as soon as it leads (ADR-0018). A ronin from before it halts on the entry (`unknown log entry kind 44`), and, if it knows the record 255 (builds from 2026-12-25 on), refuses each Raft snapshot of this build, with a key or without, since it does not know the field. One from before that record takes the snapshot, and writes the key in clear into each later save (`snapshot.md` §3). So restart all servers of a group together (ADR-0017). There is no way back to an earlier build on the same data directory. The entry takes an index of its own in the log. It moves no table's index, so `X-Nomad-Index` of a list stays; what shows the index of the log or of the whole state moves by it.
  - **Upgrades: signed identities (2027-01-01).** The entries of the kinds 40 and 42 have a field more, `signing_key_id`: the key of the identity that the answer brings, which the node notes as `IdentitySigningKeyID`. An entry without it is read as one with an empty text, and changes nothing there. An entry with a plan gives each new allocation the ID of the group's key as `SigningKeyID` while it is applied. So an older log that is replayed after a start gives the allocations that it places after the entry of the key that ID too, where the earlier build had none. The states of servers that run both builds would differ; nothing halts and no line says so. All servers of a group are restarted together anyway (kind 44, above). A leader from before it answers a follower that passes `Alloc.SignIdentities` on `unknown method Alloc.SignIdentities`, which the client is told.
  - **Upgrades: the version of a registered job.** Each server decides while it applies a registration whether the job differs from the stored one, and so gets a new version. Builds from 2026-12-27 on compare the objects in a list by their JSON text, earlier ones by value. So the two can give the same entry different versions, if such objects differ only in `-0.0` and `0.0` (a new version only in the newer builds) or in some neighbouring numbers of 17 digits (only in the earlier ones). Nothing halts and no line says so: the states of the servers differ from then on. So do not run both in one group: restart all servers together (ADR-0017), and best after each has a snapshot that covers its log so far (each takes one by itself every 8192 entries). Otherwise one server may have the entry in its snapshot, applied by the earlier build, while another replays it with the newer one.
- **ronin: Raft timers** (RFT-002; raft liveness plan Q1, Q5, provisional).
  - **Heartbeats and elections.** A leader sends each follower a heartbeat every 90 ms, so in an idle group no contact gets older than about 95 ms. A follower calls an election 1.5 to 2.5 s after its leader's last contact: the leader's lease of 1 s, its own timeout of 500 to 1000 ms, then up to 450 ms until openraft looks at its timers. After a crash of the leader a group of three took writes again after 1.7 to 2.1 s (measured 2026-12-24).
  - **One AppendEntries** may take 300 ms, the follower's write to its disk included (raft liveness plan Q5). Until it is answered or given up, that follower gets no other request, no heartbeat either. So after one exchange without an answer, or while a large entry crosses, a contact is up to about 400 ms old, and older while the entry is sent again. That is over the default `LastContactThreshold` of 200 ms: `autopilot/health` shows the server unhealthy for that moment. One such exchange costs no election; several in a row can ("The link" below).
  - **Large entries** (raft liveness plan Q5).
    - **The limit.** An entry of the Raft log has at most 16 MiB and cannot be split. A larger write is refused before it is proposed (`http-api.md`, "Large writes"). A periodic launch over it, since a child is a little larger than its parent, is skipped: the leader says so in one line on stderr until a launch of the job is written, and the schedule goes on. A plan carries its job once, not in each allocation.
    - **An evaluation that cannot be written.** When its plan, or a worker's write of the evaluation itself, is over the limit, the log goes on. The evaluation is tried three times, 1 s and 20 s apart, and ends as `failed`. Its job stays unplaced until something evaluates it again (a new version of the job, `job eval`). stderr says once `raft: evaluation <id> cannot be written: <why>`; after 1024 such evaluations the server forgets which it named.
    - **What grows with the cluster** goes in several entries: each periodic launch in one of its own, a garbage collection in parts of at most 10,000 objects of a kind, expired heartbeats 500 at a time, evaluations that the leader cancels or fails 100 at a time. If the leader is lost between two of them, the rest is left to the next leader, as if nothing had been taken up yet; launches are not caught up.
    - **Drains and deployment writes** stay one entry each, since their marks and evaluations belong together. Over the limit they halt the log, and so does any other write of the leader's own.
    - **Requests.** Entries that wait together, as for a follower that is behind, go in requests of at most 16 MiB and 300 entries. The first one with entries that a new leader sends to a follower, or any leader after a change of the members, is filled only up to 256 KiB, or holds one larger entry. After a request that was not answered within its 300 ms the next one with entries is at most half as large, down to one entry; after an answer it may be twice the answered one (kiyome-raft 0.14).
    - **The link.** So what waits together crosses a slow link in small requests. **Limit:** while the leader tries sizes that do not fit, the follower has no contact with it. Requests used to start at 16 MiB instead of 256 KiB, up to kiyome-raft 0.13; the figures below are from then and were not measured again. Tried 2026-12-25 with 128 writes of 256 KiB at once, for a voter behind a simulated link (release build, one run each):

      | Link | Longest time without contact | The same while the gate holds the voter back |
      |---|---|---|
      | 100 Mbit/s | 1.0 s | 1.4 s |
      | 50 Mbit/s | 1.8 s | 3.9 s, elections |
      | 30 Mbit/s | 2.0 s | 4.8 s, elections |
      | 20 Mbit/s | 7.3 s, elections | 5.2 s, elections |

    - **Limit: one large entry** cannot be halved. One of 16 MiB needs about 500 Mbit/s: it crossed a link of 560 Mbit/s at the first try, 500 to 540 took two and 460 took 13 to 27 (measured 2026-12-24 with kiyome-raft 0.12, release build). An entry that 300 ms cannot carry never arrives. It is sent again for ever, later entries wait behind it, and the follower calls elections. Without another majority the group takes no writes.
    - **A log from before this limit (2026-12-24)** may hold a larger entry. One of up to 64 MiB goes alone in its request (kiyome-raft 0.13) and has the same 300 ms: for the link, which must be faster in proportion, and for the follower's write to its disk, which a faster link does not shorten. Nothing above 17 MiB was tried. **Limit:** one over 64 MiB never reaches another server. The leader tries again after pauses of 50 to 500 ms and sends that server nothing else, no heartbeat either. stderr says so ("Warnings of openraft" below). What such an entry does was tried 2026-12-24 with a lowered limit and kiyome-raft 0.12, which made no pauses:
      - *A server that joins a single server* never catches up, so it never becomes a voter. The single server goes on. The way out is to let it write: once the entry is purged, after up to about 18,400 further entries (a snapshot every 8192, and 10,240 entries kept behind it), the joiner gets the snapshot and catches up at once. A restart does not help, nor does a snapshot by itself.
      - *A group of voters* can stop. A new leader, so also a restart of the group, first compares logs near the middle of its own. The middle is taken by index, not of the entries still kept. If the entry lies in the newer half by index, which in a purged log can be every entry it still holds, this concerns every follower, also one that holds the entry already: no write commits and an election follows every few seconds. No way out was found, as the entry is purged only after further writes. With 300 later entries the same group went on normally. So before an upgrade from an earlier build, let the group write until the entry is purged.
  - **Pauses.** After an exchange that ended without an answer (refused, reset, closed) the leader waits 50 ms before it dials that peer again, doubling to 500 ms; after a snapshot chunk 50 ms, then 500 ms. An exchange that timed out has waited already. After five failures of one chunk in a row the transfer starts again.
  - **What a snapshot holds:** the whole state, also what no operator's save has: the autopilot configuration, the variables and the signing key in clear, and the indexes of all tables (`snapshot.md` §3, with what a build from before 2026-12-25 does with such a snapshot, and this one with an earlier one).
  - **Snapshots** go in chunks of 512 KiB, one exchange each. The leader sends no heartbeat to that peer meanwhile, but each arriving chunk counts as one. So a voter calls no election as long as a chunk arrives every 1.5 s, which needs a link of about 350 KiB/s. One chunk may take 30 s, the last one with the install.
  - **A long install costs no election.** While a server installs a snapshot (3.3 to 3.8 s were measured for an archive of 100 MB) it takes no heartbeat. So it calls no election from the last chunk until the install has ended, and then counts its timer anew (kiyome-raft 0.12). Two limits stay. A vote request or an append that arrives during the install is answered after it. And for up to 1 s after the install, the leader's lease, a voter refuses its vote to other candidates, also when the leader died meanwhile. The snapshot is not sent again as long as the install fits into the 30 s of its last chunk: an archive of up to about 800 MB, estimated from that measurement, not tried.
  - **Warnings of openraft** go to the agent's stderr, one line each: `raft: <message> <field>=<value>`, and the same line at most once a minute. So a server that is down costs its leader one line a minute, `raft: error replication to target=<server> error=<why>`, and each candidate one `raft: while requesting vote error=<why> target=<server>`. `<server>` is the Raft ID as openraft writes it, a decimal number; `printf %016x <server>` gives the first 16 hex digits of that server's ID (its `id` tag, `gossip.md` §6). ronin leaves out what a healthy group causes too, when it elects a leader or changes its members, and what only repeats another line; but a line with `Panicked` is always shown: Raft has ended on this server. A panic in Raft, in an apply, or while a snapshot is built, installed or read halts the log (raft hardening plan Q1): the agent stops, and its reason ends with `panicked`. Start it again. Whatever halts the log, the agent says why on stderr at once, stops and exits 1, also when it was stopping already. If it leads, its Raft ends first, so that another server can lead. If not, it leaves gossip first, so that the leader of a group of two can remove it and go on alone; when the leader of two halts, the other one waits for it as after a crash. Requests in flight, a blocking query or an upload, get 3 s more (provisional), and the first `SIGTERM` after the halt ends the process at once. Only a filter that is searching then is not interrupted: the process ends once that search is done, at worst 30 to 75 s for 1 MiB of text (`http-api.md`, "What remains"). It leads no more by then. Neither these lines nor the reason of a halt quote a value of an entry or of a snapshot's state, which can be a variable's. What `follower log is reverted` means is in `gossip.md`, "Lost Raft state".
- **ronin: limits of the `0x06` sessions** (WIRE-004; all values provisional).
  - **Read budget.** All sessions of a listener share one budget of 256 MiB for the requests they read and serve. Reading a request takes up to twice its size; it then holds its size until it is answered, a write also when its caller has gone, a client's `Node.GetClientAllocs` or `Alloc.GetAllocs` only until it waits (§4). A follower that passes a client's call on holds it encoded once more, uncounted, until the leader has answered. A write answered because its leader lost its majority goes on without holding any. A read the budget cannot cover ends its stream at once, unanswered.
  - **Request header.** The whole header must arrive within 30 s of its first byte. A later one gets no answer, and its stream ends. A stream that is idle between requests has no such limit.
  - **Request body.** The whole body must arrive within 30 s of its header, however steadily it comes, so a stalled peer cannot hold the budget for ever. A later one is the error `no request body within 30s`, and its stream ends.
  - **What the caller sees.** A stream ended by one of these rules is not reset: the caller gets the error, or a closed stream. ronin's own caller reads while it writes, so a large request that is refused fails at once, also while more than the stream window (256 KiB) is still to be sent.
  - **Reply budget.** The encoded answers of `Ronin.Http`, `Ronin.Archive`, `Ronin.Node` and of what a client calls (§4) share a second budget of 256 MiB: each holds its size until it is written or cut. No answer waits for room, so one peer that does not read holds up nobody else's. While its unread answers fill the budget, though, the reads (`GET`) other followers forward are refused as well. Without room the answer to a `GET` or for an archive is dropped at once and its caller gets the error `the server is short of room for answers; repeat the read`, which a forwarding server answers as a 503 with that text. Any other method's answer is still sent, not counted: most are those of a write, which is already committed, and an error would invite a second one. The method alone decides, so this holds for a plan, a validation and a search too, although they write nothing. Errors and the answers of the other methods hold nothing.
  - **What a forwarded answer counts to.** Each server has a second budget, of 1 GiB, for the answers of its HTTP API (`http-api.md`, "Limits"). On the leader the answer to a read counts to that one while it is built and until it is encoded as the reply, then to the reply budget until the session has written it. On the follower it counts to the 1 GiB from when the whole reply is there until the client has read it. So it never counts twice on one server. What is still on its way counts on the leader alone, which so bounds how much a follower receives at once, but for the answers that the reply budget does not count. For a moment the reply lies there encoded and decoded, uncounted, at most 16 MiB each. The answer of a request that may write counts to neither 1 GiB, and is not refused.
  - **Long-polls.** A server forwards `GET`s carrying `index` over a session of their own, a restore over one dialled for it, everything else over another. A session holds at most 256 streams, so any number of long-polls leaves writes their streams; a long-poll above that waits for a stream. A client's `Node.GetClientAllocs` or `Alloc.GetAllocs` (§4) is none of them: it waits at the server that it asked, which asks the leader only what is answered at once.
  - **Timeouts.** A forwarded long-poll times out after 667.5 s, the longest wait with its jitter and 30 s more, a restore after 1 h. Every other call, waiting for a stream included, times out after 90 s. A write that times out may still commit later. So may one whose session breaks before its answer came, and it may be committed already: the caller cannot tell. A write whose leader lost its majority does not time out: it is answered after 2 s, and one whose leader stepped down once that server has known no leader for 5 s (`http-api.md`, "A leader that lost its majority").
- After the preamble, both directions carry **yamux** frames. Each frame has a 12-byte header, all fields big-endian:

  | Field | Size | Values |
  |---|---|---|
  | version | 1 | 0 |
  | type | 1 | 0 data, 1 window update, 2 ping, 3 go away |
  | flags | 2 | 1 SYN, 2 ACK, 4 FIN, 8 RST |
  | stream ID | 4 | odd: client-opened, even: server-opened; 0 for session pings and go away |
  | length | 4 | data: payload bytes that follow; window update: window delta; ping: opaque value; go away: reason code |

- The server also opens streams on the same session to call client endpoints (observed: `FileSystem.Stat`, `Allocations.Stats`, `Allocations.Checks` for `nomad alloc fs/status`).

## 2. Streams

- The stream opener's first payload byte is the **stream RPC type**. Observed: `0x01` (msgpack RPC) on every stream. **ronin:** every stream starts with `0x01`, between ronin servers too; whoever opens it writes the byte once, before the first request. A stream that starts with another byte is closed without an answer (provisional: no capture shows one; §1, "Upgrades: the first byte of a stream"). *Open:* the streaming-RPC type used by logs, exec and event streams, which the capture did not exercise (the CLI read logs from the client's HTTP API directly).
- A msgpack-RPC stream carries consecutive msgpack values with no further length framing:
  - request: header `{Seq u64, ServiceMethod string}`, then the request body;
  - response: header `{Error string, Seq u64, ServiceMethod string}`, then the response body. `Error` is empty on success.
- Streams are reused for several sequential calls (observed: 32 calls over 7 streams). `Seq` increases per call.

## 3. msgpack encoding

Nomad encodes with go-msgpack v2. All rules below hold for 161 of 161 captured messages, including the snapshot records (`snapshot.md`). They re-encode byte-identically from a generic value tree:

- **Strings are old-spec raw:** fixraw `0xa0–0xbf`, raw16 `0xda`, raw32 `0xdb`. No `str8`, `bin` or ext values appeared (a 36-character token is `da 00 24 …`).
- **Unsigned integers** use the smallest unsigned form (`cc`/`cd`/`ce`/`cf`).
- **Signed integers** use a positive fixint up to 127. Otherwise they take the smallest signed form, even when positive: 300 is `d1 01 2c`. A decoder must keep "signed" separate from "unsigned" to re-encode identically.
- **Floats** keep their width. Only float64 (`cb`) was observed.
- **`time.Time`** values are 15 raw bytes, Go's binary time form: version `0x01`, seconds since year 1 (u64), nanoseconds (u32), zone offset in minutes (i16, `-1` for UTC). Other timestamps are `int64` Unix nanoseconds (`CreateTime`, `ModifyTime`). A `time.Duration` is a signed int64 of nanoseconds.
- **Embedded struct pointers:** when an embedded struct is a nil pointer, its promoted fields are still written, each as nil (observed on identity claims).
- **Duplicate keys:** when two embedded structs promote fields of the same name, both are written: the identity claims map in `ACL.WhoAmI` carries `NodePool` twice. Decoders must accept duplicate keys there.
- **Nil map values:** maps of pointers can hold nil values (allocated task lifecycles: `map[string]*TaskLifecycleConfig`).
- **Structs** are maps keyed by field name in **byte-wise sorted order** (426 of 426 struct maps). Nil pointers, slices and maps are msgpack nil.
- **Go maps** (`map[string]…`, e.g. node `Attributes`, `Drivers`, `Meta`, scoring metadata) are written in Go's **random iteration order** (16 maps observed unsorted, and the same node's drivers in different orders in two `Node.Register` calls). Byte-identical re-encoding of a decoded map therefore needs the original entry order. For values ronin creates, any order is accepted by Go decoders.

The `rmpv` crate re-encodes only 91 of 161 messages identically (it writes `str8` and unsigned forms).

## 4. Methods observed

`Status.Ping`, `Node.Register`, `Node.UpdateStatus`, `Node.GetClientAllocs`, `Node.UpdateAlloc`, `Alloc.GetAllocs`, `Alloc.SignIdentities`, `ACL.WhoAmI`, `Variables.Read`, `ServiceRegistration.Upsert`, `ServiceRegistration.DeleteByID`, and the server-to-client calls `FileSystem.Stat`, `Allocations.Stats`, `Allocations.Checks`, `NodeIdentity.Get` and `NodeIdentity.Renew`.

**ronin** serves `Status.Ping`: the answer is an empty map, as recorded. It needs no leader, and nothing in the request is looked at.

**ronin** serves `Node.Register` (node registration plan Q5 to Q8). Its texts, limits and refusals are ronin's own. Those that were compared with the reference are below ("What a server refuses"); the others are provisional.

- **The answer** is as recorded: `Index` and `NodeModifyIndex` of the write, `HeartbeatTTL` in nanoseconds (10 s to 20 s with few nodes), the `SchedulingEligibility` that the node has, `NumNodes` in the state, and as `Servers` those of the server's region that gossip shows alive, with the versions 0. `KnownLeader` is false and `Features` 0, as recorded. `SignedIdentity` is a new identity of the node, or nil ("The identities that ronin signs", below).
- **What the server keeps.** The node becomes what the client sends, but for `DrainStrategy`, `Drain`, `LastDrain`, `SchedulingEligibility`, `Events`, `CreateIndex`, `ModifyIndex`, `LastMissedHeartbeatIndex`, `LastAllocUpdateIndex`, `StatusUpdatedAt`, `IdentitySigningKeyID` and `ComputedClass`: what a client sends there is not looked at. A new node is `eligible` and has the event `Node registered` (subsystem `Cluster`), as recorded; a later registration adds none, also when the node was `down`. The reference then added `Node re-registered` in one of two cases ("Allocations that go wrong"; to change in M3). The request's `NodeEvent`, nil in every recording, is not looked at.
- **`ComputedClass`** is `v1:` and a SHA-256 over the datacenter, pool, class, attributes, metadata, drivers, devices and host volumes, without keys under `unique.`. The reference's own number is unknown; only servers compare it.
- **A repeat.** A registration that changes nothing writes nothing: it renews the heartbeat, and its answer has 0 as `Index` and `NodeModifyIndex`, as that of a heartbeat without a change. The reference writes each one. ronin keeps this deviation ("What a server refuses", below). A node that is `down` or `disconnected` is always written.
- **Who it is.** The first registration sets the node's `SecretID`. A later one with another is `node secret ID does not match`. Then the `AuthToken` counts: a node that is not there needs an empty one, as recorded for a node that was purged; for one that is there it is empty, the node's secret or its identity. Any other is `Permission denied`. This is ronin's rule.
- **The pool.** A node that names none is in `default`. One whose pool does not exist needs `CreateNodePool`, else the error is `the node's pool does not exist, and the node may not create it`; so also when the pool goes while the registration is written. The name follows the rule for pools; `all` is refused.
- **Refused**, with these errors, and nothing is written:

  | What | Error |
  |---|---|
  | Another region than the server's; an empty one is the server's | `region "<name>" is not served here`, at most 64 characters of the name |
  | No node | `the request has no node` |
  | An ID that is not a UUID in lower case with its hyphens | `node ID must be a UUID of 36 characters` |
  | An empty `SecretID` | `node has no secret ID` |
  | A `Status` other than `initializing` or `ready` | `node status must be initializing or ready` |
  | More than 1024 bytes in the name, the class, the datacenter or the pool | `node name, class, datacenter and pool must have at most 1024 bytes each` |
  | A pool name that no pool can have; the pool `all` | `node pool name must match regex ^[a-zA-Z0-9-_]{1,128}$`; `node pool "all" cannot be a node's own` |
  | More than 10 000 attributes and metadata together | `node has more than 10000 attributes and metadata` |
  | A node of more than 1 MiB, encoded | `node is larger than 1 MiB` |
  | A request of more than 1 MiB and 64 KiB; it is not decoded | `request is larger than 1 MiB and 64 KiB` |
  | A request of more than 100 levels of objects and lists inside each other, itself one of them (an attribute of a device may hold any value) | `nesting deeper than 100 levels` |
  | A request that takes more than 16 MiB of memory decoded; one of at most 4 KiB more than 1 MiB | `input decodes to more than the budget of 16777216 bytes`, or of `1048576` |
  | A node that the HTTP API could not show, such as one with a time past the year 9999 | `node has no JSON form` |
  | A new node when there are 100 000 | `cluster has 100000 nodes already` |

- **Without a leader** the error is `No cluster leader`, at once; the reference first waits 5 s for a leader ("Three servers"; to change in M3). A leader that loses its majority while it writes answers `leadership lost while committing log`, and the write may still commit.
- **Who may call it.** Until mTLS and ACLs, every host that reaches the RPC port can register nodes, and so get allocations with what is in them. Let only trusted networks reach it.

**ronin** serves `Node.UpdateStatus`, a client's heartbeat (node registration plan, Task 7). `Permission denied` is as recorded; its other refusals are provisional.

- **The answer** has the fields of the one to `Node.Register`. With the status that the node has already nothing is written, `Index` and `NodeModifyIndex` are 0 and only the heartbeat is renewed; with another one they are the write's. Both are as recorded.
- **What is written** is `Status`, `StatusUpdatedAt` by the leader's clock, and `ModifyIndex`; `IdentitySigningKeyID` with a new identity. The request's `NodeEvent` and `UpdatedAt`, nil and 0 in every recording, are not looked at. The node gets no event: none was recorded for `initializing` to `ready`. The reference adds one when a heartbeat is missed and when a heartbeat makes a node that was `down` `ready` ("Allocations that go wrong"); ronin adds none (to change in M3).
  A heartbeat that brings a new identity writes the node too if another key signed the last one.
- **Who it is.** `AuthToken` must be the node's `SecretID` or its identity. An unknown node, another secret and an empty one are all `Permission denied`, as recorded (below); the identity of a node that was purged gets `node not found`, as recorded. The node's secret is looked at again when the write is applied.
- **Refused**, and nothing is written: another region, and a `Status` other than `initializing` or `ready`, with the errors of `Node.Register`. The limits of size, depth and memory are those of `Node.Register` too.
- **Without a leader** the error is `No cluster leader`, as with `Node.Register`; the client tries again. A new leader gives each living node 5 minutes for its next heartbeat, as recorded ("Three servers").
- **A leader without its majority** refuses heartbeats once no majority has answered it for 2 s, so for as long no node goes `down` or `disconnected` because of a missing one. When the majority is back, each node has the time that a new leader gives it: 5 minutes, and a disconnected one at least its `lost_after`. An entry that was proposed in those first 2 s cannot be called back: it takes effect when the majority is back (provisional). The times start over after every such gap: with a majority that is lost for 2 s or longer more often than every 5 minutes, a dead node never goes `down`, and its allocations are not replaced.
- **A heartbeat that comes late.** One that arrives before the missed one is written keeps the node as it is. After it, the node is `down` or `disconnected` until its next heartbeat, which makes it `ready`. A node whose time runs out while its registration or its new status is being written stays as it says; if that write fails, a `disconnected` one keeps the end of its `lost_after`.

**ronin** serves `Node.GetClientAllocs`, with which a client learns of its allocations (node registration plan Q9, Task 8). It is a blocking read.

- **The answer** is as recorded: `Allocs` maps the ID of each allocation of the node, also of one that has ended, to its `AllocModifyIndex`; `MigrateTokens` is empty; at the reference it is not for an allocation whose data moves ("Allocations that go wrong"). `KnownLeader` and `LastContact` are those of the server that answers.
- **`Index`** is that of the whole table of allocations, also for a node without any, and 1 if none was ever written, as recorded. After a restore, or a start from a snapshot, it is that one's at least. So it can be below the client's `MinQueryIndex`, as recorded (`wait-ahead`). Only what a leader tells a follower is never below the index that the follower asked from: else its client would ask again at once, without end.
- **When it answers.** At once without `MinQueryIndex`. Else once the node's own allocations changed after that index: one came, went or changed, its client status too. A purge of the node and a restore end it as well. Another node's allocations and a new status of the node do not. Without news it ends after `MaxQueryTime`, 5 minutes for 0 and less and 10 minutes at most, plus up to a sixteenth, with the same answer (as recorded, but that the reference waits 5 minutes at most, below).
- **Which server.** The call waits at the server asked, on its own state, and never at the leader for a follower. With `AllowStale` that server answers. Without it a follower waits for the news, or for the end of the time, and then gives the answer that the leader has at that moment. The recorded client sends its first read without it and the others with it.
- **A node that a follower lacks,** or has with another secret, and an identity that it cannot check since it has no signing key yet: it asks the leader, at once and again whenever the node goes while the call waits, since it may only be behind (provisional).
  - If the leader refuses, the call is refused, or ends as with a purge if it has waited already.
  - If the leader knows the node, the call waits until this server has it too, and at the end of the time it gets the leader's answer. One without `MinQueryIndex` gets that at once.
- **The question to the leader** is a `Ronin.Node` (§1) with `Node.GetClientAllocs`, the node's ID, the client's `AuthToken` as it came, and `MinQueryIndex`. In a `Ronin.Node` this method never waits: the answer is what the leader has. A follower asks from its own index if that is higher than the client's (that of its allocations, or of its state if it lacks the node), so that no answer is older than what made it ask (provisional).
- **A server that is behind.** A client stops what an answer lacks. So a server whose state is older than `MinQueryIndex` waits for it, and a follower that is still behind at the end asks the leader. A leader that is behind that index itself answers a follower `No cluster leader`, and a client that asked it directly gets what it has once the time is over. A leader alone does as recorded. A follower of the reference gives no error there: it answers with what it has ("Three servers"; to change in M3).
  - After a cluster was built anew without a restore, a client that kept a high index and asks through a follower waits its full time and then gets `No cluster leader`, until the new index passes its own (provisional).
- **Who it is.** `AuthToken` must be the node's secret or its identity; `SecretID` is not looked at, as recorded for an empty `AuthToken`. An unknown node, another secret and an empty one are all `Permission denied`, as recorded (below). A purge ends an open call without an error and without allocations, as recorded; the next call is refused if it has the secret. With the identity it waits, as recorded, until the node is registered again with the same secret, and then has its allocations. If the time is over before that, the error is `node not found` (ronin's own: no recording waited as long). An identity that runs out while a call waits does not end it.
- **Without a leader** a read that needs one gets `No cluster leader`, at once and not after 5 s as at the reference ("Three servers"; to change in M3). A follower's question to a leader that goes away ends the call: with `leadership lost while committing log` once the follower has not followed that leader for 5 s, or, if the connection breaks first, with the text for that, such as `stream closed before the reply` (provisional: the texts are those of a write).
- **What bounds waiting calls** (provisional). A call that waits holds neither its request nor a state, about 10 KB of memory without its stream, and it ends when its caller goes away. One write wakes only the nodes it is for, and those few whose key shares a bucket with theirs. `Alloc.GetAllocs` is the exception to both (below).
  - *At the leader* nothing waits for a follower, so waiting calls take no stream between servers, and hold up no other call and no long poll at the follower. The questions share the session of the writes.
  - *`Alloc.GetAllocs`* holds the IDs that it names while it waits. All waiting ones together may keep 16 384 units, and one of them 4096: a unit is 36 bytes of an ID, each ID takes at least one, and so does a call without any. Above that, or without room, a call that would wait gets the error `too many large reads are waiting; repeat the read`; one that is answered at once needs no room. Whoever has the secret of a node can take all of it, and then no other fetch waits. Each write to any allocation wakes a call that names one that does not exist, and one whose server is behind its `MinQueryIndex`; each write to any node wakes one whose node the server lacks, and each time it asks the leader. With all the room taken by calls that name one ID each, a write to an allocation cost at most 0.26 s of processor time, on 4 threads, and held up another task for less than 5 ms (release build, 100 000 allocations, measured 2026-12-31).
  - *Streams:* 256 for each session of a client. One more ends the session, and with it all its calls.
  - *Sessions:* the 1024 connections, 256 from each address ("Connections" in §1). So strangers can keep 262 144 calls waiting on a server, one address 65 536. There is no limit of its own for waiting calls, or for each node.
  - *Bodies:* a request has at most 1 MiB and 64 KiB; all that are being read share 256 MiB, and the answers that are not sent yet share another 256 MiB.

**ronin** serves `Alloc.GetAllocs`, with which a client fetches the allocations that it was told of. It is a blocking read as `Node.GetClientAllocs`: what is said there of its time, of which server answers, of one that is behind or lacks the node, of a call without a leader and of what bounds it holds here too, but for this:

- **The answer** has the allocations whole, each with its job, in the order of their IDs. `SignedIdentities` of the answer is nil, as recorded; that of each allocation has the identity `default` of each of its tasks, also if the allocation has ended, as recorded ("The identities that ronin signs", below).
- **When it answers, and with which `Index`,** is below ("What a node asks and reports about its own allocations"). After a restore a waiting call goes by the rule for a new one.
- **An allocation of another node** is as one that does not exist. This is ronin's own rule.
- **Who it is.** The request names no node: `AuthToken` must be the secret or the identity of a node, and the allocations of that node are its own. Another secret and an empty one are `Permission denied`, as recorded, whatever is asked for. So is a call that waits while its node is purged, at once, and one with the identity of a node that is not there. If two nodes have one secret, it stands for the allocations of both, and the purge of one of them may not wake a call; an identity stands for one node.
- **At a follower** without `AllowStale` and with a `MinQueryIndex`, the leader is asked twice: first without IDs, whether it is as far as the follower and knows the node, then for the allocations.
- **Its size.** No recording shows a limit. An answer counts to the reply budget of 256 MiB (§1), and its room is taken before it is made. Without room, so also when it is larger than the whole budget, the error is `the server is short of room for answers; repeat the read`; the session goes on. It is not cut to a part of the allocations: nothing in the answer could say that some are missing. One larger than 16 MiB is sent to the client whole, but a follower takes none of that size from its leader, and its client gets `forwarded request exceeds 16 MiB`. That does not touch a client that allows a stale answer, once the follower has caught up.

**ronin** serves `Node.UpdateAlloc`, with which a client reports on its node's allocations. What the reference does is below ("What a server refuses", "What a node asks and reports about its own allocations", "What a client sends in `Node.UpdateAlloc`"). What a Go client does with it is in "A client with ronin as its server".

- **What is written** of an entry is `ClientStatus`, `ClientDescription`, `TaskStates`, `NetworkStatus` and the health, with `ModifyIndex` and, by the leader's clock, `ModifyTime`. `AllocModifyIndex` stays, as recorded. Nothing else in an entry is looked at but `ID` and `NodeID`, nor are the request's `Evals`, `AllocsStopped` and `AllocsUpdated`.
- **Health.** A `DeploymentStatus` with `Healthy` sets `Healthy` and `Timestamp`, with the write's index as its `ModifyIndex`; `Canary` stays. One without, or none, changes nothing; nor does one with the health that is there already, which a client sends with each later update, also with another `Timestamp`, as recorded (`alloc-interop.sh`).
- **The answer** is `Index` alone, that of the write, as recorded. It is a success also if every entry was left out; the index of the allocations' table moves then too, as recorded for an unknown ID.
- **Who it is.** `AuthToken` must be the secret or the identity of a node. Another one and an empty one are `Permission denied`, as recorded, and so is the identity of a node that is not there. If two nodes have one secret, only one of them is heard with it; an identity says which it is.
- **What is left out,** while the other entries are written:
  - one for an ID that no allocation has, as recorded;
  - one for an allocation of another node: ronin's own rule. The entry's `NodeID` does not decide whose it is, but one that no node has refuses the whole call, as recorded;
  - one with a status other than `pending`, `running`, `complete` or `failed`: ronin's own rule. So a client cannot say `lost` or `unknown`;
  - one that gives a `complete` or `failed` allocation another status: ronin's own rule. With the same status it is written. From `lost` and `unknown` each of the four may follow;
  - one with a time that JSON cannot write (after the year 9999), since no read could show the allocation: ronin's own rule.
- **Refused,** and nothing is written, in this order: another region (as with `Node.Register`); a wrong token; no entry (`must update at least one allocation`, as recorded); more than 10 000 (`request has more than 10000 allocations`); a `NodeID` that no node has (`node <ID> not found`, as recorded; at most 64 characters of it); a node that is `down` or `disconnected` (`node <ID> is not allowed to update allocs while in status <status>`, as recorded). The last one and the token are looked at again when the write is applied. The call is no heartbeat: the client reports again after its next one, which makes the node `ready`.
- **What follows.**
  - An allocation that ends frees its room: the evaluations that are blocked for the class of its node run again. So does any other write after which an allocation does not count any more, such as a stop. A new leader does not know what the one before released: it runs each blocked evaluation again that is from before the last write to a node or an allocation, whatever its class, after the pending ones of its priority. One that finds no room waits again and is not run by the next change of leader, unless something was written since. 10 000 of them took one worker 0.3 to 0.6 s and 20 000 entries, with 1 and 100 nodes (release build, in memory, without a disk or other servers, measured 2027-01-01).
  - One that this write makes `failed`, that is to run, and that its job may reschedule, makes an evaluation `alloc-failure` in the same entry, one for each job (`scheduler.md`).
  - The event is `AllocationUpdated` with topic `Allocation`, a type that the public documentation of the event stream names; that this write has it is provisional.
- **Limits** (provisional). A request has at most 8 MiB (`request is larger than 8 MiB`) and decodes to at most 128 MiB; its depth is that of `Node.Register`. What is written of it, as JSON, has at most 4 times the bytes of the request and 64 KiB more, else the whole call is refused (`request grows to more than 4 times its size and 64 KiB when it is written`): an event that is sent empty is 1 byte, and 390 when it is written. The seven reports in the recorded connection (`conns/000.c2s`, 2010 to 3517 bytes, 2 to 6 events) have 0.64 to 0.93 times their size. Its entry in the log has at most 16 MiB, as every one (§1): 8 MiB of reports as a client writes them make an entry of 8.4 MB. One that is over it all the same is refused with the text for a large write.
- **What it costs** (release build, measured 2026-12-31). 500 allocations with 10 events each are a request of 1.8 MB and an entry of 1.84 MB, which takes 7 to 10 ms to check and encode, and 3 to 5 ms to apply. 8 MiB take 35 ms and 15 to 28 ms.
- **How many at once.** Four requests over 4 KiB are decoded at a time, with the registrations and the other large ones; the next waits. One has its turn until its entry is encoded, 35 ms at the longest that was measured, and never while the log waits for a majority or a follower for its leader. Decoded, four take 512 MiB at most by the codec's count; the worst one that was tried, 250 KB of empty events, took about 220 MiB of the process for 29 ms before it was refused, so four about 0.9 GiB.

**Evaluations when a node changes** (`spec/05-server.md` §3). They have the trigger `node-update`, `NodeID` and `NodeModifyIndex`, as recorded for writes over HTTP. Which jobs get one is provisional where the table says so:

| The node | Jobs that get an evaluation |
|---|---|
| goes `down` or `disconnected`, also when the time of a disconnected one is up | each with an allocation on the node that has not ended |
| becomes `ready`, by a registration or a heartbeat | the same; if the node is eligible, also each `system` and `sysbatch` job whose pool and datacenters take it (provisional; doubtful for `sysbatch` until it is recorded, as the reference leaves those out when a node is made eligible again, below) |
| stays `ready` and registers with another `ComputedClass` | as when it becomes `ready` (provisional) |
| is made eligible again by a drain with `MarkEligible` | each with an allocation on the node that has not ended, but no other `system` job (not as the reference, below) |
| is made eligible again by the eligibility route | none (not as the reference, below) |
| becomes or stays `initializing`, or changes nothing of the above | none (not as the reference when a `disconnected` node becomes `initializing`: then each job with an allocation on the node that has not ended gets one, `scheduler.md`; to change in M3) |

- A stopped job, and a periodic or parameterized one itself, gets none as a `system` or `sysbatch` job. A job that is gone gets none at all.
- **At most two** evaluations of one job, node and this trigger are `pending` at a time; further ones are left out (provisional). One would not do: it may be running already, on a state from before the change. Of two one has not started, since a job's evaluations run one after another, and it will see the change. So a node that flaps does not pile them up. There is one gap: an evaluation that has reached its delivery limit gives up its turn before it is written as `failed`, so for that moment both can be running, and a change then waits for the job's next evaluation.
- **A node that is made eligible again, at the reference** (`fixtures/api/recorded/node_eligibility.json`, two alike nodes, three recordings alike). The eligibility route and a drain with `DrainSpec: null, MarkEligible: true` make the same evaluations; their answers differ (`http-api.md`, "The answers when a node is made eligible"). One write makes a `node-update` evaluation for each of these jobs, and the answer names them all:
  - Each `system` job that is not stopped and whose datacenters take the node, with or without an allocation there. A stopped one and one of another datacenter, tried with the route only, get none. A new one gets its allocation on the node from this evaluation, and so does one that a drain took off the node.
  - Each `service` and `batch` job with an allocation on the node that has not ended.
  - No `sysbatch` job: not one that runs on the other node only, not one whose allocation on the node still runs, and not one that a drain took off the node. So the first and the last get no allocation there.
  - A `service` job that is blocked gets no new evaluation. Its `blocked` one, with the trigger `queued-allocs`, is released and places the allocation.
  - A node that is eligible already gives no evaluation. Not recorded: a job of another node pool, and a `system` job whose constraints refuse the node.
- **ronin still differs there.** A `system` job without an allocation on the node gets no evaluation, so it stays away from the node, also after a drain; the eligibility route makes none at all; and a `sysbatch` job with an allocation on the node gets one by `MarkEligible`. A drain call with `MarkEligible` evaluates the jobs with an allocation on the node also when the node was eligible already, and without any to evaluate it always answers `Index` plus one as `EvalCreateIndex`, never 0. What brings a `system` job back: its next evaluation, whatever makes it; the node going `down` and coming back; or a registration with another `ComputedClass`.
- `EvalIDs` and `EvalCreateIndex` in the answers to `Node.Register` and `Node.UpdateStatus` name those of the write; without any they are nil and 0.
- Matching datacenters has a limit for each write, of about 0.1 s. Each pattern of a job costs 16 and the bytes of the pattern and of the node's datacenter, also behind one that matches; once more than 16 000 000 are spent, that job and every other such one count as matching. Both numbers are part of what the entries mean, so they never change without a new kind of entry.

Captures contain the throwaway dev cluster's node secret as `AuthToken`; it has no meaning outside the recording.

**ronin** serves `Alloc.SignIdentities`, with which a client gets the other identities of its tasks. What is signed, what is rejected and with which `Index` is as recorded ("How identities are renewed and signed", below). It is a blocking read as `Alloc.GetAllocs`, and what is said there of who calls, of an allocation of another node, of a follower, of its size and of the room for what waits holds here too, but for this:

- **What waits** keeps the entries of the request. An entry counts to the 16 384 units of `Alloc.GetAllocs` with the bytes of its four texts.
- **Its time.** With a `MaxQueryTime` of 0, as clients send it, it waits 5 minutes and up to a sixteenth more, as `Node.GetClientAllocs` does. The recordings show only that it is more than 20 s. An allocation that is asked for and made meanwhile ends the wait, and is signed.
- **Without a signing key** that can be read the error is `no identity can be signed now`, if there is anything to sign (ronin's own).

**The identities that ronin signs** (ACL-004, ADR-0018) are RS256 tokens by the one key of the group, which every server has. So each takes what another one signed. When a node gets one is as recorded ("How identities are renewed and signed", the table); never one without the attribute `nomad.version`, also in the answer to a heartbeat.

- **The claims** are as recorded, and one more in that of a node, `ronin_node_secret`. It is ronin's own: the SHA-256 of the node's `SecretID` in hex. An identity stands for the node that it names only as long as that node has the secret that it was signed for. So one from before a purge counts again for a node that comes back with its secret, and not for another one that takes its ID.
- **How long one is taken:** until 60 s after its `exp`, and from 60 s before its `iat` and `nbf`, since clocks differ (ronin's own, provisional). Then every method answers `Permission denied`. One that was replaced is taken until its end.
- **Its time** is the `NodeIdentityTTL` of the node's pool when it is signed; 0 is 24 h. A negative one, or one of less than a second, gives an identity that has run out: it is taken in its 60 s, and renewed with each heartbeat.
- **No key.** A group gets its key as soon as it has a leader. Until then, and if the one in the state cannot be read, no identity is signed or taken: `SignedIdentity` and `SignedIdentities` are nil, and clients go on with their secrets. A server that cannot read the key says so once on stderr. An operator's restore of a file with such a key is refused (`snapshot.md` §3).
- **Nowhere else.** An identity is in the answer to its client alone: not in the state, a log, an event, an answer of the HTTP API or a line on stderr.
- **What bounds it** (ronin's own, provisional). A token has at most 16 KiB; a task whose `default` identity would be longer gets none, and an entry of `Alloc.SignIdentities` is then a rejection, `identity is too long`. Four threads of a server sign at a time, and one answer has at most 4096 identities; over that the error is `too many identities for one answer; ask for fewer`. Their bytes count to the room of the answer before the first is signed. When the caller goes away, at most 16 more are signed for it. One signature takes about 0.7 ms of processor time, and an answer with 10 allocations of 10 tasks each about 53 ms, as one answer is signed by one thread at a time (release build, measured 2027-01-01). With no network in between, a leader answered about 220,000 heartbeats a second with identities and about 6,400 with secrets, each of which brings a new identity; the recorded client sends the latter only when it has no identity.

### What a server refuses

`devenv/scripts/rpc-errors.sh` sends the same calls to a 2.0.7 server and to ronin: a right one, and then the same with one thing wrong. The nodes are made up, and there is no Go client. One server, ACLs and TLS off. The reference was recorded twice; the two runs gave the same facts. They are in `fixtures/wire/rpc/nomad-2.0.7/rpc-errors.json`, each under the name in the first column.

The last column is *as recorded*; *limit of ronin*, a deviation that stays, since the reference has no such limit up to the size tried; *deviation kept*; or *to change in M3*. Kept is the repeated registration: each write is an entry in the log of all servers, and a 2.0.7 client registered with ronin without an error, each time it started (`fixtures/wire/rpc/nomad-2.0.7/client-on-ronin.json`). ronin's answers in the file are from before it signed identities; the last column is what its tests show. "Taken" means that the answer has no error.

`Node.Register`:

| Case | Reference | ronin | |
|---|---|---|---|
| `register`, `register-b`, `register-c`: a new node, region `global` | taken, `Index` and `NodeModifyIndex` are equal and above every index before | the same | as recorded |
| `register-same-again`: the same bytes twice | taken, with an `Index` above every one before it, so written again | taken, not written, `Index` 0 | deviation kept |
| `register-other-secret`: another `SecretID` for a known node; `…-then-old`, `…-then-new`: a heartbeat with each | `node secret ID does not match. Not registering node.`; the old secret stays the right one, and the new one is `Permission denied` | `node secret ID does not match`; the same | to change in M3 (text) |
| `register-no-attributes` | `missing attributes for client registration` | taken | to change in M3 |
| `register-no-version`: no attribute `nomad.version` | taken, with `SignedIdentity` nil | the same | as recorded |
| `register-no-node` | `missing node for client registration` | `the request has no node` | to change in M3 (text) |
| `register-id-no-uuid`: the ID `no-uuid` | `node lookup failed: index error: UUID must be 36 characters` | `node ID must be a UUID of 36 characters` | to change in M3 (text) |
| `register-secret-empty` | `missing node secret ID for client registration` | `node has no secret ID` | to change in M3 (text) |
| `register-status-odd`: the status `odd` | `invalid status for node` | `node status must be initializing or ready` | to change in M3 (text) |
| `register-pool-unknown`: without `CreateNodePool` | taken; afterwards the pool is there | `the node's pool does not exist, and the node may not create it` | to change in M3 |
| `register-pool-unknown-then-ready`: a heartbeat of that node | taken, and the node is `ready` | `Permission denied`: there is no such node | to change in M3, with the one before |
| `register-pool-unknown-create`: with `CreateNodePool` | taken; afterwards the pool is there | the same | as recorded |
| `register-region-empty` | `missing region for target RPC` | taken | to change in M3 |
| `register-region-other`: the region `elsewhere` | `No path to region` | `region "elsewhere" is not served here` | to change in M3 (text) |
| `register-name-2-kib` | taken, kept whole | `node name, class, datacenter and pool must have at most 1024 bytes each` | limit of ronin |
| `register-class-2-kib` | taken, kept whole | the same error | limit of ronin |
| `register-datacenter-2-kib` | taken, kept whole | the same error | limit of ronin |
| `register-pool-2-kib` | `invalid node pool: invalid name "<name>", must match regex ^[a-zA-Z0-9-_]{1,128}$`, with the whole name | the same error as for the other names | to change in M3 (text) |
| `register-20000-attributes` | taken | `node has more than 10000 attributes and metadata` | limit of ronin |
| `register-2-mib`: 2 MiB of metadata | taken | `request is larger than 1 MiB and 64 KiB` | limit of ronin |
| `register-200-deep`: a device's attribute that is 200 arrays inside each other | `msgpack decode error [pos <n>]: cannot decode signed integer: unrecognized descriptor byte: 91/array`: it has a type, and an array is none of it | `nesting deeper than 100 levels` | limit of ronin |
| `register-200-deep-in-an-unknown-field`: the same in a field of the attribute that does not exist | taken | `nesting deeper than 100 levels` | limit of ronin |

`Node.UpdateStatus`:

| Case | Reference | ronin | |
|---|---|---|---|
| `beat`, `beat-b`: `ready` after `initializing` | taken, `Index` and `NodeModifyIndex` are equal and above every index before | the same | as recorded |
| `beat-same-again` | taken, `Index` 0 | the same | as recorded |
| `beat-secret-wrong`, `beat-secret-empty`, `beat-node-unknown` | `Permission denied` | the same | as recorded |

`Node.GetClientAllocs`. In the calls that wait, `MinQueryIndex` is the `Index` of `read-after-updates`, and nothing changes in the allocations. Between that read and the waits a node registers (`register-before-the-waits`), so the latest write is not one to the allocations. All waits start together.

| Case | Reference | ronin | |
|---|---|---|---|
| `read`: without `MinQueryIndex` | the node's allocation, at once; `Index` is the highest `ModifyIndex` of all allocations, here another node's | the same | as recorded |
| `read-secret-wrong`, `read-secret-empty` (`SecretID` and `AuthToken` both), `read-node-unknown` | `Permission denied` | the same | as recorded |
| `wait-0`, `wait-negative`: `MaxQueryTime` 0 and -5 s | the allocation after 5 minutes and up to a sixteenth more | the same | as recorded |
| `wait-5-s` | after 5 s and up to a sixteenth more | the same | as recorded |
| `wait-8-min`, `wait-20-min` | after 5 minutes and up to a sixteenth more, both | after 8 and 10 minutes and up to a sixteenth more | to change in M3 |
| `wait-ahead-stale`, `wait-ahead`: `MinQueryIndex` 1 000 000 above the state, `MaxQueryTime` 5 s, with and without `AllowStale` | after 5 s and up to a sixteenth more, without an error: what the server has, with the `Index` of its allocations, that of `read-after-updates` | the same | as recorded |

`Alloc.GetAllocs`. The wrong secret is one that no node has. What a client sends is in "Allocations that go wrong", more cases are in the next section. The script was not run against ronin since it serves the method; the column is what its tests show.

| Case | Reference | ronin | |
|---|---|---|---|
| `fetch`: the node's own allocation | the allocation with its job and the signed identities of its tasks; `SignedIdentities` of the answer itself is nil. `Index` is the `ModifyIndex` of the allocation, not that of `read` | the same | as recorded |
| `fetch-secret-wrong`, `fetch-secret-empty` | `Permission denied` | the same | as recorded |
| `fetch-unknown`: an ID that no allocation has, without `MinQueryIndex` | no error, at once: `Allocs` is nil, `Index` is that of `read` | the same | as recorded |
| `wait-fetch-unknown`: the same with the current `MinQueryIndex` and `MaxQueryTime` 5 s | the same after 5 s and up to a sixteenth more; `Index` is `MinQueryIndex` | the same | as recorded |
| `fetch-none`: an empty list | no error, at once: `Allocs` is nil, `Index` is that of `read` | the same | as recorded |

`Node.UpdateAlloc`. The file has what ronin answered before it served the method, `unknown method Node.UpdateAlloc`; the last column is what its tests show.

| Case | Reference | ronin |
|---|---|---|
| `update`: the node's own allocation is `running` | taken, with an `Index` above every one before it; the answer has no other field | as recorded |
| `update-secret-wrong`, `update-secret-empty` | `Permission denied` | as recorded |
| `update-node-unknown`: `NodeID` of the allocation is one that no node has | `node <ID> not found` | as recorded |
| `update-unknown`: an ID that no allocation has | taken, with an `Index` above every one before it; no allocation is made. `read-after-updates` then has that `Index` too | as recorded |
| `update-none`: an empty list | `must update at least one allocation` | as recorded |

- **No secret** of a node was in an answer on the RPC port, in one of the HTTP API that the script asked for, or in the log of either server.
- **Not recorded:**
  - a region that exists but is not the server's;
  - where the reference's limits are, if it has any above the sizes tried;
  - `Node.Register` with the pool `all`, with an ID in upper case, with a request that takes more than its budget of memory decoded, with a node that has no JSON form, and with 100 000 nodes there already;
  - `Node.GetClientAllocs` with one of `SecretID` and `AuthToken` right and the other wrong. With one of them empty, only `AuthToken` counts ("How identities are renewed and signed").

### What a node asks and reports about its own allocations

Runs `cases` and `lists` of `devenv/scripts/identity-interop.sh`: made-up nodes call a 2.0.7 server, each for its own allocations only. One server, ACLs and TLS off, each made twice, with the same facts. They are in `fixtures/wire/rpc/nomad-2.0.7/identity.json`, under these names; the names in the first columns are the ones there. The last column is what ronin's tests show.

**`Alloc.GetAllocs` with a `MinQueryIndex`** (`quiet`, `waiting`, `creating`, `lists`). The rule: at the start and at each wake-up, if the highest `ModifyIndex` of the allocations asked for that exist is above `MinQueryIndex`, the answer is all of these with that index; otherwise `Allocs` is nil with the index of the last write to any allocation, at once if that is above `MinQueryIndex`, else after the wait. A write to an allocation asked for wakes it, and each write to any allocation if one asked for does not exist. What counts is the highest `ModifyIndex` of the allocations that the request names and that exist; `CreateIndex` and `AllocModifyIndex` do not. The allocation asked for had three different ones, and another one was written last.

| Case | Reference | ronin |
|---|---|---|
| `fetch-min-created-less-1` to `fetch-min-written-less-1`: `MinQueryIndex` below that `ModifyIndex`, also when it is the `CreateIndex` or the `AllocModifyIndex` or above them | at once, the allocation; `Index` is its `ModifyIndex` | the same |
| `fetch-known-and-unknown`, `fetch-unknown-and-known`, `fetch-known-and-unknown-min-written-less-1`: an ID that no allocation has beside a known one, in either order | at once, the known one alone; `Index` is its `ModifyIndex`. Nothing says that the other one is missing | the same |
| `fetch-min-written`, `fetch-known-and-unknown-min-written`, `fetch-unknown-min-written`: `MinQueryIndex` is the `ModifyIndex` of the known allocation, and another allocation was written after it | at once, but `Allocs` is nil, also for the known one; `Index` is that of the last write to any allocation | the same |
| `fetch-min-highest`: `MinQueryIndex` is the index of the last write to any allocation, `MaxQueryTime` 3 s | the same answer after 3 s and up to a sixteenth more | the same |
| `fetch-min-highest-time-0`: the same with `MaxQueryTime` 0 | no answer in the 20 s that the call was given | waits as for `Node.GetClientAllocs`, 5 minutes and up to a sixteenth more |

What ends a wait, with a `MaxQueryTime` of 60 s, longer than all of it took. The script made one write after the other. In `waiting`: to an allocation of another node, to another one of the asking node, to the one asked for by its client, and to one asked for by a change of its job; in `creating` a new allocation of the node, and then the two asked for by their client; in `lists` to `a` and to `c` by their client, and to `d` by a stop of its job.

| Asked for | Reference | ronin |
|---|---|---|
| `fetch-own`, `fetch-changed-later`, `fetch-stopped`: one allocation that exists | the first write to it, by the client or by the server (a job changed in place, a job stopped). The writes to other allocations, also of the same node, and a new one do not end it. The answer has the allocation, `Index` is that of the write | the same |
| `fetch-two` (`lists`): two that exist, `d` and `c` | the first write to one of them, here to `c`; one to `a` before it does not end it. The answer has both, also `d`, whose own `ModifyIndex` is not above `MinQueryIndex`; `Index` is that of the write | the same |
| `fetch-unknown`, and `fetch-own-and-unknown` in `waiting` and `creating`: one that does not exist, alone or beside a known one, and a write to an allocation that is not asked for, also to one of another node, or a new one | that write: `Allocs` is nil, `Index` that of the write | the same |
| `fetch-own-and-unknown` in `lists`: the same, and the first write is to the known one | that write: the answer has the known one, `Index` is that of the write | the same |

What a client wrote was a `Node.UpdateAlloc` each time.

**`Alloc.SignIdentities` with a `MinQueryIndex`** that is the index of the last write to any allocation, so that no `CreateIndex` is above it ("How identities are renewed and signed" has the rule for `Index`):

| Case | Reference | ronin |
|---|---|---|
| `sign-own`, `sign-stopped`: an allocation that exists | waits until its client reports a status, or its job is stopped; the reports for other allocations and a new allocation do not end it. Since its `CreateIndex` is as before, the answer is still a rejection, `allocation not found`, with the `Index` of that write | the same |
| `sign-unknown`: one that does not exist | waits until any allocation is written, also one of another node, or made: a rejection with the `Index` of that write | the same |
| `sign-min-highest-time-0`, `sign-unknown-min-highest-time-0`: `MaxQueryTime` 0, as clients send it | no answer in the 20 s that the call was given | waits 5 minutes and up to a sixteenth more |

Not recorded: a wait for the ID of an allocation that is made meanwhile, since the server chooses the ID; and how long the calls with a `MaxQueryTime` of 0 wait beyond the 20 s.

**`Node.UpdateAlloc`** (`updates`): each case had a batch job with one allocation of its own, which no client ran, and no reschedule. The reference refused no status: **each update was taken and written**, also one that brings an ended allocation back.

| Case | `ClientStatus` afterwards | The job | ronin |
|---|---|---|---|
| `odd`: the status `odd` | `odd` | `running`; its summary counts the allocation nowhere | not taken: its own rule |
| `empty`: an empty one | absent | `running`; its summary counts the allocation nowhere | not taken: its own rule |
| `running-after-complete` | `running` | `dead` after `complete`, then `running` again; the summary has it as `Complete` 1 and as `Running` 1 | stays `complete`: its own rule |
| `failed-after-complete`, `complete-after-failed` | the last one sent | stays `dead`; the summary has both | the first one stays: its own rule |
| `running-after-failed` | `running` | `dead` after `failed`, then `running` again; the summary has it as `Failed` 1 and as `Running` 1 | stays `failed`: its own rule |
| `pending-after-running` | `pending` | `running`; the summary has it as `Starting` 1 only | as the reference |
| `same-twice`: `running`, the same bytes twice | `running` | as after the first | as the reference |
| `with-unknown`: an ID that no allocation has, and then a known one | the known one is `running` | as for one alone | as the reference |
| `with-odd`, `beside-odd`: `odd`, and then a right one of another allocation | `odd` and `running` | as for each alone | `odd` is not taken, its own rule; the right one is written |

- **What an update writes:** `ClientStatus` and `ClientDescription` were those of the last update to come each time, whatever was there before. Every update, the repeated one too, moved the `ModifyIndex` of the allocation to the `Index` of the answer; `AllocModifyIndex` and `DesiredStatus` stayed. No evaluation was there right after an update, but the one of the job's registration.
- **ronin's own rule** for the end of an allocation is stricter than the reference: once an allocation is `complete` or `failed`, no report changes its status.

**`Node.Register` of a known node** (`registrations`), with its `SecretID` right and its status `ready`:

| `AuthToken` | Reference | ronin |
|---|---|---|
| `register-token-wrong`: a secret that no node has | `Permission denied` | the same |
| `register-token-altered`: the node's identity with another signature | `Permission denied` | the same |

Its own secret, its identity and an empty one are taken ("How identities are renewed and signed").

### Allocations that go wrong

`devenv/scripts/alloc-interop.sh` ran a 2.0.7 server with one or two 2.0.7 clients, each behind a proxy of its own, in four runs, each made twice. ACLs and TLS off, all tasks `raw_exec`. The facts are in `fixtures/wire/rpc/nomad-2.0.7/allocs.json`, by run and job; `differs_the_second_time` there names each value in which the two times differ. The evaluations, the texts of `DesiredDescription` and what ronin does otherwise are in `scheduler.md` ("When an allocation ends or its node is away").

**The request of a client** for its allocations, `Alloc.GetAllocs` (`fetches`, by run and client). There were 219 in the two passes. The server answered 195; to 20 the proxy answered with an error, and 4 got no answer (`cannot-fetch`).

- **What it asks for:** `AllocIDs` has one or more, up to 10, of the allocations that the last answer to `Node.GetClientAllocs` named. `AuthToken` is the node's identity, `AllowStale` true, `Region` the client's.
- **`MinQueryIndex`** was each time the highest `AllocModifyIndex` that this answer gave for the allocations asked for, less 1. The `Index` of that answer is not used, and can be higher.
- **`MaxQueryTime`** is 0 in the first request of a client and 5 minutes in the later ones. It is less in one that repeats a question without an answer on a new connection: 265 s and then 230 s the first time, 266 s and 231 s the second.
- **The answer** had each time all allocations that were asked for. In 68 of the 195 at least one of them had a `ModifyIndex` that was not above `MinQueryIndex`, since another one in the list was above it. `Index` was each time the highest `ModifyIndex` of the allocations in the answer.
- **A list in which no allocation is above `MinQueryIndex`,** or in which some exist and some do not, was not seen from a client. What the server answers is in "What a node asks and reports about its own allocations".

**What a client sends in `Node.UpdateAlloc`** (`updates`).

- **The request:** `Alloc`, a list with one entry for each allocation that has news, of any job; `Evals` is nil, `AuthToken` the node's identity. The answer has `Index` alone.
- **An entry has `ID`, `NodeID`, `ClientStatus`, `ClientDescription`, `TaskStates` and `NetworkStatus`.** `DeploymentStatus` is absent, not nil, until the client knows the health of an allocation of a deployment: then it has `Healthy`, `Timestamp`, and `Canary` false and `ModifyIndex` 0. Once, for a failed allocation, `Timestamp` was the zero time in a first update and set in the next one. No other field of an allocation is there.
- **Statuses may be left out.** The first update may have the task as `pending` or as `running` already: in this the two times differ.

| `ClientStatus` | `ClientDescription` | The task |
|---|---|---|
| `pending` | `No tasks have started` | `State` `pending`, before its first start and while a restart waits; in the second case with `StartedAt`, `LastRestart` and `Restarts` of 1 and more |
| `running` | `Tasks are running` | `running` |
| `failed` | `Failed tasks` | `dead` with `Failed` true; `StartedAt` is the zero time if it never ran |
| `complete` | `All tasks have completed` | `dead` with `Failed` false. Here all were stopped, and ended with exit code 130. In a later run one was stopped while its restart waited: its last event was `Killing`, without a `Terminated` or `Killed` after it. The batch job of `client-interop.sh` ended by itself: `Terminated` with exit code 0 was the last event |

- **`TaskStates`** has for each task `State`, `Failed`, `Restarts`, `StartedAt`, `FinishedAt`, `LastRestart`, `Paused` and `Events`. Each update repeats the earlier events. None had more than 10; in `waits`, which had more, the oldest were gone.
- **An event** always has the same 24 fields, zero where they say nothing. `DisplayMessage` comes from the client. `Details` has strings, most of which repeat a field of the event; the `oom_killed` of `Terminated` is in no field. Seen (`task_event_filled`): `Received`, `Task Setup`, `Started`, `Driver Failure`, `Terminated`, `Restarting`, `Not Restarting`, `Killing`, `Killed`, `Alloc Unhealthy` and `Reconnected`.

**Tasks that fail** (run `fails`, one client):

| Job | What the client sent | What the server did |
|---|---|---|
| `exits`: ends with 1; `restart` with one attempt, mode `fail`; no reschedule | `running`, `pending` (`Restarting`), `running`, `failed` and unhealthy (`Not Restarting`: `Exceeded allowed attempts 1 in interval 10s and mode is "fail"`) | keeps it as `run`; the deployment is `failed`, with an evaluation `deployment-watcher`. No evaluation for the failure itself |
| `waits`: the same, mode `delay` | never `failed`: `pending` until the interval is over (`Exceeded allowed attempts, applying a delay`), then again from the start, with `Restarts` going up | nothing, until the job is stopped |
| `no-command`: a command that does not exist, no restart | `failed` and unhealthy, `Driver Failure` with the text of the driver, `StartedAt` zero | as `exits` |
| `again-batch`: ends with 1, `reschedule` with one attempt and 5 s | `failed` | with the write of the update an evaluation `alloc-failure`; it makes a second one that waits, which places the replacement. The replacement fails too, and nothing follows |
| `again-service`: the same as a service | `failed` and unhealthy | its deployment still runs, and `alloc-failure` changes nothing. The deployment watcher then sets `DesiredTransition.Reschedule`, and its evaluation makes the one that waits. After the replacement has failed the deployment is `failed` |
| `reverted`: version 1 ends with 1, `auto_revert`, no reschedule | `failed` and unhealthy | the deployment is `failed`, `Failed due to unhealthy allocations - rolling back to job version 0`; the job of version 0 comes back as version 2 and replaces the failed allocation |
| `reverted-late`: the same, with one reschedule | `failed` and unhealthy, twice | as `again-service` first; after the second failure as `reverted` |
| `stopped`: stopped while it runs | `complete`, and unhealthy, its health not having been known before: `Killing`, `Terminated`, `Killed` | `DesiredStatus` `stop`, before the client's update |

- **When a reschedule is due:** `WaitUntil` of the evaluation is the `FinishedAt` of the task plus the delay, to the nanosecond.

**A node that is away** (run `lost`, two clients). The proxy of the first is paused, so that nothing comes through and nothing breaks at once, and lets go again. In `cut` it is killed and started again, so the connections break; the node went through the same statuses.

| Scenario | The jobs on the node | `Status` of the node |
|---|---|---|
| `down` | without `disconnect` | `down`, then `ready` with its next heartbeat |
| `back`, `cut` | one has a `lost_after` of 1 h, so it is back in time | `disconnected`, `initializing` with its first heartbeat, `ready` with a heartbeat after the client has sent its allocations |
| `late` | all have a `lost_after` of 10 s, so it is back too late | `disconnected`, then `down` with the next `Node heartbeat missed`, 26 s to 29 s after the first one (20 s in a later run), not when the 10 s end; then `ready` as in `down` |

- **Node events**, subsystem `Cluster`: `Node heartbeat missed` when a node goes `down` or `disconnected`. A node that stays `disconnected` gets the event, and a new `StatusUpdatedAt`, once more after 22 s to 25 s (`back`, both times; the other absences were shorter or ended in `down`). `Node reregistered by heartbeat` when a heartbeat makes a `down` node `ready`; nothing when it was `disconnected`.
- **A registration of a `down` node** (the client sends `Status` `ready`) went in two ways; what decides was not recorded:
  - In `cannot-fetch`, both times, it made the node `ready`, with the event `Node re-registered`. The heartbeats after it changed nothing (`Index` 0).
  - In `down` of the run `lost`, both times, the client sent it together with its first heartbeat, and it was written as `down`, without an event; its answer had a `HeartbeatTTL` of 0 (`client_1.down.registration`). The first time it was written before the heartbeat, which then made the node `ready`. The second time it came after it, so the node was `down` again until the next heartbeat, 15 s later. A later run went like the second, with 17 s.
- **The client keeps its tasks running** while it is away, and says so when it is back: `running`, last event `Reconnected` (`Client reconnected`). For an allocation that the server has given up it sends `complete`, with `Killing`, `Terminated` and `Killed`. The server takes it: the `ClientStatus` goes from `lost` to `complete`. In a later run one went over `running`, with `Killing` as its last event; `DesiredStatus` stayed `stop`.
- **A `Node.UpdateAlloc` from a node that is `down` is refused:** `node <ID> is not allowed to update allocs while in status down`. So it was in `down` the second time, in the 15 s above (`updates_refused`), and in the later run: three tries of one update each time. The client sent it again once the node was `ready`, and it was taken. A node that is `disconnected` is refused in the same way, with that status in the text (once, "How identities are renewed and signed", the client whose identity ran out). ronin refuses both with these texts.
- **ronin** makes such a node `ready` at once, without `initializing`; and it is `down` when the longest `lost_after` ends (to change in M3).

**A client that cannot fetch its allocations** (run `cannot-fetch`):

- **`Alloc.GetAllocs` with an error:** the client asks again with its next heartbeat, 10 s to 21 s later. Such a round has `Node.UpdateStatus`, `Node.GetClientAllocs` and one or two `Alloc.GetAllocs`, each time with the same `MinQueryIndex`. Its node stays `ready`, the allocation `pending`, and there is no `Node.UpdateAlloc` for it. Once the answers are right it runs.
- **`Alloc.GetAllocs` without an answer:** the client was told of the allocation, and then the whole server was paused, so heartbeats had no answer either. It asks the same question again about every 40 s, each time on a new connection. An answer that is missing for this method alone was not recorded.

**An allocation whose data moves** (run `migrates`): a job with `ephemeral_disk { migrate = true, sticky = true }`, whose node is drained.

- `MigrateTokens` in the answers to the client that gets the replacement has one entry: under the ID of the replacement, not of the allocation that it replaces, 88 characters of URL-safe base64. How it is made was not recorded. The client that loses the allocation gets none.
- The new allocation had the data of the old one when its task started, and it started after the old one was `complete`.
- ronin always sends an empty map (to change in M3).

### Three servers

`devenv/scripts/servers-interop.sh` ran three 2.0.7 servers and a 2.0.7 client, in nine runs, each made twice. ACLs and TLS off. The client reaches each server through a proxy of that server, and is told of one of them. In each run a made-up node sends a heartbeat to each server about twice a second, and the HTTP API of each server is asked for its members, Raft peers, leader and nodes as often. The facts are in `fixtures/wire/rpc/nomad-2.0.7/three-servers.json`, by run; `differs_the_second_time` there names each value in which the two times differ. "Stopped" is SIGTERM, "killed" is SIGKILL, with the default configuration for leaving. To give the client the server that a run needs, leadership was moved over HTTP in three of the 18 passes (`stop-own`, `stop-own-leader` and `kill-own-leader`, once each), 17 s to 22 s before the server went.

A limit of the setup: the proxy of a server that is gone still takes a connection, and closes it when it cannot reach the server. So how a client meets a refused or a silent address was not recorded.

**The list `Servers`** in the answers to `Node.Register` and `Node.UpdateStatus`:

- It has the servers that are `alive` in the members, in changing order, always with the versions 0. It was the `alive` members, as all servers that ran showed them within 1.5 s of it, in each of the 11 652 answers for which they showed the same; and in the 112 among them where the Raft peers were others, not those.
- **A server that went,** in the 12 passes in which one did, is named until the members show it as `failed`, 35 s to 44 s after it was stopped or killed. A stopped one is `failed` too, not `left`. As a Raft peer it is gone in the same second or up to 10 s later. The client did not try the server that was gone in any of them.
- **Two that went at once** (`no-leader`, back after 60 s): no answer carried `Servers` in that time (in a later run three did, one at each server, to heartbeats sent 18 ms after the run began to kill them). In the members the first was `failed` after about 40 s, both times; the second after 50 s once, and the other time still `alive` when it was started again. Both stayed Raft peers.
- **A server that is back** is in the list as soon as it is `alive`, within about a second of its start.

**The leader goes** (`stop-leader`, `kill-leader`), and the client's server is another one:

- Another server leads after 2 to 3 s (once after 1 s in a later run). The client notices nothing: its open `Node.GetClientAllocs` (with `AllowStale`) goes on waiting at its server, and no heartbeat of it fails because of the election. No heartbeat of the client fell into the time without a leader.
- One heartbeat of the made-up node was sent to each follower within half a second of the end of the leader, in these runs and in those where the client's server led. None was passed on to the new leader: each got an error after about 10 s, though there was a new leader long before: `rpc error: failed to get conn: ` and a text about the connection to the old leader. The next one, sent after that error, was taken. A heartbeat sent later, but before the new leader, was not recorded.

**The client's server goes**, as a follower (`stop-own`, `kill-own`) or as the leader (`stop-own-leader`, `kill-own-leader`):

- The open read gets no answer; its connection ends. Within about a second the client asks again at another server of the list, with `AllowStale` and its old `MinQueryIndex`. That one waits.
- No heartbeat fails. The next one goes to the server that has the read, and is taken.

**In all of these runs,** stopped or killed:

- The client's node, and the made-up one that goes on with its heartbeats, are `ready` in every look. The client's node gets no event, and its allocation was `running` at the end of each run, the only look at it. The client does not register again.
- **`HeartbeatTTL`** is 10 s to 20 s in every answer, before an election and after it. The first heartbeat after an election is like any other: nothing is written (`Index` 0).
- **A new leader waits 5 minutes** (`grace`): a node that had gone silent just before the leader was stopped was `down` 5 minutes after the election, though the TTL that it had been told was 10 s to 20 s. With the same leader it was `down` after about half a minute.
- A client also changes its server for heartbeats without any failure: it did so in 8 of the 12 passes in which one server went, while that server was away or after it was back. The read stays where it is.
- **A client turned to the server that was back** in four of the 12. In two (`kill-own`, `kill-own-leader`) the heartbeat was taken at the first try, on a new connection; there the server had been the client's own, and the read that was open at it had ended. In the other two (`stop-leader`, `kill-leader`) the server had been another one. The client's log has a failed try there (`stream closed`; it is not on the wire), and the next try, 1 s to 2 s later at the third server, was taken. That is no rule: in a later run of `stop-leader` the heartbeat at the server that was back was taken at the first try. What makes the difference was not recorded.

**Without a leader** (`no-leader`): the leader and the third server are killed, and are back after 60 s. The client's server is left, a follower. The calls of the made-up node there:

| Call | `AllowStale` false | `AllowStale` true |
|---|---|---|
| `Node.Register`, `Node.UpdateStatus`, `Node.UpdateAlloc` | `No cluster leader` after 5 s | the same |
| `Node.GetClientAllocs` without `MinQueryIndex`, `Alloc.GetAllocs` | `No cluster leader` after 5 s | the answer at once, from the server's own state |
| `Node.GetClientAllocs` with the current `MinQueryIndex` or one 1 000 000 above it, `MaxQueryTime` 10 s | `No cluster leader` after 5 s, not after `MaxQueryTime` | after `MaxQueryTime` and up to a sixteenth more, without an error, the server's own state with its own `Index` |

- The 5 s have up to a sixteenth more. The first heartbeat of the made-up node, sent within half a second of the end of the leader, got the error about the connection to it after 10 s, as above; those after it `No cluster leader` after 5 s.
- A stale answer has `KnownLeader` false. Its `LastContact`, in nanoseconds, is that of the moment when the call came, not when it was answered: a read that waited 10 s had the same value, to 1 ms, as one that was sent with it and answered at once. So also at a follower with a leader.
- **The client's** open read, which allows a stale answer, goes on waiting. Its heartbeats get `No cluster leader`. In between it tries the other servers of the list, which are not there, and comes back to its own: its log has 5 and 6 failed tries in the 60 s (8 in a later run).
- **When the two are back** there is a leader within about a second. A heartbeat of the made-up node that was waiting its 5 s at that moment was taken, about a second after it was sent (both times). The client's next heartbeat was taken too, 10 s and 23 s after the election, once at a server that had been away and once at its own. The client's node and the made-up one stayed `ready`, and the client did not register again.

**A follower with a leader** (`follower`) answers each of these calls without an error, with `Servers` and `HeartbeatTTL` as a leader does. A read with `AllowStale` is answered from the follower's own state, with a `LastContact` that is not 0; one without it has a `LastContact` of 0 and what the leader has.

- **An index above its state** (`wait-ahead`): the answer after `MaxQueryTime` and up to a sixteenth more, without an error, with what is there and its lower `Index`. So also when the leader itself does not have that index.
- **A follower that is behind** was made by pausing it while the leader wrote: four tries, all with the same result. It was asked while it stood still, and answered once it went on. Asked without `MinQueryIndex` and with `AllowStale`, it answered at once with an `Index` below that of the write. Asked with `MinQueryIndex` of the write, it never answered with the old `Index`: the answer came at the end of `MaxQueryTime` with the `Index` of the write, with `AllowStale` and without.

**ronin beside it** (read from its source; it was not run here):

| What | ronin | |
|---|---|---|
| `Servers` | the `alive` members of the region | as recorded |
| 5 minutes after an election, `HeartbeatTTL` as always | the same | as recorded |
| `No cluster leader` for `Node.Register`, `Node.UpdateStatus` and a `Node.GetClientAllocs` or `Alloc.GetAllocs` without `AllowStale`, and for `Node.UpdateAlloc` | the same text, but at once: it does not wait 5 s for one | to change in M3 |
| a call that was with the leader when it went | `leadership lost while committing log` 5 s after the follower lost it, or the text of the broken connection | deviation kept (texts) |
| a stale read without a leader, `MinQueryIndex` 0 or not above the state | the server's own state, `KnownLeader` false | as recorded |
| `LastContact` of a read that waited: from when it came | from when it is answered | to change in M3 |
| a read with an index above the state, at a follower | asks the leader at the end; the error is `No cluster leader` if that one is behind the index too, or if there is none | to change in M3: at the end the reference answers with what it has. That ronin asks the leader first is a deviation kept |
| a read without `AllowStale` and with `MinQueryIndex` at a follower | waits at the follower and then asks the leader; the answer is the leader's | as recorded in what the client sees |

**Not recorded:** a leader that is left alone without its majority; a server that leaves in order (`left`) or is removed; a call by a client to a server that does not answer; more than one client; how long a client stays with a server.

### A client without a signed node identity

Nomad 2.0.7 signs an identity for each node (`SignedIdentity` in the answers of `Node.Register` and `Node.UpdateStatus`: an RS256 JWT, valid for 24 h). `devenv/scripts/client-interop.sh` ran a 2.0.7 client against a 2.0.7 server twice, once with that field set to nil on the way to the client and once unchanged, as the control. ACLs were off. The facts are in `fixtures/wire/rpc/nomad-2.0.7/null-identity.json`; what follows is read from them, from the client's log and from a first, shorter run with nil.

- **It stays `ready`.** The node was `ready` in all 59 looks over 5 minutes, and all 31 heartbeats were answered without an error, as in the control (59, and 32 heartbeats). A client that was restarted registered again, and its node stayed `ready` for the 75 s that were left of the run.
- **`AuthToken`.** The first `Status.Ping` of a client process carries the node's `SecretID`, and its first `Node.Register` an empty string. After it, the client's own calls carry the secret if it got no identity, and the identity if it got one, except after a purge (below). `ACL.WhoAmI` and `Variables.Read`, made for a task, carry the task's identity in both runs.
- **Jobs run and report.** A `raw_exec` batch job ended `complete`. A service with a Nomad service and a template that reads a variable, and one with a second task identity, went to `running`. The real server signed the identities of the tasks in both runs: only the node's was withheld.
- **A purged node.** The node was purged on the server while its client ran.
  - The next heartbeat gets the error `node not found` if it carries the identity, and `Permission denied` if it carries the secret.
  - After either the client registers again at once, with the secret as `AuthToken`. The reference refuses that with `Permission denied`. The client tries again later with an empty `AuthToken`, and that succeeds. The node has the same ID and is `ready`. The delay varied: 9 s and 16 s with nil, 30 s in the control; in later runs 8 s and 9 s with nil, and 2 s, 11 s and 12 s in the control. Eight runs do not show what it depends on.
  - Between the two registrations `Node.UpdateAlloc` carries the secret, in the control too, and is refused each time with `Permission denied` (four times in the control, once or twice in later ones).
  - A `Node.GetClientAllocs` that was open at the purge ends without an error and without allocations. The next one gets `Permission denied` with the secret. With the identity it gets no error: it waited until the node was registered again (30 s, in a later run 2 s), and then returned the allocations.
- **What breaks without an identity.** After the second registration, the client without an identity sends an empty `AuthToken` with `Alloc.SignIdentities`, `ServiceRegistration.Upsert` and `ServiceRegistration.DeleteByID`; its `Node.*` calls and `Alloc.GetAllocs` still carry the secret. The reference refuses the first two with `Permission denied`, so an allocation with a Nomad service or a second task identity fails in its setup, new jobs too, while a plain batch job still completes. A restart of the client ends it: these calls carry the secret again. In the control all of them run.
  - *Observed:* in every run the client logs `re-registering node` and in the same millisecond `setting node identity token`, before any answer to the new registration. In the control a second `setting node identity token` comes with the registration that succeeds. With nil it never comes, and the token of these calls stays empty. In two later controls a `ServiceRegistration.DeleteByID` was sent between the two, with an empty token.
  - *Interpretation, not tested:* the client drops its token when it decides to register again, and only a new identity fills it. Then any answer that makes a client register again probably does the same, not only the one after a purge. A heartbeat refused for an identity that ran out leads to the same two lines in the log (`away`, "How identities are renewed and signed"); there the first registration succeeds, with the secret as its token, and no call with an empty token was seen after it. The registration that a client sends because its node changed is another case: it logged no such line in any run, and the token stayed as it was.

In these runs, of 6 to 8 minutes each with one server and ACLs off, a client that got no node identity stayed `ready`, and its allocations ran until its node was purged. The server did sign: the proxy took the node's identity out, and the identities of the tasks came through.

How an identity is renewed is in the next section.

**Not tested:** ACLs on; several servers without an identity; an empty string instead of nil; a server that cannot sign the identities of tasks either. (ronin was one until 2027-01-01: clients ran their jobs there, none of which named an identity of its own.)

### How identities are renewed and signed

`devenv/scripts/identity-interop.sh` ran a 2.0.7 server, a 2.0.7 client behind a proxy and made-up nodes that call the server, in eight runs, each made twice; two of them, `cases` and `lists`, have a section of their own above. ACLs and TLS off, one server. The facts are in `fixtures/wire/rpc/nomad-2.0.7/identity.json`, by run; `differs_the_second_time` there names each value in which the two times differ.

**The identity of a node** is a JWT, `alg` `RS256`, with a `kid`. Its claims: `aud` `nomadproject.io`, `iat`, `nbf` the same as `iat`, `exp`, `jti`, `sub` `node:<region>:<pool>:<node ID>:default`, `nomad_node_id`, `nomad_node_pool`, `nomad_node_datacenter`. `exp` is `iat` and the `NodeIdentityTTL` of the node's pool, 24 h by default. A new one has the same claims with another `jti` and new times.

**When the server signs one.** It is always the answer to a `Node.Register` or a `Node.UpdateStatus` that brings it, in `SignedIdentity`; else that field is nil. No answer has a field that asks the client to renew.

| The call | `SignedIdentity` | Seen in |
|---|---|---|
| `Node.Register` with an empty `AuthToken`: a new node, and a known one whose client has started again | a new one, but none for a node without `nomad.version` | each run; `client-interop.sh` for the restart; `register-no-version` in `rpc-errors.json` |
| `Node.Register` or `Node.UpdateStatus` with the `SecretID` of a node that the server knows as `AuthToken` (for a purged one see above) | a new one each time | `route` `beat-with-the-secret`, `register-again-with-the-secret`; `away`, by the client |
| the same with an identity that has more than a third of its time left | nil | `route` `beat`, `register-again`; `index` `register-young` |
| `Node.UpdateStatus` with an identity that has less than a third of its time left | a new one, unasked | `short-ttl`, a TTL of 60 s from 40 s on, one of 120 s from 80 s on, to 3 s |
| `Node.Register` with an identity that has less than a third of its time left | a new one | `index` `register-aged`, a TTL of 60 s, 43 s or more after it was signed |
| `Node.UpdateStatus` with an identity and `ForceIdentityRenewal` | a new one | `route` `force` |

- **Nothing is written** by a heartbeat that renews: `Index` and `NodeModifyIndex` are 0, as in any without a change. (A `Node.Register` is written each time, with an identity or without.) But if the key that signs is another one than before, the node is written: its `IdentitySigningKeyID` in the HTTP API becomes the ID of the new key, and the `Index` and `NodeModifyIndex` of the answer are its new `ModifyIndex` (`rotate`, `now` and `full`).
- **The client** used the new identity in every call that it sent after the answer; these were `Node.UpdateStatus` and `Node.GetClientAllocs`. It does not register again. Its `IdentitySigningKeyID` in `Node.UpdateStatus` was empty in every heartbeat.

**Told to renew** (`route`): `POST /v1/client/identity/renew?node_id=<ID>` at the server answers `{}` (`GET` is `405`, `Invalid method`). The server calls `NodeIdentity.Renew` at the client, on a stream that it opens, with `NodeID`; the answer is an empty map. The client's next heartbeat has `ForceIdentityRenewal` true. It is sent when the time of the last `HeartbeatTTL` is over, not before; the one after it has the field false again. `GET /v1/client/identity?node_id=<ID>` then has the claims of the new identity.

**A short TTL** (`short-ttl`): the HTTP API takes any `NodeIdentityTTL` for a pool that was tried, also 1 ns and -1 ns, and keeps it; 0 becomes 24 h. None was refused, so no least value was found. The runs used 60 s, longer than the 20 s that a client may wait between two heartbeats. The client got a new identity with its first heartbeat after 40 s, three times in each run, and stayed registered.

**A new key** (`rotate`):

- `nomad operator root keyring rotate` without another flag is refused by the command itself, exit code 1: `One of "-now" or "-prepublish" must be used.` and an explanation. Nothing changes.
- With `-now`, and with `-now -full`, there is a new `active` key, and the old one is `inactive`. The two differ in nothing that was looked at here; there were no variables.
- **No node renewed because of it** in the minute or so that it was watched after each rotation. The client's heartbeats, at least three each time, had the old identity and brought no new one; nor did those of the made-up node. A renewal that is asked for is signed by the new key.
- **The identities of tasks** are signed by the new key from the next `Alloc.SignIdentities` on.

**How long the old identity is taken.** A made-up node went on with its first identity after it had got a second one, for `Node.UpdateStatus` and, with an empty `SecretID`, for `Node.GetClientAllocs`. The read was tried once in each case, right after the renewal; the heartbeat in `rotate` over the whole run, about every 4 s:

- After a renewal both are taken, while the first one has not run out.
- After a rotation too, after two of them as well: the first key is `inactive` then, and still checks.
- An identity with a TTL of 60 s is `Permission denied` for both when it was signed 135 s ago or earlier. When exactly it ends is not in the file.
- The node's `SecretID` is taken in each of these cases, and brings a new identity with each heartbeat. It must be the `AuthToken`: `Node.GetClientAllocs` with the right `SecretID` and an empty `AuthToken` is `Permission denied` (`index`, `read-with-the-secret-id-alone`).

**A client whose identity ran out** (`away`): the client is in a pool with a TTL of 60 s, and has two jobs whose tasks each have an identity `extra` with a `ttl` of 60 s. Its proxy is paused for 200 s, so that nothing reaches the server and nothing breaks at once. The two times gave the same facts. One job, `kept`, has a `disconnect` block with a `lost_after` of 1 h and no replacement; the other one, `plain`, has none. By the end of the pause the node was `disconnected`, the allocation of `kept` `unknown`, and that of `plain` `lost` and to be stopped.

- **The calls that it sends with the identity that ran out are `Permission denied`:** `Node.UpdateStatus`, `Node.GetClientAllocs` and `Alloc.SignIdentities`.
- **It registers again by itself.** Once it gets the refusal of a heartbeat it sends `Node.Register` with the node's `SecretID` as `AuthToken`. That is taken at the first try, and the answer has a new identity. The refusal of the other calls did not bring this about: by the client's log it got those at once the second time, and that of a heartbeat 15 s later. (The proxy's record has three refused heartbeats at once too, on connections that the client had given up.) The next `Node.GetClientAllocs` and `Alloc.GetAllocs` still carry the secret, and are taken; all calls after them carry the new identity, or a later one. Renewals go on as before. The order and the times in this item and the next are from the proxy's record of the calls; the file has only which calls there were.
- **Its next update** was sent after the heartbeat that follows the registration, and was taken. In an earlier run, whose facts are not in the file, it came while that heartbeat was not answered yet, and was refused: `node <ID> is not allowed to update allocs while in status disconnected`. So the registration alone did not end that status. The client sent the update again 8 s later, and it was taken.
- **Its allocations:** `kept` is `running` again, with the same allocation. `plain` is stopped and `complete`, and a new allocation of it runs on the node, the only one that the job may use.
- **The identities of its tasks:** a refused `Alloc.SignIdentities` is sent again later, for `kept` 23 s after the refusal both times (27 s in the earlier run); the client's log names that time together with the error. It was signed then, and so were the later ones.

**ronin** refuses a run-out identity with exactly `Permission denied`, once 60 s more are over (its own rule, since clocks differ), takes the secret as `AuthToken` of a `Node.Register` and signs an identity for it, and refuses updates of a `disconnected` node.

**`Alloc.SignIdentities`** (`sign`): how a client gets the identities of its tasks other than `default`. That one comes with the allocation, in the `SignedIdentities` of each allocation in the answer to `Alloc.GetAllocs`, by the name of the task. It has no `exp`.

- **The request** has `Identities`, a list with one entry for each identity of the allocation: `AllocID`, `WorkloadIdentifier` (the task), `WorkloadType` 0, `IdentityName`, `InterpolatedWorkloadIdentifier` empty. `AuthToken` is the node's identity, `AllowStale` true, `MinQueryIndex` one below the `CreateIndex` of the allocation, `MaxQueryTime` 0.
- **The answer** has `SignedIdentities`: each entry of the request with `JWT` and `Expiration`, the time of `exp`, or the zero time if the identity has no `ttl`; `Rejections`, nil if there is none; and `Index`.
- **`Index`, and when it answers** (`index`: two allocations of a made-up node, asked after each of five writes). What counts is the highest `CreateIndex` of the allocations that the request names and that exist. Their `ModifyIndex` and `AllocModifyIndex` do not count: neither a client status nor a change of the job that keeps the allocation moves `Index`.
  - *It is above `MinQueryIndex`,* or there is no `MinQueryIndex`: the answer comes at once, and that `CreateIndex` is its `Index`. It holds for the whole request: an allocation whose own `CreateIndex` is not above `MinQueryIndex` is signed too if another one in the list is.
  - *It is not, or none of them exists:* every entry is a rejection, `allocation not found`, also one whose allocation exists. `Index` is the highest `ModifyIndex` of all allocations, also when the last one written is on another node (`cases`, `sign-unknown`). It is not that of the latest write of another kind. The answer comes at once if that is above `MinQueryIndex`, else after `MaxQueryTime` (3 s here) and up to a sixteenth more. What ends such a wait before its time is in "What a node asks and reports about its own allocations".
  - The client's answers had the `CreateIndex` of its allocation each time, also after its own updates, after its job was changed in place, and after another node's allocation was written.
- **The claims:** `aud`, `iat`, `nbf`, `jti`, `exp` only with a `ttl`, `sub` `<region>:<namespace>:<job>:<group>:<task>:<name>`, `nomad_allocation_id`, `nomad_job_id`, `nomad_namespace`, `nomad_task`. The key is the one that signs the nodes' identities. One audience is a string, not a list; several were not recorded.
- **Renewal** is the client's: it asks once for all identities of the allocation, of all its tasks. Then it asks for all that have a `ttl`, together, each time when about half of the shortest `ttl` is over: 31 s to 33 s apart with 60 s, although another one had 120 s (`sign`, `rotate`), and 61 s to 65 s apart with 120 s alone (`index`; 60 s to 62 s in a later run).

| Case, by the made-up node for its own allocation | Answer |
|---|---|
| `sign`, `sign-with-the-secret`: the identity `extra` of the task `t`, with the node's identity or its `SecretID` | signed |
| `sign-without-ttl` | signed, `Expiration` zero |
| `sign-unknown-allocation`: an ID that no allocation has | no error; a rejection, `allocation not found` |
| `sign-unknown-task` | no error; `task not found` |
| `sign-unknown-name`, `sign-default`: a name that the task does not have, and `default` | no error; `identity not found` |
| `sign-one-right-one-wrong` | no error; the right one is signed, the other one a rejection |
| `sign-none`: an empty list | `no identities requested` |
| `sign-token-wrong` (a secret that no node has), `sign-token-altered` (the identity with another signature), `sign-token-empty` | `Permission denied` |

A rejection has the fields of the entry and `Reason`.

**ronin beside it** (what its tests show; it was not run here). It does as the tables above say, with the rules in "The identities that ronin signs". Two things are not there yet:

| What | ronin | Proposal |
|---|---|---|
| `/v1/client/identity` and `/v1/client/identity/renew` | not served | M4, with the other calls from a server to a client. A heartbeat with `ForceIdentityRenewal` is answered with a new identity already |
| `operator root keyring rotate` | no keyring: one key for the group, which no command replaces | later, with the variables of Phase 3 |

**Not recorded:** `-prepublish`; a key that is removed while identities signed by it are in use; a pool whose TTL is shorter than the time between two heartbeats; ACLs on; more than one server; several audiences; which `MinQueryIndex` a client sends that has been restarted.

### A client with ronin as its server

`devenv/scripts/client-interop.sh ronin ronin-3 ronin-2 ronin-3-2` runs a 2.0.7 client against ronin: `ronin` has one server behind the recording proxy, `ronin-3` three servers without it. ACLs and TLS are off, all tasks are `raw_exec`. Each run is made twice, the second time as `-2`, all with one build of ronin, and fails if one of the checks below does. The facts are in `fixtures/wire/rpc/nomad-2.0.7/client-on-ronin.json`, by run; `differs_the_second_time` names each value in which the two times differ. The calls and the client's warnings in it are those of the first client. All of this was seen with ronin. What a 2.0.7 server does is in the sections above, and is named here where it is compared.

- **It gets and stays `ready`**, for 5 minutes with one server: 2 without an allocation, 3 while one runs. It registers twice, the second time some seconds after the first, as with a 2.0.7 server.
- **It runs jobs.** Each job below has one task and names no identity of its own. The runs in the file are from before ronin signed identities (2027-01-01); what changed with them is under the table:

| Job | What the client reported | At ronin |
|---|---|---|
| `ends`: a batch job that ends by itself | `complete`; the last event is `Terminated` with exit code 0 | the job is `dead` |
| `serves`: a service with an `update` block | `running`, then healthy | the deployment is `successful`. After a stop of the job the allocation has the `DesiredStatus` `stop` and becomes `complete`, and the job is `dead` |
| `fails`: a batch job that fails the first time, with one reschedule after 5 s | `failed`, then `complete` for the replacement, on the same node | an evaluation `alloc-failure`, and the one that it makes places the replacement |
| `first` and `second`: batch jobs that each need more than half of the node | `complete`, one after the other | `second` waits with a `blocked` evaluation, and is placed when `first` has ended. The node is not written meanwhile |

- **It takes the identities that ronin signs** (seen 2027-01-01, in runs that are not in the file: the two above, and one with a node pool whose `NodeIdentityTTL` is 60 s).
  - *The node's.* The first `Node.Register` has an empty token and gets an identity, which has the further claim `ronin_node_secret`. Every later call of the client carries the identity, and none was refused. With three servers, where no proxy looks, its log has no refusal either, over both changes of the leader.
  - *Renewed.* With 60 s, a heartbeat got a new identity 50, 46 and 48 s after the one before; the client used it from its next call on.
  - *The tasks'.* Each allocation fetched had a signed identity for its task. A second identity of a task, with a TTL of 60 s, was signed with `Alloc.SignIdentities` at the start and again each 32 s.
  - *After a purge* it went as recorded: the heartbeat is `node not found`, `Node.Register` and the calls after it have the secret and are `Permission denied`, and the next `Node.Register`, 29 s later, has an empty token and is taken. The task ran again at the end.
- **With a running allocation it makes about 4 calls a minute**, nearly all heartbeats, as without one once it has registered. Most calls in one second were 11, while jobs came and went. A debug build of ronin took about 1 % of a core in both cases.
- **Stopped, it is `down`** 13 to 28 s later in the runs made; the limit is 30 s, the longest TTL and the grace. Started again it is `ready` with the same ID.
- **A drain** with a deadline of 1 h, of a node with a service and a batch job, while there is a second client:
  - The service is stopped on the node and placed on the other one. The replacement was still `pending` when the run ended: ronin does not serve yet what its client asks for first, `Alloc.GetAlloc` (to change in M3).
  - The batch job runs on, and so the drain stays under way. It outlives a restart of the client, which starts the task again in the same allocation.
  - Once the batch job has ended the drain is `complete`, and the node stays `ineligible`.
  - *With no other node* for the service, ronin did not stop it, and the drain went on: it had not ended after about 60 s with a deadline of 1 h, nor after 45 s with one of 5 s. Seen once each, in runs that are not in the file.
  - *The reference* stops such an allocation on its only node (to change in M3). A healthy one went to `stop` and `complete` without the deadline having been reached: the deadline was 5 s, and the event `Node drain complete` has no `Details` (`fixtures/cli/recorded/cli-nodes.json`, `drain-monitor-alloc`; also in `cli.md`, "The drain monitor"). One whose health was not known was stopped too, and there the event has `deadline_reached` `true` (`fixtures/api/recorded/node_drain.json`, `drained`).
- **Another leader.** With three servers the node stays `ready` when the leader is killed, and when the next one is stopped in order. A service runs on meanwhile: the same allocation, and its task is not started again. It can be stopped at the last leader. The client takes the servers from the answers to its heartbeats. Its log names a call that failed at a server that went away, not the same one each time.
- **Not served yet:** `Alloc.GetAlloc`, `ServiceRegistration.*`, `Variables.Read` and `ACL.WhoAmI`; the answer is `unknown method <name>`. So jobs with a Nomad service or with a template that reads a variable were not run.
- **The counts of a deployment** (`PlacedAllocs`, `HealthyAllocs`, `UnhealthyAllocs`) stay 0 at ronin, also when it is `successful`; the reference counts them (`fixtures/api/recorded/deployments.json`; to change in M3).
- **A client with an allocation it cannot fetch does not rest.** That was seen in six earlier runs, when ronin did not serve `Alloc.GetAllocs`: 72 to 370 rounds of three calls a minute, up to 81 calls in one second. It is gone since ronin serves it.

## 5. Open items

- TLS upgrade preamble and mTLS (WIRE-006): recorded at the start of M9.
- Streaming RPC framing (logs, exec, event stream) and server-to-server forwarding: M4.
- Per-method request/response schemas, in the fixture format of `fixtures/api`.
- Field-level types: `docs/protocol/schema/` (base from MPL v1.6.5, overlay for 2.0.7).

**What the recordings of §4 and of `scheduler.md` ("When an allocation ends or its node is away") left open.** M3 to M9 are the milestones of Phase 2. "Recording" means that a further run can settle it; "older source" that no run is likely to, and that a separate agent in the protocol role could look it up in the MPL source up to v1.6.5 (`docs/spec/02-clean-room.md`), if the question is older than 2.0.

| Open | Needed by | How to settle it |
|---|---|---|
| What makes a registration of a `down` node `ready` in one case and leave it `down` in the other | M3 | recording, with a made-up node: registration and heartbeat in both orders |
| Identities with more than one server: which one signs, and whether a follower takes and renews them | M3 | recording, as `servers-interop.sh` |
| An empty string as `SignedIdentity` instead of nil | M3 | recording; the proxy needs a mode |
| Which `MinQueryIndex` a restarted client sends with `Alloc.SignIdentities`, when its allocation was changed in place | M3 | recording |
| `Node.UpdateStatus` with another region or an odd status; `Node.Register` with the pool `all` or an ID in upper case | M3 | recording, as `rpc-errors.sh` |
| `Node.Register` with a request over the budget of memory, with a node that has no JSON form, and with 100 000 nodes there already | not needed: limits of ronin | - |
| `Node.GetClientAllocs` with one right token and one wrong one | M3 | recording, as `rpc-errors.sh` |
| How long `Alloc.SignIdentities` and `Alloc.GetAllocs` wait with a `MaxQueryTime` of 0, beyond the 20 s seen; whether the first is answered when the allocation that it names is made meanwhile | M3; until then ronin waits as for `Node.GetClientAllocs`, and a new allocation ends it | recording, with a call of more than 5 minutes, and with a server that is behind |
| Which `system` and `sysbatch` jobs are evaluated when a node becomes `ready` or gets another class; a `system` job of another pool, or whose constraints refuse the node, when it is made eligible | M3 | recording, over HTTP with made-up nodes |
| A drain that is cancelled while it is under way; what decides between 0 and `Index` plus one as `EvalCreateIndex` without evaluations (`http-api.md`) | M3 | recording, over HTTP |
| An `unknown` allocation whose deployment ends: does a replacement come then | M3 | recording |
| A service without a running deployment that fails: which evaluation reschedules it | M3 | recording |
| Whether the events of a `RescheduleTracker` add up; a `LastReschedule` other than `ok` | M3 | recording, with two attempts |
| The `DesiredDescription` for a node that no longer fits, a preemption, `alloc stop` and a canary that is cancelled | M3 | recording, over HTTP |
| `batch` and `system` jobs on a node that is away, canaries, `max_client_disconnect`, `stop_on_client_after`, a drain that finds no place for more than one allocation or for a `batch` job (for one service it is recorded: §4, "A client with ronin as its server") | M3; the client's side M6 | recording |
| Why `reconnect` ends as `failed`, with a `max-plan-attempts` after it, in some cases and not in others | M3: the end is the same, so ronin can do without | older source |
| What `best_score` compares | M3 | recording, with nodes that differ clearly; else older source |
| How a migrate token is made | M3 | older source |
| `Alloc.SignIdentities` that fails for a client with a right identity: does it try again, and when | M3 | recording, with the proxy's mode `fail` |
| Whether a client sends calls with an empty token after refusals other than the one after a purge. After a heartbeat refused for an identity that ran out none was seen (`away`), and its registration was taken at once | M3 | recording, with the proxy's mode `fail`, so that the registration is refused too |
| `-prepublish`, a removed key, several audiences | with the keyring, Phase 3 | recording |
| A TTL shorter than the time between two heartbeats | M3, if ronin takes it as the reference does | recording |
| A leader that is left alone without its majority; a server that leaves in order or is removed; a heartbeat in the seconds without a leader | M3 | recording, as `servers-interop.sh` |
| An `Alloc.GetAllocs` alone that gets no answer | M3 | recording; the proxy needs a mode for it |
| More than one client with three servers | M3 | recording, as `servers-interop.sh` |
| A client that calls a silent or refused address; how long it stays with a server; what makes the difference when it turns to one that is back | M5: ronin's client does its own | recording without a proxy |
| What the delay before the second registration after a purge depends on (2 s to 30 s) | M5 | older source, or more runs |
| Limits of the reference above the sizes tried | not needed: ronin has its own | - |
| A second region | Phase 4, federation | recording |
| ACLs on | Phase 3 | recording |

**Still provisional in §4,** since no recording answers it: the refusals of `Node.Register` that are not under "What a server refuses", and those of `Node.UpdateStatus` but for `Permission denied`; the limits of `Node.UpdateAlloc` and the type of its event; the rows of "Evaluations when a node changes" that say so, and the limit of two evaluations; and what is ronin's own and has nothing beside it at the reference: the entry of a leader that loses its majority, a node that a follower lacks, the question to the leader, a cluster that was built anew, the texts of a question to a leader that goes away, and what bounds waiting calls.
