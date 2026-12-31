#!/usr/bin/env bash
# What a 2.0.7 client and three 2.0.7 servers do when servers stop, are killed,
# have no leader and return, in nine runs. The client reaches each server only
# through that server's recording proxy (spikes/codec-msgpack), and is told of
# one. Runs on the host: it starts containers, isolated by
# spikes/codec-msgpack/capture/isolated.sh.
#   stop-leader, kill-leader          the leader, which is not the client's server
#   stop-own, kill-own                the client's server, a follower
#   stop-own-leader, kill-own-leader  the client's server, which leads
#   no-leader     the leader and the third server are killed for 60 s; the
#                 client's server is left, and made-up nodes call it too
#   follower      no client: made-up nodes call a follower, also with an index
#                 above its state, and when it is behind
#   grace         no client: how long a made-up node that has gone silent stays
#                 `ready`, with the same leader and after an election
# In each run a made-up node beats at each server all the time, and the HTTP
# API of each is asked for its members, Raft peers, leader and nodes.
#   devenv/scripts/servers-interop.sh [<run>[-2]] ...
# Without a name it makes each run twice; `-2` is the second time. Raw output in
# target/servers-interop/<run>/, with tokens; an older one is kept beside it.
# Once all are there it writes fixtures/wire/rpc/nomad-2.0.7/three-servers.json.
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
cd "$ROOT"
RAW=''
# shellcheck source=spikes/codec-msgpack/capture/isolated.sh
. "$ROOT/spikes/codec-msgpack/capture/isolated.sh"
# At least three times what was seen of any state.
WAIT=480
trap 'logs; cleanup' EXIT

caller() { podman exec -i codec-caller "$@"; }
# The server that is asked, one that runs; servers are 0, 1 and 2.
AT=0
api() { # path, curl flags...
  local path=$1
  shift
  caller curl -sS -f -m 10 "$@" "http://10.89.77.1$AT:4646/v1/$path"
}
holds() { api "$1" | caller jq -e "$2"; } # path, jq filter
# A line `<ms> <what>` by the clock that the proxies have too.
at() { echo "$(caller date +%s%3N) $*" | tee -a "$RAW/marks.txt"; }
marked() { sed -n "s/^\([0-9]*\) $1\$/\1/p" "$RAW/marks.txt"; }
logs() {
  local name
  save_logs
  # With the time of each line: the connections that found no server.
  for name in "${PROXIES[@]}"; do
    ! podman container exists "$name" || podman logs -t "$name" >"$RAW/${name#codec-}.log" 2>&1 || true
  done
}

# In codec-caller, for server $1: what its HTTP API says, about twice a second.
# shellcheck disable=SC2016 # the other bash expands these
WATCH='get() { curl -sf -m 2 "http://10.89.77.1$0:4646/v1/$1" || echo null; }
while sleep 0.4; do
  jq -nc --argjson members "$(get agent/members)" --argjson leader "$(get "status/leader?stale")" \
    --argjson raft "$(get "operator/raft/configuration?stale")" --argjson nodes "$(get "nodes?stale")" --argjson ms "$(date +%s%3N)" \
    "{ms: \$ms, leader: \$leader, members: (\$members.Members // [] | map({key: .Addr, value: .Status}) | from_entries),
      raft: (\$raft.Servers // [] | map(.Address)), nodes: (\$nodes // [] | map({key: .Name, value: .Status}) | from_entries)}"
done'
# The same for a heartbeat of the made-up node-1.
# shellcheck disable=SC2016
BEAT='while sleep 0.4; do
  ms=$(date +%s%3N)
  /cache/target/debug/xtask --root / fixtures rpc-call --addr "10.89.77.1$0:4647" --calls /out/beat.calls.jsonl --limit 30 |
    jq -c --argjson ms "$ms" ". + {at: \$ms}"
done'
# calls <step> <what is there> [server]: makes the calls of rpc-errors-calls.jq
# at the server; the answers go to <step>.jsonl.
calls() {
  caller jq -nc --arg step "${1%%.*}" --argjson on "$2" -f /scripts/rpc-errors-calls.jq >"$RAW/$1.calls.jsonl"
  caller /cache/target/debug/xtask --root / fixtures rpc-call --addr "10.89.77.1${3:-$AT}:4647" \
    --calls "/out/$1.calls.jsonl" --limit 30 >"$RAW/$1.jsonl"
  ! grep '"error":"no answer: ' "$RAW/$1.jsonl" >&2
}

leader() { # the number of the server that leads, as the one asked sees it
  local got
  got=$(api status/leader)
  [[ $got =~ ^\"10\.89\.77\.1([012]):4647\"$ ]] && echo "${BASH_REMATCH[1]}"
}
leads() { [ "$(leader)" = "$1" ]; }
another_leads() { local got; got=$(leader) && [ "$got" != "$1" ]; }
# The client's heartbeats, each with its server and what became of it.
beats() {
  # shellcheck disable=SC2016 # jq expands these
  caller jq -nc '[inputs | select(.header.ServiceMethod == "Node.UpdateStatus") | . + {server: (input_filename | .[-13:-12] | tonumber)}]
    | (map(select(.dir == "s2c")) | INDEX("\(.server)/\(.conn)/\(.header.Seq)")) as $answers
    | map(select(.dir == "c2s") | $answers["\(.server)/\(.conn)/\(.header.Seq)"] as $a
      | {ms, server, answered: $a.ms, error: $a.header.Error, servers: ($a.body.Servers // [] | length)}) | sort_by(.ms)[]' \
    /out/conns-{0,1,2}/calls.jsonl
}
own() { beats | caller jq -se 'map(select(.error == "")) | .[-1].server'; }
# taken <number> <since> [servers]: so many heartbeats of the client were taken
# since then, whose answers name so many servers.
taken() {
  # shellcheck disable=SC2016 # jq expands these
  beats | caller jq -se --argjson n "$1" --argjson since "$2" --argjson servers "${3:-null}" \
    '[.[] | select(.answered != null and .ms > $since and .error == "" and ($servers == null or .servers == $servers))] | length >= $n'
}
alive() { holds agent/members "[.Members[] | select(.Status == \"alive\")] | length == $1"; }
node_is() { holds 'nodes?stale' ".[] | select(.Name == \"$1\") | .Status == \"$2\""; }
job() { # name of the node that gets its one allocation
  # shellcheck disable=SC2016 # jq expands $name, and the server the other one
  caller jq -nc --arg name "$1" '{Job: {ID: "on-\($name)", Name: "on-\($name)", Type: "batch", Datacenters: ["dc1"],
    Constraints: [{LTarget: "${node.unique.name}", Operand: "=", RTarget: $name}],
    TaskGroups: [{Name: "g", Count: 1, Tasks: [{Name: "t", Driver: "raw_exec",
      Config: {command: "/bin/sleep", args: ["3600"]}, Resources: {CPU: 50, MemoryMB: 32}}]}]}}' |
    api jobs -X PUT -d @- >/dev/null
}

# Three servers with a proxy each, and the caller; in a run with a client also that.
up() {
  local n
  "$ROOT/dev" cargo build -q --locked -p xtask
  isolated_prepare
  servers_up
  for n in 0 1 2; do
    proxy_up "${PROXIES[$n]}" "10.89.77.2$n" "10.89.77.1$n:4647" "$RAW/conns-$n" \
      as=10.89.77.10:4647=10.89.77.20:4647,10.89.77.11:4647=10.89.77.21:4647,10.89.77.12:4647=10.89.77.22:4647
  done
  # No agent: it makes the calls and asks the HTTP API.
  podman run -d --name codec-caller "${ISOLATED[@]}" -v ronin-target:/cache/target:ro -v "$RAW:/out:Z" \
    -v "$ROOT/devenv/scripts:/scripts:ro,z" --entrypoint sleep "$DEV_IMAGE" 3600 >/dev/null
  wait_for "a leader" leader
  wait_for "three voters" holds operator/raft/configuration '[.Servers[] | select(.Voter)] | length == 3'
  calls nodes null
  caller jq -nc --arg step beats --argjson on null -f /scripts/rpc-errors-calls.jq | head -1 >"$RAW/beat.calls.jsonl"
  for n in 0 1 2; do
    caller bash -c "$WATCH" "$n" </dev/null >"$RAW/watch-$n.jsonl" 2>/dev/null &
    caller bash -c "$BEAT" "$n" </dev/null >"$RAW/beats-$n.jsonl" 2>/dev/null &
  done
}
# with_client <follower|leader>: the client, whose server is that.
with_client() {
  client_up codec-client 10.89.77.30 /capture/client.hcl -log-level=DEBUG -node=client-1
  wait_for "client-1 ready" node_is client-1 ready
  job client-1
  wait_for "the job running" holds job/on-client-1/allocations '.[0].ClientStatus == "running"'
  wait_for "the client's server" own
  wait_for "the client's server a $1" placed "$1"
  at before
  wait_for "a heartbeat before" taken 2 "$(marked before)" 3
  placed "$1" || { echo "the client's server is no $1 any more" >&2; exit 1; }
  OWN=$(own) LEADER=$(leader)
  THIRD=$((3 - OWN - LEADER))
  # With the same server twice there are two others, told apart by the election.
  [ "$OWN" != "$LEADER" ] || THIRD=
}
# The client's server is what it should be, or is made it.
placed() {
  local own led to
  own=$(own) led=$(leader)
  case $1 in
    follower) [ "$own" = "$led" ] || return 0; to=$(((own + 1) % 3)) ;;
    leader) [ "$own" != "$led" ] || return 0; to=$own ;;
  esac
  api "operator/raft/transfer-leadership?address=10.89.77.1$to:4647" -X PUT >&2
  return 1
}
roles() { # <server> <role> pairs
  # shellcheck disable=SC2016 # jq expands these
  caller jq -nc '$ARGS.positional | [_nwise(2)] | map({key: "10.89.77.1\(.[0]):4647", value: .[1]}) | from_entries' \
    --args "$@" >"$RAW/roles.json"
}
# The client went past the proxies: a server has a connection with it, or it was
# told of a server's own address.
past_the_proxies() {
  local n
  for n in 0 1 2; do
    # Its address as /proc writes it, in IPv6 or not.
    ! podman exec "${SERVERS[$n]}" cat /proc/net/tcp /proc/net/tcp6 2>/dev/null | grep -q '1E4D590A:' ||
      { echo "FAULT: the client is connected to ${SERVERS[$n]}" >&2; exit 1; }
  done
  ! grep -aqE '10\.89\.77\.1[012]:4647' "$RAW"/conns-?/*.s2c ||
    { echo "FAULT: the client was told of a server's own address" >&2; exit 1; }
  ! podman logs codec-client 2>&1 | grep -E '10\.89\.77\.1[012]:4647' >&2 ||
    { echo "FAULT: the client knows a server's own address" >&2; exit 1; }
}

# goes <stop|kill> <own|leader> <follower|leader>
goes() {
  local gone
  up
  with_client "$3"
  gone=$OWN
  [ "$2" = own ] || gone=$LEADER
  AT=$(((gone + 1) % 3))
  past_the_proxies
  at gone
  podman "$1" "${SERVERS[$gone]}" >/dev/null
  at ended
  [ "$gone" != "$LEADER" ] || wait_for "another leader" another_leads "$gone"
  wait_for "two servers alive" alive 2
  wait_for "three heartbeats that name two servers" taken 3 "$(marked gone)" 2
  if [ -z "$THIRD" ]; then
    NEXT=$(leader)
    roles "$OWN" "the client's server (the leader)" "$NEXT" "the next leader" "$((3 - OWN - NEXT))" "the third"
  else
    roles "$OWN" "the client's server" "$LEADER" "the leader" "$THIRD" "the third"
  fi
  past_the_proxies
  at back
  podman start "${SERVERS[$gone]}" >/dev/null
  wait_for "three servers alive" alive 3
  wait_for "three heartbeats that name three servers" taken 3 "$(marked back)" 3
  the_end
}
the_end() {
  past_the_proxies
  api nodes | caller jq -r '.[] | select(.Name == "client-1") | .ID' >"$RAW/client-id"
  api "node/$(cat "$RAW/client-id")" >"$RAW/node.json"
  api job/on-client-1/allocations >"$RAW/allocations.json"
  at end
}
run_stop_leader() { goes stop leader follower; }
run_kill_leader() { goes kill leader follower; }
run_stop_own() { goes stop own follower; }
run_kill_own() { goes kill own follower; }
run_stop_own_leader() { goes stop own leader; }
run_kill_own_leader() { goes kill own leader; }

# What the calls of the made-up node need: its allocation, and an index.
made_up() {
  wait_for "node-1 ready" node_is node-1 ready
  job node-1
  wait_for "an allocation on node-1" given
}
given() {
  ON=$(api allocations | caller jq -c '{a: (.[] | select(.JobID == "on-node-1") | .ID), index: (map(.ModifyIndex) | max)}')
  # `podman exec` has lost its input once.
  [ -n "$ON" ]
}
# all_calls <server>: each call of a node there; the waits are from the index
# that the writes left.
all_calls() {
  calls writes "$ON" "$1"
  # shellcheck disable=SC2016 # jq expands $on
  ON=$(caller jq -sc --argjson on "$ON" '$on + {index: ([$on.index, .[].answer.Index // 0] | max)}' /out/writes.jsonl)
  calls reads-both "$ON" "$1"
}
run_no_leader() {
  local ON
  up
  with_client follower
  made_up
  roles "$OWN" "the client's server" "$LEADER" "the leader" "$THIRD" "the third"
  AT=$OWN
  past_the_proxies
  at gone
  # Stopped one after the other, a second leader is elected in between.
  podman kill "${SERVERS[$LEADER]}" "${SERVERS[$THIRD]}" >/dev/null
  at ended
  wait_for "no leader" holds 'status/leader?stale' '. == ""'
  at without
  all_calls "$OWN"
  # The 60 s of the plan; the calls above are over by then.
  wait_for "60 s without a leader" past 60000
  past_the_proxies
  at back
  podman start "${SERVERS[$LEADER]}" "${SERVERS[$THIRD]}" >/dev/null
  wait_for "a leader again" leader
  wait_for "three servers alive" alive 3
  wait_for "three heartbeats that name three servers" taken 3 "$(marked back)" 3
  wait_for "client-1 ready" node_is client-1 ready
  the_end
}
past() { [ $(($(caller date +%s%3N) - $(marked gone))) -ge "$1" ]; }

run_follower() {
  local ON LEADER asked try
  up
  made_up
  LEADER=$(leader)
  asked=$(((LEADER + 1) % 3))
  AT=$LEADER
  roles "$asked" "the follower" "$LEADER" "the leader" "$((3 - asked - LEADER))" "the third"
  at before
  all_calls "$asked"
  # Behind: it stands still while the leader writes, and is asked before it goes on.
  for try in 1 2; do
    at "pause $try"
    podman pause "${SERVERS[$asked]}" >/dev/null
    calls "write.$try" "$ON"
    # shellcheck disable=SC2016 # jq expands $on
    ON=$(caller jq -c --argjson on "$ON" '$on + {index: .answer.Index}' "/out/write.$try.jsonl")
    calls "behind.$try" "$ON" "$asked" &
    wait_for "the calls at the follower" asking 3 "$asked"
    podman unpause "${SERVERS[$asked]}" >/dev/null
    at "unpaused $try"
    wait $!
    echo "$ON" >"$RAW/behind.$try.on.json"
  done
  at end
}
run_grace() {
  local gone
  up
  gone=$(leader)
  roles "$gone" "the leader" "$(((gone + 1) % 3))" "a follower" "$(((gone + 2) % 3))" "a follower"
  AT=$(((gone + 1) % 3))
  # It had one heartbeat, in `up`.
  wait_for "node-2 down" node_is node-2 down
  # Once more, and then the election.
  calls nodes null
  at gone
  podman stop "${SERVERS[$gone]}" >/dev/null
  at ended
  wait_for "another leader" another_leads "$gone"
  wait_for "node-2 down again" node_is node-2 down
  at end
}
# asking <number> <server>: so many connections of the caller to it are open,
# but for the loop of heartbeats, which may have one more.
asking() { [ "$(caller cat /proc/net/tcp | grep -c " $(printf '%02X' $((10 + $2)))4D590A:1227 01 ")" -gt "$1" ]; }

one_run() { # name of the run
  RAW="$ROOT/target/servers-interop/$1"
  [ ! -e "$RAW" ] || mv "$RAW" "$RAW.$(date +%s)"
  mkdir -p "$RAW"
  local run=${1%-2}
  "run_${run//-/_}"
  logs
  # Nothing is left to end in order, so none is given its 10 s.
  podman rm -f -t 0 "${CONTAINERS[@]}" >/dev/null 2>&1 || true
  cleanup
  wait
}

RUNS=(stop-leader kill-leader stop-own kill-own stop-own-leader kill-own-leader no-leader follower grace)
[ $# -gt 0 ] || set -- "${RUNS[@]}" "${RUNS[@]/%/-2}"
for name in "$@"; do
  [[ " ${RUNS[*]} " = *" ${name%-2} "* ]] || { echo "no run $name" >&2; exit 2; }
done
for name in "$@"; do one_run "$name"; done

OUT=target/servers-interop
for name in "${RUNS[@]}" "${RUNS[@]/%/-2}"; do
  grep -qs ' end$' "$OUT/$name/marks.txt" || { echo "no run $name yet, so no fixture"; exit 0; }
done
# facts <run> <directory of its raw output>
facts() {
  # shellcheck disable=SC2016 # the shell in the container expands these
  "$ROOT/dev" bash -euc 'run=$1 dir=$2
    # The single calls of the made-up node, by group and try.
    for file in "$dir"/{writes,reads-both,write.1,behind.1,write.2,behind.2,nodes}.jsonl; do
      [ -f "$file" ] || continue
      IFS=. read -r group try _ <<<"${file##*/}"
      jq -c --arg group "$group" --arg try "$try" ". + {group: \$group, try: \$try}" "$file"
    done >"$dir/got.jsonl"
    cat "$dir"/{writes,reads-both,behind.1,write.1}.calls.jsonl >"$dir/sent.jsonl" 2>/dev/null || true
    for n in 0 1 2; do
      log=$dir/proxy-$((n + 1)).log
      [ "$n" != 0 ] || log=$dir/proxy.log
      sed -n "s/.*proxy: conn [0-9]* from [0-9.:]*: .*/10.89.77.1$n:4647/p" "$log"
    done >"$dir/unreached.txt"
    touch "$dir/node.json" "$dir/allocations.json" "$dir/client.log"
    jq -n --arg run "$run" --rawfile marks "$dir/marks.txt" --slurpfile roles "$dir/roles.json" \
      --slurpfile sent "$dir/sent.jsonl" --slurpfile got "$dir/got.jsonl" --slurpfile node "$dir/node.json" \
      --slurpfile allocations "$dir/allocations.json" --rawfile unreached "$dir/unreached.txt" --rawfile log "$dir/client.log" \
      -f devenv/scripts/servers-interop.jq "$dir"/conns-?/calls.jsonl "$dir"/watch-?.jsonl "$dir"/beats-?.jsonl' facts "$1" "$2"
}
for time in '' -2; do
  for name in "${RUNS[@]}"; do facts "$name" "$OUT/$name$time"; done >"$OUT/facts$time.jsonl"
done
# shellcheck disable=SC2016 # jq expands these
"$ROOT/dev" jq -n --slurpfile first $OUT/facts.jsonl --slurpfile second $OUT/facts-2.jsonl \
  '($first | add) as $f | ($second | add) as $s
  # Each value or list with its place.
  | def leaves: [paths as $p | select($p | all(type == "string")) | getpath($p) as $v | select(($v | type) != "object" or $v == {})
      | {key: ($p | join(".")), value: $v}] | from_entries;
  ($f | leaves) as $a | ($s | leaves) as $b
  | (($a + $b) | keys | map(select($a[.] != $b[.]) | {key: ., value: {first: $a[.], second: $b[.]}}) | from_entries) as $differs
  | if ($f == $s) != ($differs == {}) then error("the two times differ, but not where") else . end
  | {reference: "Nomad 2.0.7, three servers and a client, ACLs off, no TLS", recorded_by: "devenv/scripts/servers-interop.sh",
    runs: $f, differs_the_second_time: $differs}' >$OUT/three-servers.json
to_fixtures $OUT/three-servers.json three-servers.json
