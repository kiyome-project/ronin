#!/usr/bin/env bash
# Does a Nomad 2.0.7 client live without a signed node identity? One 2.0.7
# server and one 2.0.7 client that reaches it only through the recording
# proxy (spikes/codec-msgpack), in two runs: `null-identity`, where the
# proxy sets `SignedIdentity` to nil in what the client gets, and `calls`,
# the control, where it changes nothing. Each run places raw_exec jobs and
# looks at the node every 5 s for 5 minutes; then it purges the node on the
# server while its client runs, and last restarts the client, with new jobs
# after each. Runs on the host: it starts containers, isolated by
# capture/isolated.sh.
#
# Two more runs have ronin as the server, and fail (exit status 1, a line
# `client interop: FAIL ...`) if the client does not live with it. `ronin`:
# one server behind the proxy; the client gets ready within 30 s and stays so
# for 5 minutes, also with an allocation it is told of and cannot fetch; it
# is down once stopped, ready once started, and drained after a restart if it
# was before. `ronin-3`: three servers, without the proxy; the client stays
# ready when the leader is killed, and when the next one is stopped.
#   devenv/scripts/client-interop.sh [null-identity|calls|ronin|ronin-3 ...]
# Raw output in target/client-interop/<run>/: conns/ (bytes and calls.jsonl),
# status.txt, marks.txt, the node, allocations, logs. Once both runs are there
# it writes the facts to fixtures/wire/rpc/nomad-2.0.7/null-identity.json, and
# those of the two with ronin to client-on-ronin.json beside it.
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
cd "$ROOT"
RAW=''
# shellcheck source=spikes/codec-msgpack/capture/isolated.sh
. "$ROOT/spikes/codec-msgpack/capture/isolated.sh"

mark() { echo "$(date +%s) $*" | tee -a "$RAW/marks.txt"; }
# watch_node <seconds>: a line `<time> <id> <status> <eligibility>` every 5 s.
watch_node() {
  local end=$(($(date +%s) + $1))
  while [ "$(date +%s)" -lt "$end" ]; do
    echo "$(date +%s) $(nomad node status -t '{{range .}}{{.ID}} {{.Status}} {{.SchedulingEligibility}} {{end}}' 2>&1)" >>"$RAW/status.txt"
    sleep 5
  done
}
state() { # suffix: what the server holds now
  nomad operator api /v1/nodes >"$RAW/nodes-$1.json"
  nomad operator api /v1/allocations >"$RAW/allocations-$1.json"
}

# place <suffix>: a job that runs and ends by itself, and one that runs on
# and has a second identity, which its client asks a server to sign.
place() {
  podman exec -i codec-server nomad job run -detach - >/dev/null <<JOB
job "batch$1" {
  type = "batch"
  group "g" {
    task "t" {
      driver = "raw_exec"
      config {
        command = "/bin/sh"
        args    = ["-c", "echo done; exit 0"]
      }
      resources {
        cpu    = 50
        memory = 32
      }
    }
  }
}
JOB
  sed "s/^job \"features\"/job \"features$1\"/" "$HERE/features.nomad.hcl" |
    podman exec -i codec-server nomad job run -detach - >/dev/null
}

trap 'save_logs; cleanup' EXIT

run() {
  RAW="$ROOT/target/client-interop/$1"
  rm -rf "$RAW"
  mkdir -p "$RAW"
  isolated_prepare
  isolated_up "$RAW" "$1" -log-level=DEBUG
  wait_for "leader" nomad operator raft list-peers
  wait_for "client node ready" sh -c "podman exec codec-server nomad node status | grep -q ready"
  mark ready
  local node
  node=$(nomad node status -t '{{range .}}{{.ID}}{{end}}')
  nomad var put -force nomad/jobs/capture key=hello >/dev/null
  place ''
  # A service, and a template that reads a variable.
  nomad job run -detach /capture/job.nomad.hcl >/dev/null
  mark jobs
  watch_node 300
  state before
  nomad operator api "/v1/node/$node" >"$RAW/node.json"
  for job in batch capture; do
    nomad alloc logs -job "$job" 2>&1 | head -2 >"$RAW/$job.log" || true
  done
  nomad service list >"$RAW/services.txt"
  mark purge
  nomad operator api -X POST "/v1/node/$node/purge" >"$RAW/purge.json"
  watch_node 45
  place -purged
  watch_node 45
  state purged
  mark restart
  podman restart -t 10 codec-client >/dev/null
  watch_node 30
  place -restarted
  watch_node 45
  state restarted
  mark end
}

fail() {
  mark "FAIL $*" >/dev/null
  echo "client interop: FAIL $*" >&2
  exit 1
}
# within <seconds> <what> <command...>: until the command succeeds.
within() {
  local end=$(($(date +%s) + $1)) what=$2 limit=$1
  shift 2
  until "$@"; do
    [ "$(date +%s)" -lt "$end" ] || fail "not within $limit s: $what"
    sleep 1
  done
}

# api <number of the server> <path> [curl flags...]: its HTTP API.
api() {
  local n=$1 path=$2
  shift 2
  podman exec "${SERVERS[$n]}" curl -sS -f -m 5 "$@" "http://10.89.77.$((10 + n)):4646/v1/$path"
}
# ronin_up <number> <servers>: a ronin server with the key KEY.
ronin_up() {
  local ip=10.89.77.$((10 + $1)) join=() n
  for ((n = 0; n < $2; n++)); do
    [ "$n" = "$1" ] || join+=("-retry-join=10.89.77.$((10 + n))")
  done
  start_agent "${SERVERS[$1]}" --ip "$ip" -v ronin-target:/cache/target:ro \
    --entrypoint /cache/target/debug/ronin "$DEV_IMAGE" agent -server -data-dir=/tmp/ronin \
    -bootstrap-expect="$2" -bind="$ip" -node="ronin-$1" -encrypt="$KEY" -retry-interval=2s ${join[@]+"${join[@]}"}
}
# leads <number>: the number of the leader that this server knows.
leads() {
  local at
  at=$(api "$1" status/leader 2>/dev/null) || return 1
  [[ $at =~ ^\"10\.89\.77\.1([0-2]):4647\"$ ]] && echo "${BASH_REMATCH[1]}"
}
other_leads() { # server asked, the leader before
  local now
  now=$(leads "$1") && [ "$now" != "$2" ]
}
# node <number>: `<id> <status> <eligibility> <drain>` of the one node.
node() {
  api "$1" 'nodes?stale' | "${JQ[@]}" -r '.[] | "\(.ID) \(.Status) \(.SchedulingEligibility) \(.Drain)"'
}
JQ=(podman exec -i codec-jq jq)
is() { # server asked, status
  local got
  got=$(node "$1" 2>/dev/null) || return 1
  echo "$(date +%s) $got" >>"$RAW/status.txt"
  [ "$(cut -d' ' -f2 <<<"$got")" = "$2" ]
}
# stays_ready <server asked> <seconds>: looks every 2 s; one failed question
# is no answer, another status is.
stays_ready() {
  local end=$(($(date +%s) + $2)) got silent=0
  while [ "$(date +%s)" -lt "$end" ]; do
    if got=$(node "$1" 2>&1); then
      silent=0
      echo "$(date +%s) $got" >>"$RAW/status.txt"
      [ "$(cut -d' ' -f2 <<<"$got")" = ready ] || fail "the node did not stay ready: $got"
    else
      silent=$((silent + 1))
      [ "$silent" -lt 10 ] || fail "server $1 does not answer: $got"
    fi
    sleep 2
  done
}
# drained <file>: what the node's drain is, without its status.
drained() {
  api 0 "node/$ID" | "${JQ[@]}" -S '{SchedulingEligibility, Drain, DrainStrategy, LastDrain}' >"$1"
}

registrations() { grep '"dir":"c2s"' "$RAW/conns/calls.jsonl" | grep -c '"ServiceMethod":"Node.Register"'; }
registered_after() { [ "$(registrations)" -gt "$1" ]; }
# cpu <what>: a line `<time> <what> <ticks>` of the server's CPU time, 100 a second.
cpu() {
  podman exec codec-server cat /proc/1/stat | awk -v t="$(date +%s)" -v w="$1" '{print t, w, $14 + $15}' >>"$RAW/cpu.txt"
}

ronin_prepare() { # run
  RAW="$ROOT/target/client-interop/$1"
  rm -rf "$RAW"
  mkdir -p "$RAW"
  "$ROOT/dev" cargo build -q --locked -p ronin
  isolated_prepare
  KEY=$(head -c 32 /dev/urandom | base64)
  # No agent: jq for the answers, kept, as a container takes its time to start.
  podman run -d --name codec-jq "${ISOLATED[@]}" --entrypoint sleep "$DEV_IMAGE" 1800 >/dev/null
}

run_ronin() {
  local registered
  ronin_prepare ronin
  ronin_up 0 1
  within 30 "a leader" leads 0 >/dev/null
  proxy_up codec-proxy 10.89.77.20 10.89.77.10:4647 "$RAW/conns" as=10.89.77.10:4647=10.89.77.20:4647
  client_up codec-client 10.89.77.30 /capture/client.hcl -log-level=DEBUG
  within 30 "the node ready" is 0 ready
  mark ready
  ID=$(node 0 | cut -d' ' -f1)
  cpu ready
  stays_ready 0 120
  cpu job
  mark job
  # One allocation for this client, which it is told of and cannot fetch.
  api 0 jobs -X PUT -d '{"Job": {"ID": "pending", "Name": "pending", "Type": "service", "Datacenters": ["dc1"],
    "TaskGroups": [{"Name": "g", "Count": 1, "Tasks": [{"Name": "t", "Driver": "raw_exec",
      "Config": {"command": "/bin/sleep", "args": ["600"]}, "Resources": {"CPU": 50, "MemoryMB": 32}}]}]}}' >"$RAW/job.json"
  stays_ready 0 180
  api 0 "node/$ID/allocations" >"$RAW/allocations.json"
  [ "$("${JQ[@]}" -r 'map(.ClientStatus) | join(" ")' <"$RAW/allocations.json")" = pending ] ||
    fail "not one pending allocation on the node: $RAW/allocations.json"
  cpu stop
  mark stop
  podman stop -t 10 codec-client >/dev/null
  # The longest TTL and the grace are 30 s.
  within 45 "the stopped client down" is 0 down
  mark down
  podman start codec-client >/dev/null
  within 30 "the client ready again" is 0 ready
  mark again
  stays_ready 0 20
  mark drain
  api 0 "node/$ID/drain" -X PUT -d '{"DrainSpec": {"Deadline": 3600000000000}}' >"$RAW/drain.json"
  stays_ready 0 10
  drained "$RAW/drained-before.json"
  "${JQ[@]}" -e '.SchedulingEligibility == "ineligible" and (.Drain or .LastDrain != null)' \
    <"$RAW/drained-before.json" >/dev/null || fail "the node is not drained: $RAW/drained-before.json"
  mark restart
  # Not long enough to be down: that would lose the allocation, and so end the
  # drain.
  registered=$(registrations)
  podman restart -t 10 codec-client >/dev/null
  within 30 "the drained client registered again" registered_after "$registered"
  within 30 "the drained client ready" is 0 ready
  mark back
  stays_ready 0 20
  drained "$RAW/drained-after.json"
  cmp "$RAW/drained-before.json" "$RAW/drained-after.json" >&2 || fail "the drain did not outlive a restart"
  api 0 "node/$ID" >"$RAW/node.json"
  mark end
}

run_ronin_3() {
  local n first second asked
  ronin_prepare ronin-3
  for n in 0 1 2; do ronin_up "$n" 3; done
  within 60 "a leader" leads 0 >/dev/null
  client_up codec-client 10.89.77.30 /capture/client-three.hcl -log-level=DEBUG
  within 30 "the node ready" is 0 ready
  mark ready
  stays_ready 0 30
  first=$(leads 0) || fail "no leader"
  asked=$(((first + 1) % 3))
  mark kill
  podman kill "${SERVERS[$first]}" >/dev/null
  within 30 "another leader after the kill" other_leads "$asked" "$first"
  mark elected
  stays_ready "$asked" 60
  podman start "${SERVERS[$first]}" >/dev/null
  within 60 "the killed server back" leads "$first" >/dev/null
  stays_ready "$first" 15
  second=$(leads "$asked") || fail "no leader"
  mark stop
  podman stop -t 20 "${SERVERS[$second]}" >/dev/null
  asked=$(((second + 1) % 3))
  within 30 "another leader after the stop" other_leads "$asked" "$second"
  mark reelected
  stays_ready "$asked" 60
  # Each election gives every node 5 minutes, so `ready` alone does not show
  # that the last leader hears this client. That it misses it soon does.
  mark client-stop
  podman stop -t 10 codec-client >/dev/null
  within 45 "the client down at the last leader" is "$asked" down
  mark end
}

[ $# -gt 0 ] || set -- null-identity calls
for mode in "$@"; do
  case $mode in
    null-identity | calls) run "$mode" ;;
    ronin) run_ronin ;;
    ronin-3) run_ronin_3 ;;
    *) echo "no run $mode" >&2; exit 2 ;;
  esac
  save_logs
  cleanup
done

if [ -f target/client-interop/ronin/node.json ] && [ -f target/client-interop/ronin-3/client.log ]; then
  one=target/client-interop/ronin three=target/client-interop/ronin-3
  "$ROOT/dev" jq -n --slurpfile calls "$one/conns/calls.jsonl" --rawfile cpu "$one/cpu.txt" \
    --rawfile marks "$one/marks.txt" --rawfile status "$one/status.txt" --rawfile log "$one/client.log" \
    --slurpfile drained "$one/drained-after.json" --slurpfile allocations "$one/allocations.json" \
    --rawfile marks3 "$three/marks.txt" --rawfile status3 "$three/status.txt" --rawfile log3 "$three/client.log" \
    -f devenv/scripts/client-on-ronin.jq >target/client-interop/client-on-ronin.json
  to_fixtures target/client-interop/client-on-ronin.json client-on-ronin.json
fi
for mode in null-identity calls; do
  dir="target/client-interop/$mode"
  [ -f "$dir/client.log" ] || { echo "no run $mode yet, so no fixture"; exit 0; }
  "$ROOT/dev" jq -n --slurpfile calls "$dir/conns/calls.jsonl" --rawfile marks "$dir/marks.txt" \
    --rawfile status "$dir/status.txt" --rawfile log "$dir/client.log" \
    --slurpfile before "$dir/allocations-before.json" --slurpfile purged "$dir/allocations-purged.json" \
    --slurpfile restarted "$dir/allocations-restarted.json" -f devenv/scripts/client-interop.jq >"$dir/facts.json"
done
# shellcheck disable=SC2016 # jq expands these
"$ROOT/dev" jq -n --slurpfile n target/client-interop/null-identity/facts.json \
  --slurpfile c target/client-interop/calls/facts.json \
  '{reference: "Nomad 2.0.7 server and client, ACLs off, no TLS", recorded_by: "devenv/scripts/client-interop.sh",
    null_identity: $n[0], control: $c[0]}' >target/client-interop/null-identity.json
to_fixtures target/client-interop/null-identity.json null-identity.json
