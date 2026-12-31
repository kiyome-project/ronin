#!/usr/bin/env bash
# What a 2.0.7 server and its 2.0.7 clients say to each other when allocations
# go wrong, in four runs. Each client reaches the server only through a
# recording proxy (spikes/codec-msgpack). Runs on the host: it starts
# containers, isolated by spikes/codec-msgpack/capture/isolated.sh.
#   fails         one client: tasks that end with 1, with each restart mode, a
#                 command that does not exist, a service and a batch job that
#                 are rescheduled, a version that is reverted, a job that stops
#   lost          two clients; the first is out of reach and comes back, four
#                 times: its proxy is paused (`down`, `back`, `late`) or killed
#                 (`cut`); the jobs differ in their `disconnect` block
#   cannot-fetch  one client: `Alloc.GetAllocs` gets no answer, since the whole
#                 server is paused; and an error, which its proxy makes up
#                 (mode `fail`)
#   migrates      two clients: a job with data moves off a node that drains
# Every proxy but that one changes nothing; the second renames the server's
# address, which is the first proxy, to its own (mode `as`).
#   devenv/scripts/alloc-interop.sh [fails|lost|cannot-fetch|migrates][-2] ...
# Without a name it makes each run twice, in about 20 minutes; `-2` is the
# second time. Raw output in target/alloc-interop/<run>/, with tokens; an older
# one is kept beside it. Once all eight are there it writes their facts, and in
# what the two times differ, to fixtures/wire/rpc/nomad-2.0.7/allocs.json.
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
cd "$ROOT"
RAW=''
# shellcheck source=spikes/codec-msgpack/capture/isolated.sh
. "$ROOT/spikes/codec-msgpack/capture/isolated.sh"
# At least three times what was seen of any state.
WAIT=480
trap 'save_logs; cleanup' EXIT

caller() { podman exec -i codec-caller "$@"; }
api() { # path, curl flags...
  local path=$1
  shift
  caller curl -sS -f -m 10 "$@" "http://10.89.77.10:4646/v1/$path"
}
holds() { api "$1" | caller jq -e "$2"; } # path, jq filter

# up <mode of the first client's proxy>: the server and its first client.
up() {
  isolated_prepare
  isolated_up "$RAW" "$1" -log-level=DEBUG -node=client-1
  # No agent: it asks the HTTP API.
  podman run -d --name codec-caller "${ISOLATED[@]}" --entrypoint sleep "$DEV_IMAGE" 3600 >/dev/null
  wait_for "a leader" holds status/leader 'length > 0'
  # Ends with the server.
  caller curl -sSN "http://10.89.77.10:4646/v1/event/stream?index=1" >"$RAW/events.jsonl" 2>/dev/null &
  wait_for "client-1 ready" node_is client-1 ready
}
second_client() {
  proxy_up codec-proxy-2 10.89.77.21 10.89.77.10:4647 "$RAW/conns-2" as=10.89.77.20:4647=10.89.77.21:4647
  client_up codec-client-2 10.89.77.31 /capture/client-2.hcl -log-level=DEBUG -node=client-2
  wait_for "client-2 ready" node_is client-2 ready
}
node_is() { holds nodes ".[] | select(.Name == \"$1\") | .Status == \"$2\""; }
node_id() { api nodes | caller jq -r ".[] | select(.Name == \"$1\") | .ID"; }
# job <name> <file> <nomad flags...>
job() {
  local name=$1 file=$2
  shift 2
  sed "s/^job \"[a-z]*\"/job \"$name\"/" "$HERE/$file.nomad.hcl" |
    podman exec -i codec-server nomad job run -detach "$@" - >/dev/null
}
# allocs <job> <jq filter on the list of its allocations, oldest first>
allocs() { holds "job/$1/allocations" "sort_by(.CreateIndex) | $2"; }
ended() { allocs "$1" 'all(.[]; .ClientStatus == "complete")'; }
deployed() { holds "job/$1/deployments" 'any(.[]; .Status == "successful")'; }
# No evaluation is left but those that wait for a time.
quiet() { holds evaluations 'all(.[]; .Status != "pending" or .WaitUntil != null)'; }

run_fails() {
  local name
  up calls
  job reverted reverting -var 'script=sleep 3600'
  job reverted-late reverting -var 'script=sleep 3600' -var reschedules=1
  job stopped failing -var 'args=["-c", "sleep 3600"]'
  job exits failing -var restarts=1
  job waits failing -var restarts=1 -var mode=delay
  job no-command failing -var command=/no/such/command
  job again-service failing -var reschedules=1
  job again-batch failing -var type=batch -var reschedules=1
  for name in reverted reverted-late; do wait_for "$name deployed" deployed "$name"; done
  job reverted reverting -var 'script=sleep 1; exit 1'
  job reverted-late reverting -var 'script=sleep 1; exit 1' -var reschedules=1
  wait_for "stopped running" allocs stopped '.[0].ClientStatus == "running"'
  nomad job stop -detach stopped >/dev/null
  wait_for "stopped ended" ended stopped
  wait_for "exits failed" allocs exits '.[0].ClientStatus == "failed"'
  wait_for "no-command failed" allocs no-command '.[0].ClientStatus == "failed"'
  for name in again-service again-batch; do
    wait_for "$name given up" allocs "$name" 'length == 2 and all(.[]; .ClientStatus == "failed")'
  done
  wait_for "waits restarted" allocs waits '.[0].TaskStates.t.Restarts >= 3'
  nomad job stop -detach waits >/dev/null
  wait_for "waits ended" ended waits
  for name in reverted reverted-late; do
    wait_for "$name back at its first version" holds "job/$name/deployments" 'any(.[]; .JobVersion == 2 and .Status == "successful")'
  done
  wait_for "the evaluations done" quiet
}

elsewhere() { allocs "$1" 'length == 2 and .[1].ClientStatus == "running"'; }
# Jobs run on client-1 between these two, and may go to client-2 after them.
only_first() { nomad node eligibility -disable "$TWO" >/dev/null; }
both() { nomad node eligibility -enable "$TWO" >/dev/null; }
# One allocation of each group runs, and its others ended on their clients.
settled() {
  # shellcheck disable=SC2016 # jq expands $gone
  allocs "$1" 'group_by(.TaskGroup) | length > 0 and all(.[]; map(select(.DesiredStatus != "run" or .ClientStatus != "running")) as $gone
    | length - ($gone | length) == 1 and all($gone[]; .ClientStatus == "complete"))'
}
# back <scenario> <jobs...>: the node returns; once all is settled the jobs stop.
back() {
  local scenario=$1 name
  shift
  mark "$scenario back"
  wait_for "$scenario: client-1 ready again" node_is client-1 ready
  for name in "$@"; do wait_for "$name settled" settled "$name"; done
  wait_for "$scenario: the evaluations done" quiet
  mark "$scenario stop"
  for name in "$@"; do
    nomad job stop -detach "$name" >/dev/null
    wait_for "$name stopped" ended "$name"
  done
}
run_lost() {
  local TWO name
  up calls
  second_client
  TWO=$(node_id client-2)

  only_first
  job down-plain lost
  wait_for "down-plain deployed" deployed down-plain
  both
  mark down gone
  podman pause codec-proxy >/dev/null
  wait_for "client-1 down" node_is client-1 down
  wait_for "down-plain on client-2" elsewhere down-plain
  podman unpause codec-proxy >/dev/null
  back down down-plain

  only_first
  job back-original lost -var lost_after=1h -var reconcile=keep_original
  job back-replacement lost -var lost_after=1h -var reconcile=keep_replacement
  job back-best lost -var lost_after=1h
  job back-longest lost -var lost_after=1h -var reconcile=longest_running
  job back-alone lost -var lost_after=1h -var replace=false
  job back-short lost -var lost_after=10s
  job back-plain lost
  # Its deployment still runs when the node goes.
  job back-early lost -var lost_after=1h -var 'groups={g="10m"}'
  # So does this one's, but the allocation of `g` is healthy by then.
  job back-healthy lost -var lost_after=1h -var 'groups={g="1s",slow="10m"}'
  for name in plain original replacement best longest alone short; do
    wait_for "back-$name deployed" deployed "back-$name"
  done
  wait_for "back-early running" allocs back-early '.[0].ClientStatus == "running"'
  wait_for "back-healthy healthy in one group" allocs back-healthy 'all(.[]; .ClientStatus == "running")
    and any(.[]; .TaskGroup == "g" and .DeploymentStatus.Healthy == true)'
  both
  mark back gone
  podman pause codec-proxy >/dev/null
  wait_for "client-1 disconnected" node_is client-1 disconnected
  for name in plain original replacement best longest short; do
    wait_for "back-$name on client-2" elsewhere "back-$name"
  done
  for name in alone early healthy; do
    wait_for "back-$name unknown" allocs "back-$name" '[.[] | select(.ClientStatus == "unknown")] | length > 0'
  done
  wait_for "back-short lost" allocs back-short '.[0].ClientStatus == "lost"'
  # Once in `down`, and twice now.
  wait_for "client-1 missed again" holds "node/$(node_id client-1)" \
    '[.Events[] | select(.Message == "Node heartbeat missed")] | length >= 3'
  podman unpause codec-proxy >/dev/null
  back back back-{plain,original,replacement,best,longest,alone,short,early,healthy}

  only_first
  job late-replace lost -var lost_after=10s
  job late-alone lost -var lost_after=10s -var replace=false
  for name in replace alone; do wait_for "late-$name deployed" deployed "late-$name"; done
  both
  mark late gone
  podman pause codec-proxy >/dev/null
  wait_for "client-1 disconnected" node_is client-1 disconnected
  for name in replace alone; do
    wait_for "late-$name lost" allocs "late-$name" '.[0].ClientStatus == "lost"'
  done
  wait_for "client-1 down" node_is client-1 down
  for name in replace alone; do wait_for "late-$name on client-2" elsewhere "late-$name"; done
  podman unpause codec-proxy >/dev/null
  back late late-{replace,alone}

  only_first
  job cut-plain lost
  job cut-original lost -var lost_after=1h -var reconcile=keep_original
  for name in plain original; do wait_for "cut-$name deployed" deployed "cut-$name"; done
  both
  mark cut gone
  podman kill codec-proxy >/dev/null
  wait_for "client-1 disconnected" node_is client-1 disconnected
  for name in plain original; do wait_for "cut-$name on client-2" elsewhere "cut-$name"; done
  podman start codec-proxy >/dev/null
  back cut cut-{plain,original}
}

# asked <number> <method>: so many of these calls came to the first client's
# proxy since its line FROM.
asked() { [ "$(tail -n "+$FROM" "$RAW/conns/calls.jsonl" | grep '"dir":"c2s"' | grep -c "\"ServiceMethod\":\"$2\"")" -ge "$1" ]; }
since_now() { FROM=$(($(wc -l <"$RAW/conns/calls.jsonl") + 1)); }
run_cannot_fetch() {
  local FROM
  up calls
  # The client is told of the allocation while it stands still, and goes on
  # once the server has stopped to answer.
  podman pause codec-client >/dev/null
  since_now
  job hanging failing -var 'args=["-c", "sleep 3600"]'
  wait_for "the client told" told
  podman pause codec-server >/dev/null
  mark hang
  podman unpause codec-client >/dev/null
  wait_for "the question" asked 1 Alloc.GetAllocs
  # Each has the question once more.
  wait_for "two more connections" asked 3 Alloc.GetAllocs
  podman unpause codec-server >/dev/null
  mark answers
  wait_for "client-1 ready" node_is client-1 ready
  wait_for "hanging running" allocs hanging 'any(.[]; .ClientStatus == "running")'

  podman stop -t 5 codec-proxy >/dev/null
  proxy_up codec-proxy-3 10.89.77.20 10.89.77.10:4647 "$RAW/conns" 'fail=Alloc.GetAllocs:rpc error: made up'
  since_now
  mark fail
  job failing failing -var 'args=["-c", "sleep 3600"]'
  wait_for "the tenth question" asked 10 Alloc.GetAllocs
  mark fetch
  podman stop -t 5 codec-proxy-3 >/dev/null
  podman start codec-proxy >/dev/null
  wait_for "failing running" allocs failing '.[0].ClientStatus == "running"'
  wait_for "the evaluations done" quiet
}
# The answer that names an allocation has passed the proxy.
told() {
  tail -n "+$FROM" "$RAW/conns/calls.jsonl" | grep '"ServiceMethod":"Node.GetClientAllocs"' |
    caller jq -se 'any(.[]; .dir == "s2c" and (.body.Allocs // {} | length > 0))'
}

run_migrates() {
  local ONE TWO
  up calls
  second_client
  ONE=$(node_id client-1) TWO=$(node_id client-2)
  only_first
  job migrating migrating
  wait_for "migrating deployed" deployed migrating
  both
  mark drain
  nomad node drain -enable -detach -yes "$ONE" >/dev/null
  wait_for "migrating settled" settled migrating
  wait_for "the drain done" holds "node/$ONE" '.DrainStrategy == null and .LastDrain.Status == "complete"'
  wait_for "the evaluations done" quiet
  # The data has a line for each start that it has seen.
  mark "starts $(podman exec codec-client-2 sh -c 'cat /tmp/nomad/alloc/*/alloc/data/starts' | grep -c started)"
}

one_run() { # name of the run
  RAW="$ROOT/target/alloc-interop/$1"
  # An older run is kept beside it.
  [ ! -e "$RAW" ] || mv "$RAW" "$RAW.$(date +%s)"
  mkdir -p "$RAW/conns-2"
  # Empty in a run with one client.
  touch "$RAW/conns-2/calls.jsonl"
  local run=${1%-2}
  "run_${run//-/_}"
  mark end
  save_logs
  cleanup
}

RUNS=(fails lost cannot-fetch migrates)
[ $# -gt 0 ] || set -- "${RUNS[@]}" "${RUNS[@]/%/-2}"
for name in "$@"; do
  [[ " ${RUNS[*]} " = *" ${name%-2} "* ]] || { echo "no run $name" >&2; exit 2; }
done
for name in "$@"; do one_run "$name"; done

OUT=target/alloc-interop
for name in "${RUNS[@]}" "${RUNS[@]/%/-2}"; do
  grep -qs ' end$' "$OUT/$name/marks.txt" || { echo "no run $name yet, so no fixture"; exit 0; }
done
# facts <run> <directory of its raw output>
facts() {
  "$ROOT/dev" jq -n --arg run "$1" --slurpfile events "$2/events.jsonl" --slurpfile calls "$2/conns/calls.jsonl" \
    --slurpfile calls2 "$2/conns-2/calls.jsonl" --rawfile marks "$2/marks.txt" -f devenv/scripts/alloc-interop.jq
}
for time in '' -2; do
  # The updates that the clients sent, of all runs together.
  all=$OUT/updates$time
  mkdir -p "$all/conns" "$all/conns-2"
  for name in "${RUNS[@]}"; do cat "$OUT/$name$time"/conns{,-2}/calls.jsonl; done >"$all/conns/calls.jsonl"
  for name in events.jsonl marks.txt conns-2/calls.jsonl; do : >"$all/$name"; done
  for name in "${RUNS[@]}" updates; do facts "$name" "$OUT/$name$time"; done >"$OUT/facts$time.jsonl"
done
# shellcheck disable=SC2016 # jq expands these
"$ROOT/dev" jq -n --slurpfile first $OUT/facts.jsonl --slurpfile second $OUT/facts-2.jsonl \
  '($first | add) as $f | ($second | add) as $s
  # Each value or list with its place.
  | def leaves: [paths as $p | select($p | all(type == "string")) | getpath($p) | select(type != "object" or . == {})
      | {key: ($p | join(".")), value: .}] | from_entries;
  def but($other): if type == "array" and ($other | type) == "array" then . - $other else . end;
  ($f | leaves) as $a | ($s | leaves) as $b
  | (($a + $b) | keys | map(select($a[.] != $b[.]) | {key: ., value: {
      only_first: (. as $k | $a[$k] | but($b[$k])), only_second: (. as $k | $b[$k] | but($a[$k]))}}) | from_entries) as $differs
  | if ($f == $s) != ($differs == {}) then error("the two times differ, but not where") else . end
  | {reference: "Nomad 2.0.7 server and clients, ACLs off, no TLS", recorded_by: "devenv/scripts/alloc-interop.sh",
    runs: $f, differs_the_second_time: $differs}' >$OUT/allocs.json
to_fixtures $OUT/allocs.json allocs.json
