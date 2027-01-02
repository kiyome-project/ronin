#!/usr/bin/env bash
# What a 2.0.7 server and its 2.0.7 clients say to each other when allocations
# go wrong, in twelve runs. Each client reaches the server only through a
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
#   drains        one client, the only node: a service with three allocations,
#                 `max_parallel` 1, and one with one; the node drains, which is
#                 cancelled, drains until its deadline, and is made eligible
#   returns       the same, first without a deadline: services whose deployment
#                 has failed, whose health is not known, without a deployment,
#                 with `max_parallel` 2, and with fewer allocations than wanted;
#                 before that the node is ineligible and `alloc stop` stops some
#   systems       one client, the only node, with a `system` job and a service: the
#                 node drains without a deadline, also with a `batch` and with a
#                 `sysbatch` job that ends meanwhile; then with a `sysbatch` job
#                 until its deadline, at once (`-force`) and with
#                 `-ignore-system`; and is made eligible after each
#   replaces      two clients: what the second asks before it starts an
#                 allocation in place of one of the first, job after job: that
#                 one is drained, fails, or its client is paused or killed; the
#                 answers about it are errors, or are about an ID that nothing has
#   asks          no client: a made-up node asks for its own allocation
#                 (`Alloc.GetAlloc`), for itself (`Node.GetNode`), and for IDs
#                 that nothing has
#   again         one client: tasks that fail again and again without a running
#                 deployment, with each delay function and with a limit, without
#                 room for the next one, and while a canary waits; `alloc stop`;
#                 canaries that are given up; `reschedule` blocks that are refused
#   away          two clients; the first is out of reach and comes back: meanwhile
#                 deployments end and a replacement is replaced; also a `batch`
#                 and `system` jobs, `max_client_disconnect`, and jobs that like
#                 one of the nodes better
#   old-word      one client, which is out of reach for a while: two jobs with
#                 `max_client_disconnect` alone, sent by the CLI and as JSON
# Every proxy but that one changes nothing; the second renames the server's
# address, which is the first proxy, to its own (mode `as`). In `replaces` it
# also renames IDs, or has a third one behind it that makes up errors.
#   devenv/scripts/alloc-interop.sh [fails|lost|cannot-fetch|migrates|drains|returns|systems|replaces|asks|again|away|old-word][-2] ... | facts
# Without a name it makes each run twice, in about 75 minutes; `-2` is the
# second time. Raw output in target/alloc-interop/<run>/, with tokens; an older
# one is kept beside it. Once all twenty-four are there it writes their facts, and in
# what the two times differ, to fixtures/wire/rpc/nomad-2.0.7/allocs.json;
# `facts` does only that.
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
cd "$ROOT"
RAW=''
# shellcheck source=spikes/codec-msgpack/capture/isolated.sh
. "$ROOT/spikes/codec-msgpack/capture/isolated.sh"
# At least three times what was seen of any state.
WAIT=480
finish() { save_logs; cleanup; }

# up <mode of the first client's proxy>: the server and its first client.
up() {
  isolated_prepare
  isolated_up "$RAW" "$1" -log-level=DEBUG -node=client-1
  caller_up
  wait_for "a leader" holds status/leader 'length > 0'
  # Ends with the server.
  caller curl -sSN "http://10.89.77.10:4646/v1/event/stream?index=1" >"$RAW/events.jsonl" 2>/dev/null &
  wait_for "client-1 ready" node_is client-1 ready
}
second_proxy() { # upstream, more to rename or nothing
  proxy_up codec-proxy-2 10.89.77.21 "$1:4647" "$RAW/conns-2" "as=10.89.77.20:4647=10.89.77.21:4647${2:+,$2}"
}
second_client() {
  second_proxy 10.89.77.10
  client_up codec-client-2 10.89.77.31 /capture/client-2.hcl -log-level=DEBUG -node=client-2
  wait_for "client-2 ready" node_is client-2 ready
}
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

# Its three, or its one, run and are healthy.
healthy() { allocs "$1" "map(select(.DesiredStatus == \"run\" and .ClientStatus == \"running\" and .DeploymentStatus.Healthy == true)) | length == $2"; }
run_drains() {
  local ONE
  up calls
  ONE=$(node_id client-1)
  job three replaced -var count=3
  job one replaced
  wait_for "three deployed" deployed three
  wait_for "one deployed" deployed one
  mark drain
  nomad node drain -enable -detach -yes -deadline 1h "$ONE" >/dev/null
  # It does not end by itself: that is the fact.
  sleep 90
  mark cancel
  nomad node drain -disable -detach -yes "$ONE" >/dev/null
  wait_for "three back" healthy three 3
  wait_for "one back" healthy one 1
  wait_for "the evaluations done" quiet
  mark "drain again"
  nomad node drain -enable -detach -yes -deadline 30s "$ONE" >/dev/null
  wait_for "the drain done" holds "node/$ONE" '.DrainStrategy == null'
  wait_for "the evaluations done" quiet
  sleep 5
  mark eligible
  nomad node eligibility -enable "$ONE" >/dev/null
  wait_for "three back again" healthy three 3
  wait_for "one back again" healthy one 1
  wait_for "the evaluations done" quiet
}

deployment() { api "job/$1/deployments" | caller jq -r 'max_by(.CreateIndex).ID'; }
fail_deployment() { # job
  nomad deployment fail -detach "$(deployment "$1")" >/dev/null
  wait_for "the deployment of $1 failed" holds "job/$1/deployments" 'max_by(.CreateIndex).Status == "failed"'
}
runs() { allocs "$1" "map(select(.DesiredStatus == \"run\" and .ClientStatus == \"running\")) | length == $2"; }
run_returns() {
  local ONE name
  up calls
  ONE=$(node_id client-1)
  for name in failed slow; do
    job "$name" replaced -var slow=true
    job "$name-three" replaced -var slow=true -var count=3
  done
  job three replaced -var count=3
  job by-two replaced -var count=3 -var max_parallel=2
  job short replaced -var count=2 -var distinct=true
  job stopped replaced
  job slow-stopped replaced -var slow=true -var count=3
  job untracked replaced -var tracked=false
  for name in three by-two stopped; do wait_for "$name deployed" deployed "$name"; done
  for name in failed slow; do
    wait_for "$name running" runs "$name" 1
    wait_for "$name-three running" runs "$name-three" 3
  done
  wait_for "slow-stopped running" runs slow-stopped 3
  wait_for "untracked running" runs untracked 1
  wait_for "short healthy" healthy short 1
  fail_deployment failed
  fail_deployment failed-three
  wait_for "the evaluations done" quiet
  sleep 2
  mark ineligible
  nomad node eligibility -disable "$ONE" >/dev/null
  for name in stopped slow-stopped failed-three; do
    nomad alloc stop -detach "$(api "job/$name/allocations" | caller jq -r '.[0].ID')" >/dev/null
  done
  sleep 10
  mark drain
  nomad node drain -enable -detach -yes -no-deadline "$ONE" >/dev/null
  # Not all stops and not all comes back: the run only looks.
  sleep 75
  mark cancel
  nomad node drain -disable -detach -yes "$ONE" >/dev/null
  sleep 30
  mark "drain again"
  nomad node drain -enable -detach -yes -deadline 5s "$ONE" >/dev/null
  wait_for "the drain done" holds "node/$ONE" '.DrainStrategy == null'
  sleep 10
  mark eligible
  nomad node eligibility -enable "$ONE" >/dev/null
  sleep 20
  wait_for "the evaluations done" quiet
}

# until_told <job> <type>: runs until the node has its file.
until_told() {
  job "$1" system -var type="$2"
  wait_for "$1 running" runs "$1" 1
}
# refilled: what comes back once the node is eligible again does.
refilled() {
  wait_for "one back" healthy one 1
  wait_for "the evaluations done" quiet
  sleep 10
}
# looked <seconds>: what a drain without a deadline does in that time; it need not end.
looked() {
  sleep "$1"
  mark cancel
  nomad node drain -disable -detach -yes "$ONE" >/dev/null
  refilled
}
# emptied <flags of the drain...>: the node drains until the drain ends.
emptied() {
  nomad node drain -enable -detach -yes "$@" "$ONE" >/dev/null
  wait_for "the drain done" holds "node/$ONE" '.DrainStrategy == null'
  wait_for "the evaluations done" quiet
  sleep 5
  mark eligible
  nomad node eligibility -enable "$ONE" >/dev/null
  refilled
}
run_systems() {
  local ONE type
  up calls
  ONE=$(node_id client-1)
  job sys system -var type=system -var stops=20
  job one replaced
  wait_for "sys running" runs sys 1
  wait_for "one deployed" deployed one
  mark "drain with one"
  nomad node drain -enable -detach -yes -no-deadline "$ONE" >/dev/null
  looked 60
  for type in batch sysbatch; do
    until_told "ends-$type" "$type"
    mark "drain with ends-$type"
    nomad node drain -enable -detach -yes -no-deadline "$ONE" >/dev/null
    sleep 20
    podman exec codec-client touch "/tmp/end-ends-$type"
    looked 60
  done
  until_told until-the-deadline sysbatch
  mark "drain with a deadline"
  emptied -deadline 30s
  until_told forced sysbatch
  mark "drain at once"
  emptied -force
  until_told ignored sysbatch
  mark "drain without sys"
  emptied -ignore-system -deadline 30s
}

# begin <job>: it runs on client-1, and may go to client-2 from then on. The end
# of its name says what its disk is.
begin() {
  local disk=()
  case $1 in
    *-sticky) disk=(-var sticky=true) ;;
    *-migrate) disk=(-var migrate=true) ;;
    *-both) disk=(-var sticky=true -var migrate=true) ;;
  esac
  only_first
  job "$1" replaced ${disk[@]+"${disk[@]}"}
  wait_for "$1 deployed" deployed "$1"
  both
}
# moved <job> [<seconds> <command...>]: its replacement runs on client-2; if it
# does not within that time, then after the command.
moved() {
  local id
  if [ $# -gt 1 ] && ! WAIT=$2 wait_for "$1 on client-2" elsewhere "$1" 2>/dev/null; then
    mark "$1 waits"
    "${@:3}"
  fi
  wait_for "$1 on client-2" elsewhere "$1"
  id=$(api "job/$1/allocations" | caller jq -r 'max_by(.CreateIndex).ID')
  mark "$1 data $(podman exec codec-client-2 grep -c started "/tmp/nomad/alloc/$id/alloc/data/starts")"
  # A mark has whole seconds.
  sleep 2
  mark "$1 stop"
}
gone() { allocs "$1" 'all(.[]; .ClientStatus | IN("complete", "failed", "lost"))'; }
stopped() {
  nomad job stop -detach "$1" >/dev/null
  wait_for "$1 stopped" gone "$1"
}
# drained <job> [<seconds> <command...>]: as moved, after a drain of client-1.
drained() {
  mark "$1 gone"
  nomad node drain -enable -detach -yes "$ONE" >/dev/null
  moved "$@"
  stopped "$1"
  wait_for "the drain done" holds "node/$ONE" '.DrainStrategy == null'
  nomad node eligibility -enable "$ONE" >/dev/null
}
# through <upstream> [more to rename]: the second client's proxy, made anew. The
# client may take a minute to see that its connection is gone.
through() {
  local lines
  lines=$(wc -l <"$RAW/conns-2/calls.jsonl")
  podman stop -t 1 codec-proxy-2 >/dev/null
  podman rm codec-proxy-2 >/dev/null
  second_proxy "$@"
  wait_for "client-2 at its new proxy" asks_since "$lines"
  wait_for "client-2 ready" node_is client-2 ready
}
# Its open read has to be there, which brings it an allocation.
asks_since() { tail -n "+$(($1 + 1))" "$RAW/conns-2/calls.jsonl" | grep '"dir":"c2s"' | grep -q '"ServiceMethod":"Node.GetClientAllocs"'; }
# unknown <ID>: names one of the same length in its place, which nothing has.
unknown() { echo "$1=00000000${1:8}"; }
# failing <method>: the second client gets an error for it.
failing() {
  podman rm -f codec-proxy-3 >/dev/null 2>&1 || true
  proxy_up codec-proxy-3 10.89.77.22 10.89.77.10:4647 "$RAW/conns-3" "fail=$1:rpc error: made up"
  through 10.89.77.22
}
run_replaces() {
  local ONE TWO name
  up calls
  second_client
  ONE=$(node_id client-1) TWO=$(node_id client-2)
  for name in drained-{plain,sticky,migrate,both}; do
    begin "$name"
    drained "$name"
  done
  for name in failed-{plain,both}; do
    begin "$name"
    nomad node eligibility -disable "$ONE" >/dev/null
    mark "$name gone"
    podman exec codec-client touch "/tmp/fail-$name"
    moved "$name"
    stopped "$name"
    nomad node eligibility -enable "$ONE" >/dev/null
  done
  # Its client takes a connection and never answers.
  begin silent-both
  mark "silent-both gone"
  podman pause codec-client >/dev/null
  moved silent-both 240 podman unpause codec-client
  podman unpause codec-client >/dev/null 2>&1 || true
  wait_for "client-1 ready again" node_is client-1 ready
  stopped silent-both
  # It is no more.
  for name in lost-{plain,both}; do
    begin "$name"
    mark "$name gone"
    podman kill codec-client >/dev/null
    moved "$name"
    stopped "$name"
    podman start codec-client >/dev/null
    wait_for "client-1 ready again" node_is client-1 ready
  done
  for name in unknown-{plain,both}; do
    begin "$name"
    through 10.89.77.10 "$(unknown "$(api "job/$name/allocations" | caller jq -r '.[0].ID')")"
    drained "$name"
  done
  begin no-node-both
  through 10.89.77.10 "$(unknown "$ONE")"
  drained no-node-both
  for name in error-{plain,both}; do
    begin "$name"
    failing Alloc.GetAlloc
    drained "$name" 120 through 10.89.77.10
  done
  begin node-error-both
  failing Node.GetNode
  drained node-error-both 120 through 10.89.77.10
}

another() { job_on node-1 ".Job.ID = \"$1\" | .Job.Name = .Job.ID"; }
ineligible() { api "node/00000000-0000-4000-8000-00000000000$1/eligibility" -X PUT -d '{"Eligibility": "ineligible"}' >/dev/null; }
run_asks() {
  local ON waiting
  "$ROOT/dev" cargo build -q --locked -p xtask
  isolated_prepare
  server_up "$RAW" calls
  caller_up
  wait_for "a leader" holds status/leader 'length > 0'
  : >"$RAW/events.jsonl"
  # Node b is written last.
  calls nodes null
  made_up .
  another second
  wait_for "a later allocation" holds allocations 'length == 2'
  # shellcheck disable=SC2016 # jq expands these
  ON=$({ api allocations; api nodes; cat "$RAW/nodes.jsonl"; } | caller jq -sc --argjson on "$ON" '$on + {
    highest: (.[0] | map(.ModifyIndex) | max), highest_node: (.[1] | map(.ModifyIndex) | max),
    node: (.[1][] | select(.Name == "node-1") | .ModifyIndex), first: (.[] | objects | select(.name == "register") | .answer.SignedIdentity)}')
  echo "$ON" >"$RAW/on.json"
  calls beats null
  calls get "$ON"
  calls beats null
  at waiting
  LIMIT=60 calls get-waiting "$ON" &
  waiting=$!
  sleep 3
  at "a new allocation"
  another third
  sleep 3
  at "a report for the allocation"
  calls write "$ON"
  calls beats null
  sleep 3
  at "another node"
  ineligible 2
  sleep 3
  at "the node"
  ineligible 1
  wait "$waiting"
}

# broken <job> <times>: so many tasks of its first version fail on client-1 from now on.
broken() { podman exec codec-client sh -c "echo $2 >/tmp/fail-$1-0"; }
# newest <job> <number> <status>: it has so many allocations, and the newest is that.
newest() { allocs "$1" "length == $2 and .[-1].ClientStatus == \"$3\""; }
stop_last() { nomad alloc stop -detach "$(api "job/$1/allocations" | caller jq -r 'max_by(.CreateIndex).ID')" >/dev/null; }
promote() { nomad deployment promote -detach "$(deployment "$1")" >/dev/null; }
# refused <variable=value...>: what the server says to such a `reschedule` block.
refused() {
  local said flags=() flag
  for flag in "$@"; do flags+=(-var "$flag"); done
  if said=$(job refused again "${flags[@]}" 2>&1); then
    said='taken'
    nomad job stop -purge -detach refused >/dev/null
  fi
  mark "refused $*: $(tr -s '\n\t ' ' ' <<<"$said")"
}
run_again() {
  local name
  up calls
  refused delay=0s
  refused delay=1s
  refused attempts=1 delay=1s
  refused delay=5s max_delay=4s function=exponential
  refused attempts=1 interval=14s
  refused attempts=1 interval=15s
  refused attempts=3 interval=15s delay=10s

  broken exponential 7
  broken capped 5
  broken fibonacci 9
  broken constant 9
  broken spaced 5
  broken counted 12
  for name in 6 10; do broken "capped-$name" 7; done
  broken fibonacci-capped 8
  broken fibonacci-10 10
  broken exponential-drops 6
  broken exponential-drops-all 5
  broken fibonacci-drops 7
  broken fibonacci-drops-all 4
  for name in limited batch rolling; do broken "$name" 3; done
  broken no-room 1
  job exponential again -var delay=1s -var function=exponential
  job capped again -var delay=1s -var function=exponential -var max_delay=8s
  job fibonacci again -var delay=1s -var function=fibonacci
  job constant again
  job limited again -var function=exponential -var attempts=2
  job counted again -var delay=2s -var attempts=8
  # Its tasks last so long that only two attempts are ever within the interval.
  job spaced again -var attempts=3 -var interval=30s -var lasts=15
  # Theirs last a little less and more than `max_delay`.
  for name in 6 10; do job "capped-$name" again -var delay=1s -var function=exponential -var max_delay=8s -var "lasts=$name"; done
  job fibonacci-capped again -var delay=1s -var function=fibonacci -var max_delay=8s
  job fibonacci-10 again -var delay=1s -var function=fibonacci -var max_delay=8s -var lasts=10
  # Events leave the interval: some of them, and all. The next delays of the first two get longer than it.
  job exponential-drops again -var delay=2s -var function=exponential -var attempts=3 -var interval=40s -var lasts=14
  job exponential-drops-all again -var delay=2s -var function=exponential -var attempts=3 -var interval=30s -var lasts=32
  job fibonacci-drops again -var delay=3s -var function=fibonacci -var attempts=3 -var interval=30s -var lasts=10
  job fibonacci-drops-all again -var delay=3s -var function=fibonacci -var attempts=3 -var interval=30s -var lasts=32
  job batch again -var type=batch -var function=exponential -var attempts=2
  job rolling again -var tracked=true -var function=exponential
  job no-room again -var cpu=2000 -var delay=15s
  wait_for "no-room failed" newest no-room 1 failed
  job filler again -var cpu=2050
  job deployed again -var tracked=true -var function=exponential -var attempts=2
  job canary-again again -var tracked=true
  job canary-never again -var tracked=true -var attempts=-1
  for name in canary-{newer,failed}; do job "$name" again -var tracked=true; done
  job stop-running again -var tracked=true -var delay=1m
  job stop-waiting again -var delay=1m
  job stop-never again -var attempts=-1
  job stop-counts again -var attempts=1
  for name in deployed canary-{again,never,newer,failed} stop-running; do wait_for "$name deployed" deployed "$name"; done
  for name in stop-{waiting,never,counts}; do wait_for "$name running" runs "$name" 1; done

  broken deployed 3
  for name in canary-{again,newer,failed}; do job "$name" again -var tracked=true -var canary=1 -var v=1; done
  job canary-never again -var tracked=true -var canary=1 -var v=1 -var attempts=-1
  for name in canary-{again,never,newer,failed}; do wait_for "the canary of $name healthy" healthy "$name" 2; done
  broken canary-again 1
  broken canary-never 1
  job canary-newer again -var tracked=true -var canary=1 -var v=2
  fail_deployment canary-failed

  for name in stop-{waiting,never}; do broken "$name" 1; done
  for name in stop-{waiting,never}; do wait_for "$name failed" newest "$name" 1 failed; done
  for name in stop-{running,waiting,never,counts}; do stop_last "$name"; done
  wait_for "stop-counts again" newest stop-counts 2 running
  broken stop-counts 2

  wait_for "no-room blocked" holds "job/no-room/evaluations" 'any(.[]; .Status == "blocked")'
  sleep 5
  nomad job stop -detach filler >/dev/null
  # The promotion comes while the next failed one waits for its delay.
  wait_for "canary-again placed again" newest canary-again 3 running
  broken canary-again 1
  wait_for "canary-again failed again" newest canary-again 3 failed
  promote canary-again
  promote canary-never

  # These two run for longer than they were waited for, and fail then.
  wait_for "capped running" newest capped 6 running
  sleep 15
  broken capped 3
  wait_for "exponential running" newest exponential 8 running
  sleep 70
  broken exponential 1
  wait_for "exponential failed" newest exponential 8 failed
  wait_for "capped running again" newest capped 9 running
  wait_for "constant running" newest constant 10 running
  wait_for "fibonacci running" newest fibonacci 10 running
  wait_for "spaced running" newest spaced 6 running
  for name in 6 10; do wait_for "capped-$name running" newest "capped-$name" 8 running; done
  wait_for "fibonacci-capped running" newest fibonacci-capped 9 running
  wait_for "fibonacci-10 running" newest fibonacci-10 11 running
  wait_for "exponential-drops failed" newest exponential-drops 6 failed
  wait_for "exponential-drops-all failed" newest exponential-drops-all 5 failed
  wait_for "fibonacci-drops running" newest fibonacci-drops 8 running
  wait_for "fibonacci-drops-all running" newest fibonacci-drops-all 5 running
  wait_for "the evaluations done" quiet
}

# healthy_by_hand <job> <group>: a call says so of the newest allocation there.
healthy_by_hand() {
  local deployment
  deployment=$(deployment "$1")
  # shellcheck disable=SC2016 # jq expands these
  api "job/$1/allocations" | caller jq -c --arg group "$2" --arg id "$deployment" 'map(select(.TaskGroup == $group)) | max_by(.CreateIndex)
    | {DeploymentID: $id, HealthyAllocationIDs: [.ID]}' |
    api "deployment/allocation-health/$deployment" -X POST -d @- >/dev/null
  wait_for "the deployment of $1 successful" deployed "$1"
}
run_away() {
  local TWO name
  up calls
  second_client
  TWO=$(node_id client-2)
  only_first
  job open-failed away -var lost_after=1h -var health=manual
  job open-succeeded away -var lost_after=1h -var health=manual
  for name in failed succeeded; do job "healthy-$name" away -var lost_after=1h -var second=true; done
  for name in original replacement; do job "chain-$name" away -var lost_after=1h -var "reconcile=keep_$name"; done
  job old-word old-word
  for name in 1 2; do job "likes-$name" away -var lost_after=1h -var "likes=client-$name"; done
  for name in batch system sysbatch; do
    job "$name-plain" away -var "type=$name"
    job "$name-waits" away -var "type=$name" -var lost_after=1h
  done
  for name in chain-{original,replacement} old-word likes-{1,2}; do wait_for "$name deployed" deployed "$name"; done
  for name in open-{failed,succeeded} {batch,system,sysbatch}-{plain,waits}; do wait_for "$name running" runs "$name" 1; done
  both
  for name in failed succeeded; do
    wait_for "healthy-$name running" runs "healthy-$name" 2
    wait_for "healthy-$name healthy in one group" healthy "healthy-$name" 1
  done
  for name in chain-{original,replacement}; do podman exec codec-client-2 touch "/tmp/fail-$name"; done
  wait_for "the evaluations done" quiet
  mark gone
  podman pause codec-proxy >/dev/null
  wait_for "client-1 disconnected" node_is client-1 disconnected
  for name in chain-{original,replacement}; do wait_for "$name replaced twice" allocs "$name" 'length == 3 and .[-1].ClientStatus == "running"'; done
  mark "deployments end"
  fail_deployment open-failed
  fail_deployment healthy-failed
  healthy_by_hand open-succeeded g
  healthy_by_hand healthy-succeeded second
  wait_for "the evaluations done" quiet
  # One more evaluation, now that no deployment runs.
  for name in {open,healthy}-{failed,succeeded}; do nomad job eval -detach "$name" >/dev/null; done
  wait_for "the evaluations done" quiet
  sleep 20
  mark back
  podman unpause codec-proxy >/dev/null
  wait_for "client-1 ready again" node_is client-1 ready
  sleep 20
  wait_for "the evaluations done" quiet
}

# word <job> <file with its JSON>: what of the block is in it, for both words.
word() { mark "$1 sent $(caller jq -c '.Job.TaskGroups[0] | {MaxClientDisconnect, Disconnect}' <"$2")"; }
run_old_word() {
  local name
  up calls
  podman exec -i codec-server nomad job run -output - <"$HERE/old-word.nomad.hcl" >"$RAW/job.json"
  word by-cli "$RAW/job.json"
  job by-cli old-word
  caller jq -c '.Job |= (.ID = "by-json" | .Name = .ID)' <"$RAW/job.json" >"$RAW/by-json.json"
  word by-json "$RAW/by-json.json"
  api jobs -X PUT -d @- <"$RAW/by-json.json" >"$RAW/answer.json"
  mark "by-json warnings $(caller jq -c .Warnings <"$RAW/answer.json")"
  for name in by-cli by-json; do wait_for "$name deployed" deployed "$name"; done
  wait_for "the evaluations done" quiet
  podman pause codec-proxy >/dev/null
  wait_for "client-1 away" holds nodes 'any(.[]; .Status | IN("down", "disconnected"))'
  sleep 5
  wait_for "the evaluations done" quiet
}

one_run() { # name of the run
  new_raw "$1"
  mkdir -p "$RAW/conns-2"
  # Empty in a run with one client.
  touch "$RAW/conns-2/calls.jsonl"
  local run=${1%-2}
  "run_${run//-/_}"
  mark end
  finish
}

facts() {
  # The updates that the clients sent, of all runs together.
  if [ "$1" = updates ]; then
    local name time=${2#"$OUT/updates"}
    mkdir -p "$2/conns" "$2/conns-2"
    for name in "${RUNS[@]}"; do cat "$OUT/$name$time"/conns{,-2}/calls.jsonl; done >"$2/conns/calls.jsonl"
    for name in events.jsonl marks.txt conns-2/calls.jsonl; do : >"$2/$name"; done
  fi
  local calls=$2/conns/calls.jsonl calls2=$2/conns-2/calls.jsonl
  if [ "$1" = asks ]; then
    calls=$2/asked.jsonl calls2=$2/answered.jsonl
    cat "$2"/get{,-waiting}.calls.jsonl >"$calls"
    cat "$2"/get{,-waiting}.jsonl >"$calls2"
  fi
  "$ROOT/dev" jq -n --arg run "$1" --slurpfile events "$2/events.jsonl" --slurpfile calls "$calls" \
    --slurpfile calls2 "$calls2" --rawfile marks "$2/marks.txt" -f devenv/scripts/alloc-interop.jq
}

OUT=target/alloc-interop
RUNS=(fails lost cannot-fetch migrates drains returns systems replaces asks again away old-word)
make_runs "$@"
make_fixture allocs.json "Nomad 2.0.7 server and clients, ACLs off, no TLS" updates
