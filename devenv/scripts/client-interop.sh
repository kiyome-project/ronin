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
# `client interop: FAIL ...`) if the client does not live and work with it.
#   ronin    one server behind the proxy. The client gets ready within 30 s and
#            stays so for 5 minutes, without an allocation and with one that
#            runs. Jobs run: a batch job that ends, a service that gets healthy,
#            is updated and is stopped, a batch job that fails once, one that
#            waits for room. The client is down once stopped and ready once
#            started. A drain moves a service off to a second client, outlives a
#            restart of the first one and is complete once its batch job has
#            ended. Each call of the first client but `Status.Ping` has the node's
#            identity, and each allocation those of its tasks.
#   ronin-ttl  the same with identities of 60 s: the node's is renewed, and that
#            of a task is signed again. The client's agent is restarted and its
#            task runs on. Then the node is purged while its client runs: it
#            comes back, with an identity, and runs a job. The task that ran
#            before the purge has ended, and another one runs in its place.
#   ronin-3  three servers, without the proxy. A service runs on while the
#            leader is killed and the next one is stopped, and can be stopped.
#            A batch job that ends after each of the two is known to have ended.
# For the fixture each is made twice with one build, the second time as <run>-2:
#   devenv/scripts/client-interop.sh ronin ronin-ttl ronin-3 ronin-2 ronin-ttl-2 ronin-3-2
# All there is:
#   devenv/scripts/client-interop.sh [null-identity|calls|ronin[-2]|ronin-ttl[-2]|ronin-3[-2] ...] | facts
# Raw output in target/client-interop/<run>/, with tokens; an older one is kept
# beside it: conns/ (bytes and calls.jsonl), status.txt, marks.txt, the node,
# allocations, logs. Once the runs are there it writes their facts to
# fixtures/wire/rpc/nomad-2.0.7/: those of the first two to null-identity.json,
# those with ronin to client-on-ronin.json, with what differs between the two
# times; `facts` does only the latter.
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
cd "$ROOT"
RAW=''
# shellcheck source=spikes/codec-msgpack/capture/isolated.sh
. "$ROOT/spikes/codec-msgpack/capture/isolated.sh"
OUT=target/client-interop
RUNS=(ronin ronin-ttl ronin-3)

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

finish() { save_logs; cleanup; }

run() {
  new_raw "$1"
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
# node <number>: `<id> <status> <eligibility> <drain>` of the first client's node.
node() {
  api "$1" 'nodes?stale' | "${JQ[@]}" -r '.[] | select(.Name == "client-1") | "\(.ID) \(.Status) \(.SchedulingEligibility) \(.Drain)"'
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
# sees <number> <path> <jq filter>: whether it holds for what this server answers.
sees() { api "$1" "$2" 2>/dev/null | "${JQ[@]}" -e "$3" >/dev/null; }
# allocs <number> <job> <jq filter on the list of its allocations, oldest first>
allocs() { sees "$1" "job/$2/allocations" "sort_by(.CreateIndex) | $3"; }
# job <number> <name> <type> <shell script> [jq filter on its group]: registers
# a job with one raw_exec task, in the node pool POOL.
POOL=default
job() {
  local body
  # shellcheck disable=SC2016 # jq expands these
  body=$("${JQ[@]}" -nc --arg name "$2" --arg type "$3" --arg script "$4" --arg pool "$POOL" '{Job: {ID: $name, Name: $name, Type: $type, NodePool: $pool,
    Datacenters: ["dc1"], TaskGroups: [{Name: "g", Count: 1, Tasks: [{Name: "t", Driver: "raw_exec",
      Config: {command: "/bin/sh", args: ["-c", $script]}, Resources: {CPU: 50, MemoryMB: 32}}]} | '"${5:-.}"']}}')
  api "$1" jobs -X PUT -d "$body" >/dev/null
}
# service <number> <name> <shell script>
service() {
  job "$1" "$2" service "$3" '.Update = {MaxParallel: 1, HealthCheck: "task_states", MinHealthyTime: 5000000000,
    HealthyDeadline: 60000000000, ProgressDeadline: 120000000000}'
}
# serve <number> <name>: a service that runs and gets healthy.
serve() {
  service "$1" "$2" 'sleep 3600'
  within 30 "$2 running" allocs "$1" "$2" 'length == 1 and .[0].ClientStatus == "running"'
  within 30 "$2 healthy" allocs "$1" "$2" '.[0].DeploymentStatus.Healthy == true'
  within 30 "the deployment of $2 successful" sees "$1" "job/$2/deployments" 'map(.Status) == ["successful"]'
}
# dead <number> <job>
dead() { sees "$1" "job/$2" '.Status == "dead"'; }
# stopped <number> <job> [how many allocations it has, or 1]: stops it, and they end.
stopped() {
  api "$1" "job/$2" -X DELETE >/dev/null
  within 30 "$2 stopped" allocs "$1" "$2" "length == ${3:-1}"' and all(.[]; .DesiredStatus == "stop" and .ClientStatus == "complete")'
  within 30 "$2 dead" dead "$1" "$2"
}
# running_since <number> <job>: which allocation runs, and since when its task does.
running_since() {
  api "$1" "job/$2/allocations" | "${JQ[@]}" -r '.[] | select(.ClientStatus == "running" and .DesiredStatus == "run")
    | "\(.ID) \(.TaskStates.t | "\(.StartedAt) \(.Restarts)")"'
}
# runs_on <number> <job> <what running_since said before>
runs_on() { [ "$(running_since "$1" "$2" 2>/dev/null)" = "$3" ]; }
# lasts <name>: a batch job that runs until `ends_now` lets it end.
lasts() {
  job 0 "$1" batch "until [ -e /tmp/$1 ]; do sleep 1; done"
  within 30 "$1 running" allocs 0 "$1" 'map(.ClientStatus) == ["running"]'
}
# ends_now <number> <name>: and the leader gets to know it.
ends_now() {
  podman exec codec-client touch "/tmp/$2"
  within 30 "$2 complete" allocs "$1" "$2" 'map(.ClientStatus) == ["complete"]'
  within 30 "$2 dead" dead "$1" "$2"
}
# told: the calls of the first client, without tokens.
told() { "${JQ[@]}" -sc "$(cat devenv/scripts/client-calls.jq)" <"$RAW/conns/calls.jsonl"; }
told_that() { told | "${JQ[@]}" -e "$1" >/dev/null; } # jq filter
# identified <times>: the client registered so often without a token, and got an
# identity for it. Since the last time all its calls have its newest identity, but
# for `Status.Ping`, with which it looks for a server, and after a purge those of
# the first second. None was refused, and each allocation that it fetched has an
# identity for each of its tasks.
# shellcheck disable=SC2016 # jq expands these
identified() {
  told_that 'map(.method == "Node.Register" and .token == "empty") | indices(true) | length == '"$1" &&
    told_that '(map(.method == "Node.Register" and .token == "empty") | rindex(true)) as $at | .[$at].identity as $got
      | .[$at + 1:] | map(select(.method != "Status.Ping")) | $got != null and (map(.fetched // 0) | add) > 0
      and all(.[]; (.error == "" or .error == null) and (.bare // 0) == 0
        and if .token == "identity" then .uses >= ([.had, $got] | max) else '"$1"' > 1 and .token == "node secret" and .had < $got end)'
}
# state_at <number>: what this server holds now, for the facts.
state_at() {
  local what
  for what in jobs allocations evaluations deployments; do api "$1" "$what" >"$RAW/$what.json"; done
}
client_calls() { grep -c '"dir":"c2s"' "$RAW/conns/calls.jsonl"; }
# cpu <what>: a line `<time> <what> <ticks>` of the server's CPU time, 100 a second.
cpu() {
  podman exec codec-server cat /proc/1/stat | awk -v t="$(date +%s)" -v w="$1" '{print t, w, $14 + $15}' >>"$RAW/cpu.txt"
}

# The commit that ronin is built from; if its source was changed, with a mark and
# the hash of the changes to files that git knows.
revision() {
  local source=(crates Cargo.toml Cargo.lock .cargo rust-toolchain.toml) dirty=''
  [ -z "$(git status --porcelain -- "${source[@]}")" ] ||
    dirty="-dirty-$(git diff HEAD -- "${source[@]}" | git hash-object --stdin)"
  echo "$(git rev-parse HEAD)$dirty"
}
ronin_prepare() { # run
  new_raw "$1"
  revision >"$RAW/revision"
  "$ROOT/dev" cargo build -q --locked -p ronin
  isolated_prepare
  KEY=$(head -c 32 /dev/urandom | base64)
  # No agent: jq for the answers, kept, as a container takes its time to start.
  podman run -d --name codec-jq "${ISOLATED[@]}" --entrypoint sleep "$DEV_IMAGE" 1800 >/dev/null
}

run_ronin() {
  local registered calls since node
  ronin_prepare "$1"
  ronin_up 0 1
  within 30 "a leader" leads 0 >/dev/null
  proxy_up codec-proxy 10.89.77.20 10.89.77.10:4647 "$RAW/conns" as=10.89.77.10:4647=10.89.77.20:4647
  client_up codec-client 10.89.77.30 /capture/client.hcl -log-level=DEBUG -node=client-1
  within 30 "the node ready" is 0 ready
  ID=$(node 0 | cut -d' ' -f1)
  mark idle
  cpu idle
  stays_ready 0 120
  cpu -

  mark ends
  job 0 ends batch 'exit 0'
  within 30 "ends complete" allocs 0 ends 'length == 1 and (.[0] | .ClientStatus == "complete"
    and (.TaskStates.t.Events[-1] | .Type == "Terminated" and .ExitCode == 0))'
  within 30 "ends dead" dead 0 ends
  mark serves
  serve 0 serves
  since=$(running_since 0 serves)
  [ -n "$since" ] || fail "no start of serves to compare with"
  mark running
  cpu running
  calls=$(client_calls)
  stays_ready 0 180
  cpu -
  calls=$(($(client_calls) - calls))
  # 4 a minute were seen, and 200 and more of a client that could not fetch.
  [ "$calls" -le 60 ] || fail "$calls calls in 3 minutes of a client whose allocation runs"
  runs_on 0 serves "$since" || fail "serves did not run on"
  mark update
  service 0 serves 'sleep 3601'
  within 60 "serves replaced" allocs 0 serves 'map([.JobVersion, .DesiredStatus, .ClientStatus]) == [[0, "stop", "complete"], [1, "run", "running"]]'
  within 30 "the new serves healthy" allocs 0 serves '.[1].DeploymentStatus.Healthy == true'
  within 30 "the deployment of the new serves successful" sees 0 job/serves/deployments \
    'sort_by(.JobVersion) | map([.JobVersion, .Status]) == [[0, "successful"], [1, "successful"]]'
  mark stop
  stopped 0 serves 2

  mark fails
  job 0 fails batch '[ -e /tmp/failed ] && exit 0; touch /tmp/failed; exit 1' '.RestartPolicy = {Attempts: 0, Mode: "fail",
    Interval: 10000000000, Delay: 1000000000} | .ReschedulePolicy = {Attempts: 1, Interval: 3600000000000,
    Delay: 5000000000, DelayFunction: "constant", Unlimited: false}'
  within 60 "fails replaced" allocs 0 fails 'map(.ClientStatus) == ["failed", "complete"] and .[1].RescheduleTracker.Events[0].PrevAllocID == .[0].ID'
  within 30 "fails dead" dead 0 fails

  # Each needs more than half of the node.
  mark room
  job 0 first batch 'sleep 15' '.Tasks[0].Resources.CPU = 3000'
  within 30 "first running" allocs 0 first '.[0].ClientStatus == "running"'
  job 0 second batch 'exit 0' '.Tasks[0].Resources.CPU = 3000'
  within 10 "second waiting" sees 0 job/second/evaluations 'any(.[]; .Status == "blocked")'
  allocs 0 second 'length == 0' || fail "second was placed beside first"
  node=$(api 0 "node/$ID" | "${JQ[@]}" .ModifyIndex)
  within 60 "second complete" allocs 0 second 'map(.ClientStatus) == ["complete"]'
  allocs 0 first 'map(.ClientStatus) == ["complete"]' || fail "second did not wait for first"
  sees 0 "node/$ID" ".ModifyIndex == $node" || fail "the node changed while second waited"

  mark down
  podman stop -t 10 codec-client >/dev/null
  # The longest TTL and the grace are 30 s.
  within 45 "the stopped client down" is 0 down
  mark again
  podman start codec-client >/dev/null
  within 30 "the client ready again" is 0 ready
  stays_ready 0 20

  # The batch job may end by itself, so it keeps the drain going.
  mark place
  serve 0 moves
  job 0 stays batch 'sleep 3600'
  within 30 "stays running" allocs 0 stays 'map(.ClientStatus) == ["running"]'
  proxy_up codec-proxy-2 10.89.77.21 10.89.77.10:4647 "$RAW/conns-2" as=10.89.77.10:4647=10.89.77.21:4647
  client_up codec-client-2 10.89.77.31 /capture/client-2.hcl -log-level=DEBUG -node=client-2
  within 30 "the second client ready" sees 0 nodes 'any(.[]; .Name == "client-2" and .Status == "ready")'
  mark drain
  api 0 "node/$ID/drain" -X PUT -d '{"DrainSpec": {"Deadline": 3600000000000}}' >"$RAW/drain.json"
  # That the other one runs is not demanded: ronin does not serve yet what its
  # client asks for first (to come in M3b).
  within 60 "moves off the node" allocs 0 moves 'map([.NodeName, .DesiredStatus]) == [["client-1", "stop"], ["client-2", "run"]]
    and .[0].ClientStatus == "complete"'
  drained "$RAW/drained-before.json"
  "${JQ[@]}" -e '.SchedulingEligibility == "ineligible" and .Drain and .LastDrain.Status == "draining"' \
    <"$RAW/drained-before.json" >/dev/null || fail "the node does not drain: $RAW/drained-before.json"
  since=$(running_since 0 stays)
  [ -n "$since" ] || fail "no start of stays to compare with"
  mark restart
  # Not long enough to be down: that would lose the allocation, and so end the
  # drain. Its task ends with the container, and the client starts it again.
  registered=$(registrations)
  podman restart -t 10 codec-client >/dev/null
  within 30 "the drained client registered again" registered_after "$registered"
  within 30 "the drained client ready" is 0 ready
  mark back
  stays_ready 0 20
  drained "$RAW/drained-after.json"
  cmp "$RAW/drained-before.json" "$RAW/drained-after.json" >&2 || fail "the drain did not outlive a restart"
  [ "$(running_since 0 stays | cut -d' ' -f1)" = "${since%% *}" ] || fail "stays did not run on after the restart"
  mark finish
  stopped 0 stays
  within 30 "the drain complete" sees 0 "node/$ID" '.DrainStrategy == null and .LastDrain.Status == "complete"'
  drained "$RAW/drained-end.json"
  within 10 "all calls with the node's identity" identified 1
  told >"$RAW/told.json"
  api 0 "node/$ID" >"$RAW/node.json"
  state_at 0
  mark end
}

# The task of the job `signs`, as the client's container sees it.
task() { podman exec codec-client pgrep -f 'sleep 3600'; }
# none_of <process IDs, one a line>: the task runs, and as none of these.
none_of() {
  local now
  now=$(task) && ! grep -qxF -- "$1" <<<"$now"
}
run_ronin_ttl() {
  local POOL=short since task registered calls
  ronin_prepare "$1"
  ronin_up 0 1
  within 30 "a leader" leads 0 >/dev/null
  api 0 node/pools -X PUT -d '{"Name": "short", "NodeIdentityTTL": 60000000000}' >/dev/null
  proxy_up codec-proxy 10.89.77.20 10.89.77.10:4647 "$RAW/conns" as=10.89.77.10:4647=10.89.77.20:4647
  # As client_up, but the agent can end without its container, and so without its tasks.
  # shellcheck disable=SC2016 # the container's shell expands it
  start_agent codec-client --ip 10.89.77.30 --privileged \
    -v "$HERE:/capture:ro,Z" -v "$ROOT/devenv/reference/entrypoint.sh:/entrypoint.sh:ro,Z" \
    --entrypoint /bin/sh "$NOMAD_IMAGE" -c 'while :; do /entrypoint.sh "$@"; sleep 1; done' sh \
    agent -config /capture/client.hcl -log-level=DEBUG -node=client-1 -node-pool=short
  within 30 "the node ready" is 0 ready
  ID=$(node 0 | cut -d' ' -f1)
  mark signs
  job 0 signs service 'sleep 3600' '.Tasks[0].Identities = [{Name: "extra", Audience: ["example"], TTL: 60000000000}]'
  within 30 "signs running" allocs 0 signs 'map(.ClientStatus) == ["running"]'
  within 120 "the task's identity signed three times" told_that 'map(.signed.extra // empty) | unique | length >= 3'
  within 150 "the node's identity renewed twice, and used" told_that 'any(.[]; .uses >= 3)'

  since=$(running_since 0 signs)
  task=$(task)
  [[ -n "$since" && -n "$task" ]] || fail "no start of signs to compare with"
  mark restart
  registered=$(registrations)
  # The oldest: its tasks have processes of that name too.
  podman exec codec-client sh -c 'kill "$(pgrep -o -x nomad)"'
  within 30 "the client registered again" registered_after "$registered"
  within 30 "the client ready" is 0 ready
  stays_ready 0 20
  [ "$(task)" = "$task" ] || fail "the task did not outlive its agent"
  runs_on 0 signs "$since" || fail "signs did not run on"
  allocs 0 signs 'length == 1' || fail "signs was replaced"
  within 10 "all calls with the node's identity" identified 1

  mark purge
  calls=$(told | "${JQ[@]}" length) || fail "the calls before the purge cannot be counted"
  api 0 "node/$ID/purge" -X PUT >/dev/null
  within 30 "the purged node refused with its secret" told_that \
    ".[$calls:]"' | any(.[]; .method == "Node.Register" and .token == "node secret" and .error == "Permission denied")'
  within 60 "the purged node registered without a token" told_that \
    ".[$calls:]"' | any(.[]; .method == "Node.Register" and .token == "empty" and .identity)'
  within 30 "the purged node ready" is 0 ready
  mark after
  job 0 after batch 'exit 0'
  within 30 "after complete" allocs 0 after 'map(.ClientStatus) == ["complete"]'
  within 30 "after dead" dead 0 after
  within 30 "signs replaced" allocs 0 signs 'map([.DesiredStatus, .ClientStatus]) == [["stop", "complete"], ["run", "running"]]'
  within 30 "the task from before the purge gone" none_of "$task"
  stays_ready 0 20
  within 10 "all calls with the new identity" identified 2
  told >"$RAW/told.json"
  state_at 0
  mark end
}

run_ronin_3() {
  local n first second asked since
  ronin_prepare "$1"
  for n in 0 1 2; do ronin_up "$n" 3; done
  within 60 "a leader" leads 0 >/dev/null
  client_up codec-client 10.89.77.30 /capture/client-three.hcl -log-level=DEBUG -node=client-1
  within 30 "the node ready" is 0 ready
  mark serves
  serve 0 serves
  since=$(running_since 0 serves)
  [ -n "$since" ] || fail "no start of serves to compare with"
  lasts killed
  lasts stopped
  mark running
  stays_ready 0 30
  first=$(leads 0) || fail "no leader"
  asked=$(((first + 1) % 3))
  mark kill
  podman kill "${SERVERS[$first]}" >/dev/null
  within 30 "another leader after the kill" other_leads "$asked" "$first"
  mark elected
  ends_now "$asked" killed
  stays_ready "$asked" 60
  within 10 "serves running on after the kill" runs_on "$asked" serves "$since"
  podman start "${SERVERS[$first]}" >/dev/null
  within 60 "the killed server back" leads "$first" >/dev/null
  stays_ready "$first" 15
  second=$(leads "$asked") || fail "no leader"
  mark stop
  podman stop -t 20 "${SERVERS[$second]}" >/dev/null
  asked=$(((second + 1) % 3))
  within 30 "another leader after the stop" other_leads "$asked" "$second"
  mark reelected
  ends_now "$asked" stopped
  stays_ready "$asked" 60
  within 10 "serves running on after the stop" runs_on "$asked" serves "$since"
  mark job-stop
  stopped "$asked" serves
  state_at "$asked"
  # Each election gives every node 5 minutes, so `ready` alone does not show
  # that the last leader hears this client. That it misses it soon does.
  mark client-stop
  podman stop -t 10 codec-client >/dev/null
  within 45 "the client down at the last leader" is "$asked" down
  mark end
}

# The facts of a run with ronin, for make_fixture; ronin-3 has no proxies.
facts() {
  local name given=()
  for name in calls:conns/calls.jsonl calls2:conns-2/calls.jsonl told:told.json before:drained-before.json drain:drained-end.json; do
    given+=(--slurpfile "${name%%:*}" "$([ -f "$2/${name#*:}" ] && echo "$2/${name#*:}" || echo /dev/null)")
  done
  for name in jobs allocations evaluations deployments; do given+=(--slurpfile "$name" "$2/$name.json"); done
  for name in cpu:cpu.txt marks:marks.txt status:status.txt log:client.log; do
    given+=(--rawfile "${name%%:*}" "$([ -f "$2/${name#*:}" ] && echo "$2/${name#*:}" || echo /dev/null)")
  done
  "$ROOT/dev" jq -n --arg run "$1" "${given[@]}" -f devenv/scripts/client-on-ronin.jq
}

[ $# -gt 0 ] || set -- null-identity calls
for mode in "$@"; do
  case $mode in
    null-identity | calls) run "$mode" ;;
    ronin | ronin-2) run_ronin "$mode" ;;
    ronin-ttl | ronin-ttl-2) run_ronin_ttl "$mode" ;;
    ronin-3 | ronin-3-2) run_ronin_3 "$mode" ;;
    facts) continue ;;
    *) echo "no run $mode" >&2; exit 2 ;;
  esac
  finish
done

# The facts of the two runs without ronin.
null_identity() {
  local mode dir
  for mode in null-identity calls; do
    dir="$OUT/$mode"
    [ -f "$dir/client.log" ] || { echo "no run $mode yet, so no fixture"; return 0; }
    "$ROOT/dev" jq -n --slurpfile calls "$dir/conns/calls.jsonl" --rawfile marks "$dir/marks.txt" \
      --rawfile status "$dir/status.txt" --rawfile log "$dir/client.log" \
      --slurpfile before "$dir/allocations-before.json" --slurpfile purged "$dir/allocations-purged.json" \
      --slurpfile restarted "$dir/allocations-restarted.json" -f devenv/scripts/client-interop.jq >"$dir/facts.json"
  done
  # shellcheck disable=SC2016 # jq expands these
  "$ROOT/dev" jq -n --slurpfile n "$OUT/null-identity/facts.json" --slurpfile c "$OUT/calls/facts.json" \
    '{reference: "Nomad 2.0.7 server and client, ACLs off, no TLS", recorded_by: "devenv/scripts/client-interop.sh",
      null_identity: $n[0], control: $c[0]}' >"$OUT/null-identity.json"
  to_fixtures "$OUT/null-identity.json" null-identity.json
}

lock
# A fixture of an older pass than the raw output is not changed unasked. This one
# is first: make_fixture may refuse the runs with ronin.
[[ " $* " != *" null-identity "* && " $* " != *" calls "* ]] || null_identity
make_fixture client-on-ronin.json "Nomad 2.0.7 clients, ronin as the server, ACLs off, no TLS"
