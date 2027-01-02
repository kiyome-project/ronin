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
# Five more runs have ronin as the server, and fail (exit status 1, a line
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
#   ronin-3  three servers and two clients, without a proxy. A service runs on
#            while the leader is killed and the next one is stopped, and can be
#            stopped. A batch job that ends after each of the two is known to have
#            ended. Each time a replacement waits on the second client for the end of
#            the one before, and that client asks about it while nobody leads.
#   ronin-moves  one server and two clients, each behind a proxy. Services with
#            one and three allocations and a `system` job on the only node: it
#            drains, which is cancelled, drains until its deadline, and is made
#            eligible. A drain stops the `system` job last. Then
#            there is the second node: two tasks fail, one while its deployment
#            runs; the first node drains; the second client is killed, and comes
#            back. Each time all run again on the other node, also a job with
#            `migrate = true`, whose data comes along from the node that drains. A
#            job that is changed in place reaches its client, and its task runs on.
#            Last, an allocation is collected while the other client waits for its
#            end. No task started before the one before it had ended. The CLI pauses,
#            resumes, promotes and fails deployments meanwhile, and the counts of all
#            deployments are right, but for those of the last two jobs, which nothing
#            looks at.
#   ronin-away  three servers and two clients, without a proxy. The first client is
#            paused three times until its node has missed its heartbeat, and goes on:
#            in time for its jobs but the one with a short `lost_after`, and one of them
#            is changed in place meanwhile, which its client gets to know; too late for
#            all of them; and after the leader was killed while two jobs wait for a
#            replacement and one for the end of its `lost_after`. Meanwhile a task
#            on the second client fails four times, with longer and longer delays.
#            Each time the allocation is left that the job's `disconnect` block
#            says, and only for the time of the return two tasks of a job run.
# For the fixture each is made twice with one build, the second time as <run>-2:
#   devenv/scripts/client-interop.sh ronin{,-ttl,-3,-moves,-away}{,-2}
# All there is:
#   devenv/scripts/client-interop.sh [null-identity|calls|ronin[-2]|ronin-ttl[-2]|ronin-3[-2]|ronin-moves[-2]|ronin-away[-2] ...] | facts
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
RUNS=(ronin ronin-ttl ronin-3 ronin-moves ronin-away)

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

# The process of `hands`, while it runs beside the rest.
HANDS=''
finish() {
  # It would go on, into the next run's directory.
  if [ -n "$HANDS" ]; then
    kill "$HANDS" 2>/dev/null || true
    wait "$HANDS" 2>/dev/null || true
  fi
  save_logs
  cleanup
}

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
  state_at 0 2>/dev/null || true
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
  for what in nodes jobs allocations evaluations deployments; do api "$1" "$what" >"$RAW/$what.json"; done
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
  within 60 "moves on the other node" allocs 0 moves 'map([.NodeName, .DesiredStatus, .ClientStatus])
    == [["client-1", "stop", "complete"], ["client-2", "run", "running"]]'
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

# moves_while <number of the server asked> <job> <command...>: an allocation of the
# job is stopped on the first client, and the command ends the leader. The client of
# the replacement hears of it after that.
moves_while() {
  local asked=$1 name=$2 old
  shift 2
  old=$(api "$asked" "job/$name/allocations" | "${JQ[@]}" -r '.[0].ID')
  podman pause codec-client-2 >/dev/null
  api "$asked" "allocation/$old/stop" -X PUT >/dev/null
  within 10 "a replacement for $name" allocs "$asked" "$name" '.[1].NodeName == "client-2"'
  echo "$name $(uptime)" >>"$RAW/leaderless.txt"
  "$@" >/dev/null &
  sleep 1
  podman unpause codec-client-2 >/dev/null
  wait "$!"
}
run_ronin_3() {
  local n first second asked since ONE name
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
  for name in moved-killed moved-stopped; do
    mover "$name"
    within 30 "$name running" up_on "$name" client-1 1
  done
  client_up codec-client-2 10.89.77.31 /capture/client-three-2.hcl -log-level=DEBUG -node=client-2
  within 30 "the second client ready" sees 0 nodes 'any(.[]; .Name == "client-2" and .Status == "ready")'
  ONE=$(node 0 | cut -d' ' -f1)
  eligible "$ONE" ineligible
  mark running
  stays_ready 0 30
  first=$(leads 0) || fail "no leader"
  asked=$(((first + 1) % 3))
  mark kill
  moves_while "$asked" moved-killed podman kill "${SERVERS[$first]}"
  within 30 "another leader after the kill" other_leads "$asked" "$first"
  mark elected
  ends_now "$asked" killed
  within 90 "moved-killed on the second client" allocs "$asked" moved-killed '.[1].ClientStatus == "running"'
  stays_ready "$asked" 60
  within 10 "serves running on after the kill" runs_on "$asked" serves "$since"
  podman start "${SERVERS[$first]}" >/dev/null
  within 60 "the killed server back" leads "$first" >/dev/null
  stays_ready "$first" 15
  second=$(leads "$asked") || fail "no leader"
  mark stop
  asked=$(((second + 1) % 3))
  moves_while "$asked" moved-stopped podman stop -t 20 "${SERVERS[$second]}"
  within 30 "another leader after the stop" other_leads "$asked" "$second"
  mark reelected
  ends_now "$asked" stopped
  within 90 "moved-stopped on the second client" allocs "$asked" moved-stopped '.[1].ClientStatus == "running"'
  stays_ready "$asked" 60
  within 10 "serves running on after the stop" runs_on "$asked" serves "$since"
  mark job-stop
  stopped "$asked" serves
  state_at "$asked"
  ran
  # Each election gives every node 5 minutes, so `ready` alone does not show
  # that the last leader hears this client. That it misses it soon does.
  mark client-stop
  podman stop -t 10 codec-client >/dev/null
  within 45 "the client down at the last leader" is "$asked" down
  mark end
}

# The task of `mover`. It writes when it starts and ends to /tmp/ran of its
# client, by a clock that all containers share, with the number of starts that
# its data has seen and the sum of the rest of it. What it finds no data of an
# earlier start in gets a small file in a folder and one of 8 MB, both of its own.
# It takes 3 s to stop, so that a wait for its end shows, and fails on a client
# that has /tmp/fail-<job>.
# shellcheck disable=SC2016 # the task's shell expands it
MOVER='say() { echo "$1 $NOMAD_JOB_NAME $NOMAD_ALLOC_ID $(cut -d" " -f1 /proc/uptime) $2" >>/tmp/ran; }
trap "sleep 3; say end; exit 0" INT TERM
cd "$NOMAD_ALLOC_DIR/data"
if [ ! -e starts ]; then
  mkdir -p one/two; echo "$NOMAD_ALLOC_ID" >one/two/small; head -c 8000000 /dev/urandom >big
fi
echo started >>starts
say start "$(grep -c started starts) $(sha256sum one/two/small big | sha256sum | cut -d" " -f1)"
while [ ! -e "/tmp/fail-$NOMAD_JOB_NAME" ]; do sleep 1; done
sleep 1; say end; exit 1'
# mover <name> [jq filter on its group]: a service with that task.
mover() {
  job 0 "$1" service "$MOVER" '.Update = {MaxParallel: 1, HealthCheck: "task_states", MinHealthyTime: 1000000000,
      HealthyDeadline: 60000000000, ProgressDeadline: 120000000000}
    | .Migrate = {MaxParallel: 1, HealthCheck: "task_states", MinHealthyTime: 1000000000, HealthyDeadline: 60000000000}
    | .RestartPolicy = {Attempts: 0, Mode: "fail", Interval: 10000000000, Delay: 1000000000}
    | .ReschedulePolicy = {Delay: 8000000000, DelayFunction: "constant", MaxDelay: 0, Unlimited: true}
    | .Tasks[0].KillTimeout = 20000000000 | '"${2:-.}"
}
# up_on <job> <node> <how many>: all that are wanted run there and are healthy.
up_on() {
  allocs 0 "$1" "map(select(.DesiredStatus == \"run\" and .ClientStatus != \"failed\")) | length == $3
    and all(.[]; .ClientStatus == \"running\" and .NodeName == \"$2\" and .DeploymentStatus.Healthy == true)"
}
# deployed <job> <how many deployments> <status> <placed> <healthy> <unhealthy>: of the newest.
deployed() {
  sees 0 "job/$1/deployments" "length == $2 and (max_by(.CreateIndex) | [.Status, (.TaskGroups.g
    | .PlacedAllocs, .HealthyAllocs, .UnhealthyAllocs)] == [\"$3\", $4, $5, $6])"
}
eligible() { api 0 "node/$1/eligibility" -X PUT -d "{\"Eligibility\": \"$2\"}" >/dev/null; } # node, eligible or ineligible
drain() { api 0 "node/$1/drain" -X PUT -d "$2" >/dev/null; }                                 # node, request
drain_done() { sees 0 "node/$1" '.DrainStrategy == null and .LastDrain.Status == "complete" and .SchedulingEligibility == "ineligible"'; }
# A real CLI, which asks ronin.
cli() { podman exec -e NOMAD_ADDR=http://10.89.77.10:4646 codec-client nomad "$@"; }
by_hand() { # pause, resume, promote or fail the newest deployment of `hand`
  local id
  id=$(api 0 job/hand/deployments | "${JQ[@]}" -r 'max_by(.CreateIndex).ID')
  cli deployment "$1" ${2:+"$2"} "$id" >>"$RAW/by-hand.txt" 2>&1 || fail "nomad deployment $1: $(tail -1 "$RAW/by-hand.txt")"
}
# no_canary <ID>: the second client got this allocation with a deployment whose canary it is not.
no_canary() {
  grep '"dir":"s2c"' "$RAW/conns-2/calls.jsonl" | grep "\"$1\"" |
    "${JQ[@]}" -se "any(.[].body.Allocs? | arrays | .[]; .ID == \"$1\" and .DeploymentStatus.Canary == false)" >/dev/null
}
# Three versions after the first, each changed by hand while it is rolled out.
hands() {
  local canary group='.Count = 3 | .Update = {MaxParallel: 1, HealthCheck: "task_states", MinHealthyTime: 4000000000,
    HealthyDeadline: 60000000000, ProgressDeadline: 120000000000}'
  job 0 hand service 'sleep 3600' "$group"
  within 60 "hand deployed" deployed hand 1 successful 3 3 0
  job 0 hand service 'sleep 3601' "$group"
  within 30 "one of the second hand placed" deployed hand 2 running 1 0 0
  by_hand pause
  within 30 "it healthy, and the deployment paused" deployed hand 2 paused 1 1 0
  sleep 4
  deployed hand 2 paused 1 1 0 || fail "the paused deployment of hand went on"
  by_hand resume
  within 60 "the resumed hand deployed" deployed hand 2 successful 3 3 0
  job 0 hand service 'sleep 3602' "$group | .Update.Canary = 1"
  within 30 "the canary of hand healthy" deployed hand 3 running 1 1 0
  canary=$(api 0 job/hand/deployments | "${JQ[@]}" -r 'max_by(.CreateIndex).TaskGroups.g.PlacedCanaries[0]')
  ! no_canary "$canary" || fail "the canary of hand came to its client as none"
  by_hand promote -detach
  within 30 "the promoted canary at its client, as none" no_canary "$canary"
  within 60 "the promoted hand deployed" deployed hand 3 successful 3 3 0
  sees 0 job/hand/deployments 'max_by(.CreateIndex).TaskGroups.g | .Promoted and (.PlacedCanaries | length) == 1' ||
    fail "hand has no canary that was promoted"
  job 0 hand service 'sleep 3603' "$group"
  within 30 "one of the fourth hand placed" deployed hand 4 running 1 0 0
  by_hand fail -detach
  # Its client goes on to report the one that runs.
  within 30 "it healthy, and the deployment failed" deployed hand 4 failed 1 1 0
  sleep 4
  deployed hand 4 failed 1 1 0 || fail "the failed deployment of hand went on"
  api 0 job/hand -X DELETE >/dev/null
  within 30 "hand dead" dead 0 hand
}
# waited_for <ID>: the second client waits for the end of this allocation.
waited_for() {
  grep '"dir":"c2s"' "$RAW/conns-2/calls.jsonl" | grep '"ServiceMethod":"Alloc.GetAlloc"' |
    "${JQ[@]}" -se "any(.[]; .body.AllocID == \"$1\" and .body.MinQueryIndex > 0)" >/dev/null
}
# fetched <job> <version>: the first client got its allocation with this version of the job.
fetched() {
  grep '"dir":"s2c"' "$RAW/conns/calls.jsonl" | grep "\"$1\"" |
    "${JQ[@]}" -se "any(.[].body.Allocs? | arrays | .[]; .JobID == \"$1\" and .Job.Version == $2)" >/dev/null
}
gone() { [ "$(podman exec codec-server curl -s -m 5 -o /dev/null -w '%{http_code}' "http://10.89.77.10:4646/v1/allocation/$1")" = 404 ]; }
uptime() { podman exec codec-jq cut -d' ' -f1 /proc/uptime; }
run_ronin_moves() {
  local TWO name old since
  ronin_prepare "$1"
  ronin_up 0 1
  within 30 "a leader" leads 0 >/dev/null
  proxy_up codec-proxy 10.89.77.20 10.89.77.10:4647 "$RAW/conns" as=10.89.77.10:4647=10.89.77.20:4647
  client_up codec-client 10.89.77.30 /capture/client.hcl -config /capture/client-acl.hcl -log-level=DEBUG -node=client-1
  within 30 "the node ready" is 0 ready
  ID=$(node 0 | cut -d' ' -f1)

  mark only
  mover three '.Count = 3'
  mover one
  within 30 "three deployed" deployed three 1 successful 3 3 0
  within 30 "one deployed" deployed one 1 successful 1 1 0
  job 0 sys system 'sleep 3600'
  within 30 "sys running" allocs 0 sys 'map(.ClientStatus) == ["running"]'
  drain "$ID" '{"DrainSpec": {"Deadline": 3600000000000}}'
  within 30 "one stopped without another node" allocs 0 one 'map([.DesiredStatus, .ClientStatus]) == [["stop", "complete"]]'
  # shellcheck disable=SC2016 # jq expands it
  local ended='map(select(.DesiredStatus == "stop" and .ClientStatus == "complete")) | length == '
  within 30 "one of three stopped" allocs 0 three "$ended 1"
  sleep 5
  allocs 0 three 'map(select(.DesiredStatus == "run" and .ClientStatus == "running")) | length == 2' ||
    fail "the drain stopped more than one of three"
  allocs 0 sys 'map([.DesiredStatus, .ClientStatus]) == [["run", "running"]]' || fail "the drain stopped sys before the others"
  mark cancel
  drain "$ID" '{"DrainSpec": null, "MarkEligible": true}'
  within 30 "three back" up_on three client-1 3
  within 30 "one back" up_on one client-1 1
  # Two of three were left, and none of one.
  within 30 "three without a new deployment" deployed three 1 successful 3 3 0
  within 30 "one with a new deployment" deployed one 2 successful 1 1 0
  mark deadline
  drain "$ID" '{"DrainSpec": {"Deadline": 15000000000}}'
  within 45 "the drain done at its deadline" drain_done "$ID"
  allocs 0 three "$ended 4" || fail "three was not stopped at the deadline"
  allocs 0 sys 'map([.DesiredStatus, .DesiredDescription, .ClientStatus])
    == [["stop", "alloc not needed as node is tainted", "complete"]]' || fail "sys was not stopped at the deadline"
  mark eligible
  eligible "$ID" eligible
  within 30 "three back again" up_on three client-1 3
  within 30 "one back again" up_on one client-1 1
  within 30 "sys back again" allocs 0 sys 'map([.DesiredStatus, .ClientStatus]) == [["stop", "complete"], ["run", "running"]]'
  within 30 "three with a new deployment" deployed three 2 successful 3 3 0
  within 30 "one with another deployment" deployed one 3 successful 1 1 0

  mark place
  mover drained
  mover data '.EphemeralDisk = {Sticky: true, Migrate: true, SizeMB: 300}'
  mover fails
  for name in drained data fails; do within 30 "$name deployed" deployed "$name" 1 successful 1 1 0; done
  proxy_up codec-proxy-2 10.89.77.21 10.89.77.10:4647 "$RAW/conns-2" as=10.89.77.10:4647=10.89.77.21:4647
  client_up codec-client-2 10.89.77.31 /capture/client-2.hcl -config /capture/client-acl.hcl -log-level=DEBUG -node=client-2
  within 30 "the second client ready" sees 0 nodes 'any(.[]; .Name == "client-2" and .Status == "ready")'
  within 30 "sys on the second client too" allocs 0 sys 'length == 3 and (.[2] | .NodeName == "client-2" and .ClientStatus == "running")'
  TWO=$(api 0 nodes | "${JQ[@]}" -r '.[] | select(.Name == "client-2") | .ID')
  eligible "$TWO" ineligible
  mark fail
  # It fails while its deployment runs, `fails` after that.
  podman exec codec-client touch /tmp/fail-broken /tmp/fail-fails
  mover broken '.Update.MinHealthyTime = 5000000000'
  within 20 "broken failed" allocs 0 broken 'map(.ClientStatus) == ["failed"]'
  eligible "$ID" ineligible
  eligible "$TWO" eligible
  for name in broken fails; do within 60 "$name on the second client" up_on "$name" client-2 1; done
  within 30 "broken deployed with the second one" deployed broken 1 successful 2 1 1
  deployed fails 1 successful 1 1 0 || fail "the deployment of fails counts what came after it"

  mark drain
  hands &
  HANDS=$!
  drain "$ID" '{"DrainSpec": {"Deadline": 3600000000000}}'
  for name in drained data one; do within 90 "$name on the second client" up_on "$name" client-2 1; done
  within 120 "three on the second client" up_on three client-2 3
  within 30 "the drain done" drain_done "$ID"
  sees 0 "node/$ID/allocations" 'max_by(.TaskStates.t.FinishedAt) | .JobID == "sys" and .ClientStatus == "complete"' ||
    fail "sys was not the last to stop"
  allocs 0 sys 'map(.DesiredStatus) == ["stop", "stop", "run"]' || fail "sys did not stay on the second client alone"
  stopped 0 sys 3
  wait "$HANDS" || exit 1
  HANDS=''

  mark kill
  podman exec codec-client rm /tmp/fail-broken /tmp/fail-fails
  eligible "$ID" eligible
  uptime >"$RAW/killed.txt"
  podman kill codec-client-2 >/dev/null
  within 45 "the killed client down" sees 0 nodes 'any(.[]; .Name == "client-2" and .Status == "down")'
  for name in drained data one fails broken; do within 90 "$name back on the first client" up_on "$name" client-1 1; done
  within 90 "three back on the first client" up_on three client-1 3
  mark return
  podman start codec-client-2 >/dev/null
  within 30 "the killed client ready" sees 0 nodes 'any(.[]; .Name == "client-2" and .Status == "ready")'
  within 60 "what was lost ended" sees 0 "node/$TWO/allocations" 'all(.[]; .ClientStatus | IN("complete", "failed"))'
  within 30 "no task on the killed client" idle codec-client-2
  state_at 0
  "${JQ[@]}" -e 'sort_by(.CreateIndex) | group_by(.JobID) | map({key: .[0].JobID, value: map("\(.Status) \(.TaskGroups.g
      | "\(.PlacedAllocs) \(.HealthyAllocs) \(.UnhealthyAllocs)")")}) | from_entries
    == {three: ["successful 3 3 0", "successful 3 3 0"], one: ["successful 1 1 0", "successful 1 1 0", "successful 1 1 0"],
      drained: ["successful 1 1 0"], data: ["successful 1 1 0"], fails: ["successful 1 1 0"], broken: ["successful 2 1 1"],
      hand: ["successful 3 3 0", "successful 3 3 0", "successful 3 3 0", "failed 1 1 0"]}' \
    <"$RAW/deployments.json" >/dev/null || fail "not the deployments or the counts that were to be: $RAW/deployments.json"
  # As an operator sees those that were replaced.
  for name in $("${JQ[@]}" -r '.[] | select(.NextAllocation // "" != "") | .ID' <"$RAW/allocations.json"); do
    { echo; cli alloc status -verbose "$name"; } >>"$RAW/alloc-status.txt" 2>>"$RAW/alloc-status.err"
  done

  mark change
  eligible "$TWO" ineligible
  job 0 kept service 'sleep 3600'
  within 30 "kept running" allocs 0 kept 'map(.ClientStatus) == ["running"]'
  since=$(running_since 0 kept)
  [ -n "$since" ] || fail "no start of kept to compare with"
  job 0 kept service 'sleep 3600' '.Meta = {changed: "yes"}'
  within 30 "the change of kept at its client" fetched kept 1
  runs_on 0 kept "$since" || fail "kept did not run on when its job was changed in place"

  mark collect
  mover collected
  within 30 "collected running" up_on collected client-1 1
  old=$(api 0 job/collected/allocations | "${JQ[@]}" -r '.[0].ID')
  eligible "$TWO" eligible
  eligible "$ID" ineligible
  api 0 "allocation/$old/stop" -X PUT >/dev/null
  # It stands still while the one that it waits for ends and is collected.
  within 10 "the second client waiting" waited_for "$old"
  podman pause codec-client-2 >/dev/null
  within 20 "the one before complete" allocs 0 collected '.[0].ClientStatus == "complete"'
  api 0 system/gc -X PUT >/dev/null
  within 10 "the one before collected" gone "$old"
  podman unpause codec-client-2 >/dev/null
  within 90 "collected on the second client" up_on collected client-2 1
  api 0 job/collected/allocations >"$RAW/collected.json"
  mark check
  ran
  told >"$RAW/told.json"
  moves >"$RAW/moves.json"
  moved '.started_again == [] and .at_once.three == 3 and (.at_once | del(.three) | all(.[]; . == 1))' ||
    fail "a task ran twice, or two at once"
  # Each of them went twice, but the one that was collected.
  moved '.moves | map(.job) | group_by(.) | map("\(.[0]) \(length)")
    == ["broken 2", "collected 1", "data 2", "drained 2", "fails 2", "one 2", "three 6"]' || fail "not the replacements that were to be"
  moved 'all(.moves[]; .from != .to and .seconds_after >= 0 and .killed == (.from == "client-2"))' ||
    fail "a replacement started before the end of the one before"
  moved 'all(.moves[]; .shown == if .job == "collected" then null
    elif .killed then "complete, stop, alloc is lost since its node is down"
    elif .job == "fails" or .job == "broken" then "failed, stop, <none>"
    else "complete, stop, alloc is being migrated" end)' || fail "nomad alloc status shows something else"
  # Nothing can bring the data of a client that was killed.
  moved '[.moves[] | select(.job == "data") | .data == if .killed then "new" else "as it was, and 2 starts" end] == [true, true]' ||
    fail "the data did not come along, or came from nowhere"
  moved '[.moves[] | select(.job == "data") | .token_characters == 88] == [true, true]' || fail "a client got no token for the data"
  moved '[.moves[] | select(.job == "data") | .asked_the_other_for_it == (.killed | not)] == [true, true]' ||
    fail "the second client did not ask the first one for the data"
  moved '.moves[] | select(.job == "collected") | .asked[-1] == "Alloc.GetAlloc: nil"' || fail "the collected one was still there"
  mark end
}
# ran: what the tasks of `mover` wrote on both clients.
ran() {
  { podman exec codec-client sed 's/^/client-1 /' /tmp/ran; podman exec codec-client-2 sed 's/^/client-2 /' /tmp/ran; } >"$RAW/ran.txt"
}
# moves: what client-moves.jq says of the run. moved <jq filter>: whether it holds.
moves() {
  local raw=${RAW#"$ROOT/"}
  save_logs
  "$ROOT/dev" jq -n --rawfile log "$raw/client.log" --rawfile ran "$raw/ran.txt" --rawfile killed "$raw/killed.txt" --rawfile shown "$raw/alloc-status.txt" \
    --slurpfile allocations "$raw/allocations.json" --slurpfile collected "$raw/collected.json" \
    --slurpfile calls "$raw/conns/calls.jsonl" --slurpfile calls2 "$raw/conns-2/calls.jsonl" -f devenv/scripts/client-moves.jq
}
moved() { "${JQ[@]}" -e "$1" <"$RAW/moves.json" >/dev/null; }
# With 1 it looked and found none; another code is a fault of the question.
idle() {
  local code=0
  podman exec "$1" pgrep -f NOMAD_JOB_NAME >/dev/null || code=$?
  [ "$code" = 1 ]
}

# The task of `apart`. It writes to /tmp/ran of its client, by the clock of MOVER,
# when it starts and ends and each second between, so that what a pause leaves out
# shows. Each line of /tmp/fail-<job> lets one start of it fail.
# shellcheck disable=SC2016 # the task's shell expands it
TICKER='say() { echo "$1 $NOMAD_JOB_NAME $NOMAD_ALLOC_ID $(cut -d" " -f1 /proc/uptime)" >>/tmp/ran; }
trap "say end; exit 0" INT TERM
say start
if [ -s "/tmp/fail-$NOMAD_JOB_NAME" ]; then sed -i 1d "/tmp/fail-$NOMAD_JOB_NAME"; say end; exit 1; fi
while sleep 1; do say runs; done'
# apart <name> <jq filter on its group>: a service with that task, at server 0.
apart() {
  job 0 "$1" service "$TICKER" '.Update = {MaxParallel: 1, HealthCheck: "task_states", MinHealthyTime: 1000000000,
      HealthyDeadline: 60000000000, ProgressDeadline: 600000000000}
    | .RestartPolicy = {Attempts: 0, Mode: "fail", Interval: 10000000000, Delay: 1000000000} | '"$2"
}
# waits_for <name> <lost_after> <reconcile> <replace> <delay> [more of the filter], both
# times in seconds: such a service that waits for a client that is away.
waits_for() {
  apart "$1" ".Disconnect = {LostAfter: ${2}000000000, Reconcile: \"$3\", Replace: $4}
    | .ReschedulePolicy = {Delay: ${5}000000000, DelayFunction: \"constant\", MaxDelay: 0, Unlimited: true} ${6:-}"
}
# The allocations of such a job, the oldest first, while the first client is away ...
STILL='[["client-1", "run", "unknown"]]'
BOTH='[["client-1", "run", "unknown"], ["client-2", "run", "running"]]'
LOST='[["client-1", "stop", "lost"], ["client-2", "run", "running"]]'
# ... and once it is back.
ALONE='[["client-1", "run", "running"]]'
ORIGINAL='[["client-1", "run", "running"], ["client-2", "stop", "complete"]]'
REPLACEMENT='[["client-1", "stop", "complete"], ["client-2", "run", "running"]]'
are() { allocs "$1" "$2" "map([.NodeName, .DesiredStatus, .ClientStatus]) == $3"; } # server, job, one of these
# all_are <seconds> <server> <<job> <one of these>...>
all_are() {
  local limit=$1 asked=$2
  shift 2
  while [ $# -gt 0 ]; do
    within "$limit" "$1 as $2" are "$asked" "$1" "$2"
    shift 2
  done
}
# leaves <absence> <jobs...>: the first client is paused, with its tasks, until its
# node is `disconnected` and the allocations of these jobs `unknown`; they are kept.
# First those that are so for the shortest time.
leaves() {
  local name
  mark "$1"
  podman pause codec-client >/dev/null
  echo "$1 left $(uptime)" >>"$RAW/absences.txt"
  shift
  within 45 "the paused client disconnected" is 0 disconnected
  for name in "$@"; do
    # Its replacement may be there already.
    within 10 "$name unknown" allocs 0 "$name" '.[0].ClientStatus == "unknown"'
    api 0 "allocation/$(api 0 "job/$name/allocations" | "${JQ[@]}" -r '.[0].ID')" >>"$RAW/unknown.jsonl"
  done
}
# returns <absence> <server asked> <<job> <how it is then>...>: it goes on, and all
# is settled and stays so.
returns() {
  local name=$1 asked=$2
  shift 2
  echo "$name back $(uptime)" >>"$RAW/absences.txt"
  podman unpause codec-client >/dev/null
  mark "$name-back"
  within 60 "the client ready again" is "$asked" ready
  all_are 60 "$asked" "$@"
  stays_ready "$asked" 20
  all_are 1 "$asked" "$@"
}
# Two tasks of a job may run on clients that are reached only for so many seconds after
# the first client is back: it gives the task that is not kept 5 s to end, and hears
# of it within 2 s. After the absence `leader` it may first try for 10 s to reach the
# server that is gone. Seen: 1 s, in which the task of `apart` looks for a signal once.
# If its heartbeat failed there too, it sends the next one only after a time that it
# chooses itself and writes to its log. If its question for its allocations failed there as
# well, it does not ask again before that: 27 s were seen. So that time is added, see
# client-away.jq.
RETURN='{"in-time": 7, "too-late": 7, "leader": 15}'
run_ronin_away() {
  local n name first asked raw since killed TWO
  ronin_prepare "$1"
  for n in 0 1 2; do ronin_up "$n" 3; done
  within 60 "a leader" leads 0 >/dev/null
  client_up codec-client 10.89.77.30 /capture/client-three.hcl -log-level=DEBUG -node=client-1
  within 30 "the node ready" is 0 ready
  mark place
  waits_for original 3600 keep_original true 5
  waits_for replacement 3600 keep_replacement true 5
  waits_for alone 3600 keep_original false 5
  waits_for short 10 keep_original true 5
  waits_for edited 3600 keep_original false 5
  for name in original replacement alone short edited; do within 30 "$name deployed" deployed "$name" 1 successful 1 1 0; done
  client_up codec-client-2 10.89.77.31 /capture/client-three-2.hcl -log-level=DEBUG -node=client-2
  within 30 "the second client ready" sees 0 nodes 'any(.[]; .Name == "client-2" and .Status == "ready")'
  TWO=$(api 0 nodes | "${JQ[@]}" -r '.[] | select(.Name == "client-2") | .ID')

  since=$(running_since 0 edited)
  [ -n "$since" ] || fail "no start of edited to compare with"
  leaves in-time short original replacement alone edited
  # Changed in place while its client is away.
  waits_for edited 3600 keep_original false 5 '| .Meta = {edited: "while-it-is-away"}'
  all_are 30 0 original "$BOTH" replacement "$BOTH" short "$LOST" alone "$STILL" edited "$STILL"
  sleep 10
  is 0 disconnected || fail "the node is not disconnected while jobs wait for it"
  returns in-time 0 original "$ORIGINAL" replacement "$REPLACEMENT" alone "$ALONE" short "$REPLACEMENT" edited "$ALONE"
  runs_on 0 edited "$since" || fail "edited did not run on when its job was changed in place"
  within 10 "edited with its new version" allocs 0 edited 'map(.JobVersion) == [1]'
  # A plan that wrote it with its old job would leave the change to the next one.
  sees 0 job/edited/evaluations 'map(.PlanAnnotations.DesiredTGUpdates.g.InPlaceUpdate // 0) | add == 1' ||
    fail "edited was not changed in place once"
  # There it keeps the allocations that it has fetched.
  within 10 "the new version of edited at its client" podman exec codec-client grep -q while-it-is-away /tmp/nomad/client/state.db
  for name in original replacement short; do stopped 0 "$name" 2; done
  for name in alone edited; do stopped 0 "$name"; done

  eligible "$TWO" ineligible
  waits_for late-original 10 keep_original true 5
  waits_for late-replacement 10 keep_replacement true 5
  waits_for late-alone 10 keep_original false 5
  for name in late-original late-replacement late-alone; do within 30 "$name deployed" deployed "$name" 1 successful 1 1 0; done
  eligible "$TWO" eligible
  leaves too-late late-original late-replacement late-alone
  all_are 30 0 late-original "$LOST" late-replacement "$LOST" late-alone "$LOST"
  within 60 "the node that nobody waits for down" is 0 down
  returns too-late 0 late-original "$REPLACEMENT" late-replacement "$REPLACEMENT" late-alone "$REPLACEMENT"

  eligible "$TWO" ineligible
  waits_for led-original 3600 keep_original true 45
  waits_for led-replacement 3600 keep_replacement true 45
  waits_for led-alone 3600 keep_original false 45
  waits_for led-short 60 keep_original false 45
  for name in led-original led-replacement led-alone led-short; do within 30 "$name deployed" deployed "$name" 1 successful 1 1 0; done
  eligible "$TWO" eligible
  podman exec codec-client-2 sh -c 'printf "\n\n\n\n" >/tmp/fail-fails'
  leaves leader led-original led-replacement led-alone led-short
  apart fails '.ReschedulePolicy = {Attempts: 4, Interval: 3600000000000, Delay: 5000000000,
    DelayFunction: "exponential", MaxDelay: 3600000000000, Unlimited: false}'
  # Now all wait: the next one of `fails` for 20 s, the others for what is left of their time.
  within 40 "fails failed three times" allocs 0 fails 'map(.ClientStatus) == ["failed", "failed", "failed"]'
  first=$(leads 0) || fail "no leader"
  asked=$(((first + 1) % 3))
  mark kill
  killed=$(date +%s)
  podman kill "${SERVERS[$first]}" >/dev/null
  within 30 "another leader" other_leads "$asked" "$first"
  mark elected
  allocs "$asked" fails 'map(.ClientStatus) == ["failed", "failed", "failed"]' || fail "fails did not wait, or the election took too long"
  for name in led-original led-replacement led-alone led-short; do
    are "$asked" "$name" "$STILL" || fail "$name did not wait, or the election took too long"
  done
  all_are 60 "$asked" led-original "$BOTH" led-replacement "$BOTH" led-short "$LOST" led-alone "$STILL"
  within 90 "the fifth of fails running" allocs "$asked" fails 'map(.ClientStatus) == ["failed", "failed", "failed", "failed", "running"]'
  within 30 "fails deployed with the fifth one" sees "$asked" job/fails/deployments \
    'map([.Status, (.TaskGroups.g | .PlacedAllocs, .HealthyAllocs, .UnhealthyAllocs)]) == [["successful", 5, 1, 4]]'
  is "$asked" disconnected || fail "the node is not disconnected for the new leader"
  returns leader "$asked" led-original "$ORIGINAL" led-replacement "$REPLACEMENT" led-alone "$ALONE" led-short "$REPLACEMENT"

  mark check
  ran
  state_at "$asked"
  for name in $("${JQ[@]}" -r '.[].ID' <"$RAW/allocations.json"); do api "$asked" "allocation/$name"; done >"$RAW/whole.jsonl"
  # `dev` has the repository at another path.
  raw=${RAW#"$ROOT/"}
  save_logs
  "$ROOT/dev" jq -n --rawfile ran "$raw/ran.txt" --rawfile absences "$raw/absences.txt" \
    --slurpfile unknown "$raw/unknown.jsonl" --slurpfile whole "$raw/whole.jsonl" \
    --rawfile log "$raw/client.log" --argjson killed "$killed" --arg gone "10.89.77.$((10 + first))" -f devenv/scripts/client-away.jq >"$RAW/away.json"
  away '.ran_while_paused == []' || fail "a task of the paused client ran, so nothing is known of two at once"
  # Else nothing would be known of two at once.
  away '.tasks == (["late-alone", "late-original", "late-replacement", "led-original", "led-replacement", "led-short", "original",
    "replacement", "short"] | map({key: ., value: 2}) | from_entries + {alone: 1, edited: 1, "led-alone": 1, fails: 5})' ||
    fail "not each allocation of each job wrote that its task ran"
  away ".waits_itself as \$more | all(.together[]; .after != null
    and .until <= (${RETURN})[.after] + if .after == \"leader\" then \$more else 0 end)" || fail "two tasks of a job ran without a return, or too long after it"
  away '.fails | map(.delay) == [5, 10, 20, 40]' || fail "not the delays of fails that were to be"
  away 'all(.fails[], .replaced[]; .seconds >= .delay and .seconds < .delay + 3)' || fail "a replacement came too early or too late"
  away '.replaced | map(.job) == ["late-alone", "late-original", "late-replacement", "led-original", "led-replacement",
    "led-short", "original", "replacement", "short"]' || fail "not the replacements that were to be"
  mark end
}
away() { "${JQ[@]}" -e "$1" <"$RAW/away.json" >/dev/null; }

# The facts of a run with ronin, for make_fixture; ronin-3 and ronin-away have no proxies.
facts() {
  local name given=()
  for name in calls:conns/calls.jsonl calls2:conns-2/calls.jsonl told:told.json before:drained-before.json drain:drained-end.json moves:moves.json away:away.json; do
    given+=(--slurpfile "${name%%:*}" "$([ -f "$2/${name#*:}" ] && echo "$2/${name#*:}" || echo /dev/null)")
  done
  for name in jobs allocations evaluations deployments; do given+=(--slurpfile "$name" "$2/$name.json"); done
  for name in cpu:cpu.txt marks:marks.txt status:status.txt log:client.log ran:ran.txt leaderless:leaderless.txt; do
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
    ronin-moves | ronin-moves-2) run_ronin_moves "$mode" ;;
    ronin-away | ronin-away-2) run_ronin_away "$mode" ;;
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
