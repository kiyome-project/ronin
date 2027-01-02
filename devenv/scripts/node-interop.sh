#!/usr/bin/env bash
# What a 2.0.7 server makes of nodes that register, go down and return, and
# which evaluations follow, in seven runs. The nodes are made up (`xtask
# fixtures rpc-call`), no Go client. Runs on the host: it starts containers,
# isolated by spikes/codec-msgpack/capture/isolated.sh.
#   odd      heartbeats with an odd status and another region, registrations in
#            the pool `all` and with an ID in upper case, a read with one right
#            token and one wrong one
#   returns  nodes that are `down` or `disconnected` register and beat, in each
#            order, without allocations and with one
#   jobs     jobs of each type, in two pools, two datacenters and two classes: which
#            are evaluated when a node registers, becomes `ready`, gets another
#            class, is made eligible, goes `down` and is purged
#   away     what lets a node that was `disconnected` become `ready`: with
#            allocations that are `unknown`, stopped, ended, or none; and
#            which jobs are evaluated meanwhile
#   changes  a node registers with other resources, devices, volumes or
#            another health of its driver, while jobs wait for room
#   index    what the answers of the HTTP API have as `EvalCreateIndex`, with no
#            job in the state and with jobs of several kinds
#   texts    the `DesiredDescription` of allocations that make room for a job of a
#            higher priority, and of those whose job comes to refuse their node
#   devenv/scripts/node-interop.sh [odd|returns|jobs|away|changes|index|texts][-2] ... | facts
# Without a name it makes each run twice; `-2` is the second time. Raw output in
# target/node-interop/<run>/; an older one is kept beside it. Once all
# fourteen are there it writes fixtures/wire/rpc/nomad-2.0.7/nodes.json; `facts` does only that.
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
cd "$ROOT"
RAW=''
# shellcheck source=spikes/codec-msgpack/capture/isolated.sh
. "$ROOT/spikes/codec-msgpack/capture/isolated.sh"
finish() { save_logs; cleanup; }

# What is in the state once the scheduler has nothing to do: no evaluation is
# pending, twice, but those that wait for their time.
# shellcheck disable=SC2016 # the shell in the container expands these
LOOK='get() { curl -sSf -m 5 "http://10.89.77.10:4646/v1/$1"; }
quiet=0
for _ in $(seq 60); do
  sleep 0.2
  if get evaluations | jq -e "map(select(.Status == \"pending\" and ((.WaitUntil // \"0001\") | startswith(\"0001\")))) == []" >/dev/null
  then quiet=$((quiet + 1)); else quiet=0; fi
  [ "$quiet" -lt 2 ] || break
done
[ "$quiet" = 2 ] || { echo "the scheduler does not come to rest" >&2; exit 1; }
for id in $(get nodes | jq -r ".[].ID"); do get "node/$id"; done >/tmp/nodes.json
jq -nc --arg case "$0" --arg act "$1" --argjson n "$2" --slurpfile answers "$3" --slurpfile nodes /tmp/nodes.json \
  --slurpfile evaluations <(get evaluations) --slurpfile allocations <(get allocations) --slurpfile jobs <(get jobs) \
  "{case: \$case, act: \$act, n: \$n, answers: \$answers, nodes: \$nodes, evaluations: \$evaluations[0],
    allocations: \$allocations[0], jobs: \$jobs[0]}"'

look() { # case, act, node, file with the answers
  caller bash -euc "$LOOK" "$1" "$2" "$3" "${4:-/dev/null}" </dev/null >>"$RAW/acts.jsonl"
}
none_failed() { ! grep '"error"' "$@" >&2; }
id() { printf '00000000-0000-4000-8000-%012d' "$1"; }
# The nodes that are kept `ready`. All waits and acts are shorter than their 10 s.
BEATING=()
keep() {
  local list
  [ ${#BEATING[@]} -gt 0 ] || return 0
  list=$(printf '%s\n' "${BEATING[@]}" | caller jq -sc 'map({name: "keep-\(.)", do: "beat", n: .})')
  calls listed.keep "$list"
  none_failed "$RAW/listed.keep.jsonl"
}
# act <case> <act> <node> <jq: the calls, for `listed` in rpc-errors-calls.jq>
act() {
  # A variable, since the bash of macOS expands braces inside "$()".
  local list
  keep
  list=$(caller jq -nc --argjson n "$3" "[$4] | map({name: .do, n: \$n} + .)")
  calls "listed.$1.$2" "$list"
  look "$1" "$2" "$3" "/out/listed.$1.$2.jsonl"
}
# http <case> <act> <node> <path> <curl flags...>
http() {
  local file="http.$1.$2.json" case=$1 act=$2 n=$3
  shift 3
  keep
  # shellcheck disable=SC2016 # jq expands this
  api "$@" | caller jq -c --arg act "$act" '{name: $act, answer: .}' >"$RAW/$file"
  look "$case" "$act" "$n" "/out/$file"
}
eligibility() { # case, act, node, value
  http "$1" "$2" "$3" "node/$(id "$3")/eligibility" -X PUT -d "{\"NodeID\": \"$(id "$3")\", \"Eligibility\": \"$4\"}"
}
drain() { # case, act, node, DrainSpec, MarkEligible
  http "$1" "$2" "$3" "node/$(id "$3")/drain" -X PUT -d "{\"NodeID\": \"$(id "$3")\", \"DrainSpec\": $4, \"MarkEligible\": $5}"
}
# The client of a node says that what it was given has this status.
reports() { # node, status, [job]
  local ids
  # shellcheck disable=SC2016 # jq expands these
  ids=$(api allocations | caller jq -c --arg id "$(id "$1")" --arg job "${3:-}" \
    '[.[] | select(.NodeID == $id and .DesiredStatus == "run" and (.ClientStatus | IN("pending", "running", "unknown")) and ($job == "" or .JobID == $job)) | .ID]')
  [ "$ids" != '[]' ] || return 0
  calls listed.reports "[{\"name\": \"reports\", \"do\": \"update\", \"n\": $1, \"allocs\": $ids, \"status\": \"$2\"}]"
  none_failed "$RAW/listed.reports.jsonl"
}
away() { # nodes that send nothing any more, until each is `down` or `disconnected`
  local n
  for _ in $(seq 30); do
    keep
    for n in "$@"; do
      # shellcheck disable=SC2016 # jq expands this
      api "node/$(id "$n")" | caller jq -e '.Status | IN("down", "disconnected")' >/dev/null || { sleep 3; continue 2; }
    done
    return 0
  done
  echo "timed out waiting for nodes that are away" >&2
  return 1
}
# job <ID> <type> [jq filter that changes it]
job() {
  # shellcheck disable=SC2016 # jq expands these, and the server the node's
  caller jq -nc --arg id "$1" --arg type "$2" 'def only($l; $r): .Constraints += [{LTarget: $l, Operand: "=", RTarget: $r}];
    def on($name): only("${node.unique.name}"; $name); def class($c): only("${node.class}"; $c);
    def memory($mb): .TaskGroups[0].Tasks[0].Resources.MemoryMB = $mb;
    {Job: ({ID: $id, Name: $id, Type: $type, Datacenters: ["dc1"], NodePool: "default",
    TaskGroups: [{Name: "g", Count: 1, Tasks: [{Name: "t", Driver: "raw_exec",
      Config: {command: "/bin/sleep", args: ["3600"]}, Resources: {CPU: 20, MemoryMB: 16}}]}]} | '"${3:-.}"')}' |
    api jobs -X PUT -d @- >/dev/null
}
gone() { # jobs that are taken out of the state
  local name
  for name in "$@"; do api "job/$name?purge=true" -X DELETE >/dev/null; done
}
up() {
  "$ROOT/dev" cargo build -q --locked -p xtask
  isolated_prepare
  start_agent codec-server --ip 10.89.77.10 -v "$HERE:/capture:ro,Z" --entrypoint nomad "$NOMAD_IMAGE" \
    agent -config /capture/server.hcl -encrypt "$(head -c 32 /dev/urandom | base64)"
  caller_up
  wait_for "a leader" leads
  BEATING=()
}
leads() { [[ $(api status/leader) == *:4647* ]]; }

run_odd() {
  local status
  up
  act status new 1 '{do: "register"}, {do: "beat"}'
  for status in odd down disconnected initializing ''; do
    act status "says-${status:-nothing}" 1 "{do: \"beat\", body: {Status: \"$status\"}}"
    act status "says-${status:-nothing}-then-ready" 1 '{do: "beat"}'
  done
  act region other 1 '{do: "beat", body: {Region: "elsewhere"}}'
  act region empty 1 '{do: "beat", body: {Region: ""}}'
  for status in down disconnected; do
    act register "$status" 2 "{do: \"register\", node: {Status: \"$status\"}}"
  done
  act pool all 3 '{do: "register", node: {NodePool: "all"}}'
  act pool all-create 3 '{do: "register", node: {NodePool: "all"}, body: {CreateNodePool: true}}'
  act pool all-then-ready 3 '{do: "beat"}'
  # An ID with letters, this node's own, in upper case first.
  act upper register 4 '{do: "register", node: {ID: "0000000A-0000-4000-8000-0000000000AB"}}'
  act upper beat-upper 4 '{do: "beat", body: {NodeID: "0000000A-0000-4000-8000-0000000000AB"}}'
  act upper beat-lower 4 '{do: "beat", body: {NodeID: "0000000a-0000-4000-8000-0000000000ab"}}'
  act upper register-lower 4 '{do: "register", node: {ID: "0000000a-0000-4000-8000-0000000000ab"}}'
  act token both-right 1 '{do: "read"}'
  act token secret-id-wrong 1 '{do: "read", body: {SecretID: "5ec2e700-0000-4000-8000-000000000999"}}'
  act token auth-token-wrong 1 '{do: "read", body: {AuthToken: "5ec2e700-0000-4000-8000-000000000999"}}'
}

run_returns() {
  local n token
  local register='{do: "register", node: {Status: "ready"}}' starts='{do: "register"}' beat='{do: "beat"}'
  local says='{do: "beat", body: {Status: "initializing"}}'
  up
  for n in 1 2 3 4 5 6 11 12 13 14 15 16 21 22 23 24 25 31 32; do
    calls "listed.start.$n" "[{\"name\": \"register\", \"do\": \"register\", \"n\": $n}, {\"name\": \"beat\", \"do\": \"beat\", \"n\": $n}]"
  done
  none_failed "$RAW"/listed.start.*.jsonl
  BEATING=(1 2 3 4 5 6 11 12 13 14 15 16 21 22 23 24 25 31 32)
  for n in 11 12 13 14 15 16; do job "on-$n" batch "on(\"node-$n\")"; done
  for n in 21 22 23 24 25; do
    job "on-$n" batch "on(\"node-$n\") | .TaskGroups[0].Disconnect = {LostAfter: 3600000000000, Replace: false}"
  done
  look start placed 1
  # 15 has not said anything about its allocation when it goes.
  for n in 11 12 13 14 16 21 22 23 24 25; do reports "$n" running; done
  # Its own identity, which a Go client sends from its first heartbeat on.
  token=$(caller jq -r 'select(.name == "register") | .answer.SignedIdentity' /out/listed.start.6.jsonl)
  # These two stay, and say `initializing` and `ready` once more.
  BEATING=(31 32)
  away 1 2 3 4 5 6 11 12 13 14 15 16 21 22 23 24 25

  sequence() { # case, node, calls...
    local case=$1 n=$2 call at=0
    shift 2
    look "$case" before "$n"
    for call in "$@"; do
      at=$((at + 1))
      if [ "$call" = running ]; then reports "$n" running; look "$case" "$at-reports" "$n"
      else act "$case" "$at" "$n" "$call"; fi
    done
  }
  sequence down-beat-register 1 "$beat" "$register" "$beat"
  sequence down-register-beat 2 "$register" "$beat"
  sequence down-initializing-beat 3 "$starts" "$beat"
  sequence down-beat-initializing 4 "$says" "$register" "$beat"
  sequence down-together 5 "$register + {together: true}, $beat" "$beat"
  sequence down-identity-register-beat 6 "$register + {body: {AuthToken: \"$token\"}}" "$beat + {body: {AuthToken: \"$token\"}}"
  sequence down-alloc-beat-register 11 "$beat" "$register"
  sequence down-alloc-register-beat 12 "$register" "$beat"
  sequence down-alloc-together 13 "$register + {together: true}, $beat" "$beat"
  sequence down-alloc-initializing-beat 14 "$starts" "$beat"
  sequence down-pending-register-beat 15 "$register" "$beat"
  sequence down-alloc-register-register-beat 16 "$register" "$register" "$beat"
  sequence disconnected-beat-register 21 "$beat" "$beat" running "$beat" "$register"
  sequence disconnected-register-beat 22 "$register" "$beat" running "$beat"
  sequence disconnected-initializing-beat 23 "$starts" "$beat" running "$beat"
  sequence disconnected-beat-register-reports 24 "$beat" "$register" running "$beat"
  sequence disconnected-register-register-beat 25 "$register" "$register" "$beat" running "$beat"
  sequence ready-initializing-beat 31 "$starts" "$beat"
  sequence ready-register 32 "$register"
}

run_jobs() {
  local of type
  local ready='{do: "register", node: {Status: "ready", NodeClass: "blue"}}' beat='{do: "beat"}'
  # shellcheck disable=SC2016 # the server expands it
  local kind='${attr.kind}'
  up
  # Others, on which each of the jobs has a place: none is `dead` for want of one.
  calls listed.others '[{"name": "1", "do": "register", "n": 1, "node": {"Status": "ready", "NodeClass": "green", "Attributes": {"kind": "other"}}},
    {"name": "2", "do": "register", "n": 2, "node": {"Status": "ready", "NodePool": "second", "Attributes": {"kind": "other"}}, "body": {"CreateNodePool": true}},
    {"name": "4", "do": "register", "n": 4, "node": {"Status": "ready", "Datacenter": "dc2", "Attributes": {"kind": "other"}}},
    {"name": "5", "do": "register", "n": 5, "node": {"Status": "ready", "NodeClass": "red", "Attributes": {"kind": "other"}}}]'
  none_failed "$RAW/listed.others.jsonl"
  BEATING=(1 2 4 5)
  for of in system sysbatch; do
    job "$of" "$of"
    job "$of-pool-all" "$of" '.NodePool = "all"'
    job "$of-other-pool" "$of" '.NodePool = "second"'
    job "$of-other-dc" "$of" '.Datacenters = ["dc2"]'
    job "$of-refuses" "$of" "only(\"$kind\"; \"other\")"
    job "$of-nowhere" "$of" "only(\"$kind\"; \"none\")"
    job "$of-red" "$of" 'class("red")'
    job "$of-stopped" "$of"
    api "job/$of-stopped" -X DELETE >/dev/null
  done
  job sysbatch-parameterized sysbatch '.ParameterizedJob = {Payload: "optional"}'
  job sysbatch-periodic sysbatch '.Periodic = {Enabled: true, Spec: "0 0 1 1 *", SpecType: "cron"}'
  keep
  for type in service batch; do
    job "$type" "$type" 'on("node-3")'
    job "$type-elsewhere" "$type" 'on("node-1")'
    job "$type-red" "$type" 'on("node-3") | class("red")'
  done
  job batch-ends batch 'on("node-3")'
  for of in 1 2 4 5; do reports "$of" running; done
  look jobs before 3
  act jobs 01-new-initializing 3 '{do: "register", node: {NodeClass: "blue"}}'
  act jobs 02-beat-ready 3 "$beat"
  BEATING+=(3)
  # Placed there when it is registered.
  job sysbatch-runs sysbatch 'on("node-3")'
  look jobs 03-placed 3
  reports 3 running
  reports 3 complete batch-ends
  look jobs 03-reports 3
  act jobs 04-register-same 3 "$ready"
  act jobs 05-register-initializing 3 '{do: "register", node: {NodeClass: "blue"}}'
  act jobs 06-beat-ready 3 "$beat"
  act jobs 07-class-red 3 "$ready | .node.NodeClass = \"red\""
  reports 3 running
  look jobs 08-reports 3
  act jobs 09-class-blue 3 "$ready"
  act jobs 10-attribute 3 "$ready | .node.Attributes = {more: \"1\"}"
  act jobs 10-attribute-gone 3 "$ready"
  act jobs 11-unique-attribute 3 "$ready | .node.Attributes = {\"unique.more\": \"1\"}"
  act jobs 11-unique-attribute-gone 3 "$ready"
  act jobs 12-meta 3 "$ready | .node.Meta = {more: \"1\"}"
  act jobs 12-meta-gone 3 "$ready"
  act jobs 13-unique-meta 3 "$ready | .node.Meta = {\"unique.more\": \"1\"}"
  act jobs 13-unique-meta-gone 3 "$ready"
  act jobs 13-memory 3 "$ready | .node.NodeResources = {Memory: {MemoryMB: 8192}}"
  act jobs 13-memory-back 3 "$ready"
  act jobs 13-driver 3 "$ready | .node.Drivers = {exec: {Detected: true, Healthy: true}}"
  act jobs 13-driver-gone 3 "$ready"
  eligibility jobs 14-ineligible 3 ineligible
  act jobs 15-class-red-ineligible 3 "$ready | .node.NodeClass = \"red\""
  eligibility jobs 16-eligible 3 eligible
  reports 3 running
  look jobs 17-reports 3
  BEATING=(1 2 4 5)
  away 3
  look jobs 18-down 3
  act jobs 19-beat-ready 3 "$beat"
  BEATING+=(3)
  reports 3 running
  look jobs 20-reports 3
  eligibility jobs 21-ineligible 3 ineligible
  BEATING=(1 2 4 5)
  away 3
  look jobs 22-down-ineligible 3
  act jobs 23-beat-ready-ineligible 3 "$beat"
  BEATING+=(3)
  eligibility jobs 24-eligible 3 eligible
  reports 3 running
  look jobs 25-reports 3
  BEATING=(1 2 4 5)
  away 3
  look jobs 26-down 3
  act jobs 27-register-ready 3 "$ready"
  act jobs 28-beat 3 "$beat"
  BEATING+=(3)
  reports 3 running
  look jobs 29-reports 3
  act jobs 30-datacenter 3 "$ready | .node.Datacenter = \"dc2\""
  act jobs 30-datacenter-back 3 "$ready"
  act jobs 30-pool 3 "$ready | .node.NodePool = \"second\""
  act jobs 30-pool-back 3 "$ready"
  act jobs 30-nothing-else 3 "$ready"
  BEATING=(1 2 4 5)
  http jobs 30-purge 3 "node/$(id 3)/purge" -X PUT
  act jobs 31-new-ready 3 "$ready"
}

run_away() {
  local n beat='{do: "beat"}' says='{do: "beat", body: {Status: "initializing"}}' gone='{do: "beat", body: {Status: "disconnected"}}'
  # An ID that no allocation has.
  local nothing='{do: "update", allocs: ["00000000-0000-4000-8000-000000000098"], status: "running"}'
  local keeps='.TaskGroups[0].Disconnect = {LostAfter: 3600000000000, Replace: false}'
  up
  for n in 1 2 3 4 5 6 7 8 9 10; do
    calls "listed.start.$n" "[{\"name\": \"register\", \"do\": \"register\", \"n\": $n}, {\"name\": \"beat\", \"do\": \"beat\", \"n\": $n}]"
  done
  none_failed "$RAW"/listed.start.*.jsonl
  BEATING=(1 2 3 4 5 6 7 8 9 10)
  for n in 2 3 4 5 6 7 8 9; do job "on-$n" batch "on(\"node-$n\") | $keeps"; done
  job on-7-other batch "on(\"node-7\") | $keeps"
  # None of these has an allocation but on node-1.
  for n in system sysbatch service batch; do job "$n-elsewhere" "$n" 'on("node-1")'; done
  for n in 1 2 3 4 5 6 7 8 9; do reports "$n" running; done
  reports 9 complete
  look evaluated before 2
  BEATING=(1 3 4 5 6 7 8 9 10)
  away 2
  look evaluated 1-disconnected 2
  act evaluated 2-beat 2 "$beat"
  reports 2 running
  look evaluated 3-reports 2
  act evaluated 4-beat 2 "$beat"

  BEATING=(1 2 9 10)
  away 3 4 5 6 7 8
  look unknown before 3
  for n in 1 2 3; do act unknown "$n-beat" 3 "$beat"; done
  look unknown-initializing before 4
  act unknown-initializing 1-says-initializing 4 "$says"
  act unknown-initializing 2-says-initializing 4 "$says"
  act unknown-initializing 3-beat 4 "$beat"
  act unknown-initializing 4-beat 4 "$beat"
  reports 4 running
  look unknown-initializing 5-reports 4
  act unknown-initializing 6-beat 4 "$beat"
  look stopped-while-disconnected before 5
  api job/on-5 -X DELETE >/dev/null
  look stopped-while-disconnected 1-stopped 5
  for n in 2 3; do act stopped-while-disconnected "$n-beat" 5 "$beat"; done
  look stopped-while-initializing before 6
  act stopped-while-initializing 1-beat 6 "$beat"
  api job/on-6 -X DELETE >/dev/null
  look stopped-while-initializing 2-stopped 6
  for n in 3 4; do act stopped-while-initializing "$n-beat" 6 "$beat"; done
  look one-of-two before 7
  act one-of-two 1-beat 7 "$beat"
  reports 7 running on-7
  look one-of-two 2-reports-one 7
  act one-of-two 3-beat 7 "$beat"
  reports 7 running on-7-other
  look one-of-two 4-reports-the-other 7
  act one-of-two 5-beat 7 "$beat"
  look reports-about-nothing before 8
  act reports-about-nothing 1-beat 8 "$beat"
  act reports-about-nothing 2-reports 8 "$nothing"
  act reports-about-nothing 3-beat 8 "$beat"
  # These two miss no heartbeat, but say themselves that they are away. A
  # heartbeat in between would bring them back before the one that is looked at.
  for n in 9 10; do
    local case=says-so-ended
    BEATING=(1 2 10)
    if [ "$n" = 10 ]; then
      case='says-so-without-any'
      BEATING=(1 2)
    fi
    look "$case" before "$n"
    act "$case" 1-says-disconnected "$n" "$gone"
    act "$case" 2-beat "$n" "$beat"
    act "$case" 3-beat "$n" "$beat"
  done
}

run_changes() {
  local type ready='{do: "register", node: {Status: "ready"}}'
  up
  calls listed.nodes '[{"name": "1", "do": "register", "n": 1, "node": {"Status": "ready"}}, {"name": "3", "do": "register", "n": 3, "node": {"Status": "ready"}}]'
  none_failed "$RAW/listed.nodes.jsonl"
  BEATING=(1 3)
  for type in system service batch; do job "$type" "$type" 'on("node-3")'; done
  for type in system service batch; do job "$type-large" "$type" 'on("node-3") | memory(5000)'; done
  reports 3 running
  look changes before 3
  act changes 01-device 3 "$ready | .node.NodeResources = {Devices: [{Vendor: \"v\", Type: \"t\", Name: \"n\", Instances: [{ID: \"i\", Healthy: true}]}]}"
  act changes 02-device-gone 3 "$ready"
  act changes 03-volume 3 "$ready | .node.HostVolumes = {v: {Name: \"v\", Path: \"/tmp\"}}"
  act changes 04-volume-gone 3 "$ready"
  act changes 05-driver-unhealthy 3 "$ready | .node.Drivers = {raw_exec: {Healthy: false, HealthDescription: \"made up\"}}"
  act changes 06-driver-healthy 3 "$ready"
  act changes 07-cpu 3 "$ready | .node.NodeResources = {Cpu: {CpuShares: 8000}}"
  act changes 08-cpu-back 3 "$ready"
  act changes 09-memory 3 "$ready | .node.NodeResources = {Memory: {MemoryMB: 16384}}"
  # With the room that it has now.
  act changes 10-class-and-memory 3 "$ready | .node.NodeClass = \"other\" | .node.NodeResources = {Memory: {MemoryMB: 16384}}"
}

run_index() {
  local round
  up
  calls listed.nodes '[{"name": "1", "do": "register", "n": 1, "node": {"Status": "ready"}}, {"name": "3", "do": "register", "n": 3, "node": {"Status": "ready"}}]'
  none_failed "$RAW/listed.nodes.jsonl"
  BEATING=(1 3)
  for round in no-job service-elsewhere batch-ended service-stopped system-refuses system-stopped sysbatch-runs service-runs system-runs; do
    case $round in
      no-job) ;;
      service-elsewhere) job "$round" service 'on("node-1")' ;;
      batch-ended) job "$round" batch 'on("node-3")' ;;
      system-refuses) job "$round" system 'on("node-1")' ;;
      *) job "$round" "${round%-*}" 'on("node-3")' ;;
    esac
    look "$round" placed 3
    reports 1 running
    reports 3 running
    case $round in
      batch-ended) reports 3 complete ;;
      *-stopped) api "job/$round" -X DELETE >/dev/null; look "$round" stopping 3
        ended "$round" ;;
    esac
    look "$round" before 3
    eligibility "$round" ineligible 3 ineligible
    eligibility "$round" ineligible-already 3 ineligible
    eligibility "$round" eligible 3 eligible
    eligibility "$round" eligible-already 3 eligible
    eligibility "$round" ineligible-2 3 ineligible
    drain "$round" mark 3 null true
    drain "$round" mark-already 3 null true
    http "$round" evaluate 3 "node/$(id 3)/evaluate" -X PUT
    act "$round" register-initializing 3 '{do: "register"}'
    act "$round" beat-ready 3 '{do: "beat"}'
    drain "$round" drain 3 '{"Deadline": 3600000000000}' false
    drain "$round" drain-cancelled 3 null false
    drain "$round" mark-after-the-drain 3 null true
    BEATING=(1)
    http "$round" purge 3 "node/$(id 3)/purge" -X PUT
    act "$round" new-ready 3 '{do: "register", node: {Status: "ready"}}'
    BEATING=(1 3)
    [ "$round" = no-job ] || gone "$round"
    look "$round" gone 3
  done
}
ended() { # job: its allocations on node 3, which the server has stopped, end
  local ids
  # shellcheck disable=SC2016 # jq expands this
  ids=$(api "job/$1/allocations" | caller jq -c 'map(.ID)')
  calls listed.ended "[{\"name\": \"ended\", \"do\": \"update\", \"n\": 3, \"allocs\": $ids, \"status\": \"complete\"}]"
  none_failed "$RAW/listed.ended.jsonl"
}

run_texts() {
  local type
  up
  calls listed.nodes '[{"name": "3", "do": "register", "n": 3, "node": {"Status": "ready"}}, {"name": "1", "do": "register", "n": 1, "node": {"Status": "ready"}}, {"name": "2", "do": "register", "n": 2, "node": {"Status": "ready"}}]'
  none_failed "$RAW/listed.nodes.jsonl"
  BEATING=(1 2 3)
  api operator/scheduler/configuration -X PUT -d '{"SchedulerAlgorithm": "binpack", "PreemptionConfig":
    {"SystemSchedulerEnabled": true, "SysBatchSchedulerEnabled": true, "BatchSchedulerEnabled": true, "ServiceSchedulerEnabled": true}}' >/dev/null
  job low-1 service 'on("node-1") | memory(3000) | .Priority = 20'
  job low-2 service 'on("node-2") | memory(3000) | .Priority = 20'
  look preempt placed 1
  reports 1 running
  reports 2 running
  look preempt before 1
  job high-system system 'on("node-1") | memory(3000) | .Priority = 90'
  look preempt by-a-system-job 1
  job high-service service 'on("node-2") | memory(3000) | .Priority = 90'
  look preempt by-a-service 2
  job low-3 batch 'on("node-3") | memory(3000) | .Priority = 20'
  look preempt placed-3 3
  reports 3 running
  job high-batch batch 'on("node-3") | memory(3000) | .Priority = 90'
  look preempt by-a-batch-job 3
  # Each job again, with another constraint, that node-1 does not meet.
  for type in service batch system sysbatch; do
    keep
    job "moves-$type" "$type" 'on("node-1")'
    look refused "$type-placed" 1
    reports 1 running
    look refused "$type-runs" 1
    job "moves-$type" "$type" 'on("node-2")'
    look refused "$type-may-not-stay" 1
    keep
    job "nowhere-$type" "$type" 'on("node-1")'
    look refused "$type-nowhere-placed" 1
    reports 1 running
    look refused "$type-nowhere-runs" 1
    job "nowhere-$type" "$type" 'on("none")'
    look refused "$type-nowhere-may-not-stay" 1
  done
}

one_run() { # name of the run
  new_raw "$1"
  "run_${1%-2}"
  mark end
  save_logs
  podman rm -f -t 0 "${CONTAINERS[@]}" >/dev/null 2>&1 || true
  cleanup
}

facts() { # run, directory of its raw output
  "$ROOT/dev" jq -n --arg run "$1" -f devenv/scripts/node-interop.jq "$2/acts.jsonl"
}

OUT=target/node-interop
RUNS=(odd returns jobs away changes index texts)
make_runs "$@"
make_fixture nodes.json "Nomad 2.0.7 server, ACLs off, no TLS; made-up nodes"
