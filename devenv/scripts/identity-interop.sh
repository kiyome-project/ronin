#!/usr/bin/env bash
# How the identity of a node is renewed, how the identities of tasks are signed,
# and what a node is told about its allocations, by a 2.0.7 server: a 2.0.7
# client that reaches it only through a recording proxy (spikes/codec-msgpack),
# and made-up nodes that call it. Runs on the host: it starts containers,
# isolated by spikes/codec-msgpack/capture/isolated.sh.
#   route      the client is told to renew over HTTP; a made-up node asks for a
#              new identity and goes on with the old one
#   short-ttl  which `NodeIdentityTTL` of a node pool the HTTP API takes; the
#              client in a pool with 60 s, made-up nodes with 60 s and 120 s
#   rotate     `operator root keyring rotate` as it is, with `-now`, and with
#              `-now -full`
#   sign       `Alloc.SignIdentities`: by the client for a job whose identities
#              run out, by a made-up node with one thing wrong at a time
#   index      which `Index` the answers of `Alloc.SignIdentities` have, after
#              each of some writes; a job whose shortest TTL is 120 s; and which
#              tokens bring a node its allocations and a new identity
#   cases      no client: made-up nodes ask for, wait for and update allocations
#              of their own (`Alloc.GetAllocs`, `Alloc.SignIdentities`,
#              `Node.UpdateAlloc`), and register with a wrong token
#   lists      the same for lists of two allocations, and a job that is stopped
#   away       the client's proxy is paused for 200 s, so that its identity with
#              a TTL of 60 s runs out; it has two jobs, one with `disconnect`
#   devenv/scripts/identity-interop.sh [<run>[-2]] ... | facts
# Without a name it makes each run twice, in about 55 minutes; `-2` is the
# second time. Raw output in target/identity-interop/<run>/, with tokens; an
# older one is kept beside it. Once all sixteen are there it writes
# fixtures/wire/rpc/nomad-2.0.7/identity.json; `facts` does only that.
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
cd "$ROOT"
RAW=''
# shellcheck source=spikes/codec-msgpack/capture/isolated.sh
. "$ROOT/spikes/codec-msgpack/capture/isolated.sh"
WAIT=240
KEEP=''
finish() {
  [ -z "$KEEP" ] || kill "$KEEP" 2>/dev/null || true
  KEEP=''
  save_logs
  cleanup
}

up() {
  "$ROOT/dev" cargo build -q --locked -p xtask
  isolated_prepare
  server_up "$RAW" calls
  caller_up
  wait_for "a leader" holds status/leader 'length > 0'
}
with_client() { # flags
  client_up codec-client 10.89.77.30 /capture/client.hcl -log-level=DEBUG -node=client-1 "$@"
  wait_for "client-1 ready" node_is client-1 ready
  CLIENT=$(api nodes | caller jq -r '.[] | select(.Name == "client-1") | .ID')
  # It registers a second time soon after the first.
  wait_for "the second registration" answers 2 0 '.header.ServiceMethod == "Node.Register"'
}
running() { holds "job/$1/allocations" '.[0].ClientStatus == "running"'; } # job
# answers <number> <since> <jq filter>: so many answers to the client since then.
answers() {
  # shellcheck disable=SC2016 # jq expands these
  caller jq -n -c -e --argjson n "$1" --argjson since "$2" \
    "[inputs | select(.dir == \"s2c\" and .ms > \$since) | select($3)] | length >= \$n" /out/conns/calls.jsonl
}
beats() { answers "$1" "$2" '.header.ServiceMethod == "Node.UpdateStatus"'; }
renewed() { answers "$1" "$2" '.body.SignedIdentity? != null'; }
signed() { answers "$1" "$2" '.header.ServiceMethod == "Alloc.SignIdentities"'; }
# know <name> <step> <call>: ON gets the identity that the call was given; fails if there was none.
know() {
  local got
  # shellcheck disable=SC2016 # jq expands these
  got=$(caller jq -c --argjson on "$ON" --arg name "$1" --arg call "$3" \
    'select(.name == $call and .answer.SignedIdentity) | $on + {($name): .answer.SignedIdentity}' "/out/$2.jsonl")
  [ -n "$got" ] || { echo "$3 of the step $2 brought no identity" >&2; return 1; }
  ON=$got
}
# shellcheck disable=SC2016 # jq expands these
known() { caller jq -nr --argjson on "$ON" --arg name "$1" '$on[$name] // empty'; } # name in ON
# old <seconds> <name in ON>: so long ago that identity was signed.
old() {
  # shellcheck disable=SC2016 # jq expands $name
  [ $(($(caller date +%s) - $(caller jq -nr --argjson on "$ON" --arg name "$2" \
    '$on[$name] | split(".")[1] | gsub("-"; "+") | gsub("_"; "/") | @base64d | fromjson | .iat'))) -ge "$1" ]
}
pool() { # seconds
  # shellcheck disable=SC2016 # jq expands $ttl
  caller jq -nc --argjson ttl "$1" '{Name: "ttl-\($ttl)-s", NodeIdentityTTL: ($ttl * 1000000000)}' | api node/pools -X PUT -d @-
}
http() { # name, path, curl flags...: the status and the body of any answer
  local name=$1 path=$2
  shift 2
  # shellcheck disable=SC2016 # jq expands $name
  caller curl -sS -m 10 -w '\n%{http_code}' "$@" "http://10.89.77.10:4646/v1/$path" |
    caller jq -Rsc --arg name "$name" 'split("\n") | {name: $name, status: .[-1], body: (.[:-1] | join("\n"))}' >>"$RAW/http.jsonl"
}
# A task's identities, for `job_on`: name to TTL in seconds, or null.
identities() {
  caller jq -nc "$1"' | to_entries | map({Name: .key, Audience: ["example"], ChangeMode: "noop"}
    + if .value then {TTL: (.value * 1000000000)} else {} end)'
}

run_route() {
  up
  with_client
  wait_for "a heartbeat after it" beats 3 0
  http claims-before "client/identity?node_id=$CLIENT"
  at renew
  http renew-get "client/identity/renew?node_id=$CLIENT"
  http renew "client/identity/renew?node_id=$CLIENT" -X POST
  wait_for "a new identity" renewed 1 "$(marked renew)"
  at renewed
  wait_for "three heartbeats with it" beats 3 "$(marked renewed)"
  http claims-after "client/identity?node_id=$CLIENT"

  calls first null
  made_up .
  know first first register
  calls again "$ON"
  calls force "$ON"
  know second force force
  calls both "$ON"
}

run_short_ttl() {
  local ttl try=0 a='' b=''
  up
  for ttl in -1 0 1 60000000000 120000000000; do
    # shellcheck disable=SC2016 # jq expands $ttl
    caller jq -nc --argjson ttl "$ttl" '{Name: "ttl-\(if $ttl > 1 then "\($ttl / 1000000000)-s" else $ttl end)", NodeIdentityTTL: $ttl}' |
      http "pool $ttl" node/pools -X PUT -d @-
  done
  api node/pools >"$RAW/pools.json"
  with_client -node-pool=ttl-60-s
  calls short null
  made_up '.Job.NodePool = "ttl-60-s"'
  know first short register-60-s
  know other short register-120-s
  # The first identities, once a second, until each has brought a new one.
  while [ -z "$a" ] || [ -z "$b" ]; do
    try=$((try + 1))
    [ "$try" -le 240 ] || { echo "no new identity" >&2; return 1; }
    calls until "$ON"
    # shellcheck disable=SC2016 # jq expands $ms
    caller jq -c --argjson ms "$(caller date +%s%3N)" '. + {at: $ms}' /out/until.jsonl >>"$RAW/ages.jsonl"
    if [ -z "$a" ] && know second until beat-60-s 2>/dev/null; then
      a=1
      calls both "$ON"
    fi
    [ "$(caller jq -s 'any(.[]; .name == "beat-120-s" and .answer.SignedIdentity != null)' /out/until.jsonl)" != true ] || b=1
    sleep 0.6
  done
  # More than twice its TTL after it was signed.
  wait_for "the first identity long over" old 135 first
  calls late "$ON"
  wait_for "the client's third renewal" renewed 4 0
  at watched
  wait_for "a heartbeat with it" beats 1 "$(marked watched)"
}
# keep_on <step>: makes its calls about every 4 s, until KEEP is killed.
keep_on() {
  while sleep 4; do
    # One that was not sent has a line of its own, with which `facts` fails.
    calls "$1" "$ON" && cat "$RAW/$1.jsonl" >>"$RAW/kept.jsonl" || echo '{"error":"not sent"}' >>"$RAW/kept.jsonl"
  done &
  KEEP=$!
}
# rotated <case> <flags...>: what the command says, the keys after it, what the
# client does then, and the old identity of the made-up node.
rotated() {
  local name=$1 code=0
  shift
  at "$name"
  nomad operator root keyring rotate "$@" >"$RAW/$name.txt" 2>&1 || code=$?
  echo "$code" >"$RAW/$name.code"
  api operator/keyring/keys >"$RAW/$name.keys.json"
  wait_for "three heartbeats" beats 3 "$(marked "$name")"
  wait_for "two renewals of the task's identity" signed 2 "$(marked "$name")"
  api "node/00000000-0000-4000-8000-000000000001" >"$RAW/$name.node-before.json"
  calls "force.$name" "$ON"
  api "node/00000000-0000-4000-8000-000000000001" >"$RAW/$name.node-after.json"
  know second "force.$name" force
  calls "both.$name" "$ON"
}
run_rotate() {
  up
  with_client
  job_on client-1 ".Job.TaskGroups[0].Tasks[0].Identities = $(identities '{extra: 60}')"
  wait_for "the client's job" running on-client-1
  calls first null
  made_up .
  know first first register
  # It beats all the time with its first identity.
  keep_on keep
  rotated plain
  rotated now -now
  rotated full -now -full
  kill "$KEEP" && KEEP=''
}

run_sign() {
  up
  with_client
  job_on client-1 ".Job.TaskGroups[0].Tasks[0].Identities = $(identities '{extra: 60, longer: 120, plain: null}')
    | .Job.TaskGroups[0].Tasks += [.Job.TaskGroups[0].Tasks[0] | .Name = \"u\" | .Identities = $(identities '{extra: 60}')]"
  # So that the made-up node's allocation is the last that was written.
  wait_for "the client's job" running on-client-1
  calls first null
  made_up ".Job.TaskGroups[0].Tasks[0].Identities = $(identities '{extra: 3600, plain: null}')"
  know first first register
  calls sign "$ON"
  wait_for "three more signings" signed 4 0
}

# state <name>: all calls of the step `index`, and the allocations as they are then.
state() {
  calls "look.$1" "$ON"
  # shellcheck disable=SC2016 # jq expands $on
  ON=$(caller jq -c --argjson on "$ON" 'select(.name == "look") | .answer | $on + {index: .Index, known: .Allocs[$on.a]}' "/out/look.$1.jsonl")
  echo "$ON" >"$RAW/index.$1.on.json"
  for name in $(known a) $(known b); do
    api "allocation/$name" | caller jq -c '{CreateIndex, AllocModifyIndex, ModifyIndex}'
  done >"$RAW/index.$1.allocations.json"
  calls "index.$1" "$ON"
}
run_index() {
  local name extra
  up
  extra=".Job.TaskGroups[0].Tasks[0].Identities = $(identities '{extra: 3600}')"
  pool 60
  with_client
  job_on client-1 ".Job.TaskGroups[0].Tasks[0].Identities = $(identities '{extra: 120}')"
  wait_for "the client's job" running on-client-1
  # A change that keeps the allocation, so that its indexes differ.
  job_on client-1 ".Job.TaskGroups[0].Tasks[0].Identities = $(identities '{extra: 120}') | .Job.Priority = 60"

  calls first null
  made_up "$extra"
  know first first register
  calls secret-id "$ON"
  calls third null
  know other third register-b
  calls young "$ON"
  while ! old 43 other; do
    calls beats null
    sleep 3
  done
  calls aged "$ON"
  ! old 59 other || { echo "too late for the last third" >&2; exit 1; }

  state placed
  job_on node-1 "$extra | .Job.ID = \"second\" | .Job.Name = \"second\""
  wait_for "a second allocation" placed second b
  state second
  calls write "$ON"
  state updated
  calls node null
  state node
  # The same here.
  job_on node-1 "$extra | .Job.Priority = 60"
  wait_for "the allocation changed" changed
  state changed
  wait_for "the client's third signing" signed 3 0
}
changed() { holds "allocation/$(known a)" ".AllocModifyIndex > $(known known) and .Job.Priority == 60"; }

# place <name> <node> [jq filter that changes the job]: a job of that name with
# one allocation, which ON gets by it. A failure brings no other one.
place() {
  job_on "$2" ".Job.ID = \"$1\" | .Job.Name = \"$1\" | .Job.TaskGroups[0].ReschedulePolicy = {Attempts: 0, Unlimited: false} | ${3:-.}"
  wait_for "an allocation of $1" placed "$1"
}
placed() { # job, and its name in ON if that is another
  local got
  # shellcheck disable=SC2016 # jq expands these
  got=$(api "job/$1/allocations" | caller jq -c --argjson on "$ON" --arg name "${2:-$1}" '.[0].ID // empty | $on + {($name): .}')
  [ -n "$got" ] && ON=$got
}
with_priority() { holds "allocation/$(known "$1")" ".Job.Priority == $2"; } # name in ON, priority
# status <step> <name in ON, or unknown> <client status> ...: in one Node.UpdateAlloc.
status() {
  local step=$1 on
  shift
  # shellcheck disable=SC2016 # jq expands these
  on=$(caller jq -nc --argjson on "$ON" '$on + {entries: [$ARGS.positional | range(0; length; 2) as $i | .[$i:$i + 2]]}' --args "$@")
  calls "status.$step" "$on"
}
# indexes <stage>: the allocations as they are then; ON has the indexes of a, and the highest.
indexes() {
  local id
  for id in $(api allocations | caller jq -r '.[].ID'); do
    api "allocation/$id" | caller jq -c '{ID, CreateIndex, AllocModifyIndex, ModifyIndex}'
  done >"$RAW/$1.allocations.jsonl"
  # shellcheck disable=SC2016 # jq expands $on
  ON=$(caller jq -sc --argjson on "$ON" '(.[] | select(.ID == $on.a)) as $a
    | $on + {created: $a.CreateIndex, changed: $a.AllocModifyIndex, written: $a.ModifyIndex, highest: (map(.ModifyIndex) | max)}' "/out/$1.allocations.jsonl")
}
# shown <case> <time> <names in ON>: what the HTTP API has of these allocations and their jobs.
shown() {
  local step=$1.$2 name
  shift 2
  for name in "$@"; do
    # shellcheck disable=SC2016 # jq expands $name and $step
    { api "allocation/$(known "$name")"; api "job/$name"; api "job/$name/summary"; api "job/$name/evaluations"; } |
      caller jq -sc --arg name "$name" --arg step "$step" '{step: $step, name: $name, allocation: (.[0] | {ClientStatus, ClientDescription, DesiredStatus, AllocModifyIndex, ModifyIndex}),
        job: .[1].Status, summary: (.[2].Summary.g | with_entries(select(.value != 0))), evaluations: (.[3] | map("\(.TriggeredBy): \(.Status)") | sort)}' >>"$RAW/shown.jsonl"
  done
}
# one_after <case> <client statuses...>: one after the other, of an allocation of its own.
one_after() {
  local name=$1 n=0 value
  shift
  place "$name" node-1
  shown "$name" 0 "$name"
  for value in "$@"; do
    n=$((n + 1))
    status "$name.$n" "$name" "$value"
    shown "$name" "$n" "$name"
  done
}
run_cases() {
  local waiting extra name
  up
  extra=".Job.TaskGroups[0].Tasks[0].Identities = $(identities '{extra: 3600}')"
  calls nodes null
  ON='{}'
  know first nodes register
  keep_on beats
  wait_for "node-1 ready" node_is node-1 ready
  wait_for "node-2 ready" node_is node-2 ready
  for name in a c d; do place "$name" node-1 "$extra"; done
  place b node-2
  # Its three indexes differ, and another one was written last.
  place a node-1 "$extra | .Job.Priority = 60"
  wait_for "a changed in place" with_priority a 60
  status set-up.1 a pending
  status set-up.2 c pending
  indexes quiet
  LIMIT=20 calls quiet "$ON"

  at waiting
  LIMIT=90 calls waiting "$ON" &
  waiting=$!
  sleep 5
  at "b, of another node"
  calls status-b "$ON"
  sleep 5
  at "c, another one of the node"
  status waiting.c c running
  sleep 5
  at "a, by its client"
  status waiting.a a running
  sleep 5
  at "d, its job changed in place"
  place d node-1 "$extra | .Job.Priority = 60"
  wait_for "d changed in place" with_priority d 60
  wait "$waiting"
  indexes waiting
  # So that no wait of the last stage seems to end with this one.
  sleep 3

  at creating
  LIMIT=90 calls creating "$ON" &
  waiting=$!
  sleep 5
  at "e, a new one of the node"
  place e node-1
  sleep 5
  # Ends those that still wait.
  at "a and d, by their client"
  status creating.a a running d running
  wait "$waiting"
  indexes creating

  one_after odd odd
  one_after empty ''
  one_after running-after-complete running complete running
  one_after failed-after-complete running complete failed
  one_after complete-after-failed running failed complete
  one_after running-after-failed running failed running
  one_after pending-after-running running pending
  one_after same-twice running running
  place with-unknown node-1
  shown with-unknown 0 with-unknown
  status with-unknown.1 unknown running with-unknown running
  shown with-unknown 1 with-unknown
  place with-odd node-1
  place beside-odd node-1
  shown with-odd 0 with-odd beside-odd
  status with-odd.1 with-odd odd beside-odd running
  shown with-odd 1 with-odd beside-odd
  calls tokens "$ON"
  kill "$KEEP" && KEEP=''
}

# The waits that `cases` leaves open.
run_lists() {
  local waiting extra name
  up
  extra=".Job.TaskGroups[0].Tasks[0].Identities = $(identities '{extra: 3600}')"
  calls nodes null
  ON='{}'
  know first nodes register
  keep_on beats
  wait_for "node-1 ready" node_is node-1 ready
  for name in a c d; do place "$name" node-1 "$extra"; done
  indexes before-lists

  at lists
  LIMIT=90 calls lists "$ON" &
  waiting=$!
  sleep 5
  at "a, by its client"
  status lists.a a running
  sleep 5
  at "c, by its client"
  status lists.c c running
  sleep 5
  at "d, its job stopped"
  api job/d -X DELETE >/dev/null
  wait "$waiting"
  indexes lists
  # So that no wait seems to end with the end.
  sleep 3
  kill "$KEEP" && KEEP=''
}

run_away() {
  local extra
  up
  extra=".Job.TaskGroups[0].Tasks[0].Identities = $(identities '{extra: 60}')"
  pool 60
  with_client -node-pool=ttl-60-s
  ON='{}'
  place plain client-1 "$extra | .Job.NodePool = \"ttl-60-s\""
  place kept client-1 "$extra | .Job.NodePool = \"ttl-60-s\" | .Job.Type = \"service\"
    | .Job.TaskGroups[0] |= (del(.ReschedulePolicy) | .Disconnect = {LostAfter: 3600000000000, Replace: false})"
  wait_for "plain running" running plain
  wait_for "kept running" running kept
  wait_for "a renewal of each" signed 4 0
  wait_for "a renewal of the node's" renewed 2 0
  at gone
  podman pause codec-proxy >/dev/null
  wait_for "client-1 away" node_is client-1 disconnected
  away disconnected
  wait_for "200 s without the server" since gone 200
  away before-back
  at back
  podman unpause codec-proxy >/dev/null
  # Whatever the client does in this time is recorded.
  wait_for "150 s with it" since back 150
  away after
}
since() { [ $(($(caller date +%s%3N) - $(marked "$1"))) -ge $(($2 * 1000)) ]; } # mark, seconds
# away <name>: the client's node and the allocations of its jobs, as the HTTP API has them.
away() {
  local name
  # shellcheck disable=SC2016 # jq expands $name
  { api "node/$CLIENT"; for name in plain kept; do api "job/$name/allocations"; done; } |
    caller jq -sc --arg name "$1" '{name: $name, node: (.[0] | {Status, Events: (.Events | map(.Message))}),
      plain: (.[1] | sort_by(.CreateIndex) | map({ClientStatus, DesiredStatus})), kept: (.[2] | sort_by(.CreateIndex) | map({ClientStatus, DesiredStatus}))}' >>"$RAW/away.jsonl"
}

one_run() { # name of the run
  new_raw "$1"
  local run=${1%-2} CLIENT ON=null
  "run_${run//-/_}"
  echo "$ON" >"$RAW/on.json"
  at end
  finish
}

# facts <run> <directory of its raw output>
facts() {
  # shellcheck disable=SC2016 # the shell in the container expands these
  "$ROOT/dev" bash -euc 'run=$1 dir=$2
    # The single calls of the made-up nodes, each with what was sent.
    for file in "$dir"/*.calls.jsonl; do
      [ -f "$file" ] || continue
      step=$(basename "$file" .calls.jsonl)
      [ "$step" != until ] && [ "$step" != keep ] && [ "$step" != beats ] || continue
      paste -d "\n" "$file" "$dir/$step.jsonl" | jq -c --arg step "$step" -n "inputs as \$sent | input + {sent: \$sent, step: \$step}"
    done >"$dir/made-up.jsonl"
    # The allocations at each state of the run `index`.
    for file in "$dir"/index.*.on.json; do
      [ -f "$file" ] || continue
      jq -c --slurpfile allocations "${file%.on.json}.allocations.json" "{step: \"$(basename "$file" .on.json)\", index, known, allocations: \$allocations}" "$file"
    done >"$dir/states.jsonl"
    # What the keyring command said, and the state after it.
    for name in plain now full; do
      [ -f "$dir/$name.txt" ] || continue
      jq -nc --arg name "$name" --rawfile text "$dir/$name.txt" --slurpfile code "$dir/$name.code" --slurpfile keys "$dir/$name.keys.json" \
        --slurpfile before "$dir/$name.node-before.json" --slurpfile after "$dir/$name.node-after.json" \
        "{name: \$name, text: \$text, code: \$code[0], keys: \$keys[0], before: \$before[0], after: \$after[0]}"
    done >"$dir/rotations.jsonl"
    # The allocations after each stage of the runs `cases` and `lists`.
    for name in quiet waiting creating before-lists lists; do
      [ -f "$dir/$name.allocations.jsonl" ] || continue
      jq -sc --arg name "$name" "{(\$name): .}" "$dir/$name.allocations.jsonl"
    done | jq -s add >"$dir/stages.json"
    touch "$dir"/{http,ages,kept,shown,away}.jsonl
    [ -f "$dir/pools.json" ] || echo "[]" >"$dir/pools.json"
    jq -n --arg run "$run" --rawfile marks "$dir/marks.txt" --slurpfile calls "$dir/conns/calls.jsonl" --slurpfile on "$dir/on.json" \
      --slurpfile made_up "$dir/made-up.jsonl" --slurpfile rotations "$dir/rotations.jsonl" --slurpfile states "$dir/states.jsonl" --slurpfile http "$dir/http.jsonl" \
      --slurpfile ages "$dir/ages.jsonl" --slurpfile kept "$dir/kept.jsonl" --slurpfile pools "$dir/pools.json" \
      --slurpfile shown "$dir/shown.jsonl" --slurpfile stages "$dir/stages.json" --slurpfile away "$dir/away.jsonl" \
      -f devenv/scripts/identity-interop.jq' facts "$1" "$2"
}

OUT=target/identity-interop
RUNS=(route short-ttl rotate sign index cases lists away)
make_runs "$@"
make_fixture identity.json "Nomad 2.0.7 server and client, ACLs off, no TLS; made-up nodes"
