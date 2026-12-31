#!/usr/bin/env bash
# How the identity of a node is renewed, and how the identities of tasks are
# signed, by a 2.0.7 server: a 2.0.7 client that reaches it only through a
# recording proxy (spikes/codec-msgpack), and made-up nodes that call it. Runs
# on the host: it starts containers, isolated by
# spikes/codec-msgpack/capture/isolated.sh.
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
#   devenv/scripts/identity-interop.sh [<run>[-2]] ... | facts
# Without a name it makes each run twice, in about 30 minutes; `-2` is the
# second time. Raw output in target/identity-interop/<run>/, with tokens; an
# older one is kept beside it. Once all ten are there it writes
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
trap finish EXIT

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
running() { holds job/on-client-1/allocations '.[0].ClientStatus == "running"'; }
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
  wait_for "the client's job" running
  calls first null
  made_up .
  know first first register
  # It beats all the time with its first identity.
  while sleep 4; do
    # A line of its own for one that was not sent, which `facts` refuses.
    calls keep "$ON" && cat "$RAW/keep.jsonl" >>"$RAW/kept.jsonl" || echo '{"error":"not sent"}' >>"$RAW/kept.jsonl"
  done &
  KEEP=$!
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
  wait_for "the client's job" running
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
  wait_for "the client's job" running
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
  wait_for "a second allocation" second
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
second() {
  local got
  # shellcheck disable=SC2016 # jq expands $on
  got=$(api job/second/allocations | caller jq -c --argjson on "$ON" '.[0].ID // empty | $on + {b: .}')
  [ -n "$got" ] && ON=$got
}
changed() { holds "allocation/$(known a)" ".AllocModifyIndex > $(known known) and .Job.Priority == 60"; }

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
      step=$(basename "$file" .calls.jsonl)
      [ "$step" != until ] && [ "$step" != keep ] || continue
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
    touch "$dir"/{http.jsonl,ages.jsonl,kept.jsonl}
    [ -f "$dir/pools.json" ] || echo "[]" >"$dir/pools.json"
    jq -n --arg run "$run" --rawfile marks "$dir/marks.txt" --slurpfile calls "$dir/conns/calls.jsonl" --slurpfile on "$dir/on.json" \
      --slurpfile made_up "$dir/made-up.jsonl" --slurpfile rotations "$dir/rotations.jsonl" --slurpfile states "$dir/states.jsonl" --slurpfile http "$dir/http.jsonl" \
      --slurpfile ages "$dir/ages.jsonl" --slurpfile kept "$dir/kept.jsonl" --slurpfile pools "$dir/pools.json" \
      -f devenv/scripts/identity-interop.jq' facts "$1" "$2"
}

OUT=target/identity-interop
RUNS=(route short-ttl rotate sign index)
make_runs "$@"
make_fixture identity.json "Nomad 2.0.7 server and client, ACLs off, no TLS; made-up nodes"
