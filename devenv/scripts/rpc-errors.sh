#!/usr/bin/env bash
# What a server answers to right and wrong calls of a node, on its RPC port:
# made-up nodes (`xtask fixtures rpc-call`), no Go client. The same calls go to
# the 2.0.7 reference, twice, and to ronin. Runs on the host: it starts
# containers, isolated by spikes/codec-msgpack/capture/isolated.sh.
#   devenv/scripts/rpc-errors.sh [reference|reference-2|ronin ...]
# Each run takes about 12 minutes, for the longest read that waits. Raw output
# in target/rpc-errors/<run>/; it has the made-up secrets. Once all three runs
# are there it writes fixtures/wire/rpc/nomad-2.0.7/rpc-errors.json.
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
cd "$ROOT"
RAW=''
# shellcheck source=spikes/codec-msgpack/capture/isolated.sh
. "$ROOT/spikes/codec-msgpack/capture/isolated.sh"
targets=$(egress_targets) || { echo "cannot read fixtures/cli/egress-targets.local" >&2; exit 1; }

SERVER=10.89.77.10
BEATS=''
finish() {
  [ -z "$BEATS" ] || kill "$BEATS" 2>/dev/null || true
  BEATS=''
  # A missing log is found by `facts`.
  ! podman container exists codec-server || podman logs codec-server >"$RAW/server.log" 2>&1 || true
  cleanup
}
trap finish EXIT

caller() { podman exec -i codec-caller "$@"; }
api() { # path, curl flags...
  local path=$1
  shift
  caller curl -sS -f -m 10 "$@" "http://$SERVER:4646/v1/$path" | tee -a "$RAW/http.txt"
}
leads() { [[ $(api status/leader) == *:4647* ]]; }
# calls <step> <seconds a call may take> [what is there]: makes the calls of the
# step; the answers go to <step>.jsonl.
calls() {
  # Joined by &&: `beats` asks for the exit code, and then `set -e` does nothing here.
  caller jq -nc --arg step "$1" --argjson on "${3:-null}" -f /scripts/rpc-errors-calls.jq >"$RAW/$1.calls.jsonl" &&
    caller /cache/target/debug/xtask --root / fixtures rpc-call --addr "$SERVER:4647" \
      --calls "/out/$1.calls.jsonl" --limit "$2" >"$RAW/$1.jsonl" &&
    # That is no fact about the server, but a fault of the run.
    ! grep '"error":"no answer: ' "$RAW/$1.jsonl" >&2
}
beats() {
  local failed=''
  calls beats 4 || failed='{"error":"the heartbeats could not be sent"}'
  { cat "$RAW/beats.jsonl"; echo "$failed"; } >>"$RAW/beats-all.jsonl"
}
# A job with one allocation, on the node of that name only.
job() {
  # shellcheck disable=SC2016 # jq expands $name, and the server the other one
  caller jq -nc --arg name "$1" '{Job: {ID: "on-\($name)", Name: "on-\($name)", Type: "batch", Datacenters: ["dc1"],
    Constraints: [{LTarget: "${node.unique.name}", Operand: "=", RTarget: $name}],
    TaskGroups: [{Name: "g", Count: 1, Tasks: [{Name: "t", Driver: "raw_exec",
      Config: {command: "/bin/sleep"}, Resources: {CPU: 50, MemoryMB: 32}}]}]}}' |
    api jobs -X PUT -d @- >/dev/null
}
placed() { # job: the ID of its allocation
  local got
  got=$(api "job/$1/allocations" | caller jq -r '.[0].ID // empty')
  [ -n "$got" ] && echo "$got"
}

run() {
  local on
  RAW="$ROOT/target/rpc-errors/$1"
  rm -rf "$RAW"
  mkdir -p "$RAW"
  "$ROOT/dev" cargo build -q --locked -p xtask -p ronin
  isolated_prepare
  case $1 in
    reference | reference-2)
      start_agent codec-server --ip "$SERVER" -v "$HERE:/capture:ro,Z" --entrypoint nomad "$NOMAD_IMAGE" \
        agent -config /capture/server.hcl -encrypt "$(head -c 32 /dev/urandom | base64)"
      ;;
    ronin)
      start_agent codec-server --ip "$SERVER" -v ronin-target:/cache/target:ro \
        --entrypoint /cache/target/debug/ronin "$DEV_IMAGE" agent -server -data-dir=/tmp/ronin \
        -bootstrap-expect=1 -bind="$SERVER" -encrypt="$(head -c 32 /dev/urandom | base64)"
      ;;
  esac
  # No agent: it makes the calls and asks the HTTP API.
  podman run -d --name codec-caller "${ISOLATED[@]}" -v ronin-target:/cache/target:ro -v "$RAW:/out:Z" \
    -v "$ROOT/devenv/scripts:/scripts:ro,z" --entrypoint sleep "$DEV_IMAGE" 1800 >/dev/null
  wait_for "a leader" leads

  calls nodes 30
  # The nodes with allocations must not go down: a node has 10 s at least.
  beats
  while sleep 4; do beats; done &
  BEATS=$!
  job node-1
  job node-2
  wait_for "an allocation on node-1" placed on-node-1
  wait_for "an allocation on node-2" placed on-node-2
  on="{\"a\": \"$(placed on-node-1)\"}"
  api allocations >"$RAW/allocations-before.json"
  calls calls 30 "$on"
  api nodes >"$RAW/nodes-kept.json"
  api node/pools >"$RAW/pools-kept.json"
  api allocations >"$RAW/allocations-kept.json"
  api node/00000000-0000-4000-8000-000000000001 >/dev/null
  calls after 30 "$on"
  # shellcheck disable=SC2016 # jq expands these
  on=$(caller jq -c --argjson on "$on" 'select(.name == "read-after-updates") | $on + {index: .answer.Index}' /out/after.jsonl)
  echo "$on" >"$RAW/on.json"
  calls reads 720 "$on"
  api agent/self >/dev/null || { echo "the server does not answer any more" >&2; exit 1; }
  ! grep '"error"' "$RAW/beats-all.jsonl" >&2 || { echo "a heartbeat failed" >&2; exit 1; }
  finish
  facts
  # ronin must show the secret of a node nowhere (SEC-004).
  [ "$1" != ronin ] || ! grep -q '"in_.*true' "$RAW/facts.json" ||
    { echo "FAULT: ronin shows a node's secret, see $RAW" >&2; exit 1; }
}
# shows_secret <files...>: `true` if the start of the made-up secrets is in one,
# as text, as hex, or in base64 at any of its three places; else `false`.
shows_secret() {
  local file found=false
  for file in "$@"; do
    [ -s "$file" ] || { echo "nothing to search in $file" >&2; return 1; }
    ! grep -Eiq '5ec2e700-?0000-?4000|XsLnAAAAQACA|7C5wAAAEAAg|ewucAAABAAI' "$file" || found=true
  done
  echo "$found"
}
facts() {
  local dir=target/rpc-errors/${RAW##*/} in_answers in_http in_log
  cat "$RAW"/{nodes,calls,after,reads}.calls.jsonl >"$RAW/sent.jsonl"
  cat "$RAW"/{nodes,calls,after,reads}.jsonl >"$RAW/got.jsonl"
  # Bytes that are no text could be a secret, and no answer has had any.
  ! grep '"base64":' "$RAW/got.jsonl" "$RAW/beats-all.jsonl" >&2 || { echo "bytes in an answer" >&2; exit 1; }
  in_answers=$(shows_secret "$RAW/got.jsonl" "$RAW/beats-all.jsonl")
  in_http=$(shows_secret "$RAW/http.txt")
  in_log=$(shows_secret "$RAW/server.log")
  "$ROOT/dev" jq -n --slurpfile sent "$dir/sent.jsonl" --slurpfile got "$dir/got.jsonl" --slurpfile on "$dir/on.json" \
    --slurpfile nodes "$dir/nodes-kept.json" --slurpfile pools "$dir/pools-kept.json" \
    --slurpfile before "$dir/allocations-before.json" --slurpfile allocations "$dir/allocations-kept.json" \
    --argjson shown "{\"in_an_answer\": $in_answers, \"in_the_http_api\": $in_http, \"in_the_log\": $in_log}" \
    -f devenv/scripts/rpc-errors.jq >"$RAW/facts.json"
}

[ $# -gt 0 ] || set -- reference reference-2 ronin
for name in "$@"; do
  case $name in
    reference | reference-2 | ronin) run "$name" ;;
    *) echo "no run $name" >&2; exit 2 ;;
  esac
done

for name in reference reference-2 ronin; do
  [ -f "target/rpc-errors/$name/facts.json" ] || { echo "no run $name yet, so no fixture"; exit 0; }
done
RAW="$ROOT/target/rpc-errors"
# shellcheck disable=SC2016 # jq expands these
"$ROOT/dev" jq -n --slurpfile first target/rpc-errors/reference/facts.json \
  --slurpfile second target/rpc-errors/reference-2/facts.json --slurpfile ronin target/rpc-errors/ronin/facts.json \
  '$first[0] as $f | $second[0] as $s | $ronin[0] as $r
  # Each value with its place; an empty list or object is one, and so is null.
  | def leaves: [paths(type as $t | ($t != "object" and $t != "array") or length == 0) as $p | [$p, getpath($p)]];
  (($f | leaves) as $a | ($s | leaves) as $b | ($a - $b) + ($b - $a) | map(.[0] | map(tostring) | join(".")) | unique) as $differs
  | if ($f == $s) != ($differs == []) then error("the two runs differ, but not where") else . end
  | {reference: "Nomad 2.0.7 server, ACLs off, no TLS; made-up nodes", recorded_by: "devenv/scripts/rpc-errors.sh",
    differs_between_two_runs: $differs,
    cases: ($f.cases | with_entries(.key as $k | .value = {method: .value.method, reference: (.value | del(.method)),
      ronin: ($r.cases[$k] | del(.method))})),
    afterwards: {reference: $f.afterwards, ronin: $r.afterwards},
    node_secret_shown: {reference: $f.node_secret_shown, ronin: $r.node_secret_shown}}' >"$RAW/rpc-errors.json"
for target in $targets; do
  ! grep -qiF -- "${target%%:*}" "$RAW/rpc-errors.json" ||
    { echo "ABORT: the result names a local egress target; not copied" >&2; exit 1; }
done
cp "$RAW/rpc-errors.json" fixtures/wire/rpc/nomad-2.0.7/rpc-errors.json
