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
#   devenv/scripts/client-interop.sh [null-identity|calls ...]
# Raw output in target/client-interop/<run>/: conns/ (bytes and calls.jsonl),
# status.txt, marks.txt, the node, allocations, logs. Once both runs are there
# it writes the facts to fixtures/wire/rpc/nomad-2.0.7/null-identity.json.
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

save_logs() {
  for name in client server proxy; do
    ! podman container exists "codec-$name" || podman logs "codec-$name" >"$RAW/$name.log" 2>&1 || true
  done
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
  save_logs
  cleanup
}

[ $# -gt 0 ] || set -- null-identity calls
for mode in "$@"; do run "$mode"; done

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
    null_identity: $n[0], control: $c[0]}' >fixtures/wire/rpc/nomad-2.0.7/null-identity.json
