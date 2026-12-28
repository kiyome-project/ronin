#!/usr/bin/env bash
# Records Nomad 2.0.7 client<->server RPC traffic and a snapshot (black-box,
# CR-2). Runs on the host because it starts containers:
#   spikes/codec-msgpack/capture/capture.sh
# Output: fixtures/wire/rpc/nomad-2.0.7/{conns/NNN.c2s,NNN.s2c,snapshot.snap,workload.log}
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/../../.." && pwd)
OUT="$ROOT/fixtures/wire/rpc/nomad-2.0.7"
RAW=$(mktemp -d)
# shellcheck source=spikes/codec-msgpack/capture/isolated.sh
. "$ROOT/spikes/codec-msgpack/capture/isolated.sh"

isolated_prepare
rm -rf "$OUT/conns" "$OUT/snapshot.snap"
mkdir -p "$OUT/conns"
isolated_up "$OUT" ""

{
  wait_for "leader" nomad operator raft list-peers
  wait_for "client node ready" sh -c "podman exec codec-server nomad node status | grep -q ready"
  nomad node status
  nomad var put -force nomad/jobs/capture key=hello
  nomad job run -detach /capture/job.nomad.hcl
  wait_for "allocation running" sh -c "podman exec codec-server nomad job status capture | grep -q 'running'"
  sleep 5
  alloc=$(podman exec codec-server nomad job allocs -t '{{range .}}{{.ID}}{{end}}' capture)
  nomad alloc status "$alloc"
  nomad alloc logs "$alloc" | head -3
  nomad alloc fs "$alloc" t/local/out.txt
  nomad service list
  # 2.0 job fields, version tags, drain and variable locks.
  nomad job run -detach /capture/features.nomad.hcl
  wait_for "features running" sh -c "podman exec codec-server nomad job status features | grep -q 'running'"
  nomad job tag apply -name v1 -description "first tag" features || echo "job tag: failed"
  nomad job run -detach /capture/features2.nomad.hcl || echo "features2: failed"
  nomad action -job features -group g -task t hello || echo "action: failed"
  node=$(podman exec codec-server nomad node status -t '{{range .}}{{.ID}}{{end}}')
  nomad node drain -enable -deadline 1m -detach -yes "$node" || echo "drain: failed"
  sleep 3
  nomad node drain -disable -yes "$node" || echo "drain disable: failed"
  nomad node eligibility -enable "$node" || true
  podman exec codec-server timeout 5 nomad var lock -ttl 15s nomad/jobs/features/lock sleep 2 || echo "var lock: failed"
  nomad job stop -detach features
  nomad service list
  nomad job stop -detach capture
  sleep 5
  nomad operator snapshot save /out/snapshot.snap
  podman stop -t 10 codec-client >/dev/null
  sleep 2
} 2>&1 | tee "$OUT/workload.log"

podman logs codec-proxy 2>&1 | tail -5
ls -la "$OUT" "$OUT/conns"
