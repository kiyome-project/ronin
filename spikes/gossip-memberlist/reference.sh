#!/usr/bin/env bash
# Joins the Nomad 2.0.7 reference agent's Serf LAN pool with the in-house
# prototype and checks that Nomad lists the member as alive (ADR-0004).
# Runs on the host (it starts containers):
#   spikes/gossip-memberlist/reference.sh
# Build first: ./dev sh -c 'cd spikes/gossip-memberlist && CARGO_TARGET_DIR=/cache/target/spike-gossip cargo build'
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
NOMAD_IMAGE=$(sed -n 's/^ *image: \(docker\.io\/hashicorp\/nomad:2\.0\.7@sha256:[0-9a-f]*\)$/\1/p' "$ROOT/devenv/compose.yaml" | sort -u)
[[ $NOMAD_IMAGE =~ ^docker\.io/hashicorp/nomad:2\.0\.7@sha256:[0-9a-f]{64}$ ]] || { echo "no single pinned Nomad 2.0.7 image" >&2; exit 1; }
DEV_IMAGE="$(sed -n 's/^image = "\(.*\)"$/\1/p' "$ROOT/devenv/image.lock")@$(sed -n 's/^digest = "\(.*\)"$/\1/p' "$ROOT/devenv/image.lock")"
NET=ronin-gossip-spike
# RULE (fixtures/README.md, "Network isolation"): every container here sits
# on an internal network alone, with no search domain, joins by IP, and no
# agent starts before the egress probe has passed.
ISOLATED=(--network "$NET" --dns-search .)
NOMAD_IP=10.89.78.10

cleanup() {
  podman rm -f gossip-nomad gossip-rust gossip-control >/dev/null 2>&1 || true
  podman network rm -f "$NET" >/dev/null 2>&1 || true
}
cleanup
trap 'podman logs gossip-nomad 2>&1 | tail -5; cleanup' EXIT
podman network create --internal --subnet 10.89.78.0/24 "$NET" >/dev/null
podman run -d --name gossip-control "${ISOLATED[@]}" --ip 10.89.78.5 --entrypoint tcpsvd "$NOMAD_IMAGE" \
  0.0.0.0 4646 true >/dev/null
RAW=$(mktemp -d)
# shellcheck source=fixtures/cli/egress-probe-step.sh
. "$ROOT/fixtures/cli/egress-probe-step.sh"
egress_probe_podman gossip-nomad -e EGRESS_RELAY=gossip-control -e EGRESS_SUBNETS=78 "${ISOLATED[@]}" "$NOMAD_IMAGE"

podman run -d --name gossip-nomad "${ISOLATED[@]}" --ip "$NOMAD_IP" --entrypoint nomad "$NOMAD_IMAGE" \
  agent -server -bootstrap-expect=1 -data-dir=/tmp/nomad -bind=0.0.0.0 -log-level=DEBUG >/dev/null
for _ in $(seq 1 30); do
  podman exec gossip-nomad nomad server members >/dev/null 2>&1 && break
  sleep 1
done

podman run -d --name gossip-rust "${ISOLATED[@]}" -v ronin-target:/cache/target --entrypoint sh "$DEV_IMAGE" -c \
  'ip=$(hostname -i | cut -d" " -f1); exec /cache/target/spike-gossip/debug/ronin_node --name rust1.global \
     --bind 0.0.0.0:4648 --advertise "$ip:4648" --join '"$NOMAD_IP"':4648 --serf --secs 20 \
     --tag role=nomad --tag region=global --tag dc=dc1 --tag build=2.0.7 \
     --tag id=00000000-0000-4000-8000-000000000001 --tag rpc_addr="$ip" --tag port=4647 \
     --tag vsn=1 --tag raft_vsn=3 --tag expect=1' >/dev/null

sleep 12
echo "--- nomad server members (Nomad 2.0.7 view)"
podman exec gossip-nomad nomad server members -verbose
echo "--- rust1 view of Nomad's member record"
podman logs gossip-rust 2>&1 | grep -E '"member"|"joined"|join-error' | head -5
echo "--- Nomad log lines about rust1"
podman logs gossip-nomad 2>&1 | grep -i 'rust1' | head -10
podman exec gossip-nomad nomad server members | grep -q 'rust1.global .* alive'
echo "PASS: Nomad 2.0.7 lists rust1 as an alive Serf member"
