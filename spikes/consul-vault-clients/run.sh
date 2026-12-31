#!/usr/bin/env bash
# ADR-0007 spike: runs Consul 2.0.4 (ACLs on) and Vault 2.1.2 (dev) and checks
# every endpoint the ronin client needs through rs-consul/vaultrs and a thin
# reqwest client. Runs on the host because it starts containers:
#   spikes/consul-vault-clients/run.sh
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/../.." && pwd)
image() { sed -n "s/^ *image: \(docker.io\/hashicorp\/$1:.*\)$/\1/p" "$ROOT/devenv/compose.yaml"; }
CONSUL_IMAGE=$(image consul)
VAULT_IMAGE=$(image vault)
# The egress probe and its control need busybox (nslookup, nc, tcpsvd).
NOMAD_IMAGE=$(image 'nomad:2\.0\.7@sha256' | sort -u)
[[ $NOMAD_IMAGE =~ ^docker\.io/hashicorp/nomad:2\.0\.7@sha256:[0-9a-f]{64}$ ]] || { echo "no single pinned Nomad 2.0.7 image" >&2; exit 1; }
DEV_IMAGE="$(sed -n 's/^image = "\(.*\)"$/\1/p' "$ROOT/devenv/image.lock")@$(sed -n 's/^digest = "\(.*\)"$/\1/p' "$ROOT/devenv/image.lock")"
NET=ronin-cv-spike
# RULE (fixtures/README.md, "Network isolation"): every container here sits
# on an internal network alone, with no search domain, and no agent starts
# before the egress probe has passed.
ISOLATED=(--network "$NET" --dns-search .)

cleanup() {
  podman rm -f cv-consul cv-vault cv-control >/dev/null 2>&1 || true
  podman network rm -f "$NET" >/dev/null 2>&1 || true
}
trap cleanup EXIT
cleanup
podman network create --internal --subnet 10.89.79.0/24 "$NET" >/dev/null
podman run -d --name cv-control "${ISOLATED[@]}" --entrypoint tcpsvd "$NOMAD_IMAGE" 0.0.0.0 4646 true >/dev/null
RAW=$(mktemp -d)
# shellcheck source=fixtures/cli/egress-probe-step.sh
. "$ROOT/fixtures/cli/egress-probe-step.sh"
egress_probe_podman cv-consul -e EGRESS_RELAY=cv-control -e EGRESS_SUBNETS=79 "${ISOLATED[@]}" "$NOMAD_IMAGE"

podman run -d --name cv-consul "${ISOLATED[@]}" "$CONSUL_IMAGE" agent -dev -client=0.0.0.0 \
  -hcl 'acl { enabled = true
              default_policy = "deny"
              tokens { initial_management = "root" } }' >/dev/null
podman run -d --name cv-vault "${ISOLATED[@]}" --cap-add IPC_LOCK \
  -e VAULT_DEV_ROOT_TOKEN_ID=root -e VAULT_DEV_LISTEN_ADDRESS=0.0.0.0:8200 "$VAULT_IMAGE" >/dev/null
for _ in $(seq 1 30); do
  podman exec cv-consul consul members -token=root >/dev/null 2>&1 &&
    podman exec -e VAULT_ADDR=http://127.0.0.1:8200 cv-vault vault status >/dev/null 2>&1 && break
  sleep 1
done

"$ROOT/dev" sh -c 'cd spikes/consul-vault-clients && CARGO_TARGET_DIR=/cache/target/spike-cv cargo build -q'
podman run --rm "${ISOLATED[@]}" -v ronin-target:/cache/target --entrypoint sh "$DEV_IMAGE" -c '
  set -e
  openssl ecparam -name prime256v1 -genkey -noout -out /tmp/key.pem
  openssl pkcs8 -topk8 -nocrypt -in /tmp/key.pem -out /tmp/key8.pem
  openssl ec -in /tmp/key.pem -pubout -out /tmp/pub.pem 2>/dev/null
  /cache/target/spike-cv/debug/spike-consul-vault-clients http://cv-consul:8500 http://cv-vault:8200 /tmp/key8.pem /tmp/pub.pem'
