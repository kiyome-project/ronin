# shellcheck shell=bash
# One Nomad 2.0.7 server and one client that reaches it only through the
# recording proxy, sourced by capture.sh and devenv/scripts/client-interop.sh.
# The latter also puts ronin in the server's place: one behind the proxy, or
# three (codec-server, -2, -3) that the client reaches without it.
# devenv/scripts/rpc-errors.sh takes a server alone, and codec-caller, no agent,
# that calls it as a made-up node.
# Needs ROOT (the repository) and RAW (where egress-probe.txt goes).
#
# RULE (fixtures/README.md, "Network isolation"): every container here sits
# on an internal network alone, with no search domain, joins by IP, and no
# agent starts before the egress probe has passed.
HERE="$ROOT/spikes/codec-msgpack/capture"
NOMAD_IMAGE=$(sed -n 's/^ *image: \(docker\.io\/hashicorp\/nomad:2\.0\.7@sha256:[0-9a-f]*\)$/\1/p' "$ROOT/devenv/compose.yaml" | sort -u)
[[ $NOMAD_IMAGE =~ ^docker\.io/hashicorp/nomad:2\.0\.7@sha256:[0-9a-f]{64}$ ]] || { echo "no single pinned Nomad 2.0.7 image" >&2; exit 1; }
DEV_IMAGE="$(sed -n 's/^image = "\(.*\)"$/\1/p' "$ROOT/devenv/image.lock")@$(sed -n 's/^digest = "\(.*\)"$/\1/p' "$ROOT/devenv/image.lock")"
NET=ronin-codec-capture
ISOLATED=(--pull never --network "$NET" --dns-search .)
# shellcheck source=fixtures/cli/egress-probe-step.sh
. "$ROOT/fixtures/cli/egress-probe-step.sh"

CONTAINERS=(codec-server codec-server-2 codec-server-3 codec-proxy codec-client codec-control codec-jq codec-caller)

cleanup() {
  podman rm -f "${CONTAINERS[@]}" >/dev/null 2>&1 || true
  podman network rm -f "$NET" >/dev/null 2>&1 || true
  local name
  for name in "${CONTAINERS[@]}"; do
    ! podman container exists "$name" || echo "WARNING: $name is still there after the clean-up" >&2
  done
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# start_agent <name> <podman flags, image, command...>: the agent's container
# created, checked for a way out, and only then started.
start_agent() {
  local name=$1 got
  shift
  podman create --name "$name" "${ISOLATED[@]}" "$@" >/dev/null
  got=$(podman container inspect --format \
    '{{range $k, $v := .NetworkSettings.Networks}}{{$k}} {{end}}|{{.HostConfig.DnsSearch}}|{{.HostConfig.PortBindings}}' "$name")
  [ "$got" = "$NET |[.]|map[]" ] ||
    { echo "ABORT: $name was created with a way out: $got; it was not started" >&2; exit 1; }
  podman start "$name" >/dev/null
}

# The proxy built, the network there and the probe passed; no agent yet.
isolated_prepare() {
  cleanup
  "$ROOT/dev" sh -c 'cd spikes/codec-msgpack && CARGO_TARGET_DIR=/cache/target/spike-codec cargo build -q --bin proxy'
  podman network create --internal --subnet 10.89.77.0/24 "$NET" >/dev/null
  [ "$(podman network inspect --format '{{.Internal}}' "$NET")" = true ] || egress_abort "$NET is not internal"
  podman run -d --name codec-control "${ISOLATED[@]}" --ip 10.89.77.5 --entrypoint tcpsvd "$NOMAD_IMAGE" \
    0.0.0.0 4646 true >/dev/null
  egress_probe_podman codec-capture -e EGRESS_RELAY=codec-control -e EGRESS_SUBNETS=77 "${ISOLATED[@]}" "$NOMAD_IMAGE"
}

# isolated_up <out dir, /out in the containers> <proxy mode, may be empty> <client flags...>
# After isolated_prepare.
isolated_up() {
  local dir=$1 mode=$2
  shift 2
  start_agent codec-server --ip 10.89.77.10 \
    -v "$HERE:/capture:ro,Z" -v "$dir:/out:Z" --entrypoint nomad "$NOMAD_IMAGE" \
    agent -config /capture/server.hcl -encrypt "$(head -c 32 /dev/urandom | base64)"
  proxy_up "$dir" "$mode"
  client_up /capture/client.hcl "$@"
}

proxy_up() { # out dir, proxy mode or nothing
  podman run -d --name codec-proxy "${ISOLATED[@]}" --ip 10.89.77.20 \
    -v ronin-target:/cache/target -v "$1:/out:Z" --entrypoint /cache/target/spike-codec/debug/proxy "$DEV_IMAGE" \
    0.0.0.0:4647 10.89.77.10:4647 /out/conns ${2:+"$2"} >/dev/null
}

client_up() { # configuration file in the container, client flags...
  local config=$1
  shift
  start_agent codec-client --ip 10.89.77.30 --privileged \
    -v "$HERE:/capture:ro,Z" -v "$ROOT/devenv/reference/entrypoint.sh:/entrypoint.sh:ro,Z" \
    --entrypoint /entrypoint.sh "$NOMAD_IMAGE" agent -config "$config" "$@"
}

nomad() { podman exec codec-server nomad "$@"; }
wait_for() { # description, command...
  local what=$1; shift
  for _ in $(seq 1 60); do
    if "$@" >/dev/null 2>&1; then return 0; fi
    sleep 1
  done
  echo "timed out waiting for $what" >&2
  podman logs codec-client 2>&1 | tail -20 >&2
  return 1
}
