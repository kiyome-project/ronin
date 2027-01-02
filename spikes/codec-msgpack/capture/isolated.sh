# shellcheck shell=bash
# Nomad 2.0.7 servers, one or three, and up to two clients that reach them only
# through recording proxies, sourced by capture.sh and devenv/scripts/client-interop.sh.
# The latter also puts ronin in the server's place: one behind the proxy, or
# three (codec-server, -2, -3) that the client reaches without it.
# devenv/scripts/rpc-errors.sh takes a server alone, and codec-caller, no agent,
# that calls it as a made-up node; servers-interop.sh there three, and that caller;
# identity-interop.sh a server, a client and that caller; node-interop.sh a
# server and that caller.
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

# At 10.89.77.10 to .12, .20 to .22, and .30 and .31.
SERVERS=(codec-server codec-server-2 codec-server-3)
PROXIES=(codec-proxy codec-proxy-2 codec-proxy-3)
CLIENTS=(codec-client codec-client-2)
CONTAINERS=("${SERVERS[@]}" "${PROXIES[@]}" "${CLIENTS[@]}" codec-control codec-jq codec-caller)

cleanup() {
  podman rm -f "${CONTAINERS[@]}" >/dev/null 2>&1 || true
  podman network rm -f "$NET" >/dev/null 2>&1 || true
  local name
  for name in "${CONTAINERS[@]}"; do
    ! podman container exists "$name" || echo "WARNING: $name is still there after the clean-up" >&2
  done
}
# What an exit does once a run has begun; a script may have a longer one.
finish() { cleanup; }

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

# lock: one script at a time has the names above, in all clones, from before its
# first change to its exit. Another one ends here, without a trap of its own, so
# it touches nothing. Called again by its owner it does nothing.
LOCK=/tmp/$NET-$(id -u).lock
LOCKED=''
lock() {
  [ -z "$LOCKED" ] || return 0
  mkdir "$LOCK" 2>/dev/null ||
    { echo "another run has $LOCK (process $(cat "$LOCK/pid" 2>/dev/null || echo unknown)); nothing was touched. If that process is gone, remove the directory" >&2; exit 1; }
  LOCKED=yes
  trap unlock EXIT
  trap 'exit 130' INT
  trap 'exit 143' TERM
  echo $$ >"$LOCK/pid"
}
unlock() { rm -f "$LOCK/pid"; rmdir "$LOCK"; }

# The proxy built, the network there and the probe passed; no agent yet.
# From here on every exit cleans up. None does before: `facts` and a wrong name
# would remove the containers of a run in another shell.
isolated_prepare() {
  lock
  trap 'finish || true; unlock' EXIT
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
  server_up "$dir" "$mode"
  client_up codec-client 10.89.77.30 /capture/client.hcl "$@"
}
server_up() { # out dir, proxy mode, as for isolated_up: the server and its proxy
  start_agent codec-server --ip 10.89.77.10 \
    -v "$HERE:/capture:ro,Z" -v "$1:/out:Z" --entrypoint nomad "$NOMAD_IMAGE" \
    agent -config /capture/server.hcl -encrypt "$(head -c 32 /dev/urandom | base64)"
  proxy_up codec-proxy 10.89.77.20 10.89.77.10:4647 "$1/conns" "$2"
}

# Three reference servers in place of the one, after isolated_prepare. Each
# advertises its own address, so that their Raft goes through no proxy; the
# proxies' mode `as` keeps the clients on the proxies.
servers_up() { # flags for each of them...
  local key n
  key=$(head -c 32 /dev/urandom | base64)
  for n in 0 1 2; do
    start_agent "${SERVERS[$n]}" --ip "10.89.77.1$n" -v "$HERE:/capture:ro,Z" --entrypoint nomad "$NOMAD_IMAGE" \
      agent -config /capture/server-three.hcl -node "${SERVERS[$n]}" -encrypt "$key" "$@"
  done
}

proxy_up() { # name, address, upstream with its port, out dir, proxy mode or nothing
  mkdir -p "$4"
  podman run -d --name "$1" "${ISOLATED[@]}" --ip "$2" \
    -v ronin-target:/cache/target -v "$4:/out:Z" --entrypoint /cache/target/spike-codec/debug/proxy "$DEV_IMAGE" \
    0.0.0.0:4647 "$3" /out ${5:+"$5"} >/dev/null
}

client_up() { # name, address, configuration file in the container, client flags...
  local name=$1 ip=$2 config=$3
  shift 3
  start_agent "$name" --ip "$ip" --privileged \
    -v "$HERE:/capture:ro,Z" -v "$ROOT/devenv/reference/entrypoint.sh:/entrypoint.sh:ro,Z" \
    --entrypoint /entrypoint.sh "$NOMAD_IMAGE" agent -config "$config" "$@"
}

# No agent: it makes the calls of a made-up node and asks the HTTP API. Needs
# `cargo build -p xtask` before.
caller_up() {
  podman run -d --name codec-caller "${ISOLATED[@]}" -v ronin-target:/cache/target:ro -v "$RAW:/out:Z" \
    -v "$ROOT/devenv/scripts:/scripts:ro,z" --entrypoint sleep "$DEV_IMAGE" 3600 >/dev/null
}
caller() { podman exec -i codec-caller "$@"; }
# The server that `api` asks, one that runs; three servers are 0, 1 and 2.
AT=0
api() { # path, curl flags...
  local path=$1
  shift
  caller curl -sS -f -m 10 "$@" "http://10.89.77.1$AT:4646/v1/$path"
}
holds() { api "$1" | caller jq -e "$2"; } # path, jq filter
# As the server asked has it, also without a leader.
node_is() { holds 'nodes?stale' ".[] | select(.Name == \"$1\") | .Status == \"$2\""; }

# calls <step> <what is there> [server]: makes the calls of rpc-errors-calls.jq
# at the server, each for LIMIT seconds at most, or 30; the answers go to
# <step>.jsonl.
calls() {
  # Joined by &&: where the exit code is asked for `set -e` does nothing here.
  caller jq -nc --arg step "${1%%.*}" --argjson on "$2" -f /scripts/rpc-errors-calls.jq >"$RAW/$1.calls.jsonl" &&
    caller /cache/target/debug/xtask --root / fixtures rpc-call --addr "10.89.77.1${3:-$AT}:4647" \
      --calls "/out/$1.calls.jsonl" --limit "${LIMIT:-30}" >"$RAW/$1.jsonl" &&
    # That is no fact about the server, but a fault of the run.
    ! grep '"error":"no answer: ' "$RAW/$1.jsonl" >&2
}
# job_on <name of a node> [jq filter that changes the job]: the job on-<node>
# with one allocation, on that node only.
job_on() {
  # shellcheck disable=SC2016 # jq expands $name, and the server the other one
  caller jq -nc --arg name "$1" '{Job: {ID: "on-\($name)", Name: "on-\($name)", Type: "batch", Datacenters: ["dc1"],
    Constraints: [{LTarget: "${node.unique.name}", Operand: "=", RTarget: $name}],
    TaskGroups: [{Name: "g", Count: 1, Tasks: [{Name: "t", Driver: "raw_exec",
      Config: {command: "/bin/sleep", args: ["3600"]}, Resources: {CPU: 50, MemoryMB: 32}}]}]}} | '"${2:-.}" |
    api jobs -X PUT -d @- >/dev/null
}
# What the calls of the made-up node-1 need, in ON: its allocation, and an index.
made_up() { # jq filter that changes its job
  wait_for "node-1 ready" node_is node-1 ready
  job_on node-1 "$1"
  wait_for "an allocation on node-1" given
}
given() {
  ON=$(api allocations | caller jq -c '{a: (.[] | select(.JobID == "on-node-1") | .ID), index: (map(.ModifyIndex) | max)}')
  # `podman exec` has lost its input once.
  [ -n "$ON" ]
}

# A line `<ms> <what>` by the clock that the proxies have too.
at() { echo "$(caller date +%s%3N) $*" | tee -a "$RAW/marks.txt"; }
marked() { sed -n "s/^\([0-9]*\) $1\$/\1/p" "$RAW/marks.txt"; }
mark() { echo "$(date +%s) $*" | tee -a "$RAW/marks.txt"; }
nomad() { podman exec codec-server nomad "$@"; }
wait_for() { # description, command...; for WAIT seconds, or 60
  local what=$1; shift
  for _ in $(seq 1 "${WAIT:-60}"); do
    if "$@" >/dev/null 2>&1; then return 0; fi
    sleep 1
  done
  echo "timed out waiting for $what" >&2
  local name
  for name in "${CLIENTS[@]}"; do
    ! podman container exists "$name" || podman logs "$name" 2>&1 | tail -20 >&2
  done
  return 1
}

save_logs() { # to $RAW/<name without codec->.log
  local name
  for name in "${SERVERS[@]}" "${PROXIES[@]}" "${CLIENTS[@]}"; do
    ! podman container exists "$name" || podman logs "$name" >"$RAW/${name#codec-}.log" 2>&1 || true
  done
}

# to_fixtures <file> <its name in fixtures/wire/rpc/nomad-2.0.7>: copies a file
# of facts there, unless it names a local egress target or has the start of a
# JWT; what it found is not printed. Without fixtures/cli/egress-targets.local,
# as in another clone, there is no such target.
to_fixtures() {
  local targets target
  targets=$(egress_targets) || { echo "cannot read fixtures/cli/egress-targets.local" >&2; exit 1; }
  for target in $targets; do
    ! grep -qiF -- "${target%%:*}" "$1" ||
      { echo "ABORT: $2 names a local egress target; not copied" >&2; exit 1; }
  done
  ! grep -q eyJ "$1" || { echo "ABORT: $2 has the start of a token; not copied" >&2; exit 1; }
  cp "$1" "$ROOT/fixtures/wire/rpc/nomad-2.0.7/$2"
}

# For a script that makes each of its RUNS twice, the second time as <run>-2,
# with the raw output in OUT/<run>/. It has one_run <name>, and
# facts <run> <raw output>, which prints the facts as {<run>: ...}.
# make_runs <names>: these, all if there is none; none for `facts`.
make_runs() {
  local name
  [ $# -gt 0 ] || set -- "${RUNS[@]}" "${RUNS[@]/%/-2}"
  [ "$*" != facts ] || return 0
  for name in "$@"; do
    [[ " ${RUNS[*]} " = *" ${name%-2} "* ]] || { echo "no run $name" >&2; exit 2; }
  done
  for name in "$@"; do one_run "$name"; done
}
new_raw() { # name of the run: its empty RAW; an older one is kept beside it
  lock
  RAW="$ROOT/$OUT/$1"
  [ ! -e "$RAW" ] || mv "$RAW" "$RAW.$(date +%s)"
  mkdir -p "$RAW"
}
# make_fixture <file> <what ran> <more to ask `facts` for...>: once all runs are
# there, and none is being made. It refuses one that failed, and runs of different
# builds of ronin: those have a file `revision`. Runs without it count as of one
# build, as those of the reference alone, and those with ronin from before it was
# written (2027-01-01).
make_fixture() {
  local file=$1 reference=$2 name time revisions
  shift 2
  lock
  for name in "${RUNS[@]}" "${RUNS[@]/%/-2}"; do
    ! grep -qs '^[0-9]* FAIL ' "$OUT/$name/marks.txt" || { echo "REFUSED: the run $name failed; no $file" >&2; exit 1; }
  done
  for name in "${RUNS[@]}" "${RUNS[@]/%/-2}"; do
    grep -qs ' end$' "$OUT/$name/marks.txt" || { echo "no run $name yet, so no fixture"; return 0; }
  done
  revisions=$(for name in "${RUNS[@]}" "${RUNS[@]/%/-2}"; do cat "$OUT/$name/revision" 2>/dev/null || echo none; done | sort -u)
  [ "$(wc -l <<<"$revisions")" -eq 1 ] ||
    { echo "REFUSED: the runs are of different builds of ronin; no $file: ${revisions//$'\n'/, }" >&2; exit 1; }
  for time in '' -2; do
    for name in "${RUNS[@]}" "$@"; do facts "$name" "$OUT/$name$time"; done >"$OUT/facts$time.jsonl"
  done
  "$ROOT/dev" jq -n --slurpfile first "$OUT/facts.jsonl" --slurpfile second "$OUT/facts-2.jsonl" \
    --arg reference "$reference" --arg recorded_by "devenv/scripts/${0##*/}" -f devenv/scripts/two-passes.jq >"$OUT/$file"
  to_fixtures "$OUT/$file" "$file"
}
