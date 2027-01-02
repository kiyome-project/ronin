#!/bin/sh
# compat-api against the dev agent (docs/spec/08-testing.md §2; jobs HTTP API
# plan Task 17). Starts `ronin agent -dev`, replays the scenarios against it
# with `cargo xtask fixtures record`, compares each with the reference
# recording, stops the agent, and runs the binary's own system test.
#
# Each scenario runs against a fresh agent.
#
# Usage: devenv/scripts/compat-api.sh [scenario...]  (default: example-status,
# conventions, node_pools, namespaces, variables, operator, raft, snapshot,
# metrics, events, system, backlog, search, validation, job-limits,
# group_names and reschedule, the scenarios a dev agent without a client
# passes; those that need one, such as node_drain and node_eligibility, wait for it; `events`
# since H19, jobs HTTP API plan Q113; `system` since H20; `backlog` since H21;
# `search` since H22; `validation` since H23; `job-limits` since the request
# limits plan, Task 2)
set -eu

[ $# -gt 0 ] || set -- example-status conventions node_pools namespaces variables operator raft snapshot metrics events system backlog search validation job-limits group_names reschedule
target=${CARGO_TARGET_DIR:-target}
out="$target/compat-api"
addr=127.0.0.1:4646

cargo build --quiet --locked --package ronin
rm -rf "$out"
mkdir -p "$out"

status=0
agent=""
# No agent outlives the script, whatever fails.
trap '[ -n "$agent" ] && kill -TERM "$agent" 2>/dev/null || true' EXIT
# An interrupt runs the EXIT trap too (dash runs it only on exit).
trap 'exit 130' INT
trap 'exit 143' TERM

# Starts a fresh dev agent for one scenario, logging to its own file (a
# shared one could show the previous agent's ready line), and waits until it
# serves (not for whatever else might hold the port to answer). Returns
# non-zero when it does not start.
start_agent() {
    log="$out/$1.agent.log"
    "$target/debug/ronin" agent -dev 2>"$log" &
    agent=$!
    tries=0
    until grep -q "HTTP API on http://$addr" "$log" 2>/dev/null; do
        if ! kill -0 "$agent" 2>/dev/null; then
            echo "compat-api: the agent exited at start" >&2
            cat "$log" >&2
            return 1
        fi
        tries=$((tries + 1))
        if [ "$tries" -ge 15 ]; then
            echo "compat-api: the agent did not start in 15 s" >&2
            cat "$log" >&2
            return 1
        fi
        sleep 1
    done
}

# Stops the agent, giving its drain at most 15 s before killing it.
stop_agent() {
    kill -TERM "$agent" 2>/dev/null || true
    tries=0
    while kill -0 "$agent" 2>/dev/null && [ "$tries" -lt 15 ]; do
        tries=$((tries + 1))
        sleep 1
    done
    if kill -0 "$agent" 2>/dev/null; then
        echo "compat-api: the agent did not stop in 15 s" >&2
        kill -KILL "$agent" 2>/dev/null || true
        status=1
    fi
    agent_status=0
    wait "$agent" || agent_status=$?
    if [ "$agent_status" -ne 0 ]; then
        echo "compat-api: the agent exited with $agent_status" >&2
        cat "$log" >&2
        status=1
    fi
    agent=""
}

# A fresh agent per scenario, as fixtures/api/record.sh records each
# against a fresh reference: no scenario sees another's state.
for name in "$@"; do
    start_agent "$name" || exit 1
    cargo xtask fixtures record --target "http://$addr" --out "$out" \
        "fixtures/api/scenarios/$name.toml" || status=1
    stop_agent
    cargo xtask fixtures diff --scenario "fixtures/api/scenarios/$name.toml" "fixtures/api/recorded/$name.json" "$out/$name.json" || status=1
done
trap - EXIT INT TERM

# The binary's own system test needs 4646 free, so it runs after the agent.
cargo test --quiet --locked --package ronin --test agent -- --ignored || status=1
exit "$status"
