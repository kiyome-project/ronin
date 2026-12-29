#!/bin/sh
# Mutation testing on the critical crates (docs/spec/08-testing.md §3, COV-8): the
# [crates.*] of coverage.toml that contain code. Fails if the mutation score is below 85 %.
# Extra arguments go to cargo-mutants. With --shard the score is not checked: it is one of all
# shards together.
set -eu

crates=""
# shellcheck disable=SC2013 # crate names have no whitespace
for crate in $(sed -n 's/^\[crates\.\(.*\)\]$/\1/p' coverage.toml); do
    # Skeleton crates hold only `//!` docs; mutating them would find nothing.
    if grep -rvE '^[[:space:]]*(//.*|#!?\[.*)?$' "crates/$crate/src" 2>/dev/null | grep -q .; then
        crates="$crates $crate"
    fi
done
if [ -z "$crates" ]; then
    echo "no COV-3 crate contains code yet; nothing to mutate"
    exit 0
fi

set -- --output . "$@"
for crate in $crates; do
    set -- --package "$crate" "$@"
done

# cargo-mutants exits 2 (missed) or 3 (timeouts) when mutants survive; the score gate decides.
# Each worker needs its own build directory, so the image-wide CARGO_TARGET_DIR is unset.
status=0
env -u CARGO_TARGET_DIR cargo mutants "$@" || status=$?
case $status in
    0 | 2 | 3) ;;
    *) echo "cargo mutants failed with exit code $status" >&2; exit "$status" ;;
esac
case " $* " in
    *" --shard "* | *" --shard="*)
        # Without a mutant to test, cargo-mutants exits 0 and writes no outcomes.
        [ -s mutants.out/outcomes.json ] || { echo "no mutant tested in this shard" >&2; exit 1; }
        exit 0
        ;;
esac
cargo xtask mutation-score --outcomes mutants.out/outcomes.json --min 85
