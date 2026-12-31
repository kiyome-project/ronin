# The fixture from the facts of two passes of the same runs, for make_fixture in
# spikes/codec-msgpack/capture/isolated.sh:
#   jq -n --slurpfile first facts.jsonl --slurpfile second facts-2.jsonl \
#     --arg reference <what ran> --arg recorded_by <script> -f two-passes.jq
($first | add) as $f | ($second | add) as $s
# Each value or list with its place.
| def leaves: [paths as $p | select($p | all(type == "string")) | getpath($p) | select(type != "object" or . == {})
    | {key: ($p | join(".")), value: .}] | from_entries;
def but($other): if type == "array" and ($other | type) == "array" then . - $other else . end;
($f | leaves) as $a | ($s | leaves) as $b
| (($a + $b) | keys | map(select($a[.] != $b[.]) | {key: ., value: {
    only_first: (. as $k | $a[$k] | but($b[$k])), only_second: (. as $k | $b[$k] | but($a[$k]))}}) | from_entries) as $differs
| if ($f == $s) != ($differs == {}) then error("the two times differ, but not where") else . end
| {reference: $reference, recorded_by: $recorded_by, runs: $f, differs_the_second_time: $differs}
