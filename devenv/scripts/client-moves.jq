# Who ran when, and what the clients asked before, in the run `ronin-moves` of
# client-interop.sh, which checks it and has the files:
#   jq -n --rawfile log client.log --rawfile ran ran.txt --rawfile killed killed.txt --rawfile shown alloc-status.txt \
#     --slurpfile allocations allocations.json --slurpfile collected collected.json \
#     --slurpfile calls conns/calls.jsonl --slurpfile calls2 conns-2/calls.jsonl -f client-moves.jq
# `ran` is what the tasks of `mover` wrote, by one clock: `<client> start <job>
# <allocation> <seconds> <starts that its data has seen> <sum of the rest>` and `<client> end <job>
# <allocation> <seconds>`. Those without an end on the client that was killed ended then.
def runs: reduce .[] as $x ([]; if .[-1] == $x then . else . + [$x] end);
# The questions of one client about the allocation or the node before, answered.
def asked: (map(select(.dir == "s2c")) | INDEX("\(.conn)/\(.stream)/\(.header.Seq)")) as $back
  | map(select(.dir == "c2s" and (.header.ServiceMethod | IN("Alloc.GetAlloc", "Node.GetNode")))
    | ($back["\(.conn)/\(.stream)/\(.header.Seq)"] // {}) as $answer
    | {id: (.body.AllocID // .body.NodeID), method: .header.ServiceMethod, says: "\(.header.ServiceMethod)\(
      if .body.MinQueryIndex > 0 then ", waiting" else "" end): \(
      if ($answer.header.Error // "no answer") != "" then "error"
      elif .body.AllocID then $answer.body.Alloc.ClientStatus // "nil" else $answer.body.Node.Name // "nil" end)"});
($killed | tonumber) as $killed
| ($ran | split("\n") | map(select(. != "") | split(" ")
    | {client: .[0], what: .[1], job: .[2], id: .[3], at: (.[4] | tonumber), starts: .[5], sum: .[6]})) as $ran
| ($ran | group_by(.id) | map(sort_by(.at) | . as $all | to_entries[] | select(.value.what == "start")
    | $all[.key + 1] as $next | .value + (
      if $next.what == "end" then {end: $next.at, killed: false}
      elif .value.client == "client-2" and .value.at < $killed then {end: $killed, killed: true}
      else {end: null, killed: false} end))) as $runs
| [($calls, $calls2) | asked] as $asked
# What `nomad alloc status` shows, by the ID of the allocation.
| def shown($name): capture("\n\($name) += (?<v>[^\n]*)").v;
($shown | split("\nID  ")[1:] | map("\nID  " + .)
  | map({key: shown("ID"), value: {client: shown("Client Status"), desired: shown("Desired Status"),
      description: shown("Desired Description"), next: shown("Replacement Alloc ID")}}) | from_entries) as $status
| {
  # The most tasks of a job at one time.
  at_once: ($runs | group_by(.job) | map(. as $of | {key: .[0].job, value: (map(.at as $at
    | $of | map(select(.at <= $at and (.end == null or .end > $at))) | length) | max)}) | from_entries),
  started_again: ($runs | group_by(.id) | map(select(length > 1) | "\(.[0].job) on \(.[0].client)")),
  nodes_asked_for: ($asked | map(map(select(.method == "Node.GetNode") | .says))),
  # The replacements, with the seconds since the end of the task before.
  moves: (([$allocations[0][] | select(.NextAllocation // "" != "") | {from: .ID, to: .NextAllocation}]
      # The one that was collected is in no list any more.
      + [{from: ($runs[] | select(.job == "collected" and .client == "client-1") | .id), to: $collected[0][0].ID}])
    | map(. as $move | first($runs[] | select(.id == $move.from)) as $old | first($runs[] | select(.id == $move.to)) as $new
      | {job: $new.job, from: $old.client, to: $new.client, killed: $old.killed,
        seconds_after: ($new.at - $old.end | . * 100 | round / 100),
        asked: ($asked | flatten | map(select(.id == $move.from) | .says) | runs),
        shown: ($status[$move.from] | if . then "\(.client), \(.desired), \(.description)\(
          if .next == $move.to then "" else ", without the replacement" end)" else null end)}
      # By what the two tasks read.
      + if $new.job != "data" then {} else {data: (if $new.sum == $old.sum then "as it was, and \($new.starts) starts"
        elif $new.starts == "1" then "new" else "another" end),
        # The length of the token that the client of the replacement got for it, and
        # whether the first client was asked for the data once that was placed.
        token_characters: ([$calls[], $calls2[] | select(.dir == "s2c") | .body.MigrateTokens? | objects | .[$move.to] // empty | length] | first),
        asked_the_other_for_it: ((first($allocations[0][] | select(.ID == $move.to) | .CreateTime) / 1e9) as $placed
          | any($log | split("\n")[] | select(contains("/v1/client/allocation/\($move.from)/snapshot"))
            | capture("^ *(?<s>[0-9T:-]+)(?<f>\\.[0-9]+)Z \\[DEBUG\\] http: request complete: method=GET ")
            | ("\(.s)Z" | fromdateiso8601) + ("0\(.f)" | tonumber); . >= $placed))} end)
    | sort_by(.from, .job, .seconds_after))
}
