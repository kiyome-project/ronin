# The facts of one run of node-interop.sh:
#   jq -n --arg run jobs -f node-interop.jq acts.jsonl
# Each line has the answers to one act, and the state once the scheduler has
# nothing to do. Here is what the act changed: indexes by the `Index` of the
# answer, or without one by the node's `ModifyIndex`.
def text: gsub("5ec2e700-?0000[0-9a-f-]*"; "<node secret>"; "i") | gsub("eyJ[A-Za-z0-9_-]+\\.[A-Za-z0-9_.-]+"; "<token>")
  | gsub("alloc ID [0-9a-f-]{36}"; "alloc ID <that of the one that takes its place>")
  | gsub("00000000-0000-4000-8000-0{9}(?<n>[0-9]{3})"; "<node \(.n | tonumber)>");
def from($index): if . == null or . == 0 then . else (. - $index) as $d
  | if $d == 0 then "Index" elif $d > 0 then "Index + \($d)" else "before Index" end end;
def highest: [.nodes[], .evaluations[], .allocations[], .jobs[] | .ModifyIndex] | max // 0;
def answer($before): if .error then {error: (.error | text)} else .answer
  | .Index as $i | {Index: (if $i == 0 or $i == null then $i elif $i > $before then "new" else "not new" end)}
    + if has("NodeModifyIndex") then {NodeModifyIndex: (.NodeModifyIndex | from($i))} else {} end
    + if has("EvalCreateIndex") then {EvalCreateIndex: (.EvalCreateIndex | from($i)), EvalIDs: (.EvalIDs | if . then length else . end)} else {} end
    + if has("HeartbeatTTL") then {HeartbeatTTL: (.HeartbeatTTL / 1e9 | if . >= 10 and . <= 20 then "10 to 20 s" else "\(round) s" end)} else {} end
    + if has("MigrateTokens") then {allocations: (.Allocs // {} | length)} else {} end end;
def allocation: "\(.JobID) on \(.NodeName): \(.DesiredStatus), \(.ClientStatus)" + if .DesiredDescription != "" then ", \(.DesiredDescription | text)" else "" end;
# A node of its own for each case: what happens to the others meanwhile is no part of it.
def of($node): if $run | IN("returns", "away") then select((.JobID | test("^on-\($node.Name | ltrimstr("node-"))(-|$)")) or .NodeID == $node.ID) else . end;
# Each text once, with the number of those that it is about.
def counted: group_by(.) | map(.[0] + if length > 1 then " (\(length) of them)" else "" end);

reduce inputs as $a ({last: null, out: {}};
  .last as $p
  | if $p == null then . else
    ($p | highest) as $before
    | ($a.nodes | map(select(.Name == "node-\($a.n)")) | .[0]) as $node
    | ($p.nodes | map(select(.Name == "node-\($a.n)")) | .[0]) as $was
    | ([$a.answers[].answer.Index // 0 | select(. > $before)] | max // $node.ModifyIndex // 0) as $index
    | ($p.evaluations | map(.ID)) as $old
    | ($a.evaluations | map(select((.ID | IN($old[]) | not)) | of($node)) | sort_by(.CreateIndex, .JobID)) as $made
    | ($p.evaluations | map({key: .ID, value: .Status}) | from_entries) as $status
    | ($p.allocations | map({key: .ID, value: allocation}) | from_entries) as $had
    | .out[$a.case][$a.act] = ({
        answers: ($a.answers | map({key: .name, value: answer($before)}) | from_entries),
        node: (if $node then ($node | {Status, SchedulingEligibility, NodePool,
            class: (if $was and .ComputedClass != $was.ComputedClass then "another" else null end),
            written: (if .ModifyIndex == ($was.ModifyIndex // 0) then "no" else .ModifyIndex | from($index) end),
            # It keeps the last ten, so their number says nothing.
            events: (.Events - (if $was.CreateIndex == .CreateIndex then $was.Events else [] end) | map("\(.Subsystem): \(.Message)"))} | del(.class | nulls))
          else "none" end),
        last_report: (if $run == "away" then ($node | if .LastMissedHeartbeatIndex == 0 then [] elif .LastAllocUpdateIndex == 0 then "none" elif .LastAllocUpdateIndex > .LastMissedHeartbeatIndex then "after the last missed heartbeat"
          else "before the last missed heartbeat" end) else [] end),
        nodes_of_this_name: ($a.nodes | map(select(.Name == "node-\($a.n)")) | if length > 1 then map(.Status) else [] end),
        evaluations: ($made | group_by(.JobID) | map({key: .[0].JobID, value: map("\(.TriggeredBy), \(.Status)\(if (.StatusDescription // "") != "" then ", \(.StatusDescription)" else "" end)")}) | from_entries),
        of_node_update: ($made | map(select(.TriggeredBy == "node-update")) | {CreateIndex: (map(.CreateIndex | from($index)) | unique), NodeModifyIndex: (map(.NodeModifyIndex | from($index)) | unique)}),
        older_evaluations: ($a.evaluations | map(select($status[.ID] and $status[.ID] != .Status) | of($node) | "\(.JobID): \(.TriggeredBy), \($status[.ID]), then \(.Status)") | sort),
        allocations: ($a.allocations | map(of($node) | select($had[.ID] != allocation) | allocation) | counted)}
      # What an act did not do is left out.
      | with_entries(select(.value | IN([], {}, {CreateIndex: [], NodeModifyIndex: []}) | not)))
    | if $a.act == "before" and $run != "returns" then .out[$a.case][$a.act] += {jobs: ($a.jobs | map({key: .ID, value: .Status}) | from_entries)} else . end
  end
  | .last = $a)
| {($run): .out}
