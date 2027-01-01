# The facts of one run of rpc-errors.sh, from its raw output:
#   jq -n --slurpfile sent sent.jsonl --slurpfile got got.jsonl --slurpfile on on.json \
#     --slurpfile nodes nodes-kept.json --slurpfile pools pools-kept.json \
#     --slurpfile before allocations-before.json --slurpfile allocations allocations-kept.json \
#     --argjson shown '{...}' -f rpc-errors.jq
# Secrets and tokens are replaced by their kind, allocations by their node, and
# what differs with each run, such as an index, by what it says.
$on[0] as $on
| def text: gsub("5ec2e700-?0000[0-9a-f-]*"; "<node secret>"; "i") | gsub("eyJ[A-Za-z0-9_-]+\\.[A-Za-z0-9_.-]+"; "<token>")
    | gsub("n{2048}"; "<2048 times n>") | gsub("n{65,}"; "<many n>")
    | gsub($on.a; "<allocation on node-1>");
# 100 ms are for the call itself.
def time: if . < 1000 then "at once" else . as $ms
    | ([5, 300, 480, 600][] | select($ms >= . * 1000 and $ms <= . * 1062.5 + 100) | "after \(.) s and up to a sixteenth more")
      // "after \($ms / 1000 | round) s" end;
def kind: if . == null then null elif . == "" then "" else "token" end;
# An index by the one that it equals. $known has the ones to compare with, by
# name; $highest is the highest index in an answer before.
def index($known; $highest): . as $i
  | if . == 0 then 0 else [$known | to_entries[] | select(.value == $i) | .key]
    | if length == 1 then .[0] elif length > 1 then "undecided: \(join(" or "))"
      elif $i > $highest then "above every index before it"
      elif $i == $highest then "the highest index before it"
      else "below the highest index before it" end end;
# The fields that say something, and the names of the others.
def shown(what): . as $all | what | . + {not_shown: (($all | keys) - keys)};
($got | INDEX(.name) | map_values(.answer)) as $answers
| def before($node): [$before[0][] | select($node == null or .NodeName == $node) | .ModifyIndex] | max;
def after($node): [$allocations[0][] | select($node == null or .NodeName == $node) | .ModifyIndex] | max;
def fields($name; $min; $highest): . as $a
  | if has("HeartbeatTTL") then shown({
      Index: (.Index | index({}; $highest)),
      NodeModifyIndex: (if .NodeModifyIndex == .Index and .Index != 0 then "the same as Index" else .NodeModifyIndex end),
      HeartbeatTTL: (.HeartbeatTTL / 1e9 | if . >= 10 and . <= 20 then "10 to 20 s" else . end),
      SchedulingEligibility, EvalIDs, SignedIdentity: (.SignedIdentity | kind)})
  elif has("MigrateTokens") then shown({
      Allocs: (.Allocs | if . then keys | map(text) else . end),
      Index: (.Index | index(
        if $name == "read" then {"ModifyIndex of the allocation": before("node-1"), "highest ModifyIndex of all allocations": before(null)}
        elif $name == "read-after-updates" then {"ModifyIndex of the allocation": after("node-1"), "highest ModifyIndex of all allocations": after(null)}
        elif $a.Index == $min then {MinQueryIndex: $min}
        else {"ModifyIndex of the allocation": after("node-1"), "that of `read-after-updates`": $answers["read-after-updates"].Index,
          "that of `register-before-the-waits`, the latest write": $answers["register-before-the-waits"].Index} end; $highest)),
      KnownLeader, MigrateTokens})
  elif has("Allocs") then shown({
      Allocs: (.Allocs | if . then map(shown({ID: (.ID | text), Job: (.Job != null), SignedIdentities: (.SignedIdentities | map_values(kind))})) else . end),
      Index: (.Index | index(
        {"ModifyIndex of the allocation": ($a.Allocs // [] | map(.ModifyIndex) | max)}
        + if $min == 0 then {"that of `read`": $answers.read.Index} else {MinQueryIndex: $min} end; $highest)),
      KnownLeader, SignedIdentities})
  else shown({Index: (.Index | index({}; $highest))}) end;
($sent | INDEX(.name)) as $sent
# The calls that wait start together, so none of them is before another.
| (reduce $got[] as $g ({all: {}, highest: 0}; .all[$g.name] = .highest
    | if $sent[$g.name].with then . else .highest = ([.highest, ($g.answer.Index // 0)] | max) end) | .all) as $highest
| {
  cases: ($got | map(. as $g | {key: .name, value: ({method: $sent[.name].method, time: (.ms | time)}
      + if has("error") then {error: (.error | text)}
        else {answer: (.answer | fields($g.name; $sent[$g.name].body.MinQueryIndex // 0; $highest[$g.name]))} end)}) | from_entries),
  afterwards: {
    nodes: ($nodes[0] | map({key: (.ID[-2:] | "node \(tonumber)"), value: {Status, NodePool, Name: (.Name | text), NodeClass: (.NodeClass | text), Datacenter: (.Datacenter | text)}}) | from_entries),
    pools: ($pools[0] | map(.Name) | sort),
    allocations: ($allocations[0] | map({key: .NodeName, value: .ClientStatus}) | from_entries)
  },
  node_secret_shown: $shown
}
