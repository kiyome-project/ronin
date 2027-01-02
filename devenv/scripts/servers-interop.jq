# The facts of one run of servers-interop.sh, in its directory of raw output:
#   jq -n --arg run stop-leader --rawfile marks marks.txt --slurpfile roles roles.json \
#     --slurpfile sent sent.jsonl --slurpfile got got.jsonl --slurpfile node node.json \
#     --slurpfile allocations allocations.json --rawfile unreached unreached.txt \
#     --rawfile log client.log --slurpfile stream stream.jsonl \
#     -f servers-interop.jq conns-?/calls.jsonl watch-?.jsonl beats-?.jsonl
# `sent` and `got` are the single calls of the made-up node, and `unreached` the
# servers that a proxy could not reach, one line for each connection; `stream`
# has the calls that were sent one after another all the time. Files that
# a run does not have are empty. Servers have their role in place of an address.
def lines: split("\n") | map(select(. != ""));
# The values one after another, each once until it changes.
def changes: reduce .[] as $x ([]; if length > 0 and .[-1] == $x then . else . + [$x] end);
def seconds: . / 1000 | round;
def took: if . < 1000 then "at once" else . as $ms
  | (first([5, 10][] | select($ms >= . * 1000 and $ms <= . * 1062.5 + 100) | "after \(.) s and up to a sixteenth more")) // "after \(seconds) s" end;
def ttl: if . == null then null elif . >= 10e9 and . <= 20e9 then "10 to 20 s" else "\(. / 1e9 | round) s" end;

($marks | lines | map(split(" ") | {key: (.[1:] | join(" ")), value: (.[0] | tonumber)}) | from_entries) as $at
| ($roles[0] // {}) as $roles
| def role: $roles[.] // "an unknown address";
def text: reduce ($roles | to_entries[]) as $r (.; split($r.key) | join("<\($r.value)>"));
def names: map(role) | sort | join(", ");
[inputs | (input_filename | capture("(?<of>conns|watch|beats)-(?<n>[012])")) as $f | . + {of: $f.of, server: "10.89.77.1\($f.n):4647"}
  # The clean-up after the end is no part of a run.
  | select((.ms // 0) < $at.end and (.at // 0) < $at.end)] as $all
| ($all | map(select(.of == "conns"))) as $calls
| ($calls | map(select(.dir == "s2c")) | INDEX("\(.server)/\(.conn)/\(.header.Seq)")) as $answers
# What the client asked, with its answer.
| ($calls | map(select(.dir == "c2s") | {ms, server, method: .header.ServiceMethod, body, answer: $answers["\(.server)/\(.conn)/\(.header.Seq)"]})
  | sort_by(.ms)) as $asked
# Not those of a server that went away while it was asked.
| ($all | map(select(.of == "watch" and .leader != null and .members != {} and .raft != [] and .nodes != {})) | sort_by(.ms)) as $watch
# `ms` of a line of beats is how long the call took.
| ($all | map(select(.of == "beats") | {ms: .at, took: .ms, server, error, answer}) | sort_by(.ms)) as $beats
| ($asked | map(select(.method == "Node.UpdateStatus") | {ms, server, answered: .answer.ms, error: (.answer.header.Error // "no answer"), answer: .answer.body})) as $client_beats
# Each answer that carries `Servers`, by the client and by the caller.
| ([($beats[] | select(.error == null) | {ms: (.ms + .took), server, answer}),
    ($client_beats[] | select(.error == "") | {ms: .answered, server, answer})] | sort_by(.ms)
  | map(. + {servers: (.answer.Servers | map(.RPCAdvertiseAddr) | sort)})) as $lists
| def up_to($ms): map(select(.ms < $ms)) | .[-1];
def alive: .members | with_entries(select(.value == "alive")) | keys | map("\(.):4647") | sort;
def phase: if $at.gone == null then "all" elif . < $at.gone then "before" elif . < ($at.back // infinite) then "gone" else "back" end;
# The answers beside what the servers said within 1.5 s before and after: only
# where all said the same.
def compared: map(. as $l | ($watch | map(select(.ms > $l.ms - 1500 and .ms < $l.ms + 1500 and (.members | length) == 3))) as $near
    | {servers, alive: ($near | map(alive) | unique), raft: ($near | map(.raft | sort) | unique)}
    | select((.alive | length) == 1 and (.raft | length) == 1) | {servers, alive: .alive[0], raft: .raft[0]})
  | {answers: length, as_the_members_alive: (map(select(.servers == .alive)) | length),
     where_members_and_raft_peers_differ: (map(select(.alive != .raft)) | {answers: length,
       as_the_members_alive: (map(select(.servers == .alive)) | length), as_the_raft_peers: (map(select(.servers == .raft)) | length)})};
# The first time that each thing was seen, given as {event, ms}: the order, where
# those within a second of the one before stand together, and seconds after $since.
def in_order($since): map(select(.ms != null)) | sort_by(.ms)
  | {order: (reduce .[] as $e ({last: null, out: []};
        if .last != null and $e.ms - .last < 1000 then .out[-1] += [$e.event] else .out += [[$e.event]] end | .last = $e.ms)
      | .out | map(sort | join(" + "))),
    seconds: (map({key: .event, value: (.ms - $since | seconds)}) | from_entries)};
def first_at(f): map(select(f)) | .[0].ms;
def ttls: map(.answer.HeartbeatTTL | ttl) | unique;

# What the single calls got. $written is the index of the write before them.
($sent | INDEX(.name)) as $sent
| def single($written): (map(select(.name == "read-stale"))[0].answer.LastContact // 0) as $at_once | map(.name as $n | ($sent[$n].body.MinQueryIndex // 0) as $min | {key: $n, value: ({method: $sent[$n].method, time: (.ms | took)}
    + if .error then {error: (.error | text)} else {answer: (.answer | {
        Index: (.Index | if . == 0 then 0 elif . == $written then "that of the last write to the allocations" elif . < $written then "below that of the last write to the allocations"
          else "above that of the last write to the allocations" end),
        KnownLeader, LastContact: (.LastContact | if . == null or . == 0 then .
          elif ($n | startswith("wait")) and (. - $at_once | fabs) < 1e6 then "within 1 ms of that of `read-stale`, sent with it and answered at once" elif . < 2e9 then "under 2 s" else "more than 2 s" end)}
        + if has("Allocs") then {allocations: (.Allocs // [] | length)} else {} end
        + if has("HeartbeatTTL") then {HeartbeatTTL: (.HeartbeatTTL | ttl), Servers: (.Servers | map(.RPCAdvertiseAddr) | names)} else {} end)} end)}) | from_entries;

# The server or servers that go.
($watch | map(select($at.gone != null and .ms < $at.gone)) | .[-1].leader) as $old_leader
| [$roles | to_entries[] | select(.value | if $run | endswith("-own") or endswith("-own-leader") then startswith("the client's server")
    else . == "the leader" or ($run == "no-leader" and . == "the third") end) | .key] as $gone
| ($watch | map(select($at.gone != null and .ms > $at.gone and (.server | IN($gone[]) | not)))) as $left
| ($left | map(select(.ms < ($at.back // infinite)))) as $while_gone
| ($left | map(select($at.back != null and .ms > $at.back))) as $after
| ($lists | map(select($at.gone != null and .ms > $at.gone and .ms < ($at.back // infinite)))) as $lists_gone
| ($lists | map(select($at.back != null and .ms > $at.back))) as $lists_back
| ($while_gone | first_at(.leader != null and .leader != "" and .leader != $old_leader)) as $another
| ($after | first_at((.leader // "") != "")) as $again
| (if $run == "no-leader" then $again else $another end) as $elected
| def lacks($one): IN(.[]; $one) | not;
def holds: . as $have | all($gone[]; IN($have[]));
# What the server $asked says of another one from $since to $until: each change, and when.
def course($asked; $one; $since; $until):
  ($watch | map(select(.server == $asked and .ms > $since and .ms < $until))) as $w
  | {members_say: ($w | map({ms, is: (.members[$one | split(":")[0]] // "nothing")}) | reduce .[] as $x ([]; if length > 0 and .[-1].is == $x.is then . else . + [$x] end)
      | map("\(.is) after \(.ms - $since | seconds) s")),
    no_peer_of_Raft_any_more_after_s: ($w | first_at(.raft | lacks($one)) | if . then . - $since | seconds else null end),
    answers_leave_it_out_after_s: ($lists | map(select(.server == $asked and .ms > $since and .ms < $until)) | first_at(.servers | lacks($one)) | if . then . - $since | seconds else null end)};
# The leader as $asked names it from $since on.
def leaders($asked; $since): $watch | map(select(.server == $asked and .ms > $since))
  | reduce .[] as $x ([]; if length > 0 and .[-1].leader == $x.leader then . else . + [$x] end)
  | map("\(if .leader == "" then "none" else .leader | role end) after \(.ms - $since | seconds) s");
# The calls of `stream` by what their server said of its leader in the looks before
# and after each was sent, which are up to 0.5 s apart.
def streamed($asked): ($watch | map(select(.server == $asked))) as $seen
  | ([$at.gone, $at["leader gone"]] | map(select(. != null)) | .[0]) as $went
  | ($seen | map(select(.ms < $went)) | .[-1].leader) as $old
  | $stream | map(. as $c | ($seen | map(select(.ms <= $c.at)) | .[-1].leader) as $now
      | ($seen | first(.[] | select(.ms > $c.at)) // {leader: $now} | .leader) as $next
      | {name, when: (if $c.at < $went then "before" elif $now != $next then "as that changes"
          elif $now == "" then "without a leader"
          elif $now == $old and ($at.back == null or $c.at < $at.back) then "the old leader still named" else "with a leader again" end),
        what: (if .error then (.error | text) elif .ms < 1000 then "taken at once" else "taken after a wait" end), ms, late: (.at - $went | seconds)})
  | group_by(.name) | map({key: .[0].name, value: (group_by(.when) | map({key: .[0].when, value: (group_by(.what) | map({key: .[0].what, value: (if .[0].what == "taken at once" then true
      else "\(length) sent \(map(.late) | min) to \(map(.late) | max) s after it went, took \(map(.ms) | min) to \(map(.ms) | max) ms" end)}) | from_entries)}) | from_entries)}) | from_entries;
{($run): (
if $run | IN("gap", "alone", "leaves") then
  ($roles | to_entries) as $r
  | ($r | map(select(.value | IN("the follower that is asked", "the one that stays") or ($run == "alone" and . == "the leader"))) | .[0].key) as $asked
  | {calls: streamed($asked), made_up_node: ($watch | map(.nodes["node-1"] // empty) | unique)}
  + if $run == "leaves" then
      {left: ($r | map(select(.key != $asked) | .key as $one | (if .value == "the leader" then "leader" else "follower" end) as $w
        | {key: .value, value: {gone: course($asked; $one; $at["\($w) gone"]; $at["\($w) back"]), ended_after_s: ($at["\($w) ended"] - $at["\($w) gone"] | seconds),
            back: ($watch | map(select(.ms > $at["\($w) back"])) | first_at((.members[$one | split(":")[0]] == "alive") and (.raft | lacks($one) | not)) | . - $at["\($w) back"] | seconds)}}) | from_entries),
        leaders_after_the_leader_went: leaders($asked; $at["leader gone"])}
    else {leaders: leaders($asked; $at.gone), back_after_s: (if $at.back then $at.back - $at.gone | seconds else null end)} end
elif $run == "grace" then
  (reduce ($watch[] | select(.server | IN($gone[]) | not) | select(.nodes["node-2"] != null) | {ms, is: .nodes["node-2"]}) as $w ([];
    if length > 0 and .[-1].is == $w.is then . else . + [$w] end)
    # The run ends when it is `down` again, maybe before the next look.
    | if length == 3 then . + [{ms: $at.end, is: "down"}] else . end) as $went
  | {node_2: ($went | map(.is)), HeartbeatTTL: ($got | map(select(.name == "beat-b") | .answer.HeartbeatTTL | ttl) | .[0]),
    seconds_silent_until_down: {same_leader: ($went[1].ms - $went[0].ms | seconds), after_an_election: ($went[3].ms - $elected | seconds)},
    node_1_which_went_on: ($watch | map(.nodes["node-1"] // empty) | unique)}
elif $run == "follower" then
  ($got | map(select(.group | IN("writes", "reads-both"))) | single([.[] | select(.name | startswith("update")) | .answer.Index] | max)) as $calls
  | {calls: $calls, behind: (["1", "2"] | map(. as $try | ($got | map(select(.group == "write" and .try == $try))[0].answer.Index) as $w
      | $got | map(select(.group == "behind" and .try == $try)) | single($w)))}
else
  {
    gone: ($gone | names),
    # Each server that went with its own times.
    while_gone: ($gone | map(. as $one | {key: role, value: ([
        {event: "another server leads", ms: $another},
        {event: "members: \([$while_gone[].members | to_entries[] | select("\(.key):4647" == $one) | .value] | unique - ["alive"] | join(", "))",
          ms: ($while_gone | first_at(alive | lacks($one)))},
        {event: "no peer of Raft any more", ms: ($while_gone | first_at(.raft | lacks($one)))},
        {event: "answers leave it out", ms: ($lists_gone | first_at(.servers | lacks($one)))},
        {event: "the last answer that names it", ms: ($lists_gone | map(select(.servers | lacks($one) | not)) | .[-1].ms)}
      ] | in_order($at.gone))}) | from_entries),
    back: ([
        {event: "started", ms: $at.back},
        {event: "members: alive", ms: ($after | first_at(alive | holds))},
        {event: "a peer of Raft", ms: ($after | first_at(.raft | holds))},
        {event: "answers name it", ms: ($lists_back | first_at(.servers | holds))},
        {event: "a leader", ms: (if $run == "no-leader" then $again else null end)}
      ] | in_order($at.back)),
    servers_in_the_answers: ($lists | compared),
    HeartbeatTTL: {before: ($lists | map(select(.ms < $at.gone)) | ttls), after: ($lists | map(select(.ms > ($elected // $at.gone))) | ttls)},
    client_heartbeats: ([($client_beats | up_to($at.gone))] + ($client_beats | map(select(.ms >= $at.gone)))
      | {went: (map("\(.ms | phase): at \(.server | role), \(if .error == "" then "taken, Servers: \(.answer.Servers | map(.RPCAdvertiseAddr) | names)" else .error | text end)") | changes),
        refused: (map(select(.error != "")) | group_by(.error) | map({key: (.[0].error | text), value: length}) | from_entries),
        first_taken_after_an_election: (map(select($elected != null and .error == "" and .answered > $elected)) | .[0]
          | if . then {seconds: (.ms - $elected | seconds), wrote: (.answer.Index != 0), HeartbeatTTL: (.answer.HeartbeatTTL | ttl)} else null end)}),
    # From its log: a try on a connection that is closed already is not on the wire.
    heartbeats_that_failed_in_its_log: ($log | lines | map(capture("^ *(?<t>[0-9T:-]+)\\.(?<ms>[0-9]{3})Z .* client: error heartbeating\\..*: rpc error: (?<why>[^\"]*)\"")
      | "\((.t + "Z" | fromdate) * 1000 + (.ms | tonumber) | phase): \(.why)") | group_by(.) | map({key: .[0], value: length}) | from_entries),
    connections_that_found_no_server: ($unreached | lines | map(role) | group_by(.) | map({key: .[0], value: length}) | from_entries),
    # The read that was open when the servers went, and those after it.
    client_reads: ($asked | map(select(.method == "Node.GetClientAllocs"))
      | ([map(select(.ms < $at.gone)) | .[-1]] + map(select(.ms >= $at.gone)))
      | map("\(.ms | phase): at \(.server | role), AllowStale \(.body.AllowStale), MinQueryIndex \(if .body.MinQueryIndex > 1 then "set" else .body.MinQueryIndex end): "
        + if .answer == null then "no answer" elif .answer.header.Error != "" then "\(.answer.header.Error) \(.answer.ms - $at.gone | seconds) s after they went"
          else "answered \(.answer.ms - $at.gone | seconds) s after they went" end)),
    client_reads_again_after_s: ($asked | map(select(.method == "Node.GetClientAllocs" and .ms >= $at.gone)) | .[0] | if . then .ms - $at.gone | seconds else null end),
    client_calls: ($asked | map(select(.ms >= $at.gone) | .method) | group_by(.) | map({key: .[0], value: length}) | from_entries),
    # A made-up node's heartbeats, which start all the time, at the servers that are left.
    heartbeats_at: ($roles | to_entries | map(select(.key | IN($gone[]) | not) | .key as $s | {key: .value, value: (
      $beats | map(select(.server == $s and .ms >= $at.gone - 1000)
        | if .error then "\(.error | text), \(.took | took)" elif .took >= 500 then "taken after about \(.took | seconds) s" else "taken" end) | changes)}) | from_entries),
    nodes: ([$watch[] | select(.ms > $at.gone) | .nodes | {client: .["client-1"], made_up: .["node-1"]} | select(.client != null)] | unique),
    node_events: ($node[0].Events | map(.Message)),
    allocation: ($allocations[0] | map(.ClientStatus))
  } + if any($got[]; .group == "writes") then {calls: ($got | map(select(.group | IN("writes", "reads-both"))) | single($sent.wait.body.MinQueryIndex))} else {} end
end)}
