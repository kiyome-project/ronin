# The facts of the runs `ronin` and `ronin-3` of client-interop.sh, from their
# raw output. Times are seconds after the first `ready`; a phase starts with
# its mark. No token is in here, and no address but those of the run's network.
def lines: split("\n") | map(select(. != ""));
def marked: lines | map(split(" ") | {key: .[1], value: (.[0] | tonumber)});
# The name of the last mark at or before the time, `start` before the first.
def phase($marks): . as $t | [$marks[] | select(.value <= $t) | .key] | last // "start";
def statuses($marks): lines | map(split(" ") | select(length > 3) | {t: (.[0] | tonumber), v: "\(.[2]) \(.[3])\(if .[4] == "true" then " draining" else "" end)"})
  | reduce .[] as $x ([]; if .[-1].status == $x.v then .[-1] |= (.to = $x.t - $marks[0].value | .samples += 1)
      else . + [{status: $x.v, from: ($x.t - $marks[0].value), to: ($x.t - $marks[0].value), samples: 1}] end);
def clean: gsub("[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}"; "<uuid>") | gsub("\\[::1\\]:[0-9]+|127\\.0\\.0\\.1:[0-9]+|localhost:[0-9]+"; "<itself>")
  | gsub("(?<a>10\\.89\\.77\\.[0-9]+):[0-9]{5}"; "\(.a):<port>");
def warnings($marks): lines | map(capture("^ *(?<t>[0-9T:-]+)\\.[0-9]+Z (?<v>\\[(WARN|ERROR)\\].*)$")
    | {phase: (.t + "Z" | fromdate | phase($marks)), line: (.v | clean)})
  | group_by(.line) | map({key: .[0].line, value: (group_by(.phase) | map({key: .[0].phase, value: length}) | from_entries)}) | from_entries;

($marks | marked) as $m | ($marks3 | marked) as $m3
| ($calls | map(select(.dir == "s2c")) | INDEX("\(.conn)/\(.header.Seq)")) as $answers
| ($calls | map(select(.dir == "c2s") | {t: (.ms / 1000), method: .header.ServiceMethod, min: .body.MinQueryIndex?,
    error: ($answers["\(.conn)/\(.header.Seq)"] | if . then .header.Error else "no answer" end)})) as $rpcs
| {
  reference: "Nomad 2.0.7 client, ronin as the server, ACLs off, no TLS",
  recorded_by: "devenv/scripts/client-interop.sh ronin ronin-3",
  one_server: {
    marks: ($m | map(.value -= $m[0].value) | from_entries),
    node_status: ($status | statuses($m)),
    connections: ($calls | map(.conn) | unique | length),
    calls: ($rpcs | group_by(.t | phase($m)) | map({key: (.[0].t | phase($m)), value:
      (group_by([.method, .error]) | map({method: .[0].method, error: .[0].error, count: length}))}) | from_entries),
    calls_per_minute: ([["ready", "job"], ["job", "stop"]] | map(. as [$from, $to]
      | (($m | from_entries) as $at | [$at[$from], $at[$to]]) as [$a, $b]
      | {key: $from, value: ($rpcs | map(select(.t >= $a and .t < $b)) | group_by(.method)
          | map({key: .[0].method, value: (length * 60 / ($b - $a) | round)}) | from_entries)}) | from_entries),
    most_calls_in_a_second: ($rpcs | group_by(.t | floor) | map(length) | max),
    server_cpu_percent: ($cpu | lines | map(split(" ") | {t: (.[0] | tonumber), w: .[1], c: (.[2] | tonumber)})
      | [.[:-1], .[1:]] | transpose | map({key: .[0].w, value: ((.[1].c - .[0].c) / (.[1].t - .[0].t) * 10 | round / 10)}) | from_entries),
    allocations: ($allocations[0] | map({job: .JobID, client_status: .ClientStatus, desired_status: .DesiredStatus})),
    drain_after_restart: ($drained[0] | {SchedulingEligibility, Drain, last_status: .LastDrain.Status}),
    client_warnings: ($log | warnings($m))
  },
  three_servers: {
    marks: ($m3 | map(.value -= $m3[0].value) | from_entries),
    node_status: ($status3 | statuses($m3)),
    client_warnings: ($log3 | warnings($m3))
  }
}
