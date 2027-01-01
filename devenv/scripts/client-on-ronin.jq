# The facts of one run with ronin of client-interop.sh, `ronin` or `ronin-3`,
# from its raw output, as {<run>: ...}; two-passes.jq puts the two times
# together. The calls and the warnings are those of the first client. No token is in here, and no address but those of the run's network.
def lines: split("\n") | map(select(. != ""));
def clean: gsub("[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}"; "<uuid>") | gsub("<uuid>/t/[0-9a-f]{8}"; "<uuid>/t/<id>")
  | gsub("\\[::1\\]:[0-9]+|127\\.0\\.0\\.1:[0-9]+|localhost:[0-9]+"; "<itself>")
  | gsub("(?<a>10\\.89\\.77\\.[0-9]+):[0-9]{5}"; "\(.a):<port>");
# Without what repeats the one before.
def runs: reduce .[] as $x ([]; if .[-1] == $x then . else . + [$x] end);
def asked: map(select(.dir == "c2s"));

($marks | lines | map(split(" ") | {key: .[1], value: (.[0] | tonumber)})) as $m
| ($m | from_entries) as $at
| ($calls | map(select(.dir == "s2c")) | INDEX("\(.conn)/\(.header.Seq)")) as $answers
| ($calls | asked | map({t: (.ms / 1000), method: .header.ServiceMethod,
    error: ($answers["\(.conn)/\(.header.Seq)"] | if . then .header.Error | clean else "no answer" end)})) as $rpcs
# What the clients said of each allocation, by its ID.
| ($calls + $calls2 | asked | map(select(.header.ServiceMethod == "Node.UpdateAlloc") | .body.Alloc[])
    | group_by(.ID) | map({key: .[0].ID, value: map(.ClientStatus)}) | from_entries) as $said
| ($jobs[0] | map(.ID as $job | {key: $job, value: {
    status: .Status,
    summary: (.JobSummary.Summary.g | with_entries(select(.value != 0))),
    allocations: ($allocations[0] | map(select(.JobID == $job)) | sort_by(.CreateIndex) | map({
      node: .NodeName, desired_status: .DesiredStatus, desired_description: .DesiredDescription,
      client_status: .ClientStatus, client_description: .ClientDescription, healthy: .DeploymentStatus.Healthy?,
      reschedules: (.RescheduleTracker.Events? // [] | length),
      task: (.TaskStates.t? | if . then {State, Failed, Restarts, events: (.Events | map(.Type)),
        exit_codes: (.Events | map(select(.Type == "Terminated") | .ExitCode))} else null end)}
      + if $calls == [] then {} else {client_said: $said[.ID]} end)),
    deployments: ($deployments[0] | map(select(.JobID == $job) | {status: .Status, description: .StatusDescription})),
    evaluations: ($evaluations[0] | map(select(.JobID == $job)) | sort_by(.CreateIndex)
      | map({triggered_by: .TriggeredBy, status: .Status, description: (.StatusDescription // "" | clean)}))
  }}) | from_entries) as $by_job
| {($run): ({
    seconds: ([$m[:-1], $m[1:]] | transpose | map({key: .[0].key, value: (.[1].value - .[0].value)}) | from_entries),
    node_status: ($status | lines | map(split(" ") | select(length > 3)
      | "\(.[2]) \(.[3])\(if .[4] == "true" then " draining" else "" end)") | runs),
    jobs: $by_job,
    client_warnings: ($log | lines | map(capture("^ *[0-9T:-]+\\.[0-9]+Z (?<v>\\[(WARN|ERROR)\\].*)$").v | clean) | unique)
  } + if $calls == [] then {} else {
    calls: ($rpcs | map({method, error}) | unique),
    calls_per_minute: ([["idle", "ends"], ["running", "stop"]] | map(. as [$from, $to] | {key: $from,
      value: ($rpcs | map(select(.t >= $at[$from] and .t < $at[$to])) | group_by(.method)
        | map({key: .[0].method, value: (length * 600 / ($at[$to] - $at[$from]) | round / 10)}) | from_entries)}) | from_entries),
    most_calls_in_a_second: ($rpcs | group_by(.t | floor) | map(length) | max),
    server_cpu_percent: ($cpu | lines | map(split(" ") | {t: (.[0] | tonumber), w: .[1], c: (.[2] | tonumber)})
      | [.[:-1], .[1:]] | transpose | map(select(.[0].w != "-")
        | {key: .[0].w, value: ((.[1].c - .[0].c) / (.[1].t - .[0].t) * 10 | round / 10)}) | from_entries),
    drain: ([["under_way", $before[0]], ["at_the_end", $drain[0]]]
      | map({key: .[0], value: (.[1] | {SchedulingEligibility, Drain, last_status: .LastDrain.Status})}) | from_entries)
  } end)}
