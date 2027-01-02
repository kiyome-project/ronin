# The facts of one run with ronin of client-interop.sh, `ronin`, `ronin-ttl`,
# `ronin-3`, `ronin-moves` or `ronin-away`, from its raw output, as {<run>: ...}; two-passes.jq
# puts the two times together. The calls and the warnings are those of the first
# client. No token is in here, and no address but those of the run's network.
def lines: split("\n") | map(select(. != ""));
def clean: gsub("[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}"; "<uuid>") | gsub("<uuid>/t/[0-9a-f]{8}"; "<uuid>/t/<id>")
  | gsub("\\[::1\\]:[0-9]+|127\\.0\\.0\\.1:[0-9]+|localhost:[0-9]+"; "<itself>")
  | gsub("(?<a>10\\.89\\.77\\.[0-9]+):[0-9]{5}"; "\(.a):<port>")
  | gsub("(?<k>req_latency|heartbeat_ttl|since_last_heartbeat)=[^ ]+"; "\(.k)=<time>");
# Without what repeats the one before.
def runs: reduce .[] as $x ([]; if .[-1] == $x then . else . + [$x] end);
def gaps: [.[:-1], .[1:]] | transpose | map(.[1] - .[0] | round);
def line: "\(.method), \(.token) -> \(if .error == null then "no answer" elif .error != "" then .error | clean
  elif .identity then "a new identity" else "taken" end)";
def asked: map(select(.dir == "c2s"));

($marks | lines | map(split(" ") | {key: .[1], value: (.[0] | tonumber)})) as $m
| ($m | from_entries) as $at
# The calls as client-calls.jq has them.
| ($told[0] // []) as $rpcs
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
    deployments: ($deployments[0] | map(select(.JobID == $job)) | sort_by(.CreateIndex) | map({status: .Status, description: .StatusDescription}
      + (.TaskGroups.g | {placed: .PlacedAllocs, healthy: .HealthyAllocs, unhealthy: .UnhealthyAllocs}
        + if .PlacedCanaries then {canaries: (.PlacedCanaries | length), promoted: .Promoted} else {} end))),
    evaluations: ($evaluations[0] | map(select(.JobID == $job)) | sort_by(.CreateIndex)
      | map({triggered_by: .TriggeredBy, status: .Status, description: (.StatusDescription // "" | clean)}))
  }}) | from_entries) as $by_job
| {($run): ({
    seconds: ([$m[:-1], $m[1:]] | transpose | map({key: .[0].key, value: (.[1].value - .[0].value)}) | from_entries),
    node_status: ($status | lines | map(split(" ") | select(length > 3)
      | "\(.[2]) \(.[3])\(if .[4] == "true" then " draining" else "" end)") | runs),
    jobs: $by_job,
    client_warnings: ($log | lines | map(capture("^ *[0-9T:-]+\\.[0-9]+Z (?<v>\\[(WARN|ERROR)\\].*)$").v | clean)
      # How full the disk is says nothing of ronin.
      | map(select(contains("client.gc: garbage collection skipped") | not))
      # These only say that the client that was killed cannot be asked for data, and
      # client-moves.jq has whether the data came along.
      | map(select($run != "ronin-moves" or (contains("migrate_disk") | not))) | unique)
  } + if $calls == [] then {} else {
    calls: ($rpcs | map(line) | unique)
  } end + if $run != "ronin-ttl" then {} else
    # Those with an error begin with the purge.
    ($rpcs | map(.error // "" | . != "") | index(true)) as $purged
    | ($rpcs[$purged:] | map(.token == "empty") | index(true) + $purged) as $back | {
    seconds_between_identities_of_the_node: ($rpcs[:$purged] | map(select(.identity) | .t) | gaps),
    seconds_between_signings_for_the_task: ($rpcs[:$purged] | map(select(.signed.extra) | .t) | gaps),
    after_the_purge: {
      until_it_is_taken: ($rpcs[$purged:$back + 1] | map(line) | runs),
      seconds_until_then: ($rpcs[$back].t - $rpcs[$purged].t | round),
      then: ($rpcs[$back + 1:] | map(line) | unique)}
  } end + if $leaderless == "" then {} else {
    # Of each replacement that waited while the leader went: when the task before
    # ended, and when its own started.
    seconds_after_the_leader_went: ($leaderless | lines | map(split(" ") | .[0] as $job | (.[1] | tonumber) as $went
      | ($ran | lines | map(split(" ") | select(.[2] == $job) | {key: "\(.[1]) on \(.[0])", value: (.[4] | tonumber)}) | from_entries)
      | {key: $job, value: {ended: (.["end on client-1"] - $went | round), started: (.["start on client-2"] - $went | round)}})
      | from_entries)
  } end + if $run != "ronin-moves" then {} else $moves[0] end + ($away[0] // {}) + if $run != "ronin" then {} else {
    calls_per_minute: ([["idle", "ends"], ["running", "update"]] | map(. as [$from, $to] | {key: $from,
      value: ($rpcs | map(select(.t >= $at[$from] and .t < $at[$to])) | group_by(.method)
        | map({key: .[0].method, value: (length * 600 / ($at[$to] - $at[$from]) | round / 10)}) | from_entries)}) | from_entries),
    most_calls_in_a_second: ($rpcs | group_by(.t | floor) | map(length) | max),
    server_cpu_percent: ($cpu | lines | map(split(" ") | {t: (.[0] | tonumber), w: .[1], c: (.[2] | tonumber)})
      | [.[:-1], .[1:]] | transpose | map(select(.[0].w != "-")
        | {key: .[0].w, value: ((.[1].c - .[0].c) / (.[1].t - .[0].t) * 10 | round / 10)}) | from_entries),
    drain: ([["under_way", $before[0]], ["at_the_end", $drain[0]]]
      | map({key: .[0], value: (.[1] | {SchedulingEligibility, Drain, last_status: .LastDrain.Status})}) | from_entries)
  } end)}
