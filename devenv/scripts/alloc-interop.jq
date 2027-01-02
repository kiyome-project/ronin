# The facts of one run of alloc-interop.sh, from its raw output:
#   jq -n --arg run lost --slurpfile events events.jsonl --slurpfile calls conns/calls.jsonl \
#     --slurpfile calls2 conns-2/calls.jsonl --rawfile marks marks.txt -f alloc-interop.jq
# or with `--arg run updates`, no events and the calls of all runs, what the
# clients fill in their updates.
# Nodes, allocations and evaluations have names in place of their IDs, tokens
# their kind, and times a class.
def uuids: gsub("[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}"; "<uuid>");
def filled: with_entries(select(.value | IN(null, "", 0, false, {}, []) | not));
def seconds: . / 1e9 | round | "\(.) s";
# The values one after another, each once until it changes.
def changes: reduce .[] as $x ([]; if .[-1] == $x then . else . + [$x] end);
def whole: sub("\\.[0-9]+"; "") | fromdate;
def fraction: (capture("(?<f>\\.[0-9]+)Z$").f // "0") | tonumber;
def go_time: if . == null then "nil" elif test("^\u0001\u0000+") and (explode | .[1:13] | all(. == 0)) then "zero" else "set" end;
def lines: split("\n") | map(select(. != ""));

($marks | lines | map(split(" ") | {at: ((.[0] | tonumber) * 1000), what: (.[1:] | join(" "))})) as $marks
| [$events[] | .Index as $index | .Events[]? | {index: $index, by: .Type, topic: .Topic, is: .Payload[.Topic]}] as $events
| ($events | map(select(.topic == "Node")) | map({key: .is.ID, value: .is.Name}) | from_entries) as $nodes
| def of($topic): $events | map(select(.topic == $topic));
# In the run `lost` what follows a job's stop is no part of it.
(of("Evaluation") | map(select($run == "lost" and .is.TriggeredBy == "job-deregister"))
  | map({key: .is.JobID, value: {index: .is.CreateIndex, ms: (.is.CreateTime / 1e6)}}) | from_entries) as $stops
| def job($topic; $job): of($topic) | map(select(.is.JobID == $job and .index < ($stops[$job].index // infinite)));
([$calls[], $calls2[]] | map(select(.dir == "c2s" and .header.ServiceMethod == "Node.UpdateAlloc"))
  | map(.ms as $ms | .body.Alloc[] | {ms: $ms, is: .})) as $updates
| def text: uuids | sub("restarting in (?<s>[0-9.]+)s$";
    "restarting in <\(if (.s | tonumber) >= 1 and (.s | tonumber) <= 1.25 then "1 s and up to a quarter more" else "what is left of the interval" end)>");
def health: if . == null then "no health" elif .Healthy then "healthy" elif .Healthy == false then "unhealthy" else "health open" end;
# The names of a job's allocations and evaluations by ID, in the order in which
# they were made.
def alloc_names($job):
  # Those of a group other than `g` with its name before.
  job("Allocation"; $job) | map(.is) | unique_by(.ID) | group_by(.TaskGroup) | map(sort_by(.CreateIndex) | to_entries | map({key: .value.ID, value: (
      (if .value.TaskGroup == "g" then "" else "\(.value.TaskGroup) " end)
      + (if .key == 0 then "first" elif .key == 1 then "replacement" else "replacement \(.key)" end))})) | add // [] | from_entries;
def evals_of($job): job("Evaluation"; $job) | map(.is) | unique_by(.ID) | sort_by(.CreateIndex, .TriggeredBy, .CreateTime);
def eval_names($job):
  # An evaluation that an allocation of such a group waits for has it too.
  (job("Allocation"; $job) | map(.is | select(.TaskGroup != "g" and (.FollowupEvalID // "") != "") | {key: .FollowupEvalID, value: "\(.TaskGroup) "}) | from_entries) as $group
  | reduce evals_of($job)[] as $e ({n: {}, names: {}}; (($group[$e.ID] // "") + $e.TriggeredBy) as $name | .n[$name] += 1
      | .names[$e.ID] = $name + (if .n[$name] > 1 then " \(.n[$name])" else "" end)) | .names;
def one_job($job):
  (job("Allocation"; $job) | map(.is) | unique_by(.ID) | sort_by(.CreateIndex) | map(.ID)) as $allocs
  | evals_of($job) as $evals
  | alloc_names($job) as $alloc
  | eval_names($job) as $eval
  | (job("Allocation"; $job) | map(.is.TaskStates[]?.FinishedAt // empty) | unique) as $ends
  | {allocations: ($allocs | map(. as $id | {key: $alloc[$id], value: (
      ($updates | map(select(.is.ID == $id and .ms < ($stops[$job].ms // infinite)))) as $sent
      | {node: $nodes[job("Allocation"; $job)[] | select(.is.ID == $id) | .is.NodeID],
        task_events: ($sent | map(.is.TaskStates[]?.Events[]?) | unique_by(.Time, .Type) | map("\(.Type): \(.DisplayMessage | text)")),
        client_sent: ($sent | map(.is | (.TaskStates // {} | to_entries[0].value) as $t
          | "\(.ClientStatus) (\(.ClientDescription)), \(.DeploymentStatus | health), task \($t.State)\(if $t.Failed then " and failed" else "" end), restarts \($t.Restarts), last event \($t.Events[-1].Type)")),
        server_had: (job("Allocation"; $job) | map(select(.is.ID == $id) | .is | {
            desired: "\(.DesiredStatus)\(if .DesiredDescription then " (\(.DesiredDescription))" else "" end)",
            client: "\(.ClientStatus)\(if .ClientDescription then " (\(.ClientDescription))" else "" end)",
            health: (if .DeploymentStatus then (.DeploymentStatus | health) else null end),
            previous: $alloc[.PreviousAllocation // ""], next: $alloc[.NextAllocation // ""],
            follow_up: $eval[.FollowupEvalID // ""],
            transition: (.DesiredTransition // {} | filled | keys),
            states: (.AllocStates // [] | map(.Value)),
            reschedules: (.RescheduleTracker | if . then {last: .LastReschedule,
              of: (.Events | map("\($alloc[.PrevAllocID]) on \($nodes[.PrevNodeID]), delay \(.Delay | seconds)"))} else null end)
          } | filled) | changes)})}) | from_entries),
    evaluations: ($evals | map(.ID as $id | (job("Evaluation"; $job) | map(select(.is.ID == $id))) as $seen | $seen[-1].is as $last | {
        name: $eval[$id], made_with: $seen[0].by, node: $nodes[.NodeID // ""], previous: $eval[.PreviousEval // ""],
        first: "\($seen[0].is.Status)\(if $seen[0].is.StatusDescription then " (\($seen[0].is.StatusDescription))" else "" end)",
        waits: (if .WaitUntil then .WaitUntil as $until | .CreateTime as $made
          | first(($ends[] | select(fraction == ($until | fraction)) | "\(($until | whole) - whole) s after the end of a task"),
            "\(($until | whole) + ($until | fraction) - $made / 1e9 | round) s after it was made") else null end),
        last: "\($last.Status)\(if $last.StatusDescription then " (\($last.StatusDescription))" else "" end)",
        next: $eval[$last.NextEval // ""], blocked: $eval[$last.BlockedEval // ""],
        did: ($last.PlanAnnotations.DesiredTGUpdates // {} | map_values(filled) | filled | if keys - ["g"] == [] then .g // {} else . end)} | filled)),
    deployments: (job("Deployment"; $job) | group_by(.is.JobVersion) | map({version: .[0].is.JobVersion,
      went: (map("\(.is.Status) (\(.is.StatusDescription))") | changes),
      counts: (map(.is.TaskGroups | map_values("placed \(.PlacedAllocs), healthy \(.HealthyAllocs), unhealthy \(.UnhealthyAllocs)")) | changes)}))};
# The runs `again` and `away`: a job as the writes that changed it, one after
# another, each with what it changed; and its allocations as they were in the end.
def story($job):
  alloc_names($job) as $alloc
  | eval_names($job) as $eval
  | (job("Allocation"; $job) | map(.is | select(.TaskStates != null) | {key: .ID, value: ([.TaskStates[].FinishedAt | select(. != null)] | max)})
    | map(select(.value)) | from_entries) as $ended
  | (job("Deployment"; $job) | map(.is) | unique_by(.ID) | sort_by(.CreateIndex) | to_entries | map({key: .value.ID, value: "deployment \(.key)"}) | from_entries) as $deployment
  | def sorted: to_entries | sort_by(.key) | from_entries | tojson;
  def said: if . then " (\(.))" else "" end;
  # An event whose time is not its delay after the end of the task says so, unless the task
  # ended later, on a node that was away.
  def tracker: if . then {last: .LastReschedule, events: (.Events | map(
      (if $ended[.PrevAllocID] then (.RescheduleTime / 1e9 - ($ended[.PrevAllocID] | whole + fraction) | round) else null end) as $after
      | "\($alloc[.PrevAllocID]) on \($nodes[.PrevNodeID]), \(.Delay | seconds)"
        + (if $after and $after >= 0 and $after != (.Delay / 1e9 | round) then ", placed \($after) s after the end" else "" end)))} else null end;
  # What one event says of its object; the parts that are new make the line.
  def parts: .is as $is | if .topic == "Allocation" then {
      status: "\($is.DesiredStatus)\($is.DesiredDescription | said), \($is.ClientStatus)",
      health: ($is.DeploymentStatus | if . then health + (if .Canary then " canary" else "" end) else null end),
      marked: ($is.DesiredTransition // {} | filled | keys | if . == [] then null else "marked \(join(", "))" end),
      follow_up: ($eval[$is.FollowupEvalID // ""] // null | if . then "waits for \(.)" else null end),
      next: ($alloc[$is.NextAllocation // ""] // null | if . then "next \(.)" else null end),
      last: ($is.RescheduleTracker.LastReschedule | if . then "last reschedule \(.)" else null end),
      states: ($is.AllocStates | if . then "states \(map(.Value) | join(", "))" else null end)}
    elif .topic == "Evaluation" then {
      status: "\($is.Status)\($is.StatusDescription | said)",
      previous: ($eval[$is.PreviousEval // ""] // null | if . then "previous \(.)" else null end),
      waits: (if $is.WaitUntil then ($is.WaitUntil | whole + fraction) as $until
        | first(($ended | to_entries[] | select((.value | fraction) == ($is.WaitUntil | fraction)) | "until \($until - (.value | whole + fraction) | round) s after the end of \($alloc[.key])"),
          "until \($until - $is.CreateTime / 1e9 | round) s after it was made") else null end),
      next: ($eval[$is.NextEval // ""] // null | if . then "next \(.)" else null end),
      blocked: ($eval[$is.BlockedEval // ""] // null | if . then "blocked \(.)" else null end),
      queued: ($is.QueuedAllocations // {} | filled | if . == {} then null else "queued \(tojson)" end),
      without_a_place: ($is.FailedTGAllocs // {} | if . == {} then null else "no place: \(map_values(.DimensionExhausted // .ConstraintFiltered // {}) | tojson)" end),
      did: ($is.PlanAnnotations.DesiredTGUpdates // {} | map_values(filled) | filled | if . == {} then null else "did \(sorted)" end)}
    else {status: "\($is.Status)\($is.StatusDescription | said)"} end;
  ([of("Allocation"), of("Evaluation"), of("Deployment")] | add | map(select(.is.JobID == $job)) | sort_by(.index)) as $seen
  | {writes: ([foreach $seen[] as $e ({had: {}}; ($e | parts) as $now | .had[$e.is.ID] as $was | .had[$e.is.ID] = $now
        | .line = (if $was == $now then null else {index: $e.index, by: $e.by, what: "\(
            $alloc[$e.is.ID] // $eval[$e.is.ID] // $deployment[$e.is.ID])\(if $was then "" else " new" end): \(
            [$now | to_entries[] | select(.value != null and .value != ($was // {})[.key]) | .value] + [$was // {} | to_entries[] | select(.value != null and $now[.key] == null) | "no longer `\(.value)`"] | join(", "))"} end);
        .line | select(.))]
      | group_by(.index) | map("\(.[0].by): \(map(.what) | sort | join("; "))")),
    allocations: (job("Allocation"; $job) | map(.is) | group_by(.ID) | map(.[-1]) | sort_by(.CreateIndex) | map({key: $alloc[.ID], value: ({
        node: $nodes[.NodeID], previous: $alloc[.PreviousAllocation // ""], tracker: (.RescheduleTracker | tracker),
        score: (if $job | startswith("likes-") then .NodeID as $node | .Metrics.ScoreMetaData // [] | map(select(.NodeID == $node).NormScore * 1000 | round / 1000) | first else null end)
      } | filled)}) | from_entries)};
# What each write made of a node.
def went: map("\(.is.Status) by \(.by), last event \(.is.Events[-1].Message)") | changes;
# Seconds between times in milliseconds, as a class.
def gaps: . as $at | [range(1; length) | ($at[.] - $at[. - 1]) / 1000] | {smallest: min, largest: max}
  | map_values(if . < 1 then "under 1 s" elif . < 10 then "1 to 10 s" elif . <= 21 then "10 to 21 s"
    elif . >= 35 and . <= 45 then "about 40 s" else "\(round) s" end);
# The client's requests of one method with their answers, and the allocations
# that the last `Node.GetClientAllocs` before had told it of.
def asked($method): (map(select(.dir == "s2c")) | INDEX("\(.conn)/\(.stream)/\(.header.Seq)")) as $answers
  | [foreach .[] as $c ({}; if $c.dir == "s2c" and $c.header.ServiceMethod == "Node.GetClientAllocs" and $c.header.Error == "" then $c.body.Allocs // {} else . end;
      . as $told | $c | select(.dir == "c2s" and .header.ServiceMethod == $method)
      | {ms, body, told: $told, answer: $answers["\(.conn)/\(.stream)/\(.header.Seq)"]})];
def fetches: asked("Alloc.GetAllocs") | {
    requests: length, most_allocations: (map(.body.AllocIDs | length) | max),
    filled: (map(.body | filled | del(.AllocIDs, .AuthToken, .MaxQueryTime, .MinQueryIndex)) | unique),
    MaxQueryTime: (map(.body.MaxQueryTime | seconds) | changes),
    MinQueryIndex: (map(.told as $told | if .body.MinQueryIndex == ([.body.AllocIDs[] | $told[.]] | max) - 1
      then "the highest AllocModifyIndex of those asked for, less 1" else "another" end) | unique),
    # Without those that the proxy made up.
    answers: (map(select(.answer.header.Error == "" and .answer.failed != true)) | {number: length,
      allocations: (map(if (.body.AllocIDs | sort) == (.answer.body.Allocs | map(.ID) | sort) then "all that were asked for" else "others" end) | unique),
      with_one_not_above_MinQueryIndex: (map(select(.body.MinQueryIndex as $min | any(.answer.body.Allocs[]; .ModifyIndex <= $min))) | length),
      Index: (map(if .answer.body.Index == (.answer.body.Allocs | map(.ModifyIndex) | max) then "the highest ModifyIndex of those" else "another" end) | unique)})};
def calls_between($from; $to): $calls | map(select(.ms >= ($marks[] | select(.what == $from) | .at) and .ms < ($marks[] | select(.what == $to) | .at)));
# The same value one after another, once with its number.
def runs: reduce .[] as $x ([]; if .[-1].is == $x then .[-1].n += 1 else . + [{is: $x, n: 1}] end)
  | map(if .n > 1 then "\(.is) (\(.n) times)" else .is end);
# What the second client asks about the allocation that one of its own replaces,
# and about the node of that one, by job. `replaces` gives it IDs that nothing
# has: those end as the right ones do.
def before_replacements:
  ($calls2 | map(select(.dir == "c2s" and .header.ServiceMethod == "Node.Register") | .body.Node.SecretID) | unique) as $secrets
  | (of("Allocation") | map(.is) | map({key: .ID[8:], value: .JobID}) | from_entries) as $jobs
  | ($calls2 | [asked("Alloc.GetAlloc")[], asked("Node.GetNode")[]] | sort_by(.ms)
    # A question about a node belongs to the one about an allocation before it.
    | [foreach .[] as $c ({}; if $c.body.AllocID then {job: $jobs[$c.body.AllocID[8:]]} else . end; . + $c)]) as $asked
  | $asked | group_by(.job) | map(.[0].job as $job | {key: $job, value: (
      (of("Allocation") | map(.is | select(.JobID == $job and $nodes[.NodeID] == "client-2" and .PreviousAllocation)) | .[0].ID) as $id
      | ([$updates[] | select(.is.ID == $id) | .is.TaskStates[]?.Events[]? | select(.Type == "Started") | .Time / 1e6] | min) as $started
      | ([.[] | select($started == null or .ms < $started)]) as $before
      | ([$before[].answer.ms] | max) as $last
      | {asked: ([foreach .[] as $c ({}; {last: .now, now: $c.answer.body.Index, c: $c}; .last as $last | .c
            | "\(if .body.AllocID then "Alloc.GetAlloc" else "Node.GetNode" end) by \(if .body.AuthToken | IN($secrets[]) then "the secret of the node" elif .body.AuthToken | startswith("eyJ") then "an identity" else "another token" end), "
              + "AllowStale \(.body.AllowStale), MinQueryIndex \(if .body.MinQueryIndex == 0 then 0 elif .body.MinQueryIndex == $last then "of the answer before" else "another" end), "
              + "MaxQueryTime \(.body.MaxQueryTime | seconds)\(if (.body.SecretID // "") != "" then ", with a SecretID" else "" end): "
              + (if .answer == null then "no answer" else "\(if .body.MinQueryIndex > 0 and .answer.body.Index > .body.MinQueryIndex then "with its next write" elif .answer.ms - .ms < 200 then "at once" else "after a wait" end), " + (
                  if .answer.header.Error != "" then "the error `\(.answer.header.Error)`"
                  elif .body.AllocID then .answer.body.Alloc | if . then "\(.ClientStatus), desired \(.DesiredStatus)" else "Alloc is nil" end
                  else .answer.body.Node | if . then "the node, \(.Status), its SecretID \(if .SecretID == "" then "empty" else "set" end)" else "Node is nil" end end) end))] | runs),
        seconds_between_errors: ([.[] | select((.answer.header.Error // "") != "") | .ms] | . as $at
          | if length > 1 then [range(1; length) | ($at[.] - $at[. - 1]) / 1000 | round] else null end),
        the_task_started: (if $started == null then "not while the run looked"
          else "\(($started - $last) / 1000 | if . < 0 then "before the last answer" elif . < 2 then "within 2 s of the last answer" else "\(round) s after the last answer" end)" end)}
      + ([$marks[] | select(.what | startswith("\($job) data ")) | .what | split(" ")[2] | tonumber] | if . == [] then {} else {starts_that_the_data_has_seen: .[0]} end)
      | with_entries(select(.value != null)))})
  | from_entries;
# The runs `drains`, `returns` and `systems`, from one change of the node to the next: what became of each
# job's allocations, by number, and its evaluations as the phase left them.
def drains:
  def after($from): . - $from | if . < 2 then "at once" else "after about \((. / 10 | round) * 10) s" end;
  def count(f): map(select(f)) | length;
  (of("Node") | map({index, event: .is.Events[-1]}) | unique_by(.event.Timestamp) | map(.at = (.event.Timestamp | whole))) as $changes
  | ($changes | map(select(.event.Message | IN("Node drain strategy set", "Node drain disabled", "Node marked as ineligible for scheduling", "Node marked as eligible for scheduling")))) as $starts
  | [range($starts | length)] | map(. as $n | $starts[$n] as $start | ($starts[$n + 1].index // infinite) as $end
    | def here: .index >= $start.index and .index < $end;
    {start: $start.event.Message,
      node: ($changes | map(select(here) | "\(.event.Message)\(.event.Details | if . then " \(tojson)" else "" end), \(.at | after($start.at))")),
      jobs: (of("Job") | map(.is.ID) | unique | map(. as $job | {key: ., value: (
        # Each allocation before the phase, and its events in it.
        (job("Allocation"; $job) | group_by(.is.ID) | map({was: (map(select(.index < $start.index)) | last.is), now: map(select(here) | .is)})) as $allocs
        | ($allocs | map(.was as $was | first(.now[] | select(.DesiredStatus == "stop" and $was.DesiredStatus != "stop")) // empty)) as $stopped
        | ($allocs | map(select(.was == null and .now != []) | .now[0])) as $placed
        | {marked: ($allocs | count(.was.DesiredTransition.Migrate != true and any(.now[]; .DesiredTransition.Migrate == true))),
          stopped: ($stopped | map("\(.DesiredDescription), \(.ModifyTime / 1e9 | after($start.at))") | group_by(.) | map({key: .[0], value: length}) | from_entries),
          placed: ($placed | length), with_a_previous_one: ($placed | count((.PreviousAllocation // "") != "")),
          with_a_next_one: ($allocs | count(any(.now[]; (.NextAllocation // "") != ""))),
          wanted_at_the_end: ($allocs | map(.now[-1] // .was | select(. != null)) | count(.DesiredStatus == "run")),
          evaluations: (job("Evaluation"; $job) | map(select(here) | .is) | group_by(.ID) | map(.[-1]) | sort_by(.CreateIndex)
            | map("\(.TriggeredBy): \(.Status)\(if .StatusDescription then " (\(.StatusDescription))" else "" end), queued \(.QueuedAllocations.g), did \(.PlanAnnotations.DesiredTGUpdates.g // {} | filled | tojson)")),
          deployments_made: (job("Deployment"; $job) | map(select(.is.CreateIndex >= $start.index and .is.CreateIndex < $end) | .is.ID) | unique | length)})}) | from_entries)});
if $run == "updates" then {updates:
  # What a client fills in a `Node.UpdateAlloc`; a field that is not named is not there.
  ([$calls[], $calls2[]] | map(select(.dir == "c2s" and .header.ServiceMethod == "Node.UpdateAlloc") | .body) | {
    request: (map(del(.Alloc) | .AuthToken |= (if test("^eyJ") then "<identity of the node>" else "<other>" end)) | unique),
    allocation_fields: (map(.Alloc[] | keys) | {always: (map(tojson) | unique | map(fromjson) | . as $all | $all[0] | map(select(. as $k | all($all[]; index([$k]))))),
      all: (add | unique)}),
    NetworkStatus: (map(.Alloc[].NetworkStatus) | unique),
    kinds: (map(.Alloc[]) | group_by([.ClientStatus, .DeploymentStatus != null]) | map({
      status: .[0].ClientStatus, descriptions: (map(.ClientDescription) | unique),
      DeploymentStatus: (map(.DeploymentStatus | if . then (.Timestamp |= go_time) else "absent" end) | unique),
      task: (map(.TaskStates[] | {State, Failed, StartedAt: (.StartedAt | go_time), FinishedAt: (.FinishedAt | go_time),
        LastRestart: (.LastRestart | go_time), Paused}) | unique)})),
    most_events_of_a_task: (map(.Alloc[].TaskStates[].Events | length) | max),
    task_event_fields: (map(.Alloc[].TaskStates[].Events[] | keys) | unique),
    task_event_filled: (map(.Alloc[].TaskStates[].Events[]) | group_by(.Type)
      | map({key: .[0].Type, value: (map(filled | del(.Type, .Time) | (.Details // empty) |= keys | (.. | strings) |= text
        | if .StartDelay then .StartDelay = "<nanoseconds>" else . end) | unique)}) | from_entries),
    answer: ([$calls[], $calls2[]] | map(select(.dir == "s2c" and .header.ServiceMethod == "Node.UpdateAlloc" and .header.Error == "") | .body | keys) | unique)
  })
} elif $run == "asks" then {asks: (
  # $calls are the calls that were made, and $calls2 what came back.
  ($calls2 | INDEX(.name)) as $got
  | ($marks | map({at: (.at / 1000), what})) as $marks
  # The index of the last write to any allocation, and to any node.
  | def last_write: (if .method == "Alloc.GetAlloc" then "alloc-min-highest" else "node-min-highest" end) as $name
      | first($calls[] | select(.name == $name) | .body.MinQueryIndex);
  $calls | map(last_write as $last | .name as $name | $got[$name] as $g | {key: $name, value: {method,
      asked: (.body | {MinQueryIndex: (.MinQueryIndex // 0), MaxQueryTime: (.MaxQueryTime // 0 | seconds)}),
      answer: (if $g.error then {error: $g.error} else ($g.answer | {
        is: ((.Alloc // .Node) | if . == null then "nil" else "\(if .JobID then "the allocation" else "the node" end), \(length) fields" end),
        Index: (.Index as $i | if $i == (.Alloc // .Node).ModifyIndex then "the ModifyIndex of it"
            elif $i == $last then "that of the last write to any" elif $i > $last then "that of a later write" else "another" end),
        SecretID: .Node.SecretID?, identities: (.Alloc | if . then has("SignedIdentities") else null end)} | with_entries(select(.value != null))) end),
      # Without a higher index it was the time that ended the wait.
      came: (if ($name | endswith("-waits")) and $g.answer.Index > .body.MinQueryIndex then ($marks[] | select(.what == "waiting") | .at) as $from
          # The calls start a moment after the mark.
          | "with a write: " + ([$marks[] | select(.what != "end" and .at - $from <= $g.ms + 1000)][-1].what)
        elif $g.ms < 1000 then "at once" else "after MaxQueryTime and up to a sixteenth more" end)}}) | from_entries)
} elif $run | IN("drains", "returns", "systems") then {($run): drains
} elif $run | IN("again", "away", "old-word") then {($run): ({
  # The writes of `limited` stand for those of the other chains.
  jobs: (of("Job") | map(.is.ID) | unique - ["refused", "filler"] | map(. as $name | {key: ., value: (story(.)
    | if $run == "again" and ($name | IN("capped", "capped-6", "capped-10", "constant", "counted", "fibonacci", "fibonacci-capped",
      "fibonacci-10", "exponential-drops", "fibonacci-drops", "fibonacci-drops-all", "spaced")) then del(.writes) else . end)}) | from_entries),
  refused: ([$marks[].what | select(startswith("refused ")) | ltrimstr("refused ") | split(": ") | {key: .[0], value: (.[1:] | join(": ") | rtrimstr(" "))}] | from_entries)
}
+ if $run == "old-word" then {
  # What the job had when it was sent, and what the server has of it.
  blocks: ([$marks[].what | capture("^(?<key>by-[a-z]+) (?<what>sent|warnings) (?<value>.*)$")] | group_by(.key) | map(.[0].key as $job | {key: $job, value: (
    (map({key: .what, value: (.value | fromjson)}) | from_entries)
    + {kept: (of("Job") | map(.is | select(.ID == $job) | .TaskGroups[0] | {MaxClientDisconnect, Disconnect}) | unique)})}) | from_entries),
  client_1: (of("Node") | map(.is.Status) | changes)
} else {} end)} elif $run == "replaces" then {replaces: before_replacements
} else {($run): ({
  jobs: (of("Job") | map(.is.ID) | unique | map({key: ., value: one_job(.)}) | from_entries),
  fetches: ({"client-1": $calls, "client-2": $calls2} | map_values(select(length > 0) | fetches))
}
+ if $run | IN("lost", "migrates") then {before_replacements: before_replacements} else {} end
+ if $run == "lost" then {
  client_1: ([$marks[] | select(.what | endswith(" gone")) | .what | split(" ")[0]] | map(. as $scenario
    | ($marks[] | select(.what == "\($scenario) gone") | .at) as $from | ($marks[] | select(.what == "\($scenario) stop") | .at) as $to
    # `StatusUpdatedAt` has whole seconds, as the marks.
    | (of("Node") | map(select(.is.Name == "client-1" and .by != "AllocationUpdated")
      | select((.is.StatusUpdatedAt // 0) * 1000 >= $from and (.is.StatusUpdatedAt // 0) * 1000 <= $to))) as $seen
    | {key: $scenario, value: {
        went: ($seen | went),
        # What became of the client's registration, and of its updates.
        registration: ([$calls | asked("Node.Register")[] | select(.ms >= $from and .ms < $to + 1000)][0] | if . then .answer.body.Index as $index | .ms as $ms | {
          sent: .body.Node.Status, written: (first(of("Node")[] | select(.index == $index)) | .is.Status),
          HeartbeatTTL: (.answer.body.HeartbeatTTL | seconds),
          ready_by_a_heartbeat_sent: "\(([$calls | asked("Node.UpdateStatus")[] | select(.ms >= $ms and .answer.body.Index > $index)][0].ms - $ms) / 1000 | round) s later"} else null end),
        updates_refused: ([$calls | asked("Node.UpdateAlloc")[] | select(.ms >= $from and .ms < $to + 1000) | .answer.header.Error // "" | select(. != "") | uuids] | group_by(.) | map({key: .[0], value: length}) | from_entries),
        missed_while_disconnected: ($seen | map(select(.is.Status == "disconnected") | .index) | unique | length
          | if . > 1 then "more than once" elif . == 1 then "once" else "never" end)}}) | from_entries)
} else {} end
+ if $run == "cannot-fetch" then {
  while_the_server_hangs: (calls_between("hang"; "answers") | map(select(.dir == "c2s"))
    | (map(select(.header.ServiceMethod == "Alloc.GetAllocs"))) as $asked
    | {gaps: ($asked | map(.ms) | gaps),
      each_on_another_connection: ($asked | map(.conn) | length == (unique | length)),
      same_question: ($asked | map(.body | [(.AllocIDs | length), .MinQueryIndex]) | unique | length == 1),
      other_calls: (map(.header.ServiceMethod) | unique - ["Alloc.GetAllocs"])}),
  while_the_fetch_fails: (calls_between("fail"; "fetch") | map(select(.dir == "c2s")) as $asked
    | ($asked | map(select(.header.ServiceMethod == "Node.UpdateStatus") | .ms)) as $beats
    # Questions less than a second apart are one round.
    | (reduce ($asked[] | select(.header.ServiceMethod == "Alloc.GetAllocs") | .ms) as $ms ([];
        if length > 0 and $ms - .[-1][-1] < 1000 then .[-1] += [$ms] else . + [[$ms]] end)) as $rounds
    | {errors: ($calls | map(select(.failed == true) | .header.ServiceMethod) | unique),
      most_questions_of_a_round: ($rounds | map(length) | max),
      # The first ones come with the start of the proxy and the news of another allocation.
      gaps_between_rounds: ($rounds[2:] | map(.[0]) | gaps),
      heartbeat_with_each: ($rounds[2:] | all(.[0] as $ms | any($beats[]; . <= $ms and . > $ms - 1000))),
      same_min_query_index: ($asked | map(select(.header.ServiceMethod == "Node.GetClientAllocs") | .body.MinQueryIndex) | unique | length == 1)}),
  client_1: {went: (of("Node") | map(select(.by != "AllocationUpdated")) | went)}
} else {} end
+ if $run == "migrates" then {
  starts_that_the_data_has_seen: ($marks[] | select(.what | startswith("starts ")) | .what | split(" ")[1] | tonumber),
  # Which answers of `Node.GetClientAllocs` name a token, and under which key.
  migrate_tokens: (([$calls[] | .client = "client-1"] + [$calls2[] | .client = "client-2"])
    | map(select(.dir == "s2c" and .header.ServiceMethod == "Node.GetClientAllocs")
      | {client, tokens: (.body.MigrateTokens | if . then to_entries | map({
          of: (.key as $id | first(of("Allocation")[] | select(.is.ID == $id) | .is | "\(if .PreviousAllocation then "replacement" else "first" end) on \($nodes[.NodeID])")),
          kind: "\(.value | length) characters\(if .value | test("^[A-Za-z0-9_-]+=*$") then " of URL-safe base64" else "" end)"}) else . end)}) | unique)
} else {} end)} end
