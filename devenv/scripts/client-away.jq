# Who ran when in the run `ronin-away` of client-interop.sh, which checks it and has
# the files:
#   jq -n --rawfile ran ran.txt --rawfile absences absences.txt --slurpfile unknown unknown.jsonl \
#     --slurpfile whole whole.jsonl --rawfile log client.log --argjson killed <when> --arg gone <address> \
#     -f client-away.jq
# `ran` is what the tasks of `apart` wrote, by one clock, each second: `<client> <what>
# <job> <allocation> <seconds>`. `absences` is when the first client was paused and
# went on, by the same clock: `<absence> left|back <seconds>`. `unknown` has the
# allocations as they were when it was away, `whole` all of them at the end. `killed` is when
# the leader at the address `gone` was killed for good, while the client was paused.
def lines: split("\n") | map(select(. != "") | split(" "));
def seconds: capture("^(?<s>[^.Z]+)(?<f>\\.[0-9]+)?Z$") | ("\(.s)Z" | fromdateiso8601) + ("0\(.f // "")" | tonumber);
def tenths: . * 10 | round / 10;
($ran | lines | map({client: .[0], job: .[2], id: .[3], at: (.[4] | tonumber)})) as $ran
| ($absences | lines | group_by(.[0]) | map((map({key: .[1], value: (.[2] | tonumber)}) | from_entries) + {name: .[0][0]}) | sort_by(.back)) as $absences
# Each time that an allocation's task ran without a gap. A pause is longer than 10 s,
# as a node misses its heartbeat no sooner.
| ($ran | group_by(.id) | map(sort_by(.at) | reduce .[] as $tick ([];
    if . != [] and $tick.at - .[-1].to < 10 then .[-1].to = $tick.at else . + [$tick + {to: $tick.at}] end)) | add) as $times
# What failed at the client after that.
| ([$log | split("\n")[] | capture("^ *(?<at>[0-9-]+T[0-9:]+)\\.[0-9]+Z \\[ERROR\\] (?<says>client.*)$")
    | select((.at + "Z" | fromdateiso8601) >= $killed) | .says]) as $errors
| {
  # For how long the client then waited with its next heartbeat, as it says itself: if the
  # one before and a question for its allocations failed, and both only ever at the
  # connection to the server that was killed. Else 0.
  waits_itself: ([["Node.UpdateStatus", "Alloc.GetAllocs"][] as $rpc
    | $errors | map(select(contains("error performing RPC to server: ") and contains(" rpc=\($rpc) ")))] as [$failed, $asked]
    | if $failed != [] and $asked != [] and all($failed[], $asked[];
        endswith(" server=\($gone):4647") and test("stream closed|EOF|failed to get conn|dial timed out"))
      then first($errors[] | capture("error heartbeating\\. retrying: .* period=(?<s>[0-9.]+)s$").s | tonumber | tenths) // 0 else 0 end),
  ran_while_paused: ($ran | map(select(.client == "client-1" and (.at as $at | any($absences[]; $at > .left and $at < .back))) | .job) | unique),
  # Of how many allocations the task ran.
  tasks: ($times | group_by(.job) | map({key: .[0].job, value: (map(.id) | unique | length)}) | from_entries),
  # When two tasks of a job ran: after which absence, null if they began to before the
  # first client was back; for how long, and until how many seconds after it was back.
  together: [$times | group_by(.job)[] | . as $of | $of[] as $a | $of[] | select(.id > $a.id)
    | {job, from: ([.at, $a.at] | max), to: ([.to, $a.to] | min)} | select(.to >= .from)
    | . as $both | (last($absences[] | select(.back <= $both.from)) // null) as $last
    | {job, after: $last.name, seconds: (.to - .from | tenths), until: (if $last then .to - $last.back | tenths else null end)}],
  # From the end of a task that failed to its replacement.
  fails: ($whole | map(select(.JobID == "fails")) | sort_by(.CreateIndex) | [.[:-1], .[1:]] | transpose | map({
    delay: (.[1].RescheduleTracker.Events[-1].Delay / 1e9),
    seconds: (.[1].CreateTime / 1e9 - (.[0].TaskStates.t.FinishedAt | seconds) | tenths)})),
  # From when an allocation became `unknown` to its replacement: after the delay of its
  # job, or with `replace = false` once it was lost.
  replaced: ($unknown | map(. as $old | first($whole[] | select(.PreviousAllocation == $old.ID)) | {job: .JobID,
    delay: ($old.Job.TaskGroups[0] | if .Disconnect.Replace then .ReschedulePolicy.Delay else .Disconnect.LostAfter end / 1e9),
    seconds: (.CreateTime / 1e9 - ($old.AllocStates[-1].Time | seconds) | tenths)}) | sort_by(.job))
}
