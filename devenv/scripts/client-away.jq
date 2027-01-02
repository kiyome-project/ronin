# Who ran when in the run `ronin-away` of client-interop.sh, which checks it and has
# the files:
#   jq -n --rawfile ran ran.txt --rawfile absences absences.txt --slurpfile unknown unknown.jsonl \
#     --slurpfile whole whole.jsonl -f client-away.jq
# `ran` is what the tasks of `apart` wrote, by one clock, each second: `<client> <what>
# <job> <allocation> <seconds>`. `absences` is when the first client was paused and
# went on, by the same clock: `<absence> left|back <seconds>`. `unknown` has the
# allocations as they were when it was away, `whole` all of them at the end.
def lines: split("\n") | map(select(. != "") | split(" "));
def seconds: capture("^(?<s>[^.Z]+)(?<f>\\.[0-9]+)?Z$") | ("\(.s)Z" | fromdateiso8601) + ("0\(.f // "")" | tonumber);
def tenths: . * 10 | round / 10;
($ran | lines | map({client: .[0], job: .[2], id: .[3], at: (.[4] | tonumber)})) as $ran
| ($absences | lines | group_by(.[0]) | map(map({key: .[1], value: (.[2] | tonumber)}) | from_entries)) as $absences
# Each time that an allocation's task ran without a gap. A pause is longer than 10 s,
# as a node misses its heartbeat no sooner.
| ($ran | group_by(.id) | map(sort_by(.at) | reduce .[] as $tick ([];
    if . != [] and $tick.at - .[-1].to < 10 then .[-1].to = $tick.at else . + [$tick + {to: $tick.at}] end)) | add) as $times
| {
  ran_while_paused: ($ran | map(select(.client == "client-1" and (.at as $at | any($absences[]; $at > .left and $at < .back))) | .job) | unique),
  # The longest time in which two tasks of a job ran.
  seconds_together: ($times | group_by(.job) | map(. as $of | {key: .[0].job,
    value: ([0, ($of[] as $a | $of[] | select(.id > $a.id) | ([.to, $a.to] | min) - ([.at, $a.at] | max))] | max | tenths)}) | from_entries),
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
