# The facts of one run of client-interop.sh, from its raw output:
#   jq -n --slurpfile calls conns/calls.jsonl --rawfile marks marks.txt \
#     --rawfile status status.txt --rawfile log client.log \
#     --slurpfile before allocations-before.json --slurpfile purged ... \
#     --slurpfile restarted ... -f client-interop.jq
# Times are seconds after the first `ready`; a phase starts with its mark.
def lines: split("\n") | map(select(. != ""));
def uuids: gsub("[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}"; "<uuid>");
def claims: split(".")[1] | gsub("-"; "+") | gsub("_"; "/") | @base64d | fromjson;
def runs: reduce .[] as $x ([]; if .[-1].v == $x.v then .[-1] |= (.to = $x.t | .samples += 1)
  else . + [{v: $x.v, from: $x.t, to: $x.t, samples: 1}] end);

($marks | lines | map(split(" ") | {key: .[1], value: (.[0] | tonumber)}) | from_entries) as $at
| def phase: if . < $at.purge then "before_purge" elif . < $at.restart then "after_purge" else "after_restart" end;
($calls | map(select(.header.ServiceMethod == "Node.Register" and .dir == "c2s"))[0].body.Node.SecretID) as $secret
| ($calls | map(select(.dir == "s2c") | .body.SignedIdentity? // empty)) as $identities
| def token: if . == null then "absent" elif . == "" then "empty" elif . == $secret then "node secret"
    elif IN($identities[]) then "node identity" elif test("^eyJ") then "workload identity" else "other" end;
($calls | map(select(.dir == "s2c")) | INDEX("\(.conn)/\(.header.Seq)")) as $answers
| ($calls | map(select(.dir == "c2s") | . as $c | $answers["\(.conn)/\(.header.Seq)"] as $a
    | {t: (.ms / 1000), method: .header.ServiceMethod, auth_token: (.body.AuthToken | token),
       sent_status: (.body.Status? // .body.Node.Status?),
       error: (if $a then $a.header.Error else "no answer" end),
       answer_ttl_s: (if $a.body.HeartbeatTTL? then $a.body.HeartbeatTTL / 1e9 | floor else null end),
       identity_from_server: ($a.body.SignedIdentity? != null), nulled: ($a.nulled == true)})) as $rpcs
| {
  node_status: ($status | lines | map(split(" ") | {t: ((.[0] | tonumber) - $at.ready),
      v: {phase: (.[0] | tonumber | phase), status: (.[2] // "no node" | if . == "" then "no node" else . end)}})
    | runs | map(.v + {from, to, samples})),
  heartbeats_before_purge: ($rpcs | map(select(.method == "Node.UpdateStatus" and .t < $at.purge))
    | {count: length, sent_status: (map(.sent_status) | unique), errors: (map(.error) | unique - [""]),
       ttl_s: (map(.answer_ttl_s) | [min, max])}),
  node_identities_from_server: ($rpcs | map(select(.identity_from_server))
    | {answers: length, passed_on: (map(select(.nulled | not)) | length),
       by_method: (group_by(.method) | map({key: .[0].method, value: length}) | from_entries),
       first_claims: ($identities[0] | claims)}),
  client_calls: ($rpcs | group_by(.t | phase) | map({key: (.[0].t | phase),
      value: (group_by([.method, .auth_token, .error])
        | map({method: .[0].method, auth_token: .[0].auth_token, error: .[0].error, count: length}))}) | from_entries),
  first_45_s_after_purge: ($rpcs | map(select(.t >= $at.purge and .t < $at.purge + 45)
    | {t: ((.t - $at.purge) * 1000 | round / 1000), method, auth_token, sent_status, error})),
  allocations: ({before_purge: $before[0], after_purge: $purged[0], after_restart: $restarted[0]}
    | map_values(sort_by(.CreateIndex) | map({job: .JobID, client_status: .ClientStatus, desired_status: .DesiredStatus,
        description: .ClientDescription,
        failures: [.TaskStates[]?.Events[]? | select(.FailsTask) | .DisplayMessage | uuids] | unique}))),
  client_log: ($log | lines | map(capture("^ *(?<t>[0-9T:-]+)\\.[0-9]+Z (?<v>\\[(WARN|ERROR)\\].*|\\[INFO\\]  client: .*)$")
      | {phase: (.t + "Z" | fromdate | phase), line: (.v | uuids)})
    | group_by(.phase) | map({key: .[0].phase, value: (reduce .[].line as $l ({}; .[$l] += 1))}) | from_entries),
}
