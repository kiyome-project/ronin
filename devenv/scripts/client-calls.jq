# The calls of one client to its server, in their order, from the calls.jsonl of
# its proxy (`jq -s`), for client-interop.sh. No token is in here: `token` says
# what a call had for one. The node's identities are numbered in the order in which
# the client got them, from 1.
def given: .body.SignedIdentity? // "" | select(. != "");
def expires: split(".")[1] | gsub("-"; "+") | gsub("_"; "/") | @base64d | fromjson | .exp;
map(select(.dir == "s2c")) as $back
| ($back | INDEX("\(.conn)/\(.stream)/\(.header.Seq)")) as $answers
| ($back | map(given as $identity | {ms, $identity})) as $identities
| def number: . as $token | $identities | map(.identity) | index([$token]) | if . then . + 1 else 0 end;
map(select(.dir == "c2s" and .header.ServiceMethod))
| (map(select(.header.ServiceMethod == "Node.Register"))[0].body.Node.SecretID) as $secret
| map(.ms as $ms | .body.AuthToken as $token | ($token | number) as $number
  | $answers["\(.conn)/\(.stream)/\(.header.Seq)"] as $answer | {
    t: ($ms / 1000), method: .header.ServiceMethod,
    token: (if $token == "" then "empty" elif $number > 0 then "identity" elif $token == $secret then "node secret" else "another" end),
    # The number of the identity in `token`, and of the newest that the client had
    # got a second before; 0 for none.
    uses: $number, had: ([$identities[] | select(.ms < $ms - 1000)] | length),
    # null without an answer.
    error: $answer.header.Error,
    # The number of the identity in the answer, or null.
    identity: ([$answer | given | number][0]),
    # Of the identities of tasks that were signed: when each runs out.
    signed: ($answer.body.SignedIdentities? // [] | map({key: .IdentityName, value: (.JWT | expires)}) | from_entries)
  } + if .header.ServiceMethod != "Alloc.GetAllocs" then {} else ($answer.body.Allocs // [] | {
    fetched: length,
    # Without an identity for each of its tasks.
    bare: (map(. as $alloc | select(.Job.TaskGroups[] | select(.Name == $alloc.TaskGroup)
      | any(.Tasks[]; $alloc.SignedIdentities[.Name]? // "" | startswith("eyJ") | not))) | length)
  }) end)
