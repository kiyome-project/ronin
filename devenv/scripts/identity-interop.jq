# The facts of one run of identity-interop.sh, from its raw output; `facts`
# there has the command. Tokens have their kind or a number in place of
# themselves, IDs nothing, and times are spans.
def uuids: gsub("[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}"; "<uuid>");
def part($n): split(".")[$n] | gsub("-"; "+") | gsub("_"; "/") | @base64d | fromjson;
def claims: part(1);
def kid: part(0).kid;
def ttl: claims | if .exp then .exp - .iat else null end;
# The values one after another, each once until it changes.
def changes: reduce .[] as $x ([]; if .[-1] == $x then . else . + [$x] end);
def lines: split("\n") | map(select(. != ""));
# What an identity says, by name; times against `iat`.
def content: {header: (part(0) | .kid = "<uuid>"), claims: (claims | .iat as $iat
  | with_entries(if .key | IN("exp", "nbf") then .value = "iat + \(.value - $iat) s" elif .key == "iat" then .value = "<seconds>"
    elif (.value | type) == "string" then .value |= uuids else . end))};
# The seconds of a Go time in base64: its bytes 1 to 8, from the year 1.
def seconds: [explode[] | . as $c | "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/" | explode | index($c)] as $d
  | reduce $d[2:12][] as $x ($d[1] % 16; . * 64 + $x) | if . == 0 then null else . - 62135596800 end;

($marks | lines | map(split(" ") | {key: (.[1:] | join(" ")), value: (.[0] | tonumber)}) | from_entries) as $at
| ($on[0] // {}) as $on
# The node's identities in the order in which the client got them, and its secret.
| ($calls | map(select(.dir == "s2c") | .body.SignedIdentity? // empty)) as $ids
| ($calls | map(select(.dir == "c2s" and .header.ServiceMethod == "Node.Register"))[0].body.Node.SecretID) as $secret
| def token: . as $t | if . == null then "absent" elif . == "" then "empty" elif . == $secret then "node secret"
    elif $ids | index([$t]) then "identity \(($ids | index([$t])) + 1)" elif test("^eyJ") then "another identity" else "other" end;
($calls | map(select(.dir == "s2c")) | INDEX("\(.conn)/\(.stream)/\(.header.Seq)")) as $answers
| ($calls | map(select(.dir == "c2s" and (.header | has("Error") | not)) | . as $c | $answers["\(.conn)/\(.stream)/\(.header.Seq)"] as $a
    | {ms, method: .header.ServiceMethod, token: (.body.AuthToken | token), body, answered: $a.ms, error: $a.header.Error, answer: $a.body})) as $rpcs
| ($rpcs | map(select(.method == "Node.UpdateStatus" and .answered != null))) as $beats
| def line: "\(.method), \(.token)\(if .body.ForceIdentityRenewal then ", ForceIdentityRenewal" else "" end) -> \(
    if .error != "" then .error elif .answer.SignedIdentity then "\(.answer.SignedIdentity | token), Index \(.answer.Index), NodeModifyIndex \(.answer.NodeModifyIndex)" else "no identity" end)";
# Whether each heartbeat got a new identity once its own had two thirds of its
# time behind it, and none did before; the claims have whole seconds.
def after_two_thirds: map(select(.token | startswith("identity")) | (.body.AuthToken | claims) as $c
    | {over: (.answered / 1000 - $c.iat - ($c.exp - $c.iat) * 2 / 3), got: (.answer.SignedIdentity != null)})
  | {before: (map(select(.over < 0) | .got) | unique), after: (map(select(.over >= 1) | .got) | unique)};
def client: {
    node_calls: ($rpcs | map(select(.method | IN("Node.Register", "Node.UpdateStatus")) | line) | changes),
    fields_always_empty: {IdentitySigningKeyID: ([$rpcs[] | select(.method == "Node.UpdateStatus") | .body.IdentitySigningKeyID] | all(. == ""))},
  } + (if ($ids | length) < 2 then {} else {
    # Its calls after a newer identity was there, by the token that they had.
    after_a_new_identity: ($rpcs | map(. as $c | ([$rpcs[] | select(.answer.SignedIdentity? and .answered < $c.ms)] | last) as $new
      | select($new != null and $new.answer.SignedIdentity != $ids[0]) | {method, token: (if .body.AuthToken == $new.answer.SignedIdentity then "newest" else "older" end)})
      | group_by(.token) | map({key: .[0].token, value: (map(.method) | unique)}) | from_entries),
    same_content_each_time: ($ids | map(content) | unique | length == 1),
    jti: ($ids | map(claims.jti) | if (unique | length) == length then "another each time" else "repeated" end)
  } end);
# A task's identities as the server signed them for the client.
def signings: $rpcs | map(select(.method == "Alloc.SignIdentities" and .answered != null));
def names: map("\(.WorkloadIdentifier)/\(.IdentityName)") | sort;
def made_token: if . == null then "absent" elif . == "" then "empty" elif . == $on.first then "first identity" elif . == $on.second then "second identity"
  elif . == "5ec2e700-0000-4000-8000-000000000001" then "node secret" elif test("^5ec2e700") then "a secret that no node has"
  elif . == $on.other then "the first identity of node-2" elif test("AAAAAAAA") then "the first identity with another signature" elif test("^eyJ") then "a new identity" else "other" end;
def identity: {ttl_seconds: ttl, key: (if $on.first and kid == ($on.first | kid) then "that of the first identity" else "another" end)};
def one: .sent.body as $b | {
    method: .sent.method, AuthToken: ($b.AuthToken | made_token)
  } + (if $b.SecretID? != null then {SecretID: ($b.SecretID | made_token)} else {} end)
    + (if $b.ForceIdentityRenewal? then {ForceIdentityRenewal: true} else {} end)
    + (if .error then {error} else (.answer as $a | {taken: true}
      + (if $a | has("SignedIdentity") then {SignedIdentity: ($a.SignedIdentity | if . then identity else null end), Index: (if $a.Index == 0 then 0 else "of a write" end),
        NodeModifyIndex: (if $a.NodeModifyIndex == $a.Index then "the same" else "another" end)} else {} end)
      + (if $a | has("Allocs") then {names_its_allocation: ($a.Allocs // {} | has($on.a))} else {} end)
      + (if $a | has("SignedIdentities") then {
          Index: (if $a.Index == $on.index then "that of its allocation, the last one written" else "another" end),
          SignedIdentities: ($a.SignedIdentities | if . then map(. as $s | del(.JWT) | .AllocID = "<uuid>" | .Expiration = (.Expiration.base64 | seconds
            | if . == null then "zero" elif . == ($s.JWT | claims.exp) then "exp" else "another time" end) | .ttl_seconds = ($s.JWT | ttl)) else null end),
          Rejections: ($a.Rejections | if . then map(.AllocID = "<uuid>") else null end)} else {} end)) end);
# The client's signings: whether it asked again at half of the shortest TTL, or
# after a fixed time, and the `Index` of the answers. Its allocation is as the
# last `Alloc.GetAllocs` before had it; `written` are the writes to allocations
# that are known: its own updates and the made-up node's allocation.
def client_signings($ttl): signings as $s | ([$rpcs[] | select(.method == "Alloc.GetAllocs") | .answer.Allocs[]?] | last) as $alloc
  | ([$rpcs[] | select(.method == "Node.UpdateAlloc" and .answered != null and .answered < $s[-1].ms) | .answer.Index] | max) as $updated
  | {Index_is_always: ($s | map(.answer.Index) | unique | if length > 1 then "not the same" else .[0] as $index
        | [$alloc | {CreateIndex, AllocModifyIndex, "ModifyIndex when fetched": .ModifyIndex} | to_entries[] | select(.value == $index) | .key] end),
    Index_in_the_last_one: {less_than_that_of_its_last_update: ($s[-1].answer.Index < $updated), less_than_the_highest_of_an_allocation: ($s[-1].answer.Index < $on.index)},
    MinQueryIndex: ($s | map(.answer.Index - .body.MinQueryIndex) | unique | if . == [1] then "one below Index" else . end),
    shortest_ttl_seconds: $ttl,
    # Of the time between two questions; another number of times each pass.
    gaps: ($s | map(.ms) | . as $ms | [range(1; length) | ($ms[.] - $ms[. - 1]) / 1000] | if all(.[]; . >= $ttl / 2 and . <= $ttl / 2 + $ttl / 20 + 2)
      then "from half of the shortest TTL to a tenth of that and 2 s more" else {smallest: min, largest: max} end)};
def made_up(f): [$made_up[] | select(f)] | map({key: .name, value: one}) | from_entries;
{($run): (
  if $run == "route" then {
    http: ($http | map({key: .name, value: {status, body: (if (.name | startswith("claims")) then (.body | fromjson | .Claims) as $c
      | "the claims of identity \($ids | map(claims) | index([$c]) + 1)" else .body end)}}) | from_entries),
    client: client,
    identity: ($ids[0] | content),
    the_call: ([$calls[] | select(.header.ServiceMethod == "NodeIdentity.Renew")] | {
      from_the_server: (map(select(.dir == "s2c")) | length), fields: (map(select(.dir == "s2c") | .body | with_entries(select(.value | IN("", null, false, 0) | not)) | keys) | add | unique),
      answer: (map(select(.dir == "c2s") | {error: (.header.Error // ""), body}) | unique)}),
    # The heartbeat with the wish, against the one before it.
    the_heartbeat: (($beats | map(.body.ForceIdentityRenewal) | index(true)) as $i
      | (($beats[$i].ms - $beats[$i - 1].answered) / 1e3 - $beats[$i - 1].answer.HeartbeatTTL / 1e9) as $late
      | {number_after_the_route: ([$beats[] | select(.ms > $at.renew)] | map(.body.ForceIdentityRenewal) | index(true) + 1),
        when: (if ($late | fabs) < 0.5 then "when the last answer's HeartbeatTTL was over" else "\($late * 10 | round / 10) s from the end of the last answer's HeartbeatTTL" end)}),
    made_up: made_up(.step | IN("first", "again", "force", "both"))
  } elif $run == "short-ttl" then {
    pools: ($http | map({key: .name, value: "\(.status)\(if .body == "" then "" else ": \(.body)" end)"}) | from_entries),
    pools_after: ($pools[0] | map({key: .Name, value: .NodeIdentityTTL}) | from_entries),
    identity: ($ids[0] | content),
    client: (client + {new_identity_by_age: ($beats | after_two_thirds)}),
    # Asked about once a second.
    renewed_from: ({"beat-60-s": 60, "beat-120-s": 120} | with_entries(.key as $name | .value as $ttl
      | ([$made_up[] | select(.name == ($name | sub("beat"; "register"))) | .answer.SignedIdentity | claims.iat][0]) as $iat
      | ([$ages[] | select(.name == $name)]) as $all | ($all | map(.answer.SignedIdentity != null) | index(true)) as $i
      | (($all[$i].answer.SignedIdentity | claims.iat) - $iat) as $first | ($all[$i - 1].at / 1000 - $iat) as $last
      | .value = (if $first >= $ttl * 2 / 3 and $first <= $ttl * 2 / 3 + 3 and $last < $ttl * 2 / 3 + 1 then "two thirds of the TTL, to 3 s"
        else "after \($last) s none, after \($first) s one" end))),
    made_up: made_up(.step | IN("short", "both", "late"))
  } elif $run == "rotate" then {
    client: client,
    made_up: made_up(.step == "first"),
    # The made-up node's heartbeats with its first identity, over the whole run.
    kept: (if ($kept | length) < 20 then error("only \($kept | length) heartbeats kept")
      elif any($kept[]; .error == "not sent") then error("a heartbeat was not sent") else . end | {heartbeats: "20 or more", errors: ($kept | map(.error // empty) | unique), new_identities: ([$kept[] | select(.answer.SignedIdentity)] | length)}),
    cases: ($rotations | map(. as $r | ($at[.name]) as $from | ([$at[$rotations[].name], $at.end] | map(select(. > $from)) | min) as $to
      | {key: .name, value: {
        exit_code: .code, said: (if $r.code == 0 then "the new key" else (.text | lines) end),
        keys: (.keys | map(.State) | sort),
        client_heartbeats: ($beats | map(select(.ms > $from and .answered < $to) | "\(if .token | startswith("identity") then "identity" else .token end) -> \(if .answer.SignedIdentity then "a new identity" else "no identity" end)") | unique),
        task_identity: ([signings[] | select(.ms > $from and .ms < $to) | .answer.SignedIdentities[].JWT | kid] as $kids | ($r.keys | map(select(.State == "active"))[0].KeyID) as $active
          | if all($kids[]; . == $active) then "signed by the active key" else "signed by another key" end),
        node_in_the_http_api: {
          IdentitySigningKeyID: (if .before.IdentitySigningKeyID == .after.IdentitySigningKeyID then "the same after the forced renewal"
            elif .after.IdentitySigningKeyID == ($r.keys | map(select(.State == "active"))[0].KeyID) then "the active key after the forced renewal, not before" else "another" end),
          ModifyIndex: (if .before.ModifyIndex == .after.ModifyIndex then "the same" elif .after.ModifyIndex == ([$made_up[] | select(.step == "force.\($r.name)") | .answer.NodeModifyIndex][0]) then "that of the answer" else "another" end)},
        made_up: made_up(.step == "force.\($r.name)" or .step == "both.\($r.name)")}}) | from_entries)
  } elif $run == "index" then {
    client: client_signings(120),
    made_up: made_up(.step | IN("first", "secret-id", "third", "young", "aged")),
    # Each `Index` by all the numbers that it is the same as.
    states: ($states | map(. as $state | (.step | sub("index."; "")) as $name | ([$made_up[] | select(.step == "node") | .answer.Index][0]) as $node
      | ([.allocations[0] | to_entries[] | {key: "own \(.key)", value}] + [.allocations[1] // {} | to_entries[] | {key: "other \(.key)", value}]
        + [{key: "highest of all allocations", value: .index}] + (if $name == "node" then [{key: "the node's write", value: $node}] else [] end)) as $names
      | {key: $name, value: ([$made_up[] | select(.step == $state.step)] | map(.answer.Index as $index | .sent.body.MinQueryIndex as $min
        | {key: .name, value: (if .error then {error} else {
            Index: ($names + (if $min then [{key: "MinQueryIndex", value: $min}] else [] end) | map(select(.value == $index) | .key)),
            when: (if .ms < 1000 then "at once" elif .ms >= 3000 and .ms < 3500 then "after MaxQueryTime" else "\(.ms) ms" end),
            signed: (.answer.SignedIdentities // [] | length), rejected: (.answer.Rejections // [] | map(.Reason))} end)}) | from_entries)}) | from_entries)
  } else {
    client: ({
      request: (signings[0].body | del(.Identities) | .AuthToken |= token | .MinQueryIndex = "<index>"),
      an_entry: (signings[0].body.Identities[0] | .AllocID = "<uuid>"),
      asked: (signings | map(.body.Identities | names) | changes),
      signed: (signings | map(.answer.SignedIdentities // [] | names) | changes),
      errors: (signings | map(.error) | unique), Rejections: (signings | map(.answer.Rejections) | unique),
      tokens: (signings | map(.token) | unique)} + client_signings(60)),
    claims: (signings[0].answer.SignedIdentities | map({key: "\(.WorkloadIdentifier)/\(.IdentityName)", value: (.JWT | content)}) | from_entries),
    # The identity that a task has without asking, `default`, comes with its allocation.
    default_in_Alloc_GetAllocs: ($rpcs | map(select(.method == "Alloc.GetAllocs") | .answer.Allocs[]?.SignedIdentities)[0] | map_values(content)),
    same_key_as_the_node: (signings[0].answer.SignedIdentities | all(.[]; (.JWT | kid) == ($ids[0] | kid))),
    made_up: made_up(.step == "sign")
  } end)}
