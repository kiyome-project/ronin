# The calls that rpc-errors.sh makes in one step, for `xtask fixtures rpc-call`,
# those of servers-interop.sh (`writes`, `reads-both`, `write`, `behind`), and
# those of identity-interop.sh (`first` to `index`, and `status` to `tokens`),
# where $on also has the identities that node a got, `first` and `second`; and
# those of alloc-interop.sh (`get`, `get-waiting`), and those that
# node-interop.sh lists itself (`listed`):
#   jq -nc --arg step nodes|beats|calls|after|reads|... --argjson on '{"a": <allocation of node a>, "index": <index>}' \
#     -f rpc-errors-calls.jq
# Each right call is followed by the same one with one thing wrong. All nodes,
# their IDs and their secrets are made up.
def id($n): "00000000-0000-4000-8000-\("00000000000\($n)" | .[-12:])";
def secret($n): "5ec2e700-0000-4000-8000-\("00000000000\($n)" | .[-12:])";
def a: 1; def b: 2; def c: 3;
def wrong: secret(999);

def call($name; $method; $body): {name: $name, method: $method, body: $body};
def times($n): . as $s | reduce range($n) as $_ (""; . + $s);

# The least a node needs to be taken, and to be given an allocation.
def node($n): {
  ID: id($n), SecretID: secret($n), Name: "node-\($n)", Datacenter: "dc1", NodePool: "default", Status: "initializing", Attributes: {"kernel.name": "linux", "nomad.version": "2.0.7"},
  Drivers: {raw_exec: {Detected: true, Healthy: true}},
  NodeResources: {Cpu: {CpuShares: 4000, TotalCpuCores: 4}, Memory: {MemoryMB: 4096}, Disk: {DiskMB: 40960},
    Networks: [{Mode: "host", Device: "eth0", IP: "192.0.2.1", CIDR: "192.0.2.1/32", MBits: 1000}]}
};
# A device with an attribute of that value.
def device(value): .Node.NodeResources.Devices = [{Vendor: "v", Type: "t", Name: "n", Attributes: {deep: value}}];
def deep: reduce range(200) as $_ (1; [.]);
def register($name; $n; change): call($name; "Node.Register";
  {Region: "global", AuthToken: "", Node: node($n)} | change);
def beat($name; $n; change): call($name; "Node.UpdateStatus";
  {Region: "global", NodeID: id($n), AuthToken: secret($n), Status: "ready"} | change);
def read($name; change): call($name; "Node.GetClientAllocs";
  {Region: "global", NodeID: id(a), SecretID: secret(a), AuthToken: secret(a)} | change);
def fetch($name; change): call($name; "Alloc.GetAllocs";
  {Region: "global", AllowStale: true, AuthToken: secret(a), AllocIDs: [$on.a]} | change);
def update($name; change): call($name; "Node.UpdateAlloc";
  {Region: "global", AuthToken: secret(a), Alloc: [{ID: $on.a, NodeID: id(a), ClientStatus: "running"}]} | change);
def get($name; change): call($name; "Alloc.GetAlloc";
  {Region: "global", AuthToken: secret(a), AllocID: $on.a} | change);
def get_node($name; change): call($name; "Node.GetNode";
  {Region: "global", AuthToken: secret(a), NodeID: id(a)} | change);
# With that token alone, also where the request has a `SecretID` beside it.
def by($token): .body.AuthToken = $token | if .body.SecretID then .body.SecretID = "" else . end;
# Each identity that is asked for is one of the task `t`, unless the change says otherwise.
def sign($name; $names; change): call($name; "Alloc.SignIdentities"; {Region: "global", AllowStale: true, AuthToken: $on.first,
  Identities: ($names | map({AllocID: $on.a, WorkloadIdentifier: "t", WorkloadType: 0, IdentityName: ., InterpolatedWorkloadIdentifier: ""}))} | change);
# An identity with another signature.
def altered: split(".") | .[2] |= .[:100] + "AAAAAAAA" + .[108:] | join(".");
# Those that start together.
def together: map(.name) as $all | .[] | .with = $all;
def both(call): call, (call | .name += "-stale" | .body.AllowStale = true);
def waits($name; change): read($name; .AllowStale = true | .MinQueryIndex = $on.index | change);

if $step == "nodes" then
  register("register"; a; .),
  register("register-same-again"; a; .),
  register("register-b"; b; .),
  beat("beat"; a; .),
  beat("beat-same-again"; a; .),
  beat("beat-b"; b; .)
elif $step == "beats" then
  beat("beat-a"; a; .),
  beat("beat-b"; b; .)
elif $step == "calls" then
  register("register-c"; c; .),
  register("register-other-secret"; c; .Node.SecretID = wrong),
  beat("register-other-secret-then-old"; c; .),
  beat("register-other-secret-then-new"; c; .AuthToken = wrong),
  register("register-no-attributes"; 9; .Node.Attributes = {}),
  register("register-no-version"; 8; .Node.Attributes |= del(.["nomad.version"])),
  register("register-no-node"; 10; .Node = null),
  register("register-id-no-uuid"; 11; .Node.ID = "no-uuid"),
  register("register-secret-empty"; 12; .Node.SecretID = ""),
  register("register-status-odd"; 13; .Node.Status = "odd"),
  register("register-pool-unknown"; 14; .Node.NodePool = "unknown"),
  beat("register-pool-unknown-then-ready"; 14; .),
  register("register-pool-unknown-create"; 15; .Node.NodePool = "created" | .CreateNodePool = true),
  register("register-region-empty"; 16; .Region = ""),
  register("register-region-other"; 17; .Region = "elsewhere"),
  register("register-name-2-kib"; 18; .Node.Name = ("n" | times(2048))),
  register("register-class-2-kib"; 19; .Node.NodeClass = ("n" | times(2048))),
  register("register-datacenter-2-kib"; 20; .Node.Datacenter = ("n" | times(2048))),
  register("register-pool-2-kib"; 21; .Node.NodePool = ("n" | times(2048)) | .CreateNodePool = true),
  register("register-20000-attributes"; 22; .Node.Attributes += ([range(20000) | {key: "a\(.)", value: "v"}] | from_entries)),
  register("register-2-mib"; 23; .Node.Meta = {large: ("v" * 2097152)}),
  register("register-200-deep"; 24; device(deep)),
  register("register-200-deep-in-an-unknown-field"; 25; device({Unknown: deep})),
  beat("beat-secret-wrong"; a; .AuthToken = wrong),
  beat("beat-secret-empty"; a; .AuthToken = ""),
  beat("beat-node-unknown"; 99; .),
  read("read"; .),
  read("read-secret-wrong"; .SecretID = wrong | .AuthToken = wrong),
  read("read-secret-empty"; .SecretID = "" | .AuthToken = ""),
  read("read-node-unknown"; .NodeID = id(99) | .SecretID = secret(99) | .AuthToken = secret(99)),
  fetch("fetch"; .),
  fetch("fetch-secret-wrong"; .AuthToken = wrong),
  fetch("fetch-secret-empty"; .AuthToken = ""),
  fetch("fetch-unknown"; .AllocIDs = [id(98)]),
  fetch("fetch-none"; .AllocIDs = []),
  update("update"; .),
  update("update-secret-wrong"; .AuthToken = wrong),
  update("update-secret-empty"; .AuthToken = ""),
  update("update-node-unknown"; .Alloc[0].NodeID = id(99)),
  update("update-none"; .Alloc = []),
  update("update-unknown"; .Alloc[0].ID = id(98))
elif $step == "after" then
  # The index to wait from, and then a write that touches no allocation.
  read("read-after-updates"; .),
  register("register-before-the-waits"; 26; .)
elif $step == "writes" then
  # Each right, without `AllowStale` and with it.
  [both(register("register"; a; .Node.Status = "ready")), both(beat("beat"; a; .)), both(update("update"; .))] | together
elif $step == "reads-both" then
  [both(read("read"; .)), both(fetch("fetch"; .AllowStale = false)),
    # Longer than a server looks for a leader.
    both(waits("wait"; .AllowStale = false | .MaxQueryTime = 10000000000)),
    both(waits("wait-ahead"; .AllowStale = false | .MaxQueryTime = 10000000000 | .MinQueryIndex += 1000000))] | together
elif $step == "write" then
  update("write"; .)
elif $step == "behind" then
  # The first shows how far the server's own state is, the others ask from the write on.
  [read("behind-at-once"; .AllowStale = true), waits("behind-stale"; .MaxQueryTime = 5000000000),
    waits("behind"; .AllowStale = false | .MaxQueryTime = 5000000000)] | together
elif $step == "first" then
  register("register"; a; .Node.Status = "ready")
elif $step == "again" then
  beat("beat"; a; .AuthToken = $on.first),
  beat("beat-with-the-secret"; a; .),
  register("register-again"; a; .Node.Status = "ready" | .AuthToken = $on.first),
  register("register-again-with-the-secret"; a; .Node.Status = "ready" | .AuthToken = secret(a))
elif $step == "force" then
  beat("force"; a; .AuthToken = $on.first | .ForceIdentityRenewal = true)
elif $step == "keep" then
  beat("keep"; a; .AuthToken = $on.first)
elif $step == "short" then
  register("register-60-s"; a; .Node.Status = "ready" | .Node.NodePool = "ttl-60-s"),
  register("register-120-s"; b; .Node.Status = "ready" | .Node.NodePool = "ttl-120-s")
elif $step == "until" then
  beat("beat-60-s"; a; .AuthToken = $on.first),
  beat("beat-120-s"; b; .AuthToken = $on.other)
elif $step == "both" then
  (beat("beat"; a; .), read("read"; .)) | (.name += "-old" | by($on.first)), (.name += "-new" | by($on.second)), (.name += "-secret" | by(secret(a)))
elif $step == "late" then
  (beat("late-beat"; a; .), read("late-read"; .)) | (.name += "-old" | by($on.first)), (.name += "-secret" | by(secret(a)))
elif $step == "third" then
  # A node whose identity soon has less than a third of its time left.
  register("register-b"; b; .Node.Status = "ready" | .Node.NodePool = "ttl-60-s")
elif $step == "young" or $step == "aged" then
  register("register-\($step)"; b; .Node.Status = "ready" | .Node.NodePool = "ttl-60-s" | .AuthToken = $on.other)
elif $step == "secret-id" then
  read("read-with-the-secret-id-alone"; .AuthToken = "")
elif $step == "node" then
  register("register-c"; c; .Node.Status = "ready")
elif $step == "look" then
  beat("beat"; a; .AuthToken = $on.first),
  read("look"; .)
elif $step == "index" then
  # What `Index` is: $on.known is the `AllocModifyIndex` of $on.a, $on.index
  # the highest index of an allocation, $on.b another allocation of the node.
  def wait: .MaxQueryTime = 3000000000;
  def unknown: .Identities[0].AllocID = id(98);
  def two($first; $second): .Identities = [(.Identities[0] | .AllocID = ($first, $second))];
  [sign("own"; ["extra"]; .),
    sign("own-min-1"; ["extra"]; .MinQueryIndex = 1),
    sign("own-min-below"; ["extra"]; .MinQueryIndex = $on.known - 1),
    sign("own-min-same"; ["extra"]; .MinQueryIndex = $on.known | wait),
    sign("own-min-highest"; ["extra"]; .MinQueryIndex = $on.index | wait),
    sign("own-min-above"; ["extra"]; .MinQueryIndex = $on.index + 1000000 | wait),
    sign("unknown"; ["extra"]; unknown),
    sign("unknown-min-1"; ["extra"]; unknown | .MinQueryIndex = 1),
    sign("unknown-min-highest"; ["extra"]; unknown | .MinQueryIndex = $on.index | wait),
    (if $on.b then
      sign("other"; ["extra"]; .Identities[0].AllocID = $on.b),
      sign("own-and-other"; ["extra"]; two($on.a; $on.b)),
      sign("other-and-own"; ["extra"]; two($on.b; $on.a)),
      sign("own-and-other-min-same"; ["extra"]; two($on.a; $on.b) | .MinQueryIndex = $on.known | wait),
      sign("own-and-unknown"; ["extra"]; two($on.a; id(98)))
    else empty end)] | together
elif $step == "sign" then
  sign("sign"; ["extra"]; .),
  sign("sign-with-the-secret"; ["extra"]; .AuthToken = secret(a)),
  sign("sign-without-ttl"; ["plain"]; .),
  sign("sign-unknown-allocation"; ["extra"]; .Identities[0].AllocID = id(98)),
  sign("sign-unknown-task"; ["extra"]; .Identities[0].WorkloadIdentifier = "other"),
  sign("sign-unknown-name"; ["other"]; .),
  sign("sign-default"; ["default"]; .),
  sign("sign-one-right-one-wrong"; ["extra", "other"]; .),
  sign("sign-none"; []; .),
  sign("sign-token-wrong"; ["extra"]; .AuthToken = wrong),
  sign("sign-token-altered"; ["extra"]; .AuthToken |= altered),
  sign("sign-token-empty"; ["extra"]; .AuthToken = "")
elif $step == "status" then
  # $on.entries: pairs of a name in $on, or `unknown`, and a client status.
  update("update"; .Alloc = [$on.entries[] | {ID: ($on[.[0]] // id(98)), NodeID: id(a), ClientStatus: .[1], ClientDescription: "sent with \(.[1])"}])
elif $step == "status-b" then
  # Node b, for its own allocation.
  update("update-b"; .AuthToken = secret(b) | .Alloc = [{ID: $on.b, NodeID: id(b), ClientStatus: "running"}])
elif $step == "quiet" then
  # Nothing is written meanwhile. Of the allocation a $on has `created` <
  # `changed` < `written`, its CreateIndex, AllocModifyIndex and ModifyIndex;
  # `highest` is the ModifyIndex of c, the last one written.
  def ids($all): .AllocIDs = $all;
  def min($i): .MinQueryIndex = $i | .MaxQueryTime = 3000000000;
  [fetch("fetch-min-created-less-1"; min($on.created - 1)),
    fetch("fetch-min-created"; min($on.created)),
    fetch("fetch-min-changed-less-1"; min($on.changed - 1)),
    fetch("fetch-min-changed"; min($on.changed)),
    fetch("fetch-min-written-less-1"; min($on.written - 1)),
    fetch("fetch-min-written"; min($on.written)),
    fetch("fetch-min-highest"; min($on.highest)),
    fetch("fetch-min-highest-time-0"; .MinQueryIndex = $on.highest),
    fetch("fetch-known-and-unknown"; ids([$on.a, id(98)])),
    fetch("fetch-unknown-and-known"; ids([id(98), $on.a])),
    fetch("fetch-known-and-unknown-min-written-less-1"; ids([$on.a, id(98)]) | min($on.written - 1)),
    fetch("fetch-known-and-unknown-min-written"; ids([$on.a, id(98)]) | min($on.written)),
    fetch("fetch-unknown-min-written"; ids([id(98)]) | min($on.written)),
    sign("sign-min-highest-time-0"; ["extra"]; .MinQueryIndex = $on.highest),
    sign("sign-unknown-min-highest-time-0"; ["extra"]; .Identities[0].AllocID = id(98) | .MinQueryIndex = $on.highest)
  ] | together
elif $step == "waiting" or $step == "creating" then
  # Longer than the writes take that the script makes meanwhile.
  def min: .MinQueryIndex = $on.highest | .MaxQueryTime = 60000000000;
  [fetch("fetch-own"; min),
    fetch("fetch-own-and-unknown"; min | .AllocIDs += [id(98)]),
    fetch("fetch-unknown"; min | .AllocIDs = [id(98)]),
    fetch("fetch-changed-later"; min | .AllocIDs = [$on.d]),
    sign("sign-own"; ["extra"]; min),
    sign("sign-unknown"; ["extra"]; min | .Identities[0].AllocID = id(98))] | together
elif $step == "lists" then
  # The same for two allocations in one request, and for one that the server changes.
  def min: .MinQueryIndex = $on.highest | .MaxQueryTime = 60000000000;
  [fetch("fetch-two"; min | .AllocIDs = [$on.d, $on.c]),
    fetch("fetch-own-and-unknown"; min | .AllocIDs += [id(98)]),
    fetch("fetch-stopped"; min | .AllocIDs = [$on.d]),
    sign("sign-stopped"; ["extra"]; min | .Identities[0].AllocID = $on.d)] | together
elif $step == "get" or $step == "get-waiting" then
  # $on.index is the ModifyIndex of the allocation a, $on.node that of its node;
  # `highest` and `highest_node` those of another one, written last.
  def none: .AllocID = id(98);
  def no_node: .NodeID = id(99);
  def min($i): .MinQueryIndex = $i | .MaxQueryTime = (if $step == "get" then 3000000000 else 30000000000 end);
  (if $step == "get" then
    [((get("alloc"; .), get_node("node"; .)) | ., (.name += "-by-identity" | by($on.first))),
      get("alloc-min-below"; min($on.index - 1)),
      get("alloc-min-same"; min($on.index)),
      get("alloc-min-highest"; min($on.highest)),
      get("alloc-unknown"; none),
      get("alloc-unknown-min-below-highest"; none | min($on.highest - 1)),
      get("alloc-unknown-min-highest"; none | min($on.highest)),
      get("alloc-id-empty"; .AllocID = ""),
      get("alloc-id-no-uuid"; .AllocID = "no-uuid"),
      get_node("node-min-below"; min($on.node - 1)),
      get_node("node-min-same"; min($on.node)),
      get_node("node-min-highest"; min($on.highest_node)),
      get_node("node-unknown"; no_node),
      get_node("node-unknown-min-below-highest"; no_node | min($on.highest_node - 1)),
      get_node("node-unknown-min-highest"; no_node | min($on.highest_node)),
      get_node("node-id-empty"; .NodeID = ""),
      get_node("node-id-no-uuid"; .NodeID = "no-uuid")]
  else
    [get("alloc-waits"; min($on.highest)),
      get("alloc-unknown-waits"; none | min($on.highest)),
      get_node("node-waits"; min($on.highest_node)),
      get_node("node-unknown-waits"; no_node | min($on.highest_node))]
  end) | together
elif $step == "listed" then
  # $on is a list of {name, do, n}, what each is, of node n, and `node` and
  # `body`, what is otherwise there; an update has `allocs` and their `status`.
  [$on[] | . as $c | (
    if .do == "register" then register(.name; .n; .Node *= ($c.node // {}))
    elif .do == "beat" then beat(.name; .n; .)
    elif .do == "read" then read(.name; .NodeID = id($c.n) | .SecretID = secret($c.n) | .AuthToken = secret($c.n))
    else call(.name; "Node.UpdateAlloc"; {Region: "global", AuthToken: secret($c.n),
      Alloc: [$c.allocs[] | {ID: ., NodeID: id($c.n), ClientStatus: $c.status}]}) end)
    | .body *= ($c.body // {})] | if $on[0].together then together else .[] end
elif $step == "tokens" then
  register("register-token-wrong"; a; .Node.Status = "ready" | .AuthToken = wrong),
  register("register-token-altered"; a; .Node.Status = "ready" | .AuthToken = ($on.first | altered))
else
  [
    waits("wait-0"; .MaxQueryTime = 0),
    waits("wait-negative"; .MaxQueryTime = -5000000000),
    waits("wait-5-s"; .MaxQueryTime = 5000000000),
    waits("wait-8-min"; .MaxQueryTime = 480000000000),
    waits("wait-20-min"; .MaxQueryTime = 1200000000000),
    waits("wait-ahead-stale"; .MaxQueryTime = 5000000000 | .MinQueryIndex += 1000000),
    waits("wait-ahead"; .MaxQueryTime = 5000000000 | .MinQueryIndex += 1000000 | .AllowStale = false),
    fetch("wait-fetch-unknown"; .AllocIDs = [id(98)] | .MaxQueryTime = 5000000000 | .MinQueryIndex = $on.index)
  ] | together
end
