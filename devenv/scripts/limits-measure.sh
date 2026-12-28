#!/bin/sh
# What small requests cost a ronin agent in memory and time (request limits
# plan, Tasks 1 to 6), and what allocations of a large job do (node
# registration plan, Task 2: shared-job). Each case runs against a fresh
# `ronin agent -dev` on loopback, sizes going up; a series ends when the agent
# was killed or went over 3 GiB. Prints a Markdown table.
#   ./dev cargo build --release --locked --package ronin
#   MEMORY=4g ./dev devenv/scripts/limits-measure.sh [CASE...]
# Cases (default all): empty-tasks validate-update plan-count defaults
# object-sizes children honest-save lists config full-body versions names
# shared-job
#
# MB are 10^6 bytes. "Before" and "after" are VmRSS, "peak" is VmHWM, the
# kernel's own high-water mark, reset before each request through clear_refs.
# memory.peak of the container, on the last line, includes this script and
# the page cache.
set -eu
[ "$(cat /sys/fs/cgroup/memory.max)" != max ] && [ "$(cat /sys/fs/cgroup/memory.swap.max)" = 0 ] || {
    echo "limits-measure: needs a container with a memory limit and no swap: MEMORY=4g ./dev $0" >&2
    exit 1
}
bin="${CARGO_TARGET_DIR:-target}/release/ronin"
[ -x "$bin" ] || {
    echo "limits-measure: no $bin: ./dev cargo build --release --locked --package ronin" >&2
    exit 1
}
[ $# -gt 0 ] || set -- empty-tasks validate-update plan-count defaults object-sizes children honest-save lists config full-body versions names shared-job
python3 -I - "$bin" "$@" <<'PY'
import glob, gzip, hashlib, http.client, io, json, subprocess, sys, tarfile, tempfile, time

BIN, CASES = sys.argv[1], sys.argv[2:]
CAPTURE = "fixtures/wire/rpc/nomad-2.0.7/snapshot.snap"
STOP_MB = 3072
MB = 1e6


class Agent:
    def __init__(self, *flags):
        self.flags = flags or ("-dev",)

    def __enter__(self):
        self.log = tempfile.NamedTemporaryFile("r")
        self.p = subprocess.Popen([BIN, "agent", *self.flags], stderr=open(self.log.name, "w"))
        for _ in range(300):
            if "HTTP API on http://127.0.0.1:4646" in open(self.log.name).read():
                return self
            if self.p.poll() is not None:
                break
            time.sleep(0.1)
        self.p.kill()
        sys.exit("the agent did not start: " + open(self.log.name).read())

    def __exit__(self, *_):
        self.p.kill()
        self.p.wait()

    def mem(self, key="VmRSS"):
        """MB (10^6 bytes) of /proc/<pid>/status; None once the agent is gone."""
        for line in open(f"/proc/{self.p.pid}/status"):
            if line.startswith(key + ":"):
                return int(line.split()[1]) * 1024 / MB
        return None

    def rest(self):
        return self.mem() or sys.exit("the agent died between two requests")

    def ask(self, method, path, body=None):
        """(status, answer); the status is None when the agent died of it."""
        c = http.client.HTTPConnection("127.0.0.1", 4646, timeout=900)
        try:
            c.request(method, path, body)
            r = c.getresponse()
            return r.status, r.read()
        except OSError as e:
            return None, str(e).encode()
        except http.client.HTTPException as e:
            return None, repr(e).encode()
        finally:
            c.close()

    def ok(self, *request):
        status, answer = self.ask(*request)
        if status != 200:
            sys.exit(f"{request[:2]}: {status} {answer[:300]!r}")
        return answer

    def lead(self):
        """Waits until the server leads and has applied its log."""
        for _ in range(600):
            if self.ask("GET", "/v1/operator/snapshot")[0] == 200:
                return
            time.sleep(0.5)
        sys.exit("no leader")

    def settle(self):
        """Waits until no evaluation is pending."""
        for _ in range(600):
            if self.ok("GET", "/v1/evaluations?filter=Status+%3D%3D+%22pending%22") == b"[]":
                return
            time.sleep(0.5)
        sys.exit("evaluations stay pending")


def row(*cells):
    print("| " + " | ".join(str(c) for c in cells) + " |", flush=True)


def measure(agent, what, method, path, body, need_ok=False):
    """One request: a row of the table. Returns the answer, None to stop:
    the agent died, went over STOP_MB, or did not answer 200 with need_ok."""
    rest = agent.rest()
    with open(f"/proc/{agent.p.pid}/clear_refs", "w") as f:
        f.write("5")
    start = time.monotonic()
    status, answer = agent.ask(method, path, body)
    took = time.monotonic() - start
    peak = agent.mem("VmHWM")
    time.sleep(1)
    after = agent.mem()
    if status is None or peak is None or after is None:
        killed = agent.p.poll()
        row(what, len(body or b""), f"{rest:.0f}", f"no answer (agent exit {killed})", "-", f"{took:.2f}", "-", "-")
        return None
    text = answer[:90].decode("utf-8", "replace").replace("|", "\\|").replace("\n", " ") if status != 200 else ""
    row(what, len(body or b""), f"{rest:.0f}", f"{peak:.0f}", f"{after:.0f}", f"{took:.2f}", len(answer), f"{status} {text}")
    return answer if peak < STOP_MB and (status == 200 or not need_ok) else None


def series(cases):
    for case in cases:
        with Agent() as agent:
            if measure(agent, *case) is None:
                return


def as_json(value):
    return json.dumps(value, separators=(",", ":")).encode()


# Just enough msgpack: maps, arrays, short strings and positive integers.
def pack(v):
    if isinstance(v, bytes):
        return v
    if isinstance(v, str):
        return b"\xda" + len(v.encode()).to_bytes(2, "big") + v.encode()
    if isinstance(v, list):
        return b"\xdd" + len(v).to_bytes(4, "big") + b"".join(map(pack, v))
    if isinstance(v, dict):
        return b"\xdf" + len(v).to_bytes(4, "big") + b"".join(pack(k) + pack(x) for k, x in v.items())
    return b"\xce" + v.to_bytes(4, "big")


def archive(state):
    meta = json.dumps({"Version": 1, "ID": "1-50-0", "Index": 50, "Term": 1, "Peers": "kA==",
                       "Configuration": {"Servers": []}, "ConfigurationIndex": 1, "Size": len(state)}).encode()
    sums = "".join(f"{hashlib.sha256(d).hexdigest()}  {n}\n" for n, d in (("meta.json", meta), ("state.bin", state)))
    buf = io.BytesIO()
    with gzip.GzipFile(fileobj=buf, mode="wb", compresslevel=6) as gz, tarfile.open(fileobj=gz, mode="w") as tar:
        for name, data in (("meta.json", meta), ("state.bin", state), ("SHA256SUMS", sums.encode())):
            info = tarfile.TarInfo(name)
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))
    return buf.getvalue()


def state_bin(snap):
    with tarfile.open(fileobj=io.BytesIO(snap), mode="r:gz") as tar:
        return tar.extractfile("state.bin").read()


def end_of(b, i):
    """The end of the msgpack value at b[i]."""
    c, i, items = b[i], i + 1, 0
    size = lambda n: int.from_bytes(b[i:i + n], "big")
    if 0x80 <= c < 0x90:
        items = 2 * (c & 15)
    elif 0x90 <= c < 0xA0:
        items = c & 15
    elif 0xA0 <= c < 0xC0:
        return i + (c & 31)
    elif 0xC4 <= c <= 0xC6 or 0xD9 <= c <= 0xDB:
        n = 1 << (c - (0xC4 if c < 0xD0 else 0xD9))
        return i + n + size(n)
    elif 0xCA <= c <= 0xCB:
        return i + (4 << (c - 0xCA))
    elif 0xCC <= c <= 0xD3:
        return i + (1 << (c - 0xCC) % 4)
    elif 0xDC <= c <= 0xDF:
        n = 2 << (c & 1)
        items = size(n) * (1 if c < 0xDE else 2)
        i += n
    elif 0xC7 <= c <= 0xC9 or 0xD4 <= c <= 0xD8:
        sys.exit("msgpack extension in the capture")
    for _ in range(items):
        i = end_of(b, i)
    return i


def records(b):
    i = end_of(b, 0)
    while i < len(b):
        end = end_of(b, i + 1)
        yield b[i], b[i + 1:end]
        i = end


def task(name):
    return {"Name": name, "Driver": "raw_exec"}


def job(id_, groups, **more):
    return {"ID": id_, "Name": id_, "Type": "service", "Datacenters": ["*"], "TaskGroups": groups, **more}


def restored(what, snap, objects, copies):
    """A save restored into a fresh agent: what its objects take at rest."""
    size = len(state_bin(snap))
    with Agent() as agent:
        before = agent.rest()
        if measure(agent, f"{what}: restore of its save", "PUT", "/v1/operator/snapshot", snap, True) is None:
            return
        held = (agent.rest() - before) * MB
        print(f"\n{what}: state.bin {size} bytes, at rest {held:.0f} bytes more, {held / size:.1f} times; "
              f"each of {objects} x {copies}: {size / objects / copies:.0f} bytes encoded, "
              f"{held / objects / copies:.0f} in memory\n", flush=True)


def written(what, objects, copies, writes):
    """Makes `writes`, then saves and restores the state."""
    with Agent() as agent:
        before = agent.rest()
        for w in writes:
            agent.ok(*w)
        agent.settle()
        print(f"\n{what}: the agent that took the writes grew from {before:.0f} to {agent.rest():.0f} MB\n", flush=True)
        snap = agent.ok("GET", "/v1/operator/snapshot")
    restored(what, snap, objects, copies)


def empty_tasks():
    def crafted(n):
        groups = [{"Name": "g", "Tasks": b"\xdd" + n.to_bytes(4, "big") + b"\x80" * n}]
        return archive(b"\x80\x01" + pack({"ID": "bomb", "Namespace": "default", "TaskGroups": groups}))
    series((f"(a) restore, {n} empty tasks", "PUT", "/v1/operator/snapshot", crafted(n)) for n in (100_000, 300_000, 1_000_000))


def validate_update():
    series((f"(b) validate, 10 KB Update, {n} groups", "PUT", "/v1/validate/job",
            as_json({"Job": job("u", [{}] * n, Update={"x": "x" * 10_000})})) for n in (1000, 3000, 10_000))


def plan_count():
    def cases(sizes):
        for name, count in sizes:
            groups = [{"Name": "n" * name, "Count": count, "Tasks": [task("t")]}]
            yield (f"(c) plan, group name of {name} bytes, Count {count}", "PUT", "/v1/job/p/plan", as_json({"Job": job("p", groups)}))
    series(cases([(10_000, 1000), (10_000, 2000), (10_000, 4000)]))
    # The most that `job_max_count` and a name limit of 1024 bytes let pass.
    series(cases([(16, 12_500), (16, 25_000), (16, 50_000)]))
    series(cases([(1024, 50_000)]))


def defaults():
    """`{}` as a task: up to the 2 MB a body may have."""
    def cases():
        for groups, tasks in ((1000, 10), (1, 10_000), (1, 100_000), (1, 600_000)):
            yield (f"validate, {groups} groups of {tasks} tasks, all {{}}", "PUT", "/v1/validate/job",
                   as_json({"Job": job("d", [{"Tasks": [{}] * tasks}] * groups)}))
    series(cases())


def object_sizes():
    def jobs(groups):
        return [("PUT", "/v1/jobs", as_json({"Job": job(f"j{i}", groups)})) for i in range(100)]
    # A job and its version are two records.
    written("(d) 100 jobs, one group of 1000 minimal tasks; a task", 100_000, 2,
            jobs([{"Name": "g", "Count": 0, "Tasks": [task(f"t{i}") for i in range(1000)]}]))
    written("(d) 100 jobs, 1000 minimal groups of one task; a group", 100_000, 2,
            jobs([{"Name": f"g{i}", "Count": 0, "Tasks": [task("t")]} for i in range(1000)]))
    groups = [{"Name": f"g{i}", "Count": 1, "Tasks": [task("t")]} for i in range(1000)]
    written("(d) a job of 1000 groups evaluated 200 times; an evaluate", 200, 1,
            [("PUT", "/v1/jobs", as_json({"Job": job("e", groups)}))]
            + [("PUT", "/v1/job/e/evaluate", b'{"JobID":"e"}')] * 200)


def children():
    parent = job("parent", [{"Name": "g", "Count": 1, "Tasks": [task(f"t{i}") for i in range(1000)]}],
                 Type="batch", ParameterizedJob={})
    written("a parent of 1000 minimal tasks dispatched 200 times; a child", 200, 1,
            [("PUT", "/v1/jobs", as_json({"Job": parent}))] + [("PUT", "/v1/job/parent/dispatch", b"{}")] * 200)


def lists():
    """As many objects in lists as a job may have, 100 000 with its group and
    its task, and the diff of two such jobs, which a registration makes too."""
    n = 99_998
    services = job("l", [{"Name": "g", "Tasks": [{**task("t"), "Services": [{}] * n}]}])
    constraints = lambda items: job("l", [{"Name": "g", "Tasks": [task("t")]}], Constraints=items)
    digits = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"
    number = lambda i: digits[i // 3844] + digits[i // 62 % 62] + digits[i % 62]
    alike = constraints([{}] * n)
    for what, body in (("Services", services), ("Constraints", alike)):
        series([(f"validate, {n} {what}, all {{}}", "PUT", "/v1/validate/job", as_json({"Job": body})),
                (f"plan with Diff, {n} {what}, all {{}}", "PUT", "/v1/job/l/plan", as_json({"Job": body, "Diff": True}))])
    first, second = (constraints([{key: number(i)} for i in range(n)]) for key in ("LTarget", "RTarget"))
    for what, one, other in (("the same", alike, alike), ("different", first, second)):
        with Agent() as agent:
            measure(agent, f"register, {n} Constraints", "PUT", "/v1/jobs", as_json({"Job": one}))
            agent.settle()
            measure(agent, f"plan with Diff, {what} {n} Constraints", "PUT", "/v1/job/l/plan", as_json({"Job": other, "Diff": True}))
            measure(agent, f"register, {what} {n} Constraints", "PUT", "/v1/jobs", as_json({"Job": other}))


def config():
    """2 MB of small objects in a task's Config."""
    body = as_json({"Job": job("c", [{"Name": "g", "Tasks": [{**task("t"), "Config": {"l": [{"a": 0}] * 250_000}}]}])})
    for what, method, path in (("validate", "PUT", "/v1/validate/job"), ("plan", "PUT", "/v1/job/c/plan"),
                               ("register", "PUT", "/v1/jobs")):
        series([(f'{what}, a Config of 250000 objects {{"a":0}}', method, path, body)])


def full_job(checks, config):
    return job("f", [{"Name": "g", "Tasks": [{**task("t"), "Services": [{"Checks": checks}], "Config": {"l": config}}]}])


def full_body():
    """The most that was found for a body of 2 MB: all the objects in lists that
    a job may have, as empty checks, and the rest of the body in a Config. Then
    the diff with a stored job that is as large as a registration may be."""
    body = full_job([{}] * 99_997, [{"a": 0}] * 223_000)
    for what, path, more in (("validate", "/v1/validate/job", {}), ("plan", "/v1/job/f/plan", {}),
                             ("plan with Diff", "/v1/job/f/plan", {"Diff": True})):
        series([(f"{what}, 99997 empty Checks and a Config", "PUT", path, as_json({"Job": body, **more}))])
    stored, other = full_job([{}] * 58_000, [{"a": 0}] * 239_000), full_job([{"Name": "x"}] * 99_997, [{"b": 0}] * 85_000)
    with Agent() as agent:
        measure(agent, "register 58000 empty Checks and a Config", "PUT", "/v1/jobs", as_json({"Job": stored}))
        agent.settle()
        measure(agent, "plan with Diff, 99997 other Checks and a Config", "PUT", "/v1/job/f/plan", as_json({"Job": other, "Diff": True}))


def config_job(config):
    return job("f", [{"Name": "g", "Tasks": [{**task("t"), "Config": config}]}])


def versions():
    """All the versions that are kept of a job, 6, each as large as it can be
    registered and unlike the one before; read by an agent that restored them,
    so that it has no freed memory of the registrations to use again. In the
    second pair all that differs are the fields of one object."""
    checks = full_job([{}] * 58_000, [{"a": 0}] * 239_000), full_job([{"Name": "x"}] * 57_000, [{"b": 0}] * 165_000)
    fields = config_job({"l": [0] * 1_040_000}), config_job({"m": [0] * 1_040_000})
    for what, jobs in ("checks", checks), ("fields", fields):
        with Agent() as agent:
            for i in range(6):
                measure(agent, f"register version {i}, {what}", "PUT", "/v1/jobs", as_json({"Job": jobs[i % 2]}))
            agent.settle()
            snap = agent.ok("GET", "/v1/operator/snapshot")
        for query in ("", "?diffs=true", "?diffs=true&diff_version=0"):
            with Agent() as agent:
                agent.ok("PUT", "/v1/operator/snapshot", snap)
                measure(agent, f"6 versions, {what}{query}", "GET", "/v1/job/f/versions" + query, None)
        with Agent() as agent:
            agent.ok("PUT", "/v1/operator/snapshot", snap)
            measure(agent, f"plan with Diff against version 5, {what}", "PUT", "/v1/job/f/plan", as_json({"Job": jobs[0], "Diff": True}))


def deep(levels, member, objects):
    config = [{member: 0}] * objects
    for _ in range(levels):
        config = {"d": config}
    return config_job(config)


def names():
    """Registrations whose diff repeats what is sent: an object 90 levels deep,
    beside a flat one of the same size, and a list with a long name."""
    for what, levels in ("flat", 1), ("90 levels deep", 90):
        with Agent() as agent:
            measure(agent, f"register, a Config {what}", "PUT", "/v1/jobs", as_json({"Job": deep(levels, "a", 249_000)}))
            agent.settle()
            measure(agent, f"plan with Diff, another Config {what}", "PUT", "/v1/job/f/plan", as_json({"Job": deep(levels, "b", 249_000), "Diff": True}))
            measure(agent, f"register, another Config {what}", "PUT", "/v1/jobs", as_json({"Job": deep(levels, "b", 249_000)}))
    for items in (30_000, 100_000, 300_000):
        with Agent() as agent:
            for name in "k", "l":
                if measure(agent, f"register, a list of {items} items with a name of 5000 bytes", "PUT", "/v1/jobs",
                           as_json({"Job": config_job({name * 5000: [0] * items})})) is None:
                    return
            if measure(agent, f"plan with Diff of the first of the two, {items} items", "PUT", "/v1/job/f/plan",
                       as_json({"Job": config_job({"k" * 5000: [0] * items}), "Diff": True})) is None:
                return
    # A name of 1 MB: whoever reads it once for each item reads 500 GB.
    numbers, objects = (as_json({"Job": config_job({"k" * 1_000_000: items})}) for items in ([0] * 490_000, [{}] * 330_000))
    for what, second in ("the same again", numbers), ("objects under that name", objects):
        with Agent() as agent:
            agent.ok("PUT", "/v1/jobs", numbers)
            measure(agent, f"register, 490000 numbers with a name of 1 MB, then {what}", "PUT", "/v1/jobs", second)


def shared_job():
    """A job of 2 MB with 20 allocations on a node of the capture: when they are
    placed; when a server starts again on its log, when each is stopped and
    replaced, and when the server starts on a snapshot of its own; and when a
    client restores its save. A job of small objects is over the limit of that."""
    node = b"".join(b"\x00" + r for k, r in records(state_bin(open(CAPTURE, "rb").read())) if k == 0)

    def place(agent, config):
        """The evaluated registration on that node; the MB before it."""
        t = {**task("t"), "Resources": {"CPU": 1, "MemoryMB": 10}, "Config": {"l": config}}
        group = {"Name": "g", "Count": 20, "EphemeralDisk": {"SizeMB": 10}, "Tasks": [t]}
        agent.ok("PUT", "/v1/operator/snapshot", archive(b"\x80" + node))
        before = agent.rest()
        measure(agent, "register a job of 2 MB with Count 20", "PUT", "/v1/jobs", as_json({"Job": job("s", [group])}))
        agent.settle()
        return before

    def held(agent, what, before, count=20):
        allocs = json.loads(agent.ok("GET", "/v1/job/s/allocations"))
        assert len(allocs) == count, f"{len(allocs)} allocations"
        print(f"\n{what}: {before:.0f} MB before, {agent.mem('VmHWM'):.0f} at the peak, {agent.rest():.0f} at rest\n", flush=True)
        return allocs

    with tempfile.TemporaryDirectory() as data:
        server = lambda: Agent("-server", "-bootstrap-expect=1", "-bind=127.0.0.1", "-data-dir=" + data)
        with server() as agent:
            agent.lead()
            before = place(agent, [{"a": 0}] * 249_000)
            allocs = held(agent, "20 allocations placed", before)
        with server() as agent:
            agent.lead()
            held(agent, "started again on the log", before)
            for a in allocs:
                agent.ok("PUT", f"/v1/allocation/{a['ID']}/stop", b"")
                agent.settle()
            held(agent, "each stopped and replaced", before, 40)
            # As many entries as start a snapshot (`snapshot_threshold`).
            for _ in range(8200):
                agent.ok("PUT", "/v1/operator/scheduler/configuration", b"{}")
            # The pairs of a snapshot end with the .json (`raft/machine.rs`).
            for _ in range(600):
                if snaps := glob.glob(f"{data}/**/{'[0-9]' * 20}.json", recursive=True):
                    break
                time.sleep(0.5)
            else:
                sys.exit("no snapshot")
            held(agent, "a snapshot of its own written", before, 40)
        print("its snapshot:", len(state_bin(open(max(snaps)[:-4] + "snap", "rb").read())), "bytes of state.bin")
        with server() as agent:
            agent.lead()
            held(agent, "started again on that snapshot", before, 40)
    with Agent() as agent:
        held(agent, "20 allocations of a job of texts placed", place(agent, ["x" * 16] * 100_000))
        snap = agent.ok("GET", "/v1/operator/snapshot")
    with Agent() as agent:
        before = agent.rest()
        measure(agent, "restore of its save", "PUT", "/v1/operator/snapshot", snap)
        held(agent, "its save restored", before)


def honest_save():
    """10 000 copies of the capture's job `features`, with 3 allocations each."""
    capture = list(records(state_bin(open(CAPTURE, "rb").read())))
    of = lambda kind: next(r for k, r in capture if k == kind and b"features" in r and b"features2" not in r)
    uuid = lambda n: b"%08x-0000-4000-8000-%012x" % (n, n)
    id_of = lambda r: r[r.index(b"\xa2ID\xda\x00\x24") + 6:][:36]
    alloc, ev = of(4), of(3)
    out = bytearray(b"\x80")
    for n in range(10_000):
        name = b"j%07d" % n
        for kind in (1, 9, 7):
            out += bytes([kind]) + of(kind).replace(b"features", name)
        out += b"\x03" + ev.replace(b"features", name).replace(id_of(ev), uuid(n))
        for a in range(3):
            out += b"\x04" + alloc.replace(b"features", name).replace(id_of(alloc), uuid(10_000 + 3 * n + a))
    snap = archive(bytes(out))
    print(f"\n(e) state.bin {len(out)} bytes, archive {len(snap)} bytes\n", flush=True)
    del out  # so that a small container has its memory for the agent
    with Agent() as agent:
        if measure(agent, "(e) restore, 10 000 jobs with 3 allocations each", "PUT", "/v1/operator/snapshot", snap, True) is None:
            return
        saved = measure(agent, "(f) save of that state", "GET", "/v1/operator/snapshot", None, True)
        if saved is None:
            return
        print(f"\n(f) state.bin saved: {len(state_bin(saved))} bytes\n", flush=True)
        if measure(agent, "(e) the same restore over that state", "PUT", "/v1/operator/snapshot", snap, True) is None:
            return
        every = "filter=ID+!%3D+%22x%22"
        for path, count in (("jobs", 10_000), ("evaluations", 10_000), ("allocations", 30_000), ("allocations", 30_000),
                            ("allocations?per_page=10", 10), (f"allocations?per_page=10&{every}", 10),
                            (f"jobs?{every}", 10_000), (f"allocations?{every}", 30_000)):
            answer = measure(agent, f"list of its {path}", "GET", "/v1/" + path, None, True)
            if answer is None:
                return
            assert len(json.loads(answer)) == count, path


ALL = {"empty-tasks": empty_tasks, "validate-update": validate_update, "plan-count": plan_count, "defaults": defaults,
       "object-sizes": object_sizes, "children": children, "honest-save": honest_save,
       "lists": lists, "config": config, "full-body": full_body, "versions": versions, "names": names,
       "shared-job": shared_job}
unknown = [c for c in CASES if c not in ALL]
if unknown:
    sys.exit(f"no such case: {unknown}")
row("Request", "Bytes sent", "MB before", "MB at the peak", "MB 1 s after", "Seconds", "Bytes answered", "Status")
row(*["---"] * 8)
for name in CASES:
    ALL[name]()
print("\ncontainer:", *(f"{f} {' '.join(open('/sys/fs/cgroup/memory.' + f).read().split())};" for f in ("max", "peak", "events")))
PY
