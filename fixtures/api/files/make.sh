#!/bin/sh
# Builds the broken snapshot archives snapshot.toml restores (jobs HTTP API
# plan H16, Task 75) from the 2.0.7 capture snapshot, and the variable body
# over 1 MiB that variables.toml writes (H23, Task 114), and the job of 1001
# groups of job-limits-deviations.toml (request limits plan, Task 1). The
# output is reproducible: gzip without a name or time, tar entries as the
# capture's.
#   fixtures/api/files/make.sh
set -eu
ROOT=$(cd "$(dirname "$0")/../../.." && pwd)
python3 -I - "$ROOT/fixtures/wire/rpc/nomad-2.0.7/snapshot.snap" "$ROOT/fixtures/api/files" <<'PY'
import gzip, io, json, sys, tarfile

src, out = sys.argv[1], sys.argv[2]
with tarfile.open(src, "r:gz") as t:
    members = [(m, t.extractfile(m).read()) for m in t.getmembers()]

def gz(data):
    buf = io.BytesIO()
    with gzip.GzipFile(fileobj=buf, mode="wb", mtime=0, filename="") as f:
        f.write(data)
    return buf.getvalue()

def archive(entries):
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w", format=tarfile.USTAR_FORMAT) as t:
        for m, data in entries:
            info = tarfile.TarInfo(m.name)
            info.size, info.mode, info.mtime = len(data), m.mode, m.mtime
            t.addfile(info, io.BytesIO(data))
    return gz(buf.getvalue())

def write(name, data):
    with open(f"{out}/{name}", "wb") as f:
        f.write(data)

# gzip of a text that is not a tar.
write("not-tar.gz", gz(b"hello\n"))
# state.bin changed after SHA256SUMS was written.
write("bad-sum.snap", archive([(m, d + b"x\n" if m.name == "state.bin" else d) for m, d in members]))
# No SHA256SUMS.
write("no-sums.snap", archive([(m, d) for m, d in members if m.name != "SHA256SUMS"]))
# A variable body of 1 MiB + 1 byte, one item filling it.
head, tail = b'{"Items":{"x":"', b'"}}'
write("var-over-1mib.json", head + b"a" * (1024 * 1024 + 1 - len(head) - len(tail)) + tail)
# A job of 1001 groups, with as little in each as registers.
task = {"Name": "t", "Driver": "raw_exec"}
groups = [{"Name": f"g{n}", "Tasks": [task]} for n in range(1001)]
job = {"ID": "groups-1001", "Name": "groups-1001", "Datacenters": ["*"], "TaskGroups": groups}
write("groups-1001.json", json.dumps({"Job": job}, separators=(",", ":")).encode())
PY
