"""SPL on real-world logs, checked against ground truth computed in plain Python.

    FASTLOGS_DATA=/tmp/fastlogs-real python test_real_logs.py <dir with *_2k.log files>

Get the files from https://github.com/logpai/loghub (e.g. OpenSSH/OpenSSH_2k.log, Linux/...,
Apache/..., HDFS/..., OpenStack/...). Each file becomes a `service`; the level is parsed from
the line when present; timestamps are spread over the last 50 minutes in file order.
"""
import collections
import json
import os
import re
import sys
import tempfile
import time
from pathlib import Path

from engine import Engine

src = Path(sys.argv[1])
files = sorted(src.glob("*_2k.log"))
if not files:
    sys.exit(f"no *_2k.log files in {src}")
eng = Engine()
if eng.stats()["tables"].get("logs", {}).get("rows"):
    sys.exit("FASTLOGS_DATA must point at an empty directory")

LEVEL = re.compile(r"\b(FATAL|ERROR|WARN|WARNING|INFO|DEBUG|error|warn|notice|info|debug)\b")
MAP = {"FATAL": "ERROR", "WARNING": "WARN", "NOTICE": "INFO"}
lines: dict[str, list[str]] = {}
now = time.time()
with tempfile.NamedTemporaryFile("w", suffix=".jsonl", delete=False) as tmp:
    for f in files:
        name = f.name.removesuffix("_2k.log")
        lines[name] = f.read_text(errors="replace").splitlines()
        n = len(lines[name])
        for i, line in enumerate(lines[name]):
            m = LEVEL.search(line)
            lvl = m.group(1).upper() if m else "INFO"
            tmp.write(json.dumps({"ts": round(now - 3000 + 3000 * i / n, 3), "service": name,
                                  "level": MAP.get(lvl, lvl), "host": name.lower() + "-0", "message": line}) + "\n")
eng.raw(f"INSERT INTO logs (ts, service, level, host, message) SELECT toDateTime64(ts, 3, 'UTC'), service, level, host, message "
        f"FROM file('{tmp.name}', 'JSONEachRow', 'ts Float64, service String, level String, host String, message String')", "Null")
os.unlink(tmp.name)
raw_bytes = sum(len(x) + 1 for v in lines.values() for x in v)
eng.raw("OPTIMIZE TABLE logs FINAL", "Null")
st = eng.stats()["tables"]["logs"]
print(f"loaded {st['rows']:,} real log lines from {len(files)} systems; {raw_bytes / 1e6:.1f} MB raw text -> "
      f"{st['disk_bytes'] / 1e6:.2f} MB on disk incl. text index ({raw_bytes / st['disk_bytes']:.1f}x)\n")


def parse_level(line):
    m = LEVEL.search(line)
    lvl = m.group(1).upper() if m else "INFO"
    return MAP.get(lvl, lvl)


def tok(word, line):  # whole-token, case-insensitive (what the text index does)
    return re.search(rf"(?<![A-Za-z0-9]){re.escape(word)}(?![A-Za-z0-9])", line, re.I) is not None


def top(counter, n=5):
    return sorted(counter.items(), key=lambda kv: (-kv[1], kv[0]))[:n]


def count_by(svc, rx, group=1):
    c = collections.Counter()
    for line in lines[svc]:
        m = re.search(rx, line)
        if m:
            c[m.group(group)] += 1
    return c


ssh, linux, apache, hdfs, ostack = (lines[k] for k in ("OpenSSH", "Linux", "Apache", "HDFS", "OpenStack"))
os_rx = r"status: (\d+) len: (\d+) time: ([\d.]+)"
os_t = collections.defaultdict(list)
for line in ostack:
    m = re.search(os_rx, line)
    if m:
        os_t[m.group(1)].append(float(m.group(3)))

CHECKS = [
    ("token search", 'service=OpenSSH invalid user | stats count',
     [[sum(tok("invalid", x) and tok("user", x) for x in ssh)]]),
    ("phrase search", 'service=OpenSSH "Failed password for root" | stats count',
     [[sum("failed password for root" in x.lower() for x in ssh)]]),
    ("case-insensitive term", 'service=Apache ERROR | stats count', [[sum(tok("error", x) for x in apache)]]),
    ("NOT + OR", 'service=Apache (error OR notice) NOT jk2_init | stats count',
     [[sum((tok("error", x) or tok("notice", x)) and not tok("jk2_init", x.replace("_", " ")) and "jk2_init" not in x for x in apache)]]),
    ("wildcard", 'service=HDFS blk_* terminating | stats count',
     [[sum("blk_" in x.lower() and tok("terminating", x) for x in hdfs)]]),
    ("auto-extracted field, top values", 'service=Linux rhost=* | top limit=5 rhost | fields rhost, count',
     [[k, v] for k, v in top(count_by("Linux", r'(?:^|[\s,;&?])rhost="?([^\s",;&]+)'))]),
    ("auto-extracted field, filter", 'service=Linux uid=0 | stats count',
     [[sum(re.search(r"(?:^|[\s,;&?])uid=0(?![^\s\",;&])", x) is not None for x in linux)]]),
    ("rex + stats", r'service=OpenSSH | rex "Failed password for (?:invalid user )?(?<user>\S+) from (?<ip>\d+\.\d+\.\d+\.\d+)" | stats count by ip | sort -count, ip | head 5',
     [[k, v] for k, v in top(count_by("OpenSSH", r"Failed password for (?:invalid user )?(\S+) from (\d+\.\d+\.\d+\.\d+)", 2))]),
    ("rex + dc", r'service=OpenSSH | rex "Invalid user (?<user>\S+) from" | stats dc(user) AS users, count(user) AS attempts',
     [[len(count_by("OpenSSH", r"Invalid user (\S+) from")), sum(count_by("OpenSSH", r"Invalid user (\S+) from").values())]]),
    ("rex numeric + avg", r'service=OpenStack | rex "status: (?<code>\d+) len: (?<len>\d+) time: (?<t>[\d.]+)" | stats count, max(t) AS max_t by code | sort code',
     [[k, len(v), max(v)] for k, v in sorted(os_t.items())]),
    ("eval + where on extracted", r'service=OpenStack | rex "time: (?<t>[\d.]+)" | where t > 0.25 | stats count',
     [[sum(t > 0.25 for v in os_t.values() for t in v)]]),
    ("count by parsed level", 'service=Hadoop | stats count by level | sort level',
     [[k, v] for k, v in sorted(collections.Counter(parse_level(x) for x in lines["Hadoop"]).items())]),
    ("regex command", r'service=Spark | regex message="Reading broadcast variable \d+ took \d+ ms" | stats count',
     [[sum(re.search(r"Reading broadcast variable \d+ took \d+ ms", x) is not None for x in lines["Spark"])]]),
    ("all systems, events per system", '| stats count by service | sort service', [[k, len(v)] for k, v in sorted(lines.items())]),
]

fails = 0
for name, spl, want in CHECKS:
    try:
        r = eng.query(spl, "now-2h", "now")
        got = r["rows"]
        ok = got == want and len(got) > 0 and any(any(c not in (0, None) for c in row) for row in got)
        ms = r["stats"]["total_ms"]
    except Exception as e:
        got, ok, ms = str(e)[:300], False, 0
    fails += not ok
    print(f"{'PASS' if ok else 'FAIL'} {ms:6.1f} ms  {name:34} {spl[:80]}")
    if not ok:
        print(f"       got : {str(got)[:300]}\n       want: {str(want)[:300]}")
print(f"\n{len(CHECKS)} checks, {fails} failed")
sys.exit(1 if fails else 0)
