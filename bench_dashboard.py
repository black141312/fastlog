"""A 10-graph dashboard over long ranges: `FASTLOGS_DATA=... python bench_dashboard.py`
(seed a year first: `python seed.py 3e8 365`).

Each panel is one chart with a different parameter. For 7 days, 90 days and 1 year it reports
every panel's time when run alone (warm, median of 3) and the wall-clock time for the whole
dashboard when all 10 are fired at once, the way a browser would load it.
"""
import json
import statistics
import threading
import time

from engine import Engine

eng = Engine()
st = eng.stats()
print("tables: " + ", ".join(f"{t} {v['rows']:,} rows / {v['disk_bytes'] / 1e9:.2f} GB" for t, v in st["tables"].items()))
print(f"data: {st['min_ts'][:10]} .. {st['max_ts'][:10]}\n")
end = int(json.loads(eng.raw("SELECT toUnixTimestamp64Milli(max(ts)) FROM logs").data())["data"][0][0])
D = 86_400_000
Q95 = "round(quantilesTDigestMerge(0.5, 0.95, 0.99)({c})[2], 1)"

# (title, source, query). SQL panels use the Grafana-style macros; the rest are Splunk SPL.
PANELS = [
    ("1  log volume by level", "rollup", "| timechart count by level"),
    ("2  error rate % by service", "rollup", lambda f, t: eng.timeseries_sql("error_rate_pct", "service", time_from=f, time_to=t)),
    ("3  p95 latency by service", "rollup", lambda f, t: eng.timeseries_sql("p95_duration_ms", "service", time_from=f, time_to=t)),
    ("4  p99 latency, all services", "rollup", lambda f, t: eng.timeseries_sql("p99_duration_ms", "", time_from=f, time_to=t)),
    ("5  avg latency by service", "rollup", "| timechart avg(duration_ms) AS avg_ms by service"),
    ("6  5xx count by service", "rollup", "status>=500 | timechart count by service"),
    ("7  requests by status code", "rollup", "| timechart count by status"),
    ("8  errors by host (payments)", "rollup", "service=payments status>=500 | timechart count by host"),
    ("9  p95 latency by host", "RAW", "| timechart p95(duration_ms) AS p95 by host"),
    ("10 'timeout' mentions over time", "RAW", "timeout | timechart count by service"),
]


def run(panel, f, t):
    q = panel[2]
    q = q(f, t) if callable(q) else q
    t0 = time.perf_counter()
    try:
        r = eng.query(q, f, t, max_seconds=120)
        return (time.perf_counter() - t0) * 1000, len(r["rows"]), r["stats"]["rows_read"], r["range"]["interval_s"]
    except Exception as e:
        return (time.perf_counter() - t0) * 1000, -1, 0, str(e)[:60]


for label, days in (("7 days", 7), ("90 days", 90), ("1 year", 365)):
    f, t = end - days * D, end
    print(f"=== {label}")
    print(f"    {'panel':34} {'source':7} {'alone ms':>9} {'points':>7} {'rows scanned':>13}")
    alone = []
    for p in PANELS:
        run(p, f, t)
        ms = statistics.median(run(p, f, t)[0] for _ in range(3))
        _, rows, scanned, step = run(p, f, t)
        alone.append(ms)
        print(f"    {p[0]:34} {p[1]:7} {ms:9.0f} {rows:7d} {scanned:13,}")
    walls, slowest = [], 0.0
    for _ in range(3):
        res = [None] * len(PANELS)

        def work(i):
            res[i] = run(PANELS[i], f, t)[0]

        th = [threading.Thread(target=work, args=(i,)) for i in range(len(PANELS))]
        t0 = time.perf_counter()
        [x.start() for x in th]
        [x.join() for x in th]
        walls.append((time.perf_counter() - t0) * 1000)
        slowest = max(res)
    fast = sorted(alone)[:8]
    print(f"    bucket size: {step}s   |   all 10 at once: {statistics.median(walls):.0f} ms wall clock"
          f"   |   the 8 rollup panels alone total {sum(alone[:8]):.0f} ms, the 2 raw panels {sum(alone[8:]):.0f} ms\n")
