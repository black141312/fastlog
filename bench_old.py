"""1-hour windows far in the past: `FASTLOGS_DATA=... python bench_old.py [days back ...]` (seed with
90 days or a year first: `python seed.py 3e8 90`). Default windows: 0 30 60 75 89 days back; for a
year of data pass e.g. `0 90 180 270 364`.

For each window every query runs once COLD - the OS page cache is
dropped first when running as root, and that day's partition has not been touched by this process -
then 5 more times warm. Old data is exactly the case where nothing is cached.
"""
import json
import os
import statistics
import sys
import time

from engine import Engine

eng = Engine()
st = eng.stats()
logs = st["tables"]["logs"]
days = int(json.loads(eng.raw("SELECT uniqExact(partition) FROM system.parts WHERE active AND table = 'logs'").data())["data"][0][0])
print(f"logs: {logs['rows']:,} rows, {logs['disk_bytes'] / 1e9:.1f} GB, {days} daily partitions, {logs['parts']} parts "
      f"({st['min_ts'][:10]} .. {st['max_ts'][:10]}); logs_1m: {st['tables']['logs_1m']['rows']:,} rows\n")
end = int(json.loads(eng.raw("SELECT toUnixTimestamp64Milli(max(ts)) FROM logs").data())["data"][0][0])
H, D = 3_600_000, 86_400_000


def drop_caches() -> bool:
    try:
        os.sync()
        with open("/proc/sys/vm/drop_caches", "w") as f:
            f.write("3")
        return True
    except OSError:
        return False


QUERIES = [
    ("chart: error rate by service (rollup)", lambda f, t: eng.query(eng.timeseries_sql("error_rate_pct", "service", time_from=f, time_to=t), f, t)),
    ("raw: count, avg by host", lambda f, t: eng.query("SELECT host, count() c, avg(duration_ms) d FROM logs WHERE $__timeFilter(ts) GROUP BY host", f, t)),
    ("SPL: status>=500 | timechart by service", lambda f, t: eng.query("status>=500 | timechart span=1m count by service", f, t)),
    ("SPL: | stats p95(duration_ms) by service", lambda f, t: eng.query("| stats count, p95(duration_ms) by service", f, t)),
    ("SPL: deadlock kafka | head 50 (text index)", lambda f, t: eng.query("deadlock kafka | head 50", f, t)),
    ("SPL: user=42 | head 20 (search-time field)", lambda f, t: eng.query("user=42 | head 20", f, t)),
    ("SPL: level=ERROR | rex ... | stats by dep", lambda f, t: eng.query('level=ERROR | rex "(?<dep>postgres|redis|kafka|stripe-api|inventory-svc) after" | stats count by dep', f, t)),
    ("newest 100 lines, one service", lambda f, t: eng.query(eng.search_sql("", "auth", "", 100), f, t)),
    ("diagnose (incl. previous-hour baseline)", lambda f, t: eng.diagnose(f, t)),
    ("find_errors (patterns + previous hour)", lambda f, t: eng.find_errors(f, t)),
]

worst = 0.0
for back in ([int(x) for x in sys.argv[1:]] or [0, 30, 60, 75, 89]):
    t = end - back * D
    f = t - H
    dropped = drop_caches()
    print(f"--- 1-hour window {back} days back  ({'OS cache dropped' if dropped else 'OS cache NOT dropped (not root)'})")
    print(f"    {'query':44} {'cold ms':>8} {'warm ms':>8}")
    for name, fn in QUERIES:
        t0 = time.perf_counter()
        fn(f, t)
        cold = (time.perf_counter() - t0) * 1000
        warm = []
        for _ in range(5):
            t0 = time.perf_counter()
            fn(f, t)
            warm.append((time.perf_counter() - t0) * 1000)
        worst = max(worst, cold)
        print(f"    {name:44} {cold:8.1f} {statistics.median(warm):8.1f}")

# the planted old incident: 75 days + 5 hours back, 20 minutes long
c = end - 75 * D - 5 * H
t0 = time.perf_counter()
d = eng.diagnose(c - 2 * H, c + 2 * H)
print(f"\ndiagnose over a 4-hour window 75 days back: {(time.perf_counter() - t0) * 1000:.0f} ms\n  {d['summary']}")
print(f"\nworst cold query: {worst:.0f} ms -> {'PASS' if worst < 1000 else 'FAIL'} (<1s target)")
