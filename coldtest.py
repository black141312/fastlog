"""Cold-start latency: `python coldtest.py <case-index>` runs ONE query in a fresh process.

Run via coldtest.sh, which drops the OS page cache (needs root) before each case so the
first query really reads from disk. Prints engine-open time, 1st and 2nd run of the query.
"""
import sys
import time

t0 = time.perf_counter()
from engine import Engine  # noqa: E402

eng = Engine()
open_ms = (time.perf_counter() - t0) * 1000
CASES = [
    ("rollup: count by level", eng.timeseries_sql("count", "level", time_from="now-24h"), "now-24h"),
    ("rollup: p95 by service", eng.timeseries_sql("p95_duration_ms", "service", time_from="now-6h"), "now-6h"),
    ("rollup: p95 by service", eng.timeseries_sql("p95_duration_ms", "service", time_from="now-7d"), "now-7d"),
    ("raw: count by service 10s", eng.timeseries_sql("count", "service", time_from="now-15m"), "now-15m"),
    ("raw: group by host", "SELECT host, count() c, avg(duration_ms) d FROM logs WHERE $__timeFilter(ts) GROUP BY host", "now-24h"),
    ("search: deadlock kafka", eng.search_sql("deadlock kafka", limit=100), "now-1h"),
    ("SPL: error timeout | head 50", "error timeout | head 50", "now-1h"),
    ("SPL: status>=500 | timechart", "status>=500 | timechart count by service", "now-24h"),
    ("SPL: timechart all rows", "| timechart span=1h count by level", "now-7d"),
    ("SPL: user=42 | head 20", "user=42 | head 20", "now-7d"),
]
if len(sys.argv) < 2:
    print(len(CASES))
    sys.exit()
name, sql, frm = CASES[int(sys.argv[1])]
runs = []
for _ in range(2):
    t = time.perf_counter()
    r = eng.query(sql, frm, max_seconds=30)
    runs.append((time.perf_counter() - t) * 1000)
print(f"{name:30} {frm:8} open {open_ms:7.0f} ms   1st {runs[0]:8.1f} ms   2nd {runs[1]:7.1f} ms   read {r['stats']['bytes_read'] / 1e6:7.1f} MB")
