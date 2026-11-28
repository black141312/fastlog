"""Concurrent load test against a running server: `python loadtest.py [seconds] [url]`.

Fires a mix of dashboard, search and SPL queries from N parallel clients and reports
throughput and latency percentiles per concurrency level.
"""
import json
import sys
import threading
import time
import urllib.request

SECS = float(sys.argv[1]) if len(sys.argv) > 1 else 10
URL = (sys.argv[2] if len(sys.argv) > 2 else "http://127.0.0.1:8765") + "/api/query"
MIX = [
    ("SELECT $__bucket(minute) AS t, level, sum(count) c FROM logs_1m WHERE $__timeFilter(minute) GROUP BY t, level ORDER BY t, level", "now-24h"),
    ("SELECT $__bucket(minute) AS t, service, round(100*sum(errors_5xx)/sum(count),2) e FROM logs_1m WHERE $__timeFilter(minute) GROUP BY t, service ORDER BY t, service", "now-6h"),
    ("SELECT service, count() c FROM logs WHERE $__timeFilter(ts) AND level='ERROR' GROUP BY service ORDER BY c DESC", "now-1h"),
    ("level=ERROR timeout | head 50", "now-1h"),
    ("status>=500 | timechart span=1m count by service", "now-1h"),
    ("| stats count, p95(duration_ms) by host", "now-1h"),
    ('level=ERROR | rex "(?<dep>postgres|redis|kafka) after" | stats count by dep', "now-6h"),
    ("service=payments | stats count by level", "now-24h"),
    ("| stats count, avg(duration_ms) by service", "now-24h"),     # heavy: ~7M rows
    ("deadlock kafka | head 20", "now-15m"),
]


def worker(stop, lat, errs, seed):
    i = seed
    while time.time() < stop:
        sql, frm = MIX[i % len(MIX)]
        i += 1
        req = urllib.request.Request(URL, json.dumps({"sql": sql, "from": frm}).encode(), {"content-type": "application/json"})
        t = time.perf_counter()
        try:
            urllib.request.urlopen(req, timeout=30).read()
            lat.append((time.perf_counter() - t) * 1000)
        except Exception as e:
            errs.append(str(e)[:80])


print(f"{'clients':>7} {'qps':>8} {'p50 ms':>8} {'p95 ms':>8} {'p99 ms':>8} {'max ms':>8} {'errors':>7}")
for n in (1, 4, 16, 64):
    lat, errs, stop = [], [], time.time() + SECS
    ts = [threading.Thread(target=worker, args=(stop, lat, errs, k)) for k in range(n)]
    [t.start() for t in ts]
    [t.join() for t in ts]
    lat.sort()
    pct = lambda p: lat[min(len(lat) - 1, int(len(lat) * p))] if lat else float("nan")
    print(f"{n:7d} {len(lat) / SECS:8.1f} {pct(.5):8.1f} {pct(.95):8.1f} {pct(.99):8.1f} {lat[-1] if lat else 0:8.1f} {len(errs):7d}")
    if errs:
        print("        e.g.", errs[0])
