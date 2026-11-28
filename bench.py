"""Latency benchmark: `python bench.py` (run with the server stopped; chDB is single-process).

Each query runs N times through the same code path the UI/MCP use; reports p50/p95/max.
"""
import statistics
import sys

from engine import Engine

eng = Engine()
N = int(sys.argv[1]) if len(sys.argv) > 1 else 15

CASES = [
    ("timeseries count by level        (rollup)", eng.timeseries_sql("count", "level", time_from="now-24h"), "now-24h"),
    ("timeseries p95 by service        (rollup)", eng.timeseries_sql("p95_duration_ms", "service", time_from="now-7d"), "now-7d"),
    ("timeseries error rate by service (rollup)", eng.timeseries_sql("error_rate_pct", "service", time_from="now-6h"), "now-6h"),
    ("timeseries count by service, 5s  (raw)   ", "SELECT $__bucket(ts) AS t, service, count() AS c FROM logs WHERE $__timeFilter(ts) GROUP BY t, service ORDER BY t, service", "now-15m"),
    ("timeseries p99 one service       (raw)   ", "SELECT $__bucket(ts) AS t, round(quantileTDigest(0.99)(duration_ms), 1) AS p99 FROM logs WHERE $__timeFilter(ts) AND service = 'payments' GROUP BY t ORDER BY t", "now-30m"),
    ("top services by errors           (raw)   ", "SELECT service, count() c FROM logs WHERE $__timeFilter(ts) AND level = 'ERROR' GROUP BY service ORDER BY c DESC", "now-24h"),
    ("group by host, all levels        (raw)   ", "SELECT host, count() c, avg(duration_ms) d FROM logs WHERE $__timeFilter(ts) GROUP BY host ORDER BY c DESC", "now-1h"),
    ("group by host, all levels        (raw)   ", "SELECT host, count() c, avg(duration_ms) d FROM logs WHERE $__timeFilter(ts) GROUP BY host ORDER BY c DESC", "now-24h"),
    ("text search 'deadlock kafka'     (raw)   ", eng.search_sql("deadlock kafka", limit=100), "now-1h"),
    ("text search 'timeout' + service  (raw)   ", eng.search_sql("timeout", "payments", "ERROR", 100), "now-24h"),
    ("text search rare token           (raw)   ", eng.search_sql("user 48213", limit=100), "now-7d"),
    ("latest 100 lines, one service    (raw)   ", eng.search_sql("", "auth", "", 100), "now-15m"),
    # ---- Splunk SPL, translated to SQL on the fly
    ("SPL: error timeout                         ", "error timeout", "now-1h"),
    ("SPL: level=ERROR | stats count by service  ", "level=ERROR | stats count by service", "now-24h"),
    ("SPL: status>=500 | timechart count by svc  ", "status>=500 | timechart count by service", "now-24h"),
    ("SPL: | timechart span=1h count by level    ", "| timechart span=1h count by level", "now-7d"),
    ("SPL: | stats p95(duration_ms) by host      ", "| stats count, p95(duration_ms) by host | sort -count", "now-24h"),
    ("SPL: extracted field: bytes>19000 | stats  ", "bytes>19000 | stats count, avg(bytes) by service", "now-1h"),
    ("SPL: user=42 | head 20                     ", "user=42 | head 20", "now-7d"),
    ("SPL: rex + stats by dep                    ", 'level=ERROR | rex "(?<dep>postgres|redis|kafka|stripe-api|inventory-svc) after (?<ms>\\d+)ms" | stats count, avg(ms) by dep', "now-24h"),
    ("SPL: | top limit=5 status by service       ", "| top limit=5 status by service", "now-6h"),
    ("SPL: eval + where + stats                  ", "| eval slow=if(duration_ms>500,1,0) | stats sum(slow) AS slow, count AS n by service | eval pct=round(100*slow/n,2) | where pct>0.1", "now-6h"),
    ("SPL: service=payments | dedup host         ", "service=payments level=ERROR | dedup host | table _time host message", "now-24h"),
    ("SPL: newest 1000 events, no filter         ", "*", "now-1h"),
    ("SPL: | stats count, avg(duration_ms) by svc", "| stats count, avg(duration_ms) AS avg_ms by service", "now-7d"),
    ("SPL: service=payments | timechart avg      ", "service=payments | timechart span=5m avg(duration_ms) AS avg_ms by level", "now-7d"),
]

st = eng.stats()
logs = st["tables"]["logs"]
print(f"logs: {logs['rows']:,} rows, {logs['disk_bytes'] / 1e9:.2f} GB on disk "
      f"({logs['uncompressed_bytes'] / logs['disk_bytes']:.1f}x), {logs['parts']} parts; "
      f"logs_1m: {st['tables']['logs_1m']['rows']:,} rows\n")
print(f"{'query':45} {'range':8} {'p50 ms':>8} {'p95 ms':>8} {'max ms':>8} {'rows scanned':>13}")
import json  # noqa: E402

# Anchor ranges at the newest row, so a dataset seeded a while ago is measured the same way.
end = int(json.loads(eng.raw("SELECT toUnixTimestamp64Milli(max(ts)) FROM logs").data())["data"][0][0])
UNIT = {"m": 60_000, "h": 3_600_000, "d": 86_400_000}
worst = 0.0
for name, sql, frm in CASES:
    start = end - int(frm[4:-1]) * UNIT[frm[-1]]
    eng.query(sql, start, end, max_seconds=120)  # warm
    ts, scanned = [], 0
    for _ in range(N):
        r = eng.query(sql, start, end)
        ts.append(r["stats"]["total_ms"])
        scanned = r["stats"]["rows_read"]
    ts.sort()
    p95 = ts[min(len(ts) - 1, int(len(ts) * 0.95))]
    worst = max(worst, ts[-1])
    print(f"{name[:45]:45} {frm:8} {statistics.median(ts):8.1f} {p95:8.1f} {ts[-1]:8.1f} {scanned:13,}")
print(f"\nworst single query: {worst:.1f} ms  ->  {'PASS' if worst < 1000 else 'FAIL'} (<1s target)")
