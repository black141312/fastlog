"""Same rows, same queries: ClickHouse (chDB) vs DuckDB.  `pip install duckdb` first.

    python compare_duckdb.py <scratch-dir>

Exports the logs table to Parquet, loads it into DuckDB sorted by the same key, then times
equivalent SQL on both (warm, median of 5). DuckDB has no rollup/materialized view or text
index here - that is the point of the comparison - so it always scans raw rows.
"""
import json
import os
import statistics
import sys
import time

import duckdb

from engine import Engine

out = sys.argv[1]
os.makedirs(out, exist_ok=True)
pq, dbf = f"{out}/logs.parquet", f"{out}/logs.duckdb"
eng = Engine()
if not os.path.exists(pq):
    t = time.time()
    eng.raw(f"SELECT ts, service, level, host, status, duration_ms, trace_id, message FROM logs INTO OUTFILE '{pq}' FORMAT Parquet", "Null")
    print(f"exported parquet in {time.time() - t:.0f}s")
fresh = not os.path.exists(dbf)
con = duckdb.connect(dbf)
con.execute("SET threads = 4")
if fresh:
    t = time.time()
    con.execute(f"CREATE TABLE logs AS SELECT * FROM read_parquet('{pq}') ORDER BY service, level, ts")
    con.execute("CHECKPOINT")
    print(f"loaded DuckDB in {time.time() - t:.0f}s")
rows = con.execute("SELECT count(*) FROM logs").fetchone()[0]
ch = eng.stats()["tables"]["logs"]
print(f"rows: DuckDB {rows:,} / ClickHouse {ch['rows']:,};  on disk: DuckDB {os.path.getsize(dbf) / 1e9:.2f} GB, "
      f"ClickHouse {ch['disk_bytes'] / 1e9:.2f} GB (incl. text index)\n")
end = int(json.loads(eng.raw("SELECT toUnixTimestamp64Milli(max(ts)) FROM logs").data())["data"][0][0])
H = 3_600_000
CASES = [  # (name, hours, ClickHouse query as the POC runs it, DuckDB SQL with {lo}/{hi} epoch-ms)
    ("count by level, 1h buckets", 168, "| timechart span=1h count by level",
     "SELECT time_bucket(INTERVAL 1 HOUR, ts) t, level, count(*) FROM logs WHERE ts >= {lo} AND ts < {hi} GROUP BY ALL ORDER BY ALL"),
    ("errors by service", 24, "level=ERROR | stats count by service",
     "SELECT service, count(*) FROM logs WHERE ts >= {lo} AND ts < {hi} AND level = 'ERROR' GROUP BY ALL"),
    ("p95 latency by host", 24, "| stats p95(duration_ms) by host",
     "SELECT host, quantile_cont(duration_ms, 0.95) FROM logs WHERE ts >= {lo} AND ts < {hi} GROUP BY ALL"),
    ("5xx per minute by service", 1, "status>=500 | timechart span=1m count by service",
     "SELECT time_bucket(INTERVAL 1 MINUTE, ts) t, service, count(*) FROM logs WHERE ts >= {lo} AND ts < {hi} AND status >= 500 GROUP BY ALL ORDER BY ALL"),
    ("text search, newest 100", 1, "deadlock kafka | head 100",
     "SELECT * FROM logs WHERE ts >= {lo} AND ts < {hi} AND message ILIKE '%deadlock%' AND message ILIKE '%kafka%' ORDER BY ts DESC LIMIT 100"),
    ("text search, rare, 7 days", 168, "user 48213 | head 100",
     "SELECT * FROM logs WHERE ts >= {lo} AND ts < {hi} AND message LIKE '%user%' AND message LIKE '%48213%' ORDER BY ts DESC LIMIT 100"),
    ("latest 100 lines, one service", 1, "service=auth | head 100",
     "SELECT * FROM logs WHERE ts >= {lo} AND ts < {hi} AND service = 'auth' ORDER BY ts DESC LIMIT 100"),
]
print(f"{'query':32} {'range':>6} {'ClickHouse ms':>14} {'DuckDB ms':>10}")
for name, hours, spl, dsql in CASES:
    lo, hi = end - hours * H, end
    q = dsql.format(lo=f"epoch_ms({lo})", hi=f"epoch_ms({hi})")
    a, b = [], []
    for _ in range(6):
        a.append(eng.query(spl, lo, hi, max_seconds=60)["stats"]["total_ms"])
        t = time.perf_counter()
        con.execute(q).fetchall()
        b.append((time.perf_counter() - t) * 1000)
    print(f"{name:32} {hours:>5}h {statistics.median(a[1:]):14.1f} {statistics.median(b[1:]):10.1f}")
