"""Ingest load test: can this machine take N events per second, and what happens to queries meanwhile?

    python bench_ingest.py --rate 1000000 --seconds 60            # the target: one million events/s
    python bench_ingest.py --breakdown                            # what each part of the schema costs

Run it against a real ClickHouse server (recommended; see README "Million events per second"):
    FASTLOGS_CLICKHOUSE_URL=http://127.0.0.1:8123 python bench_ingest.py --rate 1000000 --writers 8
Without that variable it uses the embedded engine, which runs one statement at a time, so queries
wait behind every insert batch: fine for a first look, not a fair test of concurrent ingest.

Two ways of producing load (--mode):
  engine   rows are generated inside ClickHouse (INSERT ... SELECT). No client cost; shows the
           storage engine's ceiling with the full fastlogs schema (text index, fields and pattern
           parsed per line, three rollups).
  client   (real server only) pre-built batches are POSTed over HTTP by --writers threads, the way a
           collector would. The server stamps the time and a fresh trace id on every row.

Disk safety: --max-gb N stops the run once it has added N GB; --min-free-pct stops it when the data
disk gets nearly full. `python cluster/make_cluster.py <dir> destroy` stops the server and deletes its data.

While the load runs, a probe issues a dashboard query, a raw aggregation and a text search once a
second, and the row count is polled, so the report shows the rate that actually landed, how far
behind schedule the writers fell, and query latency under load against the idle baseline.
"""
import argparse
import json
import os
import statistics
import threading
import time
import urllib.parse
import urllib.request

from engine import SCHEMA, Engine
from seed import gen_select

ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
ap.add_argument("--rate", type=int, default=1_000_000, help="target events per second")
ap.add_argument("--seconds", type=int, default=30)
ap.add_argument("--batch", type=int, default=200_000, help="rows per insert")
ap.add_argument("--writers", type=int, default=4, help="parallel insert streams (real server only)")
ap.add_argument("--mode", choices=["engine", "client"], default="engine")
ap.add_argument("--pool", type=int, default=8, help="client mode: distinct pre-built batches to cycle through")
ap.add_argument("--breakdown", action="store_true", help="measure what each schema feature costs at ingest, then exit")
ap.add_argument("--no-probe", action="store_true", help="do not run queries during the load")
ap.add_argument("--max-gb", type=float, default=0, help="stop early once this run has added this many GB on disk (0 = no cap)")
ap.add_argument("--min-free-pct", type=float, default=15, help="stop early if the data disk has less than this much free (real server)")
args = ap.parse_args()

URL = os.environ.get("FASTLOGS_CLICKHOUSE_URL", "").rstrip("/")
eng = Engine()
if not URL:
    args.writers = 1
    if args.mode == "client":
        raise SystemExit("--mode client needs a real server: set FASTLOGS_CLICKHOUSE_URL")
COLS = "service, level, host, status, duration_ms, trace_id, message"


def scalar(sql):
    return json.loads(eng.raw(sql + " SETTINGS output_format_json_quote_64bit_integers = 0").data())["data"][0]


def table_state():
    src = f"clusterAllReplicas({eng.cluster}, system.parts)" if eng.cluster else "system.parts"
    rows, parts, disk = scalar(f"SELECT sum(rows), count(), sum(bytes_on_disk) FROM {src} WHERE active AND "
                               "database = currentDatabase() AND table IN ('logs', 'logs_local')")
    return int(rows or 0), int(parts or 0), int(disk or 0)


def disk_guard():
    """(GB this server's log tables occupy including parts awaiting cleanup, % free on its fullest disk)."""
    src = f"clusterAllReplicas({eng.cluster}, system.parts)" if eng.cluster else "system.parts"
    used = scalar(f"SELECT sum(bytes_on_disk) FROM {src} WHERE database = currentDatabase()")[0] or 0
    try:
        free = scalar("SELECT min(100 * free_space / total_space) FROM system.disks WHERE total_space > 0")[0]
    except Exception:
        free = 100.0
    return int(used) / 1e9, float(free if free is not None else 100.0)


def post(query: str, body: bytes = b""):
    """Raw insert over HTTP: the statement in the URL, the rows in the body."""
    req = urllib.request.Request(f"{URL}/?{urllib.parse.urlencode({'query': query})}", body, method="POST")
    urllib.request.urlopen(req, timeout=600).read()


# ---------------------------------------------------------------- what each schema feature costs
if args.breakdown:
    n = 3_000_000
    ddl = SCHEMA[0]
    strip = lambda text, *names: "\n".join(l for l in text.split("\n") if not any(x in l for x in names))
    fix = lambda text: text.replace("message     String CODEC(ZSTD(3)),\n    )", "message     String CODEC(ZSTD(3))\n    )")
    variants = [
        ("plain columns only", fix(strip(ddl, "attrs ", "extractAllGroups", "pattern ", "INDEX ", "--"))),
        ("+ full-text index", strip(ddl, "attrs ", "extractAllGroups", "pattern ", "idx_attr", "idx_trace", "--").replace(
            "preprocessor = lower(message)),", "preprocessor = lower(message))")),
        ("+ fields and pattern parsed per line", strip(ddl, "idx_attr", "idx_trace", "--").replace(
            "preprocessor = lower(message)),", "preprocessor = lower(message))")),
        ("+ Bloom indexes (trace id, field values)", ddl),
    ]
    print(f"ingest cost by schema feature ({n:,} rows each, generated in-engine, median of 2)\n")
    print(f"{'schema':44} {'rows/s':>12} {'vs plain':>9} {'bytes/row':>10}")
    base = None
    for k, (name, text) in enumerate(variants):
        t = f"bench_ingest_{k}"
        eng.raw(f"DROP TABLE IF EXISTS {t}", "Null")
        eng.raw(text.replace("CREATE TABLE IF NOT EXISTS logs ", f"CREATE TABLE {t} "), "Null")
        rates = []
        for r in range(2):
            t0 = time.perf_counter()
            eng.raw(f"INSERT INTO {t}" + gen_select(n, int(time.time() * 1000) - 60_000, 60_000, 77 + r), "Null")
            rates.append(n / (time.perf_counter() - t0))
        disk = scalar(f"SELECT sum(bytes_on_disk) FROM system.parts WHERE active AND table = '{t}'")[0]
        rate = statistics.median(rates)
        base = base or rate
        print(f"{name:44} {rate:12,.0f} {rate / base:8.2f}x {disk / (2 * n):10.1f}")
        eng.raw(f"DROP TABLE {t}", "Null")
    t0 = time.perf_counter()
    eng.raw("INSERT INTO logs" + gen_select(n, int(time.time() * 1000) - 60_000, 60_000, 99), "Null")
    rate = n / (time.perf_counter() - t0)
    print(f"{'+ three rollups (the real logs table)':44} {rate:12,.0f} {rate / base:8.2f}x {'':>10}")
    raise SystemExit


# ---------------------------------------------------------------- probe queries
def probes():
    now = int(time.time() * 1000)
    out = {}
    for name, fn in (
        ("dashboard chart, 1 h (rollup)", lambda: eng.query(eng.timeseries_sql("error_rate_pct", "service", time_from=now - 3_600_000, time_to=now), now - 3_600_000, now)),
        ("raw count by service, 5 min", lambda: eng.query("SELECT service, count() FROM logs WHERE $__timeFilter(ts) GROUP BY service", now - 300_000, now)),
        ("text search, newest 100, 15 min", lambda: eng.search("deadlock kafka", now - 900_000, now, parts=("lines",))),
    ):
        t0 = time.perf_counter()
        try:
            fn()
            out[name] = (time.perf_counter() - t0) * 1000
        except Exception as e:
            out[name] = float("nan")
            out["error"] = str(e)[:100]
    return out


print(f"target {args.rate:,} events/s for {args.seconds}s  |  mode {args.mode}, batch {args.batch:,}, writers {args.writers}  |  "
      f"{'real server ' + URL if URL else 'embedded engine (one statement at a time)'}{' (cluster ' + eng.cluster + ')' if eng.cluster else ''}")
rows0, parts0, disk0 = table_state()
gb0 = disk_guard()[0]
halt = threading.Event()
halt_reason = []
idle = [probes() for _ in range(4)][1:] if not args.no_probe else []

pool = []
if args.mode == "client":
    t0 = time.perf_counter()
    for k in range(args.pool):   # real-looking rows, built once so the client is not the bottleneck
        q = f"SELECT {COLS} FROM ({gen_select(args.batch, 0, 1000, 1000 + k)}) FORMAT TSV"
        pool.append(urllib.request.urlopen(urllib.request.Request(URL + "/", q.encode()), timeout=600).read())
    print(f"built {args.pool} batches of {args.batch:,} rows ({sum(map(len, pool)) / 1e6:.0f} MB) in {time.perf_counter() - t0:.1f}s")
    INSERT = ("INSERT INTO logs (ts, service, level, host, status, duration_ms, trace_id, message) "
              "SELECT now64(3, 'UTC'), service, level, host, status, duration_ms, lower(hex(rand64())), message "
              "FROM input('service String, level String, host String, status UInt16, duration_ms UInt32, trace_id String, message String') FORMAT TSV")

per_sec = args.rate / args.batch
total_batches = int(per_sec * args.seconds)
lock, sent, lat, lag, errors = threading.Lock(), [0], [], [], []
start = time.time() + 0.5
stop = threading.Event()


def writer(w: int):
    k = w
    while k < total_batches and not halt.is_set():
        due = start + k / per_sec
        now = time.time()
        if due > now:
            time.sleep(due - now)
        t0 = time.perf_counter()
        try:
            if args.mode == "client":
                post(INSERT, pool[k % len(pool)])
            else:
                ms = int(time.time() * 1000)
                eng.raw("INSERT INTO logs" + gen_select(args.batch, ms - 1000, 1000, ms + k), "Null")
        except Exception as e:
            errors.append(str(e)[:200])
            break
        with lock:
            sent[0] += args.batch
            lat.append((time.perf_counter() - t0) * 1000)
            lag.append(max(0.0, time.time() - due - lat[-1] / 1000))
        k += args.writers


samples, busy = [], []


def monitor():
    while not stop.is_set():
        t = time.time()
        try:
            samples.append((t, *table_state()[:2]))
            gb, free = disk_guard()
            if args.max_gb and gb - gb0 >= args.max_gb:
                halt_reason.append(f"disk cap reached: this run added {gb - gb0:.1f} GB (--max-gb {args.max_gb:g})")
                halt.set()
            elif URL and free < args.min_free_pct:
                halt_reason.append(f"data disk is down to {free:.0f}% free (--min-free-pct {args.min_free_pct:g})")
                halt.set()
            if not args.no_probe:
                busy.append(probes())
        except Exception as e:
            errors.append("monitor: " + str(e)[:150])
        stop.wait(max(0.0, 1.0 - (time.time() - t)))


threads = [threading.Thread(target=writer, args=(w,)) for w in range(args.writers)]
mon = threading.Thread(target=monitor)
mon.start()
[t.start() for t in threads]
[t.join() for t in threads]
elapsed = time.time() - start
stop.set()
mon.join()
time.sleep(1)
rows1, parts1, disk1 = table_state()

landed = rows1 - rows0
if halt_reason:
    print(f"\nSTOPPED EARLY - {halt_reason[0]}")
print(f"\nsent   {sent[0]:>14,} events in {elapsed:.1f}s  ->  {sent[0] / elapsed:>10,.0f} events/s achieved ({100 * sent[0] / elapsed / args.rate:.0f}% of target)")
print(f"stored {landed:>14,} rows  ({'all accounted for' if landed == sent[0] else 'MISMATCH: ' + format(landed - sent[0], '+,')})")
if lat:
    s = sorted(lat)
    print(f"insert batch latency: p50 {statistics.median(s):,.0f} ms, p95 {s[int(len(s) * .95) - 1]:,.0f} ms, max {s[-1]:,.0f} ms; "
          f"writers fell behind schedule by up to {max(lag):.1f}s")
if len(samples) > 3:
    per = [(b[1] - a[1]) / (b[0] - a[0]) for a, b in zip(samples, samples[1:]) if b[0] > a[0]]
    print(f"rows landing per second (1 s samples): min {min(per):,.0f}, median {statistics.median(per):,.0f}, max {max(per):,.0f}")
    print(f"data parts: {parts0} before, peak {max(x[2] for x in samples)} during, {parts1} after (background merges must keep this from growing)")
if landed:
    b = (disk1 - disk0) / landed
    print(f"disk: {b:.0f} bytes per event  ->  at {args.rate:,}/s that is {b * args.rate * 3600 / 1e9:,.0f} GB per hour, {b * args.rate * 86400 / 1e12:,.1f} TB per day")
if busy:
    print(f"\n{'query latency':34} {'idle ms':>9} {'under load p50':>15} {'p95':>8} {'max':>8}")
    for name in [k for k in idle[0] if k != "error"]:
        a = [x[name] for x in idle if x[name] == x[name]]
        v = sorted(x[name] for x in busy if x[name] == x[name])
        if v:
            print(f"{name:34} {statistics.median(a):9.0f} {statistics.median(v):15.0f} {v[int(len(v) * .95) - 1]:8.0f} {v[-1]:8.0f}")
    bad = sum(1 for x in busy if "error" in x)
    if bad:
        print(f"{bad} of {len(busy)} probe rounds had a failed query, e.g. {next(x['error'] for x in busy if 'error' in x)}")
for e in errors[:3]:
    print("ERROR:", e)
print(f"disk now: log tables hold {disk_guard()[0]:.1f} GB, data disk {disk_guard()[1]:.0f}% free. "
      "To delete everything this server stored: python cluster/make_cluster.py <dir> destroy")
ok = sent[0] / elapsed >= 0.95 * args.rate and not errors
print(f"\n{'PASS' if ok else 'NOT REACHED'}: target {args.rate:,}/s, achieved {sent[0] / elapsed:,.0f}/s")
