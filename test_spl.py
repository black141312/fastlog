"""SPL translator checks against a seeded DB: `python test_spl.py` (server stopped).

1. every query in RUNS must execute;  2. EQUIV pairs (SPL vs hand-written SQL) must return
identical rows over the same fixed time window;  3. REJECT must fail with a clear error.
"""
import sys
import time

from engine import Engine, QueryError
from spl import PATTERN_MASK, q

eng = Engine()
now = int(time.time())
F, T = (now - 6 * 3600) * 1000 + 137, (now - 60) * 1000 + 911   # fixed, not minute-aligned, window

RUNS = [
    "error",
    "ERROR timeout",
    'level=error "connection refused" host=payments-*',
    "index=main sourcetype=app (level=ERROR OR level=WARN) NOT service=auth",
    "status>=500 status!=503 service IN (payments, orders)",
    "GET /api/v1/orders* user=42",
    "earliest=-15m latest=now level=ERROR | head 5",
    "earliest=-1h@h latest=@h | stats count",
    "| stats count by service",
    "| stats count, dc(host), avg(duration_ms) AS avg_ms, p95(duration_ms), max(duration_ms), min(status) by service, level",
    "level=ERROR | stats count(eval(status=503)) AS s503, count AS total, values(host) AS hosts by service",
    "| stats earliest(message) AS first_msg, latest(_time) AS last_seen, range(duration_ms), stdev(duration_ms), median(duration_ms), mode(status) by service",
    "| timechart count",
    "| timechart span=5m count by level",
    "service=payments | timechart span=1m avg(duration_ms) AS avg_ms, p99(duration_ms) AS p99",
    "| chart count over service by level",
    "| chart avg(duration_ms) by host",
    "| top limit=5 service",
    "| top 3 status by service",
    "| rare host",
    '"rate limit" | rex "user (?<user>\\d+)" | top limit=5 user',
    "bytes>19000 | stats count, avg(bytes), sum(bytes) by service | sort -count",
    "| eval slow=if(duration_ms>500, \"slow\", \"fast\"), kb=round(bytes/1024, 1) | stats count, avg(kb) by slow",
    '| eval tier=case(duration_ms<50, "fast", duration_ms<500, "ok", true(), "slow") | stats count by tier | sort tier',
    '| eval svc=upper(service) . "/" . host, n=len(message), t=strftime(_time, "%H:%M") | table _time svc n t | head 3',
    "| where duration_ms > 1000 AND (status >= 500 OR like(message, \"%timeout%\")) | stats count by service",
    "| where match(message, \"retry=[23]\") AND NOT service IN (\"auth\", \"billing\") | head 3",
    'level=ERROR | rex "(?<kind>timeout|refused|deadlock|exception).*?(?<dep>postgres|redis|kafka|stripe-api|inventory-svc) after (?<ms>\\d+)ms" | stats count, avg(ms) AS avg_wait by kind, dep | sort -count | head 5',
    'level=ERROR | rex field=host "(?<pod>\\d+)$" | stats count by pod',
    '| regex message="deadlock.*kafka" | stats count by service',
    "| sort -duration_ms | head 5 | table _time service duration_ms",
    "| sort 3 service, -duration_ms",
    "level=WARN | dedup service | table service host message",
    "| dedup 2 service level | stats count by service",
    "| fields - trace_id, message | head 2",
    "| fields service, status | head 2",
    "| stats count by service | rename count AS events, service AS svc | sort -events",
    "| bin _time span=1h | stats count by _time, level",
    "| stats count by _time span=30m",
    "| bin span=100 duration_ms AS bucket | stats count by bucket | sort bucket | head 10",
    "| stats count by service | eventstats sum(count) AS total | eval pct=round(100*count/total, 1) | sort -pct",
    "service=payments level=ERROR | head 20 | streamstats count AS n, avg(duration_ms) AS running_avg | table _time n running_avg",
    "| stats avg(duration_ms) AS a by host | streamstats window=3 avg(a) AS smooth",
    "| tail 3",
    "| stats count by service | sort -count | reverse | head 2",
    "level=ERROR | patterns",
    "level=WARN host=auth-* | patterns by service limit=5 | where count > 1 | table service pattern count sample",
    "retry=3 | stats count by retry",
    "| stats count by retry | fillnull value=none | sort -count",
    "| eval is_err=if(status>=500,1,0) | stats sum(is_err) AS errors, count AS total by service | eval rate=round(100*errors/total,2) | where rate > 1 | sort -rate",
]

EQUIV = [
    ("level=ERROR | stats count by service",
     "SELECT service, count() c FROM logs WHERE $__timeFilter(ts) AND level='ERROR' GROUP BY service ORDER BY service"),
    ("status>=500 service=payments | stats count, max(duration_ms)",
     "SELECT count(), max(duration_ms) FROM logs WHERE $__timeFilter(ts) AND status>=500 AND service='payments'"),
    ("deadlock KAFKA | stats count by host",
     "SELECT host, count() FROM logs WHERE $__timeFilter(ts) AND message ILIKE '%deadlock%' AND message ILIKE '%kafka%' GROUP BY host ORDER BY host"),
    ("user=42 | stats count",
     r"SELECT count() FROM logs WHERE $__timeFilter(ts) AND match(message, '\\buser=42\\b')"),
    ("| timechart span=10m count by level",
     "SELECT toStartOfInterval(ts, INTERVAL 600 second) t, level, count() FROM logs WHERE $__timeFilter(ts) GROUP BY t, level ORDER BY t, level"),
    ("| timechart span=1m count by level",   # > 1000 rows: aggregates must never be truncated
     "SELECT toStartOfInterval(ts, INTERVAL 60 second) t, level, count() FROM logs WHERE $__timeFilter(ts) GROUP BY t, level ORDER BY t, level"),
    ("level=ERROR service=orders | patterns limit=3 | fields pattern, count",
     f"SELECT replaceRegexpAll(message, {q(PATTERN_MASK)}, '\\\\1<*>') p, count() c FROM logs WHERE $__timeFilter(ts) AND level='ERROR' AND service='orders' GROUP BY p ORDER BY c DESC, p LIMIT 3"),
    # rollup-routed (logs_1m + raw edge minutes) must equal a raw scan exactly
    ("| stats count, sum(duration_ms) AS s by service, level",
     "SELECT service, level, count(), sum(duration_ms) FROM logs WHERE $__timeFilter(ts) GROUP BY service, level ORDER BY service, level"),
    ("service=payments level!=DEBUG | timechart span=5m count, avg(duration_ms) AS a by level",
     "SELECT toStartOfInterval(ts, INTERVAL 300 second) t, level, count(), avg(duration_ms) FROM logs WHERE $__timeFilter(ts) AND service='payments' AND level!='DEBUG' GROUP BY t, level ORDER BY t, level"),
    ("| timechart count",
     "SELECT toStartOfInterval(ts, INTERVAL 120 second) t, count() FROM logs WHERE $__timeFilter(ts) GROUP BY t ORDER BY t"),
    # hourly rollups (logs_1h / logs_1h_dims + raw edge hours) must also be exact
    ("level=ERROR | timechart span=1h count, avg(duration_ms) AS a by service",
     "SELECT toStartOfInterval(ts, INTERVAL 3600 second) t, service, count(), avg(duration_ms) FROM logs WHERE $__timeFilter(ts) AND level='ERROR' GROUP BY t, service ORDER BY t, service"),
    ("status>=500 service=payments | timechart span=2h count by host",
     "SELECT toStartOfInterval(ts, INTERVAL 7200 second) t, host, count() FROM logs WHERE $__timeFilter(ts) AND status>=500 AND service='payments' GROUP BY t, host ORDER BY t, host"),
    ("| timechart span=1h count by status",
     "SELECT toStartOfInterval(ts, INTERVAL 3600 second) t, status, count() FROM logs WHERE $__timeFilter(ts) GROUP BY t, status ORDER BY t, status"),
    ("| top limit=3 service | fields service, count",
     "SELECT service, count() c FROM logs WHERE $__timeFilter(ts) GROUP BY service ORDER BY c DESC LIMIT 3"),
    ("service=auth | sort -duration_ms, _time | head 5 | table trace_id",
     "SELECT trace_id FROM logs WHERE $__timeFilter(ts) AND service='auth' ORDER BY duration_ms DESC, ts LIMIT 5"),
    ("| where duration_ms>2000 | stats dc(trace_id) AS n by level | sort level",
     "SELECT level, uniqExact(trace_id) FROM logs WHERE $__timeFilter(ts) AND duration_ms>2000 GROUP BY level ORDER BY level"),
]

REJECT = ["| stats count by service | patterns", "| transaction trace_id", "error [search level=ERROR | fields host]", "| eval x=nosuchfn(1)",
          "| stats count by service | where nosuchfield > 1", "| stats avg()", '| rex "no groups"']

fails = 0
for spl in RUNS:
    try:
        r = eng.query(spl, F, T)
        print(f"ok   {r['stats']['total_ms']:7.1f} ms {len(r['rows']):5d} rows  {spl[:95]}")
        if "-v" in sys.argv:
            print("      ", [c["name"] for c in r["columns"]], r["rows"][:2])
    except Exception as e:
        fails += 1
        print(f"FAIL {spl}\n     {str(e)[:400]}")
for spl, sql in EQUIV:
    try:
        a, b = eng.query(spl, F, T)["rows"], eng.query(sql, F, T)["rows"]
        same = a == b and len(a) > 0
        fails += not same
        print(f"{'same' if same else 'DIFF'} {len(a):5d} rows  {spl}")
        if not same:
            print("     spl:", a[:3], "\n     sql:", b[:3])
    except Exception as e:
        fails += 1
        print(f"FAIL {spl}\n     {str(e)[:400]}")
for spl in REJECT:
    try:
        eng.query(spl, F, T)
        fails += 1
        print(f"FAIL (accepted) {spl}")
    except QueryError as e:
        print(f"rejected  {spl}  ->  {str(e)[:90]}")
print(f"\n{len(RUNS) + len(EQUIV) + len(REJECT)} checks, {fails} failed")
sys.exit(1 if fails else 0)
