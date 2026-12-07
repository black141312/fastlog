"""Checks the Rust server against the Python engine on the same ClickHouse data, then the AI trace API.

    python fastlogs-rs/check.py        # from the repo root; needs FASTLOGS_CLICKHOUSE_URL, seeded data,
                                       # and the Rust server running (FASTLOGS_RS, default http://127.0.0.1:8765)

It also expects two more Rust servers and one shared, throwaway FASTLOGS_DATA directory for all of them and
for this script (it writes test views, alerts and audit rows there). No ANTHROPIC_* variables may be set for
the first two or for this script: nothing here calls the real Claude API.

    export FASTLOGS_CLICKHOUSE_URL=http://127.0.0.1:8121 FASTLOGS_DATA=/tmp/fastlogs-check-meta
    B=fastlogs-rs/target/release/fastlogs
    $B &                                                                                    # :8765
    FASTLOGS_ALERTS=0 FASTLOGS_PORT=8766 FASTLOGS_TOKENS="alice:s3cret,bob:other" $B &      # access tokens
    FASTLOGS_ALERTS=0 FASTLOGS_PORT=8767 ANTHROPIC_API_KEY=stub-key-not-real \\
        ANTHROPIC_BASE_URL=http://127.0.0.1:8799 $B &                                       # "Claude" = a stand-in this script runs
    python fastlogs-rs/check.py

Ports used by the script itself: 8768 (the Python MCP server, in-process), 8798 (webhook receiver), 8799 (Claude stand-in).
"""
import json
import os
import sys
import time
import urllib.error
import urllib.request

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from alerts import AlertError, Alerts  # noqa: E402
from engine import Engine, QueryError  # noqa: E402

RS = os.environ.get("FASTLOGS_RS", "http://127.0.0.1:8765")
eng = Engine()
checks = failed = 0


def rs(path, body=None, method=None, token=None, base=None):
    headers = {"content-type": "application/json", **({"authorization": f"Bearer {token}"} if token else {})}
    req = urllib.request.Request((base or RS) + path, None if body is None else json.dumps(body).encode(), headers, method=method)
    try:
        return 200, json.loads(urllib.request.urlopen(req, timeout=60).read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read())


def check(name, ok, detail=""):
    global checks, failed
    checks += 1
    if not ok:
        failed += 1
    print(f"{'ok  ' if ok else 'FAIL'} {name}" + (f"   {str(detail)[:1500]}" if not ok else ""))


def py(fn):
    try:
        return fn()
    except (QueryError, AlertError) as e:
        return {"error": str(e)}
    except Exception as e:  # a Python bug, not a rejection: never equal to a Rust answer
        return {"error": f"PYTHON CRASHED: {e!r}"}


def same_result(name, p, r, ordered=True, rows="equal", keys=("columns", "range", "truncated", "sql")):
    """Same rows, columns, range, truncation flag and expanded SQL (or the same error).
    rows="count" is for queries whose row order or tie-breaks ClickHouse does not fix."""
    code, r = r
    if "error" in p or code != 200:
        return check(name, code == 400 and p.get("error") == r.get("error"), f"python={p.get('error')!r} rust={code} {r.get('error')!r}")
    key = (lambda x: x) if ordered else (lambda x: sorted(map(json.dumps, x)))
    diff = [k for k in keys if p[k] != r[k]]
    if rows == "count":
        if len(p["rows"]) != len(r["rows"]):
            diff.append(f"row count ({len(p['rows'])} vs {len(r['rows'])})")
    elif rows == "equal" and key(p["rows"]) != key(r["rows"]):
        diff.append(f"rows ({len(p['rows'])} vs {len(r['rows'])})")
    check(name, not diff, "differs in: " + ", ".join(diff))


end = int(json.loads(eng.raw("SELECT toUnixTimestamp64Milli(max(ts)) FROM logs").data())["data"][0][0])
H = 3_600_000
F, T = end - 6 * H, end

# ---- SQL through the guard and macros
SQL = [
    "SELECT $__bucket(ts) AS t, service, count() AS c FROM logs WHERE $__timeFilter(ts) GROUP BY t, service ORDER BY t, service",
    "SELECT $__bucket(ts) AS t, round(quantileTDigest(0.99)(duration_ms), 1) AS p99 FROM logs WHERE $__timeFilter(ts) AND service = 'payments' GROUP BY t ORDER BY t",
    "SELECT service, count() c FROM logs WHERE $__timeFilter(ts) AND level = 'ERROR' GROUP BY service ORDER BY c DESC, service",
    # unrounded float on purpose: catches a JSON parser that does not round-trip floats exactly
    "SELECT host, count() c, avg(duration_ms) d FROM logs WHERE $__timeFilter(ts) GROUP BY host ORDER BY c DESC, host",
    "SELECT $__bucket(minute) AS t, level, sum(count) AS logs FROM logs_1m WHERE $__timeFilter(minute) GROUP BY t, level ORDER BY t, level",
    "SELECT $__bucket(minute) AS t, service, round(quantilesTDigestMerge(0.5, 0.95, 0.99)(duration_q)[2], 1) AS p95 FROM logs_1m WHERE $__timeFilter(minute) GROUP BY t, service ORDER BY t, service",
    "WITH 500 AS lim SELECT status, count() c FROM logs WHERE $__timeFilter(ts) AND status >= lim GROUP BY status ORDER BY status;",
    "SELECT toUnixTimestamp64Milli($__from) a, toUnixTimestamp64Milli($__to) b, $__interval i FROM logs WHERE $__timeFilter(ts) LIMIT 1",
    "SELECT attrs['user'] u, count() c FROM logs WHERE $__timeFilter(ts) AND attrs['user'] != '' GROUP BY u ORDER BY c DESC, u LIMIT 20",
    "SELECT pattern, count() c FROM logs WHERE $__timeFilter(ts) AND level = 'ERROR' GROUP BY pattern ORDER BY c DESC, pattern LIMIT 10",
]
for k, sql in enumerate(SQL):
    for frm in (end - H // 4, F):
        same_result(f"sql {k} over {(T - frm) // 60000} min", py(lambda: eng.query(sql, frm, T)), rs("/api/query", {"sql": sql, "from": frm, "to": T}))
same_result("row limit and truncated flag", py(lambda: eng.query(SQL[0], F, T, 3)), rs("/api/query", {"sql": SQL[0], "from": F, "to": T, "limit": 3}))

# ---- rejected queries give the same message
COUNT = "SELECT count() FROM logs_1m WHERE $__timeFilter(minute)"
for name, sql, frm, to in [
    ("no time filter", "SELECT count() FROM logs", F, T),
    ("two statements", "SELECT 1 FROM logs WHERE $__timeFilter(ts); DROP TABLE logs", F, T),
    ("FORMAT keyword", "SELECT 1 FROM logs WHERE $__timeFilter(ts) FORMAT CSV", F, T),
    ("SETTINGS keyword", "SELECT 1 FROM logs WHERE $__timeFilter(ts) SETTINGS readonly = 0", F, T),
    ("table function", "SELECT * FROM url('http://example.com/x', CSV) WHERE $__timeFilter(ts)", F, T),
    ("empty query", "  ;  ", F, T),
    ("empty range", COUNT, T, F),
    ("bad time", COUNT, "yesterday", T),
    ("unknown column (ClickHouse error text)", "SELECT nosuchcol FROM logs WHERE $__timeFilter(ts)", F, T),
]:
    same_result("rejects: " + name, py(lambda: eng.query(sql, frm, to)), rs("/api/query", {"sql": sql, "from": frm, "to": to}))
WRITE = "INSERT INTO logs (message) VALUES ('zzwritecheck')"   # not SELECT/WITH, so both servers read it as an SPL text search
same_result("write statement is searched for, never run", py(lambda: eng.query(WRITE, F, T)), rs("/api/query", {"sql": WRITE, "from": F, "to": T}))
n = eng.query("SELECT count() FROM logs WHERE $__timeFilter(ts) AND message = 'zzwritecheck'", "2020-01-01", "2035-01-01")["rows"][0][0]
check("write statement inserted nothing", n == 0, n)

# ---- time formats resolve to the same instant
for v in ["2026-12-06 01:00:00", "2026-12-06T01:00:00Z", "2026-12-06T03:00:00+02:00", "2026-12-06T01:00:00.250", "2026-12-06",
          1796518800, "1796518800", 1796518800000, 1796518800.5]:
    same_result(f"time {v!r}", py(lambda: eng.query(COUNT, v, "2030-01-01")), rs("/api/query", {"sql": COUNT, "from": v, "to": "2030-01-01"}))

# ---- timeseries builder: every metric, grouping and table tier (raw, 1m rollup, 1h rollup)
for metric in Engine.METRICS:
    for group in ("", "service", "level"):
        for frm in (end - H // 4, F, end - 7 * 24 * H):
            sql = eng.timeseries_sql(metric, group, "", "", frm, T)
            same_result(f"timeseries {metric} by {group or '-'} {(T - frm) // 60000} min", py(lambda: eng.query(sql, frm, T)),
                        rs("/api/timeseries", {"metric": metric, "group_by": group, "from": frm, "to": T}))
sql = eng.timeseries_sql("error_rate_pct", "level", "payments", "error", F, T)
same_result("timeseries with service and level filter", py(lambda: eng.query(sql, F, T)),
            rs("/api/timeseries", {"metric": "error_rate_pct", "group_by": "level", "service": "payments", "level": "error", "from": F, "to": T}))
same_result("timeseries rejects unknown metric", py(lambda: eng.query(eng.timeseries_sql("nope", "", "", "", F, T), F, T)), rs("/api/timeseries", {"metric": "nope", "from": F, "to": T}))

# ---- search and context
for text, svc, lvl, lim in [("deadlock kafka", "", "", 100), ("timeout", "payments", "ERROR", 100), ("", "auth", "", 50), ("it's; DROP", "", "warn", 10)]:
    sql = eng.search_sql(text, svc, lvl, lim)
    same_result(f"search {text!r} {svc} {lvl}", py(lambda: eng.query(sql, end - H, T, trusted=True)),
                rs("/api/search_logs", {"text": text, "service": svc, "level": lvl, "limit": lim, "from": end - H, "to": T}), ordered=False)
row = eng.query(eng.search_sql("", "payments", "ERROR", 1), end - H, T, trusted=True)["rows"][0]
at, host, trace_id = row[0], row[3], row[6]
same_result("context around a line", py(lambda: eng.context(at, host, "", "", 20, 20, 200)),
            rs("/api/context", {"at": at, "host": host, "before_s": 20, "after_s": 20}), ordered=False)
p, (code, r) = eng.context(at, "", "", trace_id), rs("/api/context", {"at": at, "trace_id": trace_id})
check("context by trace id", code == 200 and p["rows"] == r["rows"] and len(r["rows"]) >= 1, r)
code, r = rs("/api/context", {"host": host})
check("context needs a timestamp", code == 400, r)

# ---- ingest: the same events through each server come back as the same rows
tag = f"chk{time.time_ns()}"
events = [
    {"message": "checkout failed order=77 reason=card_declined", "level": "error", "status": 500, "duration_ms": "42", "host": "h1", "trace_id": "abc", "ts": end},
    {"message": "plain line with unicode é and a 'quote'", "ts": "2026-12-06T01:00:00Z"},
    "a bare string event",
]
eng.ingest([dict(e, service=tag + "py") if isinstance(e, dict) else {"message": e, "service": tag + "py"} for e in events])
code, r = rs("/api/ingest", [dict(e, service=tag + "rs") if isinstance(e, dict) else {"message": e, "service": tag + "rs"} for e in events[:2]] )
code2, r2 = rs("/api/ingest", {"events": [{"message": events[2], "service": tag + "rs"}]})
check("ingest accepted", code == 200 and r == {"ingested": 2} and code2 == 200, (r, r2))
back = lambda who: [x[1:] for x in eng.query(
    f"SELECT service, ts, level, host, status, duration_ms, trace_id, message, attrs, pattern FROM logs WHERE $__timeFilter(ts) AND service = '{tag}{who}' ORDER BY message",
    "2026-12-01", "2030-01-01")["rows"] if x[7] != "a bare string event"]   # the bare event is stamped "now" by each server
check("ingested rows identical", back("py") == back("rs") and len(back("rs")) == 2, (back("py"), back("rs")))
check("ingested fields parsed", back("rs")[0][7].get("order") == "77", back("rs"))
for name, body in [("no message", [{"service": "x"}]), ("not a list", {"events": "x"}), ("bad status", [{"message": "m", "status": "abc"}])]:
    code, r = rs("/api/ingest", body)
    check("ingest rejects: " + name, code == 400, r)

# ---- stats and schema
code, r = rs("/api/stats")
check("stats", code == 200 and r["tables"]["logs"]["rows"] == eng.stats()["tables"]["logs"]["rows"] and r["max_ts"] == eng.stats()["max_ts"], r)
code, r = rs("/api/schema")
check("schema doc", code == 200 and "ai_spans" in r["schema"])

# ---- SPL: spl.rs must produce the same SQL as spl.py, character for character, and the same answer.
# The cases are test_spl.py's own lists (read without running that file) plus extra ones below.
from spl import PATTERN_MASK, q  # noqa: E402
src = open(os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "test_spl.py")).read()
t = {"q": q, "PATTERN_MASK": PATTERN_MASK}
exec(src[src.index("RUNS = ["):src.index("fails = 0")], t)
MORE = [
    'search level=WARN | search timeout | fields + service host | head 3',
    'foo*bar OR "a=b" OR (NOT level=INFO status<400) | stats count',
    "status=5* host!=auth-* | stats count by status",
    "nosuch=* | stats count",
    "nosuch!=* user=* | stats count by service",
    "_time>0 level IN (error, warn) | stats count by level",
    "| stats count by host | sort num(count) desc | head 4",
    "| top 3 host showperc=f",
    "| rare limit=2 status by service",
    "| eventstats avg(duration_ms) AS a by service | where duration_ms > a * 20 | stats count by service",
    "| eval ok=isnotnull(user), u=coalesce(user, \"none\"), n=tonumber(user) % 7 | stats sum(ok), dc(u), max(n) by service",
    '| eval a=substr(message, 1, 5), c=round(log(duration_ms + 1, 2), 3), d=md5(host), e=mvindex(split(host, "-"), 0), g=-duration_ms, h=pow(2, 3) + abs(-1) | stats count, min(c), max(g), dc(d), dc(a), max(h) by e',
    '| eval t=strftime(_time, "%Y-%m-%d %H:%M"), big=if(isnull(user) OR duration_ms >= 1000, 1, 0), s=service . ":" . status | stats sum(big), dc(t), dc(s)',
    "| stats perc99(duration_ms) AS p, estdc(trace_id) AS t, var(duration_ms) AS v, distinct_count(level) AS l by service",
    "| where service LIKE \"pay%\" AND status IN (500, 503) AND NOT (duration_ms < 10) | stats count by service, status",
    "| stats count by level | eval share=count * 100 / 7 | fillnull | rename share AS pct | fields - count | sort -pct",
    "| bucket span=1000 duration_ms | chart count over duration_ms | sort duration_ms | head 5",
    "| stats count by host | streamstats window=2 sum(count) AS s by host | sort host | head 5",
    '| regex host!="^auth" | regex "timeout" | stats count by service',
    "level=ERROR | patterns by service, level limit=4",
    "earliest=12/06/2026:00:00:00 | stats count by level",
    "| stats count, avg(duration_ms), mean(duration_ms) AS m, sum(duration_ms) by host, status",   # hourly dims rollup on long ranges
    "host=payments-1 | timechart span=1h c AS n by status",
    "| timechart span=90s count",          # not whole minutes: no rollup
    "| timechart span=1d avg(duration_ms) by level",
    "| stats count by _time span=1h, level",
]
BAD = [
    "| stats", "| stats count by", "| eval x=", "| eval x=if(1)", "| eval 5=1", "| where (status > 1", "| where status >", '"unterminated',
    "| bin duration_ms", "| bin", "| rename a", "| rename service AS level", '| rex mode=sed "s/a/b/"', "| rex field=host", "| regex nope",
    "| stats count by service | timechart count", "earliest=-5q", "earliest=@w | stats count", "| | stats count", "level=", "level=ERROR )",
    "| stats count by _time span=5q", "| fields", "| dedup", "| top", "| top limit=3", "| stats count(eval(status=503))", "| sort",
    "| stats count | streamstats count AS n", "| stats count | reverse", "| stats count | tail", "| table", "| patterns foo",
    "| eval x=case(1)", "| stats nosuch(status)", "| eval `x`=1", "| where a ! b", "| stats count AS `bad`", "| fields - message | search timeout",
    "| fields - message | eval u=user", "| stats count by service | eval x=host",
    "| stats perc99.9(duration_ms)",   # spl.py's lexer splits `perc99.9`, so decimal percentiles are rejected; ported as is
]
relative = lambda s: "earliest=-" in s or "latest=now" in s    # range moves with the clock: SQL text differs by milliseconds
for name, frm in (("15m", end - H // 4), ("6h", F), ("7d", end - 7 * 24 * H)):
    good, broke = t["RUNS"] + [s for s, _ in t["EQUIV"]] + MORE, []
    for spl in good + t["REJECT"] + BAD:
        p = py(lambda: eng.query(spl, frm, T))
        broke += [(spl, p["error"])] if "error" in p and spl in good else []
        same_result(f"spl {name}  {spl[:90]}", p, rs("/api/query", {"sql": spl, "from": frm, "to": T}),
                    rows="count" if not relative(spl) else "skip", keys=("columns", "truncated") + (() if relative(spl) else ("range", "sql")))
    check(f"spl {name}  all {len(good)} valid queries ran (agreeing on an error does not count)", not broke, broke)
code, r = rs("/api/query", {"sql": "level=ERROR | stats count by service", "from": F, "to": T})
check("spl answer is marked lang=spl and has rows", code == 200 and r["lang"] == "spl" and len(r["rows"]) > 1, r)
for spl, sql in t["EQUIV"]:   # test_spl.py's own bar: SPL (incl. rollup-routed) equals hand-written SQL on raw rows
    (c1, a), (c2, b) = rs("/api/query", {"sql": spl, "from": F + 137, "to": T - 59089}), rs("/api/query", {"sql": sql, "from": F + 137, "to": T - 59089})
    check(f"spl = sql  {spl[:80]}", c1 == c2 == 200 and a["rows"] == b["rows"] and len(a["rows"]) > 0, (a.get("error"), b.get("error"), a.get("rows", [])[:2], b.get("rows", [])[:2]))

# ---- Search tab, field sidebar, patterns, find_errors, diagnose (tools.rs vs engine.py): same JSON, timings aside
def same_json(name, p, r):
    code, r = r
    if (isinstance(p, dict) and "error" in p) or code != 200:
        return check(name, code == 400 and isinstance(p, dict) and p.get("error") == r.get("error"), f"python={p!r:.300} rust={code} {r!r:.300}")
    strip = lambda x: {k: v for k, v in x.items() if k not in ("timings_ms", "ms")}
    p, r = strip(p), strip(r)
    for x in (p, r):
        if isinstance(x.get("lines"), dict):     # a statistic, not an answer: ClickHouse reads a different number of rows run to run
            x["lines"] = {k: v for k, v in x["lines"].items() if k != "rows_scanned"}
        if isinstance(x.get("facets"), dict):    # equal counts come back in either order
            x["facets"] = {k: sorted(v, key=lambda kv: (-kv[1], str(kv[0]))) for k, v in x["facets"].items()}
    diff = []
    for k in sorted(set(p) | set(r)):
        a, b = p.get(k), r.get(k)
        if isinstance(a, dict) and isinstance(b, dict):     # one level down, so the message names the part that differs
            diff += [f"{k}.{j}: python={json.dumps(a.get(j))[:200]} rust={json.dumps(b.get(j))[:200]}" for j in sorted(set(a) | set(b)) if a.get(j) != b.get(j)]
        elif a != b:
            diff.append(f"{k}: python={json.dumps(a)[:300]} rust={json.dumps(b)[:300]}")
    check(name, not diff, "differs in: " + "; ".join(diff))


RANGES = (("15m", end - H // 4), ("6h", F), ("7d", end - 7 * 24 * H))
for text in ["", "error", "timeout user=42", "level=ERROR service=payments", "status>=500 host=payments-*", '"connection refused"',
             "search level=WARN", "level=ERROR OR level=WARN NOT service=auth", "nosuchwordzz", "retry=3", "earliest=12/06/2026:00:00:00 level=ERROR"]:
    for name, frm in RANGES:
        same_json(f"search {name}  {text!r}", py(lambda: eng.search(text, frm, T)), rs("/api/search", {"q": text, "from": frm, "to": T}))
p1 = eng.search("error", F, T, 20, None, ("lines",))
cursor = {"ts": p1["lines"]["rows"][-1][0], "trace_id": p1["lines"]["rows"][-1][6]}
code, r = rs("/api/search", {"q": "error", "from": F, "to": T, "limit": 20, "before": cursor, "parts": ["lines"]})
same_json("search page 2 (cursor)", py(lambda: eng.search("error", F, T, 20, cursor, ("lines",))), (code, r))
check("search page 2 continues after page 1", code == 200 and len(r["lines"]["rows"]) == 20 and r["lines"]["rows"][0][0] <= cursor["ts"]
      and not [x for x in r["lines"]["rows"] if x in p1["lines"]["rows"]], r)
same_json("search histogram only, limit 5", py(lambda: eng.search("timeout", F, T, 5, None, ("histogram",))),
          rs("/api/search", {"q": "timeout", "from": F, "to": T, "limit": 5, "parts": ["histogram"]}))
for name, body in [("pipeline", {"q": "a | stats count"}), ("dangling field", {"q": "level="}), ("empty range", {"q": "x", "from": T, "to": F}),
                   ("bad cursor", {"q": "x", "before": {"ts": "x' OR 1"}})]:
    body = {"from": F, "to": T, **body}
    same_json("search rejects: " + name, py(lambda: eng.search(body["q"], body["from"], body["to"], 100, body.get("before"))), rs("/api/search", body))
for text in ["", "level=ERROR", "user=42", "nosuchwordzz"]:
    for name, frm in RANGES[:2]:
        same_json(f"fields {name}  {text!r}", py(lambda: eng.fields(text, frm, T)), rs("/api/fields", {"q": text, "from": frm, "to": T}))
for search, by_service, limit in [("level=ERROR", True, 15), ("timeout", False, 5), ("status>=500 service=orders", True, 3)]:
    same_json(f"patterns {search!r}", py(lambda: {"patterns": eng.patterns(search, F, T, by_service, limit)}),
              rs("/api/patterns", {"search": search, "from": F, "to": T, "by_service": by_service, "limit": limit}))
for name, frm, service, search in [("6h", F, "", ""), ("6h payments timeout", F, "payments", "timeout"), ("7d", end - 7 * 24 * H, "", ""),
                                   ("rejects a pipeline", F, "", "x | head 1"), ("rejects a quoted service", F, 'a"b', "")]:
    same_json("find_errors " + name, py(lambda: eng.find_errors(frm, T, service, search)), rs("/api/find_errors", {"from": frm, "to": T, "service": service, "search": search}))
seen = set()
for name, frm, to, service in [("15m", end - H // 4, T, ""), ("6h", F, T, ""), ("24h", end - 24 * H, T, ""), ("7d", end - 7 * 24 * H, T, ""), ("6h payments", F, T, "payments"),
                               ("earlier 6h", F - 6 * H, F, ""), ("rejects an empty range", T, F, "")]:
    p = py(lambda: eng.diagnose(frm, to, service))
    seen |= {s["status"] for s in p.get("services", [])}
    same_json("diagnose " + name, p, rs("/api/diagnose", {"from": frm, "to": to, "service": service}))
    print("       ", p.get("summary", p.get("error"))[:200])
check("diagnose cases covered a flagged service as well as normal ones", len(seen) > 1, seen)

# ---- saved views, alerts, audit log (meta.rs vs engine.py / alerts.py). Both sides open the same SQLite file
# (data/views.sqlite), so besides equal answers each must read what the other wrote.
import re  # noqa: E402
import threading  # noqa: E402
from http.server import BaseHTTPRequestHandler, HTTPServer  # noqa: E402
from urllib.parse import quote  # noqa: E402
al = Alerts(eng)
vn, an = f"chk view {tag}", f"chk alert {tag}"
VIEW = {"name": vn, "sql": "level=ERROR | stats count by service", "chart": "bar", "from": "now-6h"}
code, v = rs("/api/views", VIEW)
check("view saved by rust reads the same from python", code == 200 and v == eng.get_view(vn) and v["time_to"] == "now"
      and re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\+00:00", v["created_at"]), (v, py(lambda: eng.get_view(vn))))
eng.save_view(vn + " py", SQL[0], "line", F, T)
code, lst = rs("/api/views")
check("view list is the same, including one saved by python", code == 200 and lst == eng.list_views() and {vn, vn + " py"} <= {x["name"] for x in lst}, lst)
code, v2 = rs("/api/views", {**VIEW, "chart": "table"})
check("saving again updates in place", code == 200 and v2 == {**v, "chart": "table"} == eng.get_view(vn), v2)
for name, body in [("bad name", {**VIEW, "name": "bad/name"}), ("bad chart", {**VIEW, "chart": "pie"}), ("query that does not run", {**VIEW, "sql": "SELECT 1"})]:
    same_json("view rejects: " + name, py(lambda: eng.save_view(body["name"], body["sql"], body["chart"], body["from"], "now")), rs("/api/views", body))
check("view delete", rs("/api/views/" + quote(vn), method="DELETE") == (200, {"deleted": True}) and rs("/api/views/" + quote(vn), method="DELETE") == (200, {"deleted": False})
      and eng.delete_view(vn + " py") and vn not in {x["name"] for x in eng.list_views()})

moving = ("name", "created_at", "last_checked", "since")
for label, threshold, want in [("quiet", 1e12, "ok"), ("firing", 0, "firing")]:
    args = {"query": "level=ERROR | stats count by service", "op": ">", "threshold": threshold, "from": "now-24h", "interval_s": 3600}
    code, a = rs("/api/alerts", {"name": f"{an} {label}", **args})
    p = py(lambda: al.create(f"{an} {label} py", args["query"], ">", threshold, "now-24h", 3600))
    strip = lambda x: {k: v for k, v in x.items() if k not in moving}
    check(f"alert ({label}) created by rust equals the one created by python", code == 200 and a["state"] == want and strip(a) == strip(p)
          and (len(a["firing"]) > 3) == (want == "firing") and a["last_value"] > 0, (a, p))
code, d = rs("/api/alerts")
check("alert list and history are the same from both", code == 200 and d["alerts"] == al.list() and d["events"] == al.events(50) and len(d["events"]) >= 2, d)
code, a = rs("/api/alerts/" + quote(f"{an} firing py"), {})
check("check-now on an alert python created", code == 200 and a["state"] == "firing" and a == al.get(f"{an} firing py"), a)
ALERT = {"name": "x", "query": "| stats count", "op": ">", "threshold": 1, "from": "now-5m", "interval_s": 60, "webhook": ""}
for name, body in [("bad name", {"name": "a/b"}), ("bad op", {"op": "=>"}), ("bad webhook", {"webhook": "ftp://x"}), ("no numeric column", {"query": "level=ERROR | head 5"}),
                   ("no numeric column (strings only)", {"query": "| stats values(host) AS h by service | fields service"}), ("query that does not run", {"query": "| nosuchcommand"})]:
    b = {**ALERT, **body}
    same_json("alert rejects: " + name, py(lambda: al.create(b["name"], b["query"], b["op"], b["threshold"], b["from"], b["interval_s"], b["webhook"])), rs("/api/alerts", b))
same_json("check-now on an unknown alert", py(lambda: al.check("nope'x")), rs("/api/alerts/" + quote("nope'x"), {}))

hooks = []
class Hook(BaseHTTPRequestHandler):
    def do_POST(self):
        hooks.append(json.loads(self.rfile.read(int(self.headers["content-length"]))))
        self.send_response(200)
        self.end_headers()

    def log_message(self, *a):
        pass
threading.Thread(target=HTTPServer(("127.0.0.1", 8798), Hook).serve_forever, daemon=True).start()
svc, hook_url = tag + "al", "http://127.0.0.1:8798/hook"
LIVE = {"name": an + " live", "query": f"service={svc} level=ERROR | stats count by host", "op": ">", "threshold": 3, "from": "now-20s", "interval_s": 5, "webhook": hook_url}
code, a = rs("/api/alerts", LIVE)
check("live alert is created and starts ok", code == 200 and a["state"] == "ok" and a["firing"] == {}, a)
rs("/api/ingest", {"events": [{"service": svc, "level": "ERROR", "status": 503, "host": f"{svc}-{1 + i % 2}", "message": f"upstream timeout calling redis after {900 + i}ms"} for i in range(12)]})
t0 = time.time()
while time.time() - t0 < 15 and not any(h["state"] == "firing" for h in hooks):
    time.sleep(0.25)
fired = next((h for h in hooks if h["state"] == "firing"), {})
check("alert fires within one interval and calls the webhook", bool(fired), hooks)
check("webhook names each group over the threshold, the condition and the query", fired.get("firing") == {f"{svc}-1": 6.0, f"{svc}-2": 6.0} and fired.get("value") == 6.0
      and fired.get("condition") == "> 3 over now-20s" and fired.get("query") == LIVE["query"] and fired.get("alert") == LIVE["name"] and "at" in fired, fired)
t0 = time.time()
while time.time() - t0 < 45 and not any(h["state"] == "ok" for h in hooks):
    time.sleep(0.5)
check("alert resolves once the errors leave the window, and calls the webhook again", any(h["state"] == "ok" for h in hooks), hooks)
kinds = [e["kind"] for e in al.events(50) if e["name"] == LIVE["name"]]
check("history records firing then resolved (read through python)", kinds == ["resolved", "firing"], kinds)
for name in [x["name"] for x in al.list() if x["name"].startswith(an)]:
    code, r = rs("/api/alerts/" + quote(name), method="DELETE")
    check(f"alert delete {name[len(an):] or '(none)'}", (code, r) == (200, {"deleted": True}), r)

AUTH = "http://127.0.0.1:8766"   # the second server rscheck.sh starts, with access tokens (alice, bob)
before = len(al.audit_log(2000))
refused = rs("/api/query", {"sql": "| stats count", "from": F, "to": T}, token="nope", base=AUTH)[0]
asked = rs("/api/query", {"sql": "café | stats count", "from": F, "to": T}, token="s3cret", base=AUTH)[0]
code, d = rs("/api/audit?limit=2000")
log = al.audit_log(2000)
check("audit log is the same from both", code == 200 and d["entries"] == log and d["auth"] is False and rs("/api/audit", token="other", base=AUTH)[1]["auth"] is True, d["entries"][:2])
entry = lambda action, detail: next((e for e in log if e["action"] == action and e["detail"] == json.dumps(detail)), None)
e = log[0]
check("audit records the token's name; a refused request is not logged", (refused, asked) == (401, 200) and len(log) == min(2000, before + 1) and e["who"] == "alice"
      and e["detail"] == json.dumps(["café | stats count", F, T, 5000]) and (e["channel"], e["action"], e["rows"], e["ok"]) == ("ui", "query", 1, 1) and e["ms"] > 0, e)
e = entry("query", [SQL[0], F, T, 3])
check("audit: query with its row count", bool(e) and (e["who"], e["rows"], e["ok"]) == ("anonymous", 3, 1), e)
e = entry("query", ["SELECT count() FROM logs", F, T, 5000])
check("audit: rejected query is logged as failed", bool(e) and (e["rows"], e["ok"]) == (None, 0), e)
check("audit: search is logged once, paging is not", bool(entry("search", ["error", F, T, 100])) and not entry("search", ["error", F, T, 20]))
check("audit: ingest with its event count", bool(entry("ingest", [12])) and bool(entry("ingest", [2])))
check("audit: alert create and delete", bool(entry("create_alert", [LIVE["name"], LIVE["query"], ">", 3.0, "now-20s", 5, hook_url])) and bool(entry("delete_alert", [LIVE["name"]])))

# ---- AI traces: one agent run = agent -> (llm, tool -> retrieval, llm that fails)
now = int(time.time() * 1000)
tid, model = f"trace-{time.time_ns()}", f"model-{time.time_ns()}"
word = f"zebracorn{time.time_ns()}"
spans = [
    {"trace_id": tid, "span_id": "a", "kind": "agent", "name": "support-agent", "service": "helpdesk", "ts": now - 5000, "duration_ms": 4000,
     "session_id": "sess-1", "user_id": "u-9", "input": "where is my order?", "output": "Your order has shipped."},
    {"trace_id": tid, "span_id": "l1", "parent_span_id": "a", "kind": "llm", "name": "chat", "service": "helpdesk", "model": model, "provider": "anthropic",
     "ts": now - 4900, "duration_ms": 900, "input_tokens": 1200, "output_tokens": 300, "cost_usd": 0.0081,
     "input": [{"role": "user", "content": "where is my order?"}], "output": f"I will look up the {word} order", "attrs": {"temperature": 0.2, "stop_reason": "tool_use"}},
    {"trace_id": tid, "span_id": "t1", "parent_span_id": "a", "kind": "tool", "name": "lookup_order", "service": "helpdesk",
     "ts": now - 3900, "duration_ms": 150, "input": {"order": 77}, "output": "shipped"},
    {"trace_id": tid, "span_id": "r1", "parent_span_id": "t1", "kind": "retrieval", "name": "orders-db", "service": "helpdesk", "ts": now - 3850, "duration_ms": 40},
    {"trace_id": tid, "span_id": "l2", "parent_span_id": "a", "kind": "llm", "name": "chat", "service": "helpdesk", "model": model,
     "ts": now - 3700, "duration_ms": 2500, "input_tokens": 1500, "output_tokens": 0, "cost_usd": 0.0045, "error": "429 rate limited"},
]
code, r = rs("/api/ai/ingest", {"spans": spans})
check("ai ingest", code == 200 and r == {"ingested": 5}, r)
code, r = rs("/api/ai/trace", {"trace_id": tid})
tot = r.get("totals", {})
check("ai trace totals", code == 200 and tot == {"spans": 5, "llm_calls": 2, "tool_calls": 1, "errors": 1, "input_tokens": 2700, "output_tokens": 300,
                                               "cost_usd": 0.0126, "wall_ms": 4000}, tot or r)
got = [(s["span_id"], s["depth"], s["status"]) for s in r.get("spans", [])]
check("ai trace order, tree depth, status", got == [("a", 0, "ok"), ("l1", 1, "ok"), ("t1", 1, "ok"), ("r1", 2, "ok"), ("l2", 1, "error")], got)
l1 = next((s for s in r.get("spans", []) if s["span_id"] == "l1"), {})
check("ai prompt, response and attrs stored", json.loads(l1.get("input", "null")) == spans[1]["input"] and word in l1.get("output", "")
      and l1.get("attrs") == {"temperature": "0.2", "stop_reason": "tool_use"}, l1)
code, r = rs("/api/ai/usage", {"group_by": "model", "model": model, "from": now - 600_000, "to": now + 60_000})
names = [c["name"] for c in r.get("columns", [])]
agg = {n: sum(row[names.index(n)] for row in r["rows"]) for n in ("calls", "errors", "input_tokens", "output_tokens", "cost_usd")} if code == 200 else {}
check("ai usage rollup by model", agg == {"calls": 2, "errors": 1, "input_tokens": 2700, "output_tokens": 300, "cost_usd": 0.0126}, agg or r)
code, r = rs("/api/ai/search", {"q": word.upper(), "kind": "llm", "from": now - 600_000, "to": now + 60_000})
check("ai search finds a word in a response", code == 200 and [row[2] for row in r["rows"]] == ["l1"], r)
code, r = rs("/api/query", {"sql": f"SELECT kind, count() c FROM ai_spans WHERE $__timeFilter(ts) AND trace_id = '{tid}' GROUP BY kind ORDER BY kind", "from": now - 600_000, "to": now + 60_000})
check("ai spans queryable with plain SQL", code == 200 and r["rows"] == [["agent", 1], ["llm", 2], ["retrieval", 1], ["tool", 1]], r)
for name, body in [("missing span_id", [{"trace_id": "t"}]), ("unknown kind", [{"trace_id": "t", "span_id": "s", "kind": "weird"}]),
                   ("negative cost", [{"trace_id": "t", "span_id": "s", "cost_usd": -1}]), ("attrs not an object", [{"trace_id": "t", "span_id": "s", "attrs": [1]}])]:
    code, r = rs("/api/ai/ingest", body)
    check("ai ingest rejects: " + name, code == 400, r)
code, r = rs("/api/ai/usage", {"group_by": "user_id"})
check("ai usage rejects unknown grouping", code == 400, r)

# ---- plain-English questions (nl.rs vs nl.py). No Claude credentials here, so both use the built-in rules.
# The cases are test_nl.py's own list (with its expected queries) plus extra ones for the other branches.
from datetime import datetime, timezone  # noqa: E402
root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
src = open(os.path.join(root, "test_nl.py")).read()
t5 = {}
exec(src[src.index("CASES = ["):src.index("fails = 0")], t5)
ASK = [
    "4xx by service last 2 hours", "client errors over time", "debug logs for auth", "slow requests by host", "slow query logs",
    "requests slower than 250ms on payments-1", "requests over 1.5 s per hour", "logs containing kafka in the last 10 min", "errors about timeout",
    "retry 3 warnings", "bytes=1000 for user 42", "which service has the most warnings", "median latency by service", "max response time per host today",
    "slowest duration by service this week", "p99 by service and by host", "99th percentile latency per minute for search", "unique hosts for payments",
    "distinct services this month", "top services", "top ten status codes", "top 3 by host with errors", "errors per week this year",
    "hourly error count for orders past 2 days", "error rate per hour by host for payments", "failure rate", "error rate trend by service",
    "types of errors on payments-1", "what went wrong in the last 30 mins", "patterns for warnings in billing", "errors since 2026-12-01",
    "errors from 2026-12-01 10:00 to 2026-12-02 11:30:00", "errors 3 days ago", "warnings an hour ago", "errors in the past couple of hours",
    "errors over the last few days", "errors in the previous year", "errors last 90 s", "how often does api-gateway return 502",
    'count "connection refused" by service!', "How many ERRORS By Service?", "show me the newest events", "volume by level and by service last 12 hours",
    "status code 404 by host", "5xx per day by status code for the last month", f"errors for {tag}rs",   # a service this run ingested: names come from the data
]
stamp = lambda s: datetime.strptime(s, "%Y-%m-%d %H:%M:%S").timestamp() if re.fullmatch(r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d", s) else None
near = lambda a, b: a == b or (stamp(a) is not None and stamp(b) is not None and abs(stamp(a) - stamp(b)) <= 2)   # "3 days ago" is relative to each side's clock


def same_ask(question, want=None, want_from=None):
    p, (code, r) = py(lambda: eng.ask(question)), rs("/api/ask", {"question": question})
    if "error" in p or code != 200:
        check(f"ask  {question!r:.90}", code == 400 and p.get("error") == r.get("error"), f"python={p.get('error')!r} rust={code} {r.get('error')!r}")
        return None
    diff = [k for k in ("query", "chart", "explanation", "engine") if p[k] != r[k]] + [k for k in ("time_from", "time_to") if not near(p[k], r[k])]
    if want is not None and (r["query"] != want or (want_from is not None and r["time_from"] != want_from)):
        diff.append(f"test_nl.py expects {want!r} from {want_from!r}")
    check(f"ask  {question!r:.90}", not diff and r["engine"] == "rules", f"differs in {diff}: python={p} rust={r}")
    return r


answered = [same_ask(*c) for c in t5["CASES"]] + [same_ask(q) for q in ASK]
check(f"ask  all {len(answered)} questions got a query (agreeing on an error does not count)", all(answered), [q for q, a in zip(t5["CASES"] + ASK, answered) if not a])
for q in t5["REJECT"] + ["??", "blue elephants", "   "]:
    check(f"ask rejects {q!r}", same_ask(q) is None and rs("/api/ask", {"question": q})[0] == 400)
r = answered[1]
code, r2 = rs("/api/query", {"sql": r["query"], "from": r["time_from"], "to": r["time_to"]})
check("ask: the generated query runs", code == 200 and r2["lang"] == "spl" and len(r2["rows"]) > 1, r2)

# ---- the Claude path, against a stand-in for the Claude API (no network, no real key): a third Rust server
# (:8767, started by rscheck.sh with ANTHROPIC_BASE_URL pointing here). Same cases as test_nl.py's stub checks.
CL = "http://127.0.0.1:8767"
answers, seen = [], []
class Stub(BaseHTTPRequestHandler):
    def do_POST(self):
        seen.append((self.path, {k.lower(): v for k, v in self.headers.items()}, json.loads(self.rfile.read(int(self.headers["content-length"])))))
        a = answers.pop(0)
        out = json.dumps(a.get("body") or {"model": "stub-model", "stop_reason": a.get("stop", "end_turn"), "content": [{"type": "thinking", "thinking": ""}]
                                           + ([{"type": "text", "text": json.dumps(a["out"])}] if "out" in a else [])}).encode()
        self.send_response(a.get("status", 200))
        self.send_header("content-type", "application/json")
        self.send_header("content-length", str(len(out)))
        self.end_headers()
        self.wfile.write(out)

    def log_message(self, *a):
        pass
threading.Thread(target=HTTPServer(("127.0.0.1", 8799), Stub).serve_forever, daemon=True).start()
good = {"query": "level=ERROR | stats count by host", "time_from": "now-2h", "time_to": "now", "chart": "bar", "explanation": "x"}
bad = {**good, "query": "level=ERROR | transaction trace_id"}
QUESTION = "how many errors by service in the last 6 hours"
by_rules = rs("/api/ask", {"question": QUESTION})[1]
answers[:] = [{"out": good}]
code, r = rs("/api/ask", {"question": "errors by host"}, base=CL)
check("claude: a valid answer passes through", code == 200 and r == {**good, "engine": "claude (stub-model)"} and len(seen) == 1, r)
path, hdr, k = seen[-1] if seen else ("", {}, {})
check("claude: request shape (endpoint, key, version, fallback header, model, cached system prompt, low effort, JSON schema, question in the user turn)",
      path == "/v1/messages" and hdr.get("x-api-key") == "stub-key-not-real" and hdr.get("anthropic-version") == "2026-10-21"
      and hdr.get("anthropic-beta") == "server-side-fallback-2026-07-01" and k.get("model") == "claude-opus-5-5" and k.get("fallbacks") == "default"
      and k["system"][0]["cache_control"] == {"type": "ephemeral"} and "Splunk SPL" in k["system"][0]["text"] and k["output_config"]["effort"] == "low"
      and k["output_config"]["format"]["type"] == "json_schema" and set(k["output_config"]["format"]["schema"]["required"]) == set(good)
      and "errors by host" in k["messages"][0]["content"] and "Known services: " in k["messages"][0]["content"] and "payments" in k["messages"][0]["content"]
      and "thinking" not in k and "temperature" not in k and k["max_tokens"] == 4000, (path, hdr, {x: k[x] for x in k if x != "system"}))
import nl  # noqa: E402
check("claude: the system prompt is nl.py's, word for word", k.get("system", [{}])[0].get("text") == nl.SYSTEM)
answers[:], n = [{"out": bad}, {"out": good}], len(seen)
code, r = rs("/api/ask", {"question": "errors by host"}, base=CL)
m = seen[-1][2]["messages"]
check("claude: a query that does not compile is sent back once with the error", code == 200 and r["query"] == good["query"] and len(seen) == n + 2 and len(m) == 3
      and m[1]["role"] == "assistant" and m[1]["content"][-1]["type"] == "text" and "does not compile" in m[2]["content"] and "transaction" in m[2]["content"], m[1:])
for name, script, why in [("two bad answers", [{"out": bad}, {"out": bad}], "Claude's query did not compile"), ("a refusal", [{"stop": "refusal"}], "Claude declined to translate that question"),
                          ("a cut-off answer", [{"stop": "max_tokens", "out": good}], "Claude did not return a complete answer"),
                          ("an answer that is not the asked-for JSON", [{"out": {"query": "x"}}], "Claude did not return a complete answer"),
                          ("a rejected key", [{"status": 401, "body": {"type": "error", "error": {"type": "authentication_error", "message": "invalid x-api-key"}}}], "Claude credentials were rejected (invalid x-api-key)"),
                          ("a rate limit", [{"status": 429, "body": {"type": "error", "error": {"type": "rate_limit_error", "message": "slow down"}}}], "Claude is rate limited right now"),
                          ("an overloaded API", [{"status": 529, "body": {"type": "error", "error": {"type": "overloaded_error", "message": "Overloaded"}}}], "Claude API error 529: Overloaded")]:
    answers[:] = script
    code, r = rs("/api/ask", {"question": QUESTION}, base=CL)
    check(f"claude: {name} falls back to the rules and says why", code == 200 and r["engine"] == "rules" and r["query"] == by_rules["query"] and not answers
          and r["explanation"].startswith(by_rules["explanation"] + " (Claude was unavailable: " + why), r)
check("ask is in the audit log", any(e["action"] == "ask" and e["detail"] == json.dumps([QUESTION]) and e["channel"] == "ui" and e["ok"] == 1 for e in al.audit_log(400)))

# ---- MCP (mcp.rs vs server.py): the Python server's /mcp runs in this process on :8768 (no alert loop, no live ingest),
# and the same JSON-RPC requests go to both.
import uvicorn  # noqa: E402
import server  # noqa: E402
PY = "http://127.0.0.1:8768"
threading.Thread(target=uvicorn.Server(uvicorn.Config(server.app, host="127.0.0.1", port=8768, log_level="error")).run, daemon=True).start()
for _ in range(100):
    try:
        urllib.request.urlopen(PY + "/api/schema", timeout=2)
        break
    except OSError:
        time.sleep(0.1)


def rpc(base, method, params=None, token=None, notify=False):
    body = {"jsonrpc": "2.0", "method": method, **({} if notify else {"id": 7}), **({} if params is None else {"params": params})}
    headers = {"content-type": "application/json", "accept": "application/json, text/event-stream", **({"authorization": f"Bearer {token}"} if token else {})}
    try:
        resp = urllib.request.urlopen(urllib.request.Request(base + "/mcp", json.dumps(body).encode(), headers), timeout=60)
        code, raw = resp.status, resp.read()
    except urllib.error.HTTPError as e:
        code, raw = e.code, e.read()
    return code, (json.loads(raw) if raw.strip() else None)


def tool(base, name, args, token=None):
    """A tool's answer as a value, whichever way the server wrote it (structured, or JSON in a text block)."""
    code, r = rpc(base, "tools/call", {"name": name, "arguments": args}, token)
    res = (r or {}).get("result")
    if code != 200 or res is None:
        return {"transport": (code, r)}
    if res.get("isError"):
        return {"isError": res["content"][0]["text"]}
    sc = res.get("structuredContent")
    if sc is not None:
        return sc["result"] if set(sc) == {"result"} else sc
    try:
        return json.loads(res["content"][0]["text"])
    except ValueError:
        return res["content"][0]["text"]


INIT = {"protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "check", "version": "0"}}
(c1, a), (c2, b) = rpc(RS, "initialize", INIT), rpc(PY, "initialize", INIT)
check("mcp initialize", c1 == c2 == 200 and a["id"] == 7 and a["result"]["protocolVersion"] == b["result"]["protocolVersion"] == "2025-06-18"
      and a["result"]["serverInfo"]["name"] == b["result"]["serverInfo"]["name"] == "fastlogs" and a["result"]["capabilities"]["tools"] == b["result"]["capabilities"]["tools"]
      and a["result"]["instructions"].startswith(b["result"]["instructions"]) and "ai_trace" in a["result"]["instructions"], a)
check("mcp notification gets 202 and no body", rpc(RS, "notifications/initialized", notify=True) == rpc(PY, "notifications/initialized", notify=True) == (202, None))
check("mcp ping", rpc(RS, "ping") == rpc(PY, "ping") == (200, {"jsonrpc": "2.0", "id": 7, "result": {}}))
check("mcp unknown method", rpc(RS, "nope/nope") == rpc(PY, "nope/nope"), rpc(RS, "nope/nope"))
rt, pt = ({x["name"]: x for x in rpc(base, "tools/list")[1]["result"]["tools"]} for base in (RS, PY))
check("mcp tools: every Python tool, plus three for AI traces", set(rt) - set(pt) == {"ai_usage", "ai_search", "ai_trace"} and not set(pt) - set(rt) and len(pt) == 16, (sorted(rt), sorted(pt)))
squash = lambda s: " ".join(s.split())
for name in pt:
    a, b = rt.get(name, {"inputSchema": {"properties": {}}, "description": ""}), pt[name]
    args = lambda x: {k: (v["type"], v.get("default", "REQUIRED")) for k, v in x["inputSchema"]["properties"].items()}
    same_doc = squash(a["description"]) == squash(b["description"]) or name == "search_logs"   # its Python text says case-sensitive; the search is not
    check(f"mcp tool {name}: same arguments, types, defaults and description", args(a) == args(b) and sorted(a["inputSchema"].get("required", [])) == sorted(b["inputSchema"].get("required", []))
          and same_doc, (args(a), args(b), squash(a["description"])[:300], squash(b["description"])[:300]))

iso = lambda ms: datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.") + f"{ms % 1000:03d}"
RNG = {"time_from": iso(F), "time_to": iso(T)}
vn2 = f"chk mcp {tag}"
check("mcp save_view", (v := tool(RS, "save_view", {"name": vn2, "sql": "level=ERROR | stats count by service", "chart": "bar", **RNG})).get("chart_url") == f"http://127.0.0.1:8765/?view={vn2.replace(' ', '%20')}", v)
CALLS = [
    ("timeseries", {"metric": "p95_duration_ms", "group_by": "service", **RNG, "max_rows": 7}),
    ("timeseries", {"metric": "nope", **RNG}),
    ("search_logs", {"text": "timeout", "service": "payments", "level": "ERROR", **RNG, "limit": 5}),
    ("diagnose", RNG),
    ("diagnose", {**RNG, "service": "payments"}),
    ("find_errors", {**RNG, "search": "timeout", "limit": 5}),
    ("log_patterns", {"search": "level=WARN", **RNG, "by_service": False, "limit": 4}),
    ("log_patterns", {"search": "a | stats count", **RNG}),
    ("log_context", {"at": at, "host": host, "before_s": 20, "after_s": 20}),
    ("log_context", {"trace_id": trace_id, "at": at}),
    ("log_context", {"host": host}),
    ("splunk_search", {"query": "level=ERROR | stats count by service | sort -count", **RNG, "max_rows": 3}),
    ("splunk_search", {"query": "| nosuchcommand", **RNG}),
    ("query_logs", {"sql": SQL[2], **RNG}),
    ("query_logs", {"sql": "SELECT 1"}),
    ("ask_logs", {"question": "how many errors by service in the last 6 hours", "max_rows": 4}),
    ("ask_logs", {"question": "hello there"}),
    ("list_alerts", {}),
    ("alert_history", {"limit": 5}),
    ("list_views", {}),
    ("save_view", {"name": vn2, "sql": SQL[2], "chart": "table", **RNG}),
    ("save_view", {"name": "bad/name", "sql": SQL[2]}),
    ("run_view", {"name": vn2, "max_rows": 5}),
    ("run_view", {"name": vn2, "time_from": iso(end - H), "time_to": iso(T)}),
    ("run_view", {"name": "no such view"}),
    ("create_alert", {"name": f"{an} mcp", "query": "level=ERROR | stats count by service", "threshold": 1e12, "time_from": "now-24h", "interval_s": 3600}),
    ("create_alert", {"name": "x", "query": "| stats count", "op": "=>"}),
    ("nope", {}),
]
drop = lambda x, keys: {k: v for k, v in x.items() if k not in keys} if isinstance(x, dict) else x
ran = 0
for name, args in CALLS:
    a, b = tool(RS, name, args), tool(PY, name, args)
    a, b = (drop(x, ("stats", "timings_ms", "ms", "created_at", "last_checked", "since")) for x in (a, b))
    if name in ("search_logs", "log_context") and isinstance(a, dict) and isinstance(b, dict) and "rows" in a and "rows" in b:   # equal timestamps come back in either order
        a["rows"], b["rows"] = sorted(a["rows"], key=json.dumps), sorted(b["rows"], key=json.dumps)
    ran += isinstance(a, (list, str)) or (isinstance(a, dict) and not {"error", "isError", "transport"} & set(a))
    diff = "" if a == b else (f"python={json.dumps(b)[:600]} rust={json.dumps(a)[:600]}" if not (isinstance(a, dict) and isinstance(b, dict)) else
                              "; ".join(f"{k}: python={json.dumps(b.get(k))[:250]} rust={json.dumps(a.get(k))[:250]}" for k in sorted(set(a) | set(b)) if a.get(k) != b.get(k)))
    check(f"mcp call {name} {json.dumps(args)[:80]}", a == b, diff)
check("mcp calls: 18 of them returned data on both sides (agreeing on an error does not count)", ran == 18, ran)
for name, args in [("missing argument", {}), ("wrong type", {"query": "x", "max_rows": "many"}), ("number for a time", {"query": "x", "time_from": 5})]:
    a, b = tool(RS, "splunk_search", args), tool(PY, "splunk_search", args)
    check(f"mcp refuses a call with a {name}", all(set(x) == {"isError"} and x["isError"].startswith("Error executing tool splunk_search: ") for x in (a, b)), (a, b))
doc = tool(RS, "describe_schema", {})
check("mcp describe_schema returns the schema text", isinstance(doc, str) and doc == rs("/api/schema")[1]["schema"] and isinstance(tool(PY, "describe_schema", {}), str))
check("mcp saved view and alert are real", eng.get_view(vn2)["chart"] == "table" and al.get(f"{an} mcp")["state"] == "ok" and eng.delete_view(vn2) and al.delete(f"{an} mcp"))
log = [e for e in al.audit_log(400) if e["channel"] == "mcp"]
detail = json.dumps({"metric": "p95_duration_ms", "group_by": "service", "service": "", "level": "", **RNG, "max_rows": 7})
pair = [(e["who"], e["rows"], e["ok"]) for e in log if e["action"] == "timeseries" and e["detail"] == detail]
check("mcp calls are in the audit log, written the same by both servers", len(pair) == 2 and pair[0] == pair[1] and pair[0][0] == "anonymous" and pair[0][1] > 7 and pair[0][2] == 1
      and len([e for e in log if e["action"] == "describe_schema" and e["detail"] == "[]"]) == 2
      and sorted(e["ok"] for e in log if e["action"] == "query_logs" and "SELECT 1" in e["detail"]) == [0, 0], log[:6])
c0, c1, c2 = rpc(AUTH, "tools/list")[0], rpc(AUTH, "tools/list", token="nope")[0], rpc(AUTH, "tools/list", token="other")[0]
tool(AUTH, "alert_history", {"limit": 1}, token="s3cret")
e = al.audit_log(1)[0]
check("mcp needs the access token, and the audit log names its owner", (c0, c1, c2) == (401, 401, 200) and (e["who"], e["channel"], e["action"], e["detail"]) == ("alice", "mcp", "alert_history", '{"limit": 1}'), (c0, c1, c2, e))

# AI trace tools (Rust only), on the run ingested above
tr = tool(RS, "ai_trace", {"trace_id": tid})
check("mcp ai_trace: totals and steps equal the HTTP API's", tr.get("totals") == tot and [(s["span_id"], s["depth"]) for s in tr.get("spans", [])] == [(x[0], x[1]) for x in got], tr)
AIR = {"time_from": iso(now - 600_000), "time_to": iso(now + 60_000)}
r = tool(RS, "ai_search", {"q": word, "kind": "llm", **AIR})
check("mcp ai_search finds the run by a word in a response", r.get("row_count") == 1 and r["rows"][0][r["columns"].index("span_id")] == "l1" and r["rows"][0][r["columns"].index("trace_id")] == tid, r)
r = tool(RS, "ai_usage", {"group_by": "model", "model": model, **AIR})
check("mcp ai_usage: calls, tokens and cost by model", r.get("row_count", 0) >= 1 and sum(row[r["columns"].index("calls")] for row in r["rows"]) == 2
      and round(sum(row[r["columns"].index("cost_usd")] for row in r["rows"]), 6) == 0.0126, r)
long_tid = tid + "-long"
rs("/api/ai/ingest", [{"trace_id": long_tid, "span_id": "big", "kind": "llm", "ts": now, "output": "é" * 10_000}])
full, cut = rs("/api/ai/trace", {"trace_id": long_tid})[1]["spans"][0]["output"], tool(RS, "ai_trace", {"trace_id": long_tid})["spans"][0]["output"]
check("mcp cuts a long response to fit a model's context; the HTTP API returns all of it", len(full) == 10_000 and cut.startswith("é" * 4000 + "... [6000 more characters cut"), (len(full), cut[3990:]))
check("mcp ai tools reject bad input", "error" in tool(RS, "ai_usage", {"group_by": "user_id"}) and "error" in tool(RS, "ai_trace", {"trace_id": ""}) and "isError" in tool(RS, "ai_trace", {}))

# a real MCP client (the Python SDK's) against the Rust server
import anyio  # noqa: E402
from mcp import Client  # noqa: E402


async def sdk():
    async with Client(RS + "/mcp") as c:
        tools = await c.list_tools()
        res = await c.call_tool("splunk_search", {"query": "level=ERROR | stats count by service", **RNG, "max_rows": 2})
        return c.server_info.name, sorted(x.name for x in tools.tools), res
try:
    sname, snames, res = anyio.run(sdk)
    body = res.structured_content if hasattr(res, "structured_content") else res.structuredContent
    check("the MCP SDK client connects, lists the tools and calls one", sname == "fastlogs" and snames == sorted(rt) and len(body["rows"]) == 2 and body["row_count"] > 2
          and json.loads(res.content[0].text) == body and not (res.is_error if hasattr(res, "is_error") else res.isError), (sname, snames, res))
except Exception as e:  # noqa: BLE001
    check("the MCP SDK client connects, lists the tools and calls one", False, repr(e))

print(f"\n{checks} checks, {failed} failed")
sys.exit(1 if failed else 0)
