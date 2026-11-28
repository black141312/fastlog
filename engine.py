"""fastlogs engine: embedded ClickHouse (chDB) + time-range-first query layer.

The same SQL/schema runs unchanged on a real ClickHouse server/cluster; chDB just
lets the POC run in-process with zero infra.
"""
from __future__ import annotations

import json
import os
import re
import sqlite3
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

from chdb import session

from spl import SplError, compile_spl, is_spl

HERE = Path(__file__).parent
DATA_DIR = Path(os.environ.get("FASTLOGS_DATA", HERE / "data"))

SCHEMA = [
    # Raw events. Sort key (service, level, ts) + daily partitions => a time-range
    # query only touches the days it covers and binary-searches inside each part.
    """
    CREATE TABLE IF NOT EXISTS logs (
        ts          DateTime64(3, 'UTC') CODEC(Delta(8), ZSTD(1)),
        service     LowCardinality(String),
        level       LowCardinality(String),
        host        LowCardinality(String),
        status      UInt16,
        duration_ms UInt32 CODEC(T64, ZSTD(1)),
        trace_id    String CODEC(ZSTD(1)),
        message     String CODEC(ZSTD(3)),
        INDEX idx_message message TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(message))
    )
    ENGINE = MergeTree
    PARTITION BY toDate(ts)
    ORDER BY (service, level, ts)
    """,
    # 1-minute rollup, maintained on insert by the materialized view below.
    # Dashboards over hours/days read this (thousands of rows) instead of raw logs.
    """
    CREATE TABLE IF NOT EXISTS logs_1m (
        minute       DateTime('UTC'),
        service      LowCardinality(String),
        level        LowCardinality(String),
        count        SimpleAggregateFunction(sum, UInt64),
        errors_5xx   SimpleAggregateFunction(sum, UInt64),
        duration_sum SimpleAggregateFunction(sum, UInt64),
        duration_q   AggregateFunction(quantilesTDigest(0.5, 0.95, 0.99), UInt32)
    )
    ENGINE = AggregatingMergeTree
    PARTITION BY toYYYYMM(minute)
    ORDER BY (service, level, minute)
    """,
    """
    CREATE MATERIALIZED VIEW IF NOT EXISTS logs_1m_mv TO logs_1m AS
    SELECT
        toStartOfMinute(ts) AS minute, service, level,
        count() AS count,
        countIf(status >= 500) AS errors_5xx,
        sum(duration_ms) AS duration_sum,
        quantilesTDigestState(0.5, 0.95, 0.99)(duration_ms) AS duration_q
    FROM logs GROUP BY minute, service, level
    """,
]

SCHEMA_DOC = """\
Tables (ClickHouse SQL dialect):

logs  -- raw events, ORDER BY (service, level, ts), partitioned by day
  ts DateTime64(3,'UTC'), service, level (DEBUG|INFO|WARN|ERROR), host,
  status UInt16, duration_ms UInt32, trace_id String, message String
  full-text: hasToken(message, 'word') uses the inverted index (case-insensitive; pass the word in lower case)

logs_1m  -- 1-minute rollup (use for ranges > ~1h; far fewer rows)
  minute DateTime, service, level,
  count, errors_5xx, duration_sum          -> aggregate with sum()
  duration_q -> quantilesTDigestMerge(0.5,0.95,0.99)(duration_q) gives [p50,p95,p99]

Macros (expanded server-side from the from/to arguments):
  $__timeFilter(col)  -> col >= <from> AND col < <to>     (REQUIRED in every query)
  $__bucket(col)      -> toStartOfInterval(col, INTERVAL <auto> second)
  $__interval         -> auto bucket width in seconds (~300 points over the range)
  $__from / $__to     -> range bounds as DateTime64 expressions

Splunk SPL is accepted anywhere SQL is (anything not starting with SELECT/WITH), e.g.
  level=ERROR timeout | timechart span=1m count by service
  service=payments | stats count, p95(duration_ms) AS p95 by host | sort -p95
  "GET /api/v1/orders" bytes>10000 | top limit=5 user     (user=, bytes= extracted from the message)
  earliest=-30m status>=500 | rex "calling (?<dep>\\S+)" | stats count by dep
Fields: _time, service, level, host, status, duration_ms, trace_id, message (_raw); any other
name is extracted from key=value pairs in the message. Commands: search where eval stats chart
timechart top rare head tail sort reverse table fields rename dedup rex regex bin eventstats
streamstats fillnull. No subsearches, joins, lookups or transaction.

Charting convention: first DateTime column = x axis, String columns = series,
numeric columns = values. No time column + one String column = bar chart.
"""

_STEPS = [1, 2, 5, 10, 15, 30, 60, 120, 300, 600, 900, 1800, 3600, 7200, 10800, 21600, 43200, 86400]
_REL = re.compile(r"^now(?:\s*-\s*(\d+)\s*([smhdw]))?$")
_UNIT = {"s": 1, "m": 60, "h": 3600, "d": 86400, "w": 604800}
_FORBIDDEN_FN = re.compile(
    r"\b(file|url|urlCluster|s3|s3Cluster|gcs|hdfs|remote|remoteSecure|cluster|mysql|postgresql|"
    r"sqlite|odbc|jdbc|mongodb|redis|executable|python|azureBlobStorage|deltaLake|iceberg|hudi|"
    r"input|fileCluster|merge|loop)\s*\(",
    re.I,
)
_FORBIDDEN_KW = re.compile(r"\b(FORMAT|SETTINGS|INTO\s+OUTFILE)\b", re.I)


class _NoLock:
    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False


class QueryError(ValueError):
    pass


def parse_time(v, now_ms: int | None = None) -> int:
    """'now', 'now-15m', ISO-8601, or epoch seconds/millis -> epoch millis (UTC)."""
    now_ms = now_ms or int(time.time() * 1000)
    if isinstance(v, (int, float)):
        return int(v if v > 1e11 else v * 1000)
    s = str(v).strip()
    m = _REL.match(s.lower())
    if m:
        return now_ms - (int(m.group(1)) * _UNIT[m.group(2)] * 1000 if m.group(1) else 0)
    if re.fullmatch(r"\d+(\.\d+)?", s):
        return parse_time(float(s), now_ms)
    try:
        d = datetime.fromisoformat(s.replace("Z", "+00:00"))
    except ValueError:
        raise QueryError(f"bad time {v!r}: use 'now', 'now-15m', 'now-7d', ISO-8601 or epoch") from None
    if d.tzinfo is None:
        d = d.replace(tzinfo=timezone.utc)
    return int(d.timestamp() * 1000)


def pick_interval(from_ms: int, to_ms: int, points: int = 300) -> int:
    span = max(1, (to_ms - from_ms) // 1000)
    return next((s for s in _STEPS if span / s <= points), _STEPS[-1])


def q(s: str) -> str:
    """Quote a string literal for ClickHouse."""
    return "'" + str(s).replace("\\", "\\\\").replace("'", "\\'") + "'"


class Engine:
    def __init__(self, data_dir: Path = DATA_DIR):
        data_dir.mkdir(parents=True, exist_ok=True)
        self.data_dir = data_dir
        # One query at a time by default. FASTLOGS_PARALLEL=1 lets queries overlap (chDB allows
        # concurrent reads on one session); see loadtest.py for the measured difference.
        self.lock = _NoLock() if os.environ.get("FASTLOGS_PARALLEL") == "1" else threading.Lock()
        self.ch = session.Session(str(data_dir / "clickhouse"))
        for ddl in SCHEMA:
            self.ch.query(ddl)
        self.meta = sqlite3.connect(data_dir / "views.sqlite", check_same_thread=False)
        self.meta.execute(
            "CREATE TABLE IF NOT EXISTS views (name TEXT PRIMARY KEY, sql TEXT NOT NULL, "
            "chart TEXT NOT NULL DEFAULT 'auto', time_from TEXT NOT NULL, time_to TEXT NOT NULL, "
            "created_at TEXT NOT NULL)"
        )
        self.meta.commit()

    # ---- raw access (trusted callers: seeding, stats) ----
    def raw(self, sql: str, fmt: str = "JSONCompact"):
        with self.lock:
            return self.ch.query(sql, fmt)

    # ---- the query path used by UI + MCP ----
    def expand(self, sql: str, time_from="now-1h", time_to="now"):
        now_ms = int(time.time() * 1000)
        f, t = parse_time(time_from, now_ms), parse_time(time_to, now_ms)
        if t <= f:
            raise QueryError("time range is empty: 'to' must be after 'from'")
        step = pick_interval(f, t)
        lo = f"fromUnixTimestamp64Milli(toInt64({f}), 'UTC')"
        hi = f"fromUnixTimestamp64Milli(toInt64({t}), 'UTC')"
        out = re.sub(r"\$__timeFilter\(\s*([\w.]+)\s*\)", rf"(\1 >= {lo} AND \1 < {hi})", sql)
        out = re.sub(r"\$__bucket\(\s*([\w.]+)\s*\)", rf"toStartOfInterval(\1, INTERVAL {step} second)", out)
        out = out.replace("$__interval", str(step)).replace("$__from", lo).replace("$__to", hi)
        return out, {"from_ms": f, "to_ms": t, "interval_s": step}

    def query(self, sql: str, time_from="now-1h", time_to="now", limit: int = 5000,
              max_seconds: float = 5.0) -> dict:
        t0 = time.perf_counter()
        sql = sql.strip().rstrip(";").strip()
        lang = "spl" if is_spl(sql) else "sql"
        if not sql:
            raise QueryError("empty query")
        if lang == "spl":
            # The translator only emits SELECTs; user text lands in quoted literals/identifiers.
            try:
                spl_text = sql
                c = compile_spl(spl_text)
                time_from, time_to = c["time_from"] or time_from, c["time_to"] or time_to
                # second pass with the bucket size known, so auto-span timecharts can use the rollup
                c = compile_spl(spl_text, pick_interval(parse_time(time_from), parse_time(time_to)))
            except SplError as e:
                raise QueryError(f"SPL: {e}") from None
            sql = c["sql"]
        elif ";" in sql:
            raise QueryError("one statement only")
        elif _FORBIDDEN_KW.search(sql) or _FORBIDDEN_FN.search(sql):
            raise QueryError("FORMAT / SETTINGS / external table functions are not allowed")
        if "$__timeFilter(" not in sql:
            raise QueryError(
                "query must be time-bounded: add `WHERE $__timeFilter(ts)` (or `$__timeFilter(minute)` "
                "on logs_1m) and pass from/to. This is what keeps every query sub-second."
            )
        limit = max(1, min(int(limit), 50000))
        expanded, rng = self.expand(sql, time_from, time_to)
        final = (
            f"{expanded}\nSETTINGS readonly = 1, max_execution_time = {max_seconds}, "
            f"max_result_rows = {limit}, result_overflow_mode = 'break', "
            "output_format_json_quote_64bit_integers = 0, max_threads = 4"
        )
        try:
            with self.lock:
                res = self.ch.query(final, "JSONCompact")
        except Exception as e:  # chdb raises RuntimeError with the ClickHouse message
            msg = str(e)
            m = re.search(r"DB::Exception: (.*?)(?:\(version|\. Stack trace|$)", msg, re.S)
            raise QueryError((m.group(1) if m else msg).strip()[:600]) from None
        body = json.loads(res.data() or '{"meta":[],"data":[]}')
        rows = body.get("data", [])
        truncated = len(rows) > limit
        st = body.get("statistics", {})
        return {
            "columns": body.get("meta", []),
            "rows": rows[:limit],
            "truncated": truncated,
            "lang": lang,
            "range": rng,
            "stats": {
                "engine_ms": round(st.get("elapsed", 0) * 1000, 2),
                "total_ms": round((time.perf_counter() - t0) * 1000, 2),
                "rows_read": st.get("rows_read", 0),
                "bytes_read": st.get("bytes_read", 0),
            },
            "sql": expanded,
        }

    # ---- query builders (what MCP tools and UI presets use) ----
    def search_sql(self, text: str = "", service: str = "", level: str = "", limit: int = 100) -> str:
        cond = ["$__timeFilter(ts)"]
        if service:
            cond.append(f"service = {q(service)}")
        if level:
            cond.append(f"level = {q(level.upper())}")
        for tok in re.findall(r"[A-Za-z0-9]+", text or "")[:8]:
            cond.append(f"hasToken(message, {q(tok.lower())})")
        return (
            "SELECT ts, service, level, host, status, duration_ms, trace_id, message\n"
            f"FROM logs\nWHERE {' AND '.join(cond)}\nORDER BY ts DESC\nLIMIT {max(1, min(int(limit), 1000))}"
        )

    METRICS = {
        # name: (expr on raw logs, expr on logs_1m)
        "count": ("count()", "sum(count)"),
        "errors": ("countIf(status >= 500)", "sum(errors_5xx)"),
        "error_rate_pct": ("round(100 * countIf(status >= 500) / count(), 3)",
                           "round(100 * sum(errors_5xx) / sum(count), 3)"),
        "avg_duration_ms": ("round(avg(duration_ms), 2)", "round(sum(duration_sum) / sum(count), 2)"),
        "p50_duration_ms": ("round(quantileTDigest(0.5)(duration_ms), 1)",
                            "round(quantilesTDigestMerge(0.5, 0.95, 0.99)(duration_q)[1], 1)"),
        "p95_duration_ms": ("round(quantileTDigest(0.95)(duration_ms), 1)",
                            "round(quantilesTDigestMerge(0.5, 0.95, 0.99)(duration_q)[2], 1)"),
        "p99_duration_ms": ("round(quantileTDigest(0.99)(duration_ms), 1)",
                            "round(quantilesTDigestMerge(0.5, 0.95, 0.99)(duration_q)[3], 1)"),
    }

    def timeseries_sql(self, metric: str, group_by: str = "", service: str = "", level: str = "",
                       time_from="now-1h", time_to="now") -> str:
        if metric not in self.METRICS:
            raise QueryError(f"metric must be one of {sorted(self.METRICS)}")
        if group_by not in ("", "service", "level"):
            raise QueryError("group_by must be '', 'service' or 'level'")
        step = pick_interval(parse_time(time_from), parse_time(time_to))
        rollup = step >= 60  # bucket is a whole number of minutes -> rollup is exact
        table, tcol = ("logs_1m", "minute") if rollup else ("logs", "ts")
        cond = [f"$__timeFilter({tcol})"]
        if service:
            cond.append(f"service = {q(service)}")
        if level:
            cond.append(f"level = {q(level.upper())}")
        g = f", {group_by}" if group_by else ""
        return (
            f"SELECT $__bucket({tcol}) AS t{g}, {self.METRICS[metric][rollup]} AS {metric}\n"
            f"FROM {table}\nWHERE {' AND '.join(cond)}\nGROUP BY t{g}\nORDER BY t{g}"
        )

    # ---- saved views ----
    def save_view(self, name: str, sql: str, chart: str = "auto", time_from="now-1h", time_to="now") -> dict:
        name = name.strip()
        if not re.fullmatch(r"[\w .:()%\-]{1,64}", name):
            raise QueryError("view name: 1-64 chars of letters, digits, space, . _ - : ( ) %")
        if chart not in ("auto", "line", "bar", "table"):
            raise QueryError("chart must be auto|line|bar|table")
        self.query(sql, time_from, time_to, limit=1)  # validate before saving
        with self.lock:
            self.meta.execute(
                "INSERT INTO views VALUES (?,?,?,?,?,?) ON CONFLICT(name) DO UPDATE SET "
                "sql=excluded.sql, chart=excluded.chart, time_from=excluded.time_from, time_to=excluded.time_to",
                (name, sql, chart, str(time_from), str(time_to), datetime.now(timezone.utc).isoformat(timespec="seconds")),
            )
            self.meta.commit()
        return self.get_view(name)

    def list_views(self) -> list[dict]:
        with self.lock:
            cur = self.meta.execute("SELECT name, sql, chart, time_from, time_to, created_at FROM views ORDER BY name")
            return [dict(zip(("name", "sql", "chart", "time_from", "time_to", "created_at"), r)) for r in cur]

    def get_view(self, name: str) -> dict:
        v = next((v for v in self.list_views() if v["name"] == name), None)
        if not v:
            raise QueryError(f"no saved view named {name!r}")
        return v

    def delete_view(self, name: str) -> bool:
        with self.lock:
            n = self.meta.execute("DELETE FROM views WHERE name = ?", (name,)).rowcount
            self.meta.commit()
        return n > 0

    def stats(self) -> dict:
        r = json.loads(self.raw(
            "SELECT table, sum(rows) AS rows, sum(bytes_on_disk) AS disk, "
            "sum(data_uncompressed_bytes) AS raw, count() AS parts "
            "FROM system.parts WHERE active AND database = currentDatabase() GROUP BY table ORDER BY table "
            "SETTINGS output_format_json_quote_64bit_integers = 0").data())
        tables = {row[0]: dict(rows=row[1], disk_bytes=row[2], uncompressed_bytes=row[3], parts=row[4])
                  for row in r["data"]}
        mm = json.loads(self.raw("SELECT toString(min(ts)), toString(max(ts)) FROM logs").data())["data"][0]
        return {"tables": tables, "min_ts": mm[0], "max_ts": mm[1]}


DEFAULT_VIEWS = [
    ("Log volume by level", "SELECT $__bucket(minute) AS t, level, sum(count) AS logs\nFROM logs_1m\nWHERE $__timeFilter(minute)\nGROUP BY t, level\nORDER BY t, level", "line", "now-24h"),
    ("5xx error rate by service", "SELECT $__bucket(minute) AS t, service,\n       round(100 * sum(errors_5xx) / sum(count), 2) AS error_rate_pct\nFROM logs_1m\nWHERE $__timeFilter(minute)\nGROUP BY t, service\nORDER BY t, service", "line", "now-6h"),
    ("p95 latency by service", "SELECT $__bucket(minute) AS t, service,\n       round(quantilesTDigestMerge(0.5, 0.95, 0.99)(duration_q)[2], 1) AS p95_ms\nFROM logs_1m\nWHERE $__timeFilter(minute)\nGROUP BY t, service\nORDER BY t, service", "line", "now-6h"),
    ("Top error services (raw scan)", "SELECT service, count() AS errors\nFROM logs\nWHERE $__timeFilter(ts) AND level = 'ERROR'\nGROUP BY service\nORDER BY errors DESC", "bar", "now-1h"),
    ("SPL: errors by dependency", 'earliest=-1h level=ERROR | rex "(?:calling|to|writing|for) (?<dep>[a-z-]+) after" | stats count, avg(duration_ms) AS avg_ms by dep | sort -count', "bar", "now-1h"),
    ("SPL: 5xx per minute by service", "status>=500 | timechart span=1m count by service", "line", "now-1h"),
    ("Search: timeout errors", "SELECT ts, service, host, status, duration_ms, message\nFROM logs\nWHERE $__timeFilter(ts) AND hasToken(message, 'timeout')\nORDER BY ts DESC\nLIMIT 200", "table", "now-1h"),
]
