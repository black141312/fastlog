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

from spl import Compiler, SplError, compile_spl, is_spl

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
        -- Work done once at ingest instead of on every query:
        -- key=value pairs from the message become a typed lookup column ...
        attrs       Map(LowCardinality(String), String) MATERIALIZED mapFromArrays(
                        extractAllGroupsHorizontal(message, ATTR_RX_SQL)[1],
                        extractAllGroupsHorizontal(message, ATTR_RX_SQL)[2]),
        -- ... and the message template (numbers / ids masked) is stored for pattern grouping.
        pattern     LowCardinality(String) MATERIALIZED replaceRegexpAll(message, PATTERN_MASK_SQL, PATTERN_REPL_SQL),
        INDEX idx_message message TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(message)),
        INDEX idx_attr_values mapValues(attrs) TYPE bloom_filter(0.01) GRANULARITY 1,
        INDEX idx_trace trace_id TYPE bloom_filter(0.01) GRANULARITY 1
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
    # Hourly tier of the same rollup: what month/year-long charts read (a year = ~280k rows).
    """
    CREATE TABLE IF NOT EXISTS logs_1h (
        hour         DateTime('UTC'),
        service      LowCardinality(String),
        level        LowCardinality(String),
        count        SimpleAggregateFunction(sum, UInt64),
        errors_5xx   SimpleAggregateFunction(sum, UInt64),
        duration_sum SimpleAggregateFunction(sum, UInt64),
        duration_q   AggregateFunction(quantilesTDigest(0.5, 0.95, 0.99), UInt32)
    )
    ENGINE = AggregatingMergeTree
    PARTITION BY toYYYYMM(hour)
    ORDER BY (service, level, hour)
    """,
    """
    CREATE MATERIALIZED VIEW IF NOT EXISTS logs_1h_mv TO logs_1h AS
    SELECT
        toStartOfHour(ts) AS hour, service, level,
        count() AS count,
        countIf(status >= 500) AS errors_5xx,
        sum(duration_ms) AS duration_sum,
        quantilesTDigestState(0.5, 0.95, 0.99)(duration_ms) AS duration_q
    FROM logs GROUP BY hour, service, level
    """,
    # Hourly counts for the other dimensions people chart (host, status code). Plain sums only,
    # so it stays small and cheap to scan.
    """
    CREATE TABLE IF NOT EXISTS logs_1h_dims (
        hour         DateTime('UTC'),
        service      LowCardinality(String),
        host         LowCardinality(String),
        status       UInt16,
        count        SimpleAggregateFunction(sum, UInt64),
        duration_sum SimpleAggregateFunction(sum, UInt64)
    )
    ENGINE = AggregatingMergeTree
    PARTITION BY toYYYYMM(hour)
    ORDER BY (service, host, status, hour)
    """,
    """
    CREATE MATERIALIZED VIEW IF NOT EXISTS logs_1h_dims_mv TO logs_1h_dims AS
    SELECT toStartOfHour(ts) AS hour, service, host, status, count() AS count, sum(duration_ms) AS duration_sum
    FROM logs GROUP BY hour, service, host, status
    """,
]

from spl import PATTERN_MASK, q as _q  # noqa: E402

ATTR_RX = r'(?:^|[\s,;&?])([A-Za-z_][\w.]*)="?([^\s",;&]+)'      # key=value pairs inside a message
SCHEMA[0] = (SCHEMA[0].replace("PATTERN_MASK_SQL", _q(PATTERN_MASK)).replace("PATTERN_REPL_SQL", _q(r"\1<*>"))
             .replace("ATTR_RX_SQL", _q(ATTR_RX)))
# Bring a logs table created before these columns existed up to date (old parts compute them on read).
_m = re.search(r"(attrs\s+Map.*?)\n\s*INDEX idx_message.*?\n(.*?)\n\s*\)\s*ENGINE", SCHEMA[0], re.S)
_cols = re.sub(r"--[^\n]*\n", "", _m.group(1))
UPGRADES = (["ALTER TABLE logs ADD COLUMN IF NOT EXISTS " + c.strip().rstrip(",")
             for c in re.split(r",\n\s*(?=attrs|pattern)", _cols.strip()) if c.strip()]
            + ["ALTER TABLE logs ADD " + i.strip().rstrip(",").replace("INDEX ", "INDEX IF NOT EXISTS ", 1)
               for i in _m.group(2).split("\n") if i.strip().startswith("INDEX")])

SCHEMA_DOC = """\
Tables (ClickHouse SQL dialect):

logs  -- raw events, ORDER BY (service, level, ts), partitioned by day
  ts DateTime64(3,'UTC'), service, level (DEBUG|INFO|WARN|ERROR), host,
  status UInt16, duration_ms UInt32, trace_id String, message String
  attrs Map(String,String) -- key=value pairs parsed from the message at ingest: attrs['user'], attrs['bytes']
  pattern String           -- the message with numbers/ids masked as <*>, computed at ingest
  full-text: hasToken(message, 'word') uses the inverted index (case-insensitive; pass the word in lower case)

logs_1h  -- same columns as logs_1m but per hour (column `hour`): use for ranges of weeks to a year
logs_1h_dims  -- hour, service, host, status, count, duration_sum: hourly counts by host / status code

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
streamstats fillnull patterns (`level=ERROR | patterns by service` groups messages into templates). No subsearches, joins, lookups or transaction.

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


class HttpSession:
    """Same `.query(sql, fmt).data()` surface as a chDB session, against a real ClickHouse server
    (single node or the coordinator of a cluster) over its HTTP interface."""

    def __init__(self, url: str):
        self.url = url.rstrip("/")

    def query(self, sql: str, fmt: str = "JSONCompact"):
        import urllib.error
        import urllib.parse
        import urllib.request
        req = urllib.request.Request(f"{self.url}/?{urllib.parse.urlencode({'default_format': fmt})}", sql.encode())
        try:
            body = urllib.request.urlopen(req, timeout=3600).read().decode()
        except urllib.error.HTTPError as e:
            raise RuntimeError(e.read().decode(errors="replace")) from None
        return type("Result", (), {"data": lambda self: body})()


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
        # FASTLOGS_CLICKHOUSE_URL=http://host:8123 uses a real ClickHouse server (or a cluster's
        # coordinator) instead of the embedded engine; the server handles concurrency itself.
        url = os.environ.get("FASTLOGS_CLICKHOUSE_URL")
        self.cluster = os.environ.get("FASTLOGS_CLUSTER", "")     # cluster name when tables are Distributed
        self.lock = _NoLock() if url or os.environ.get("FASTLOGS_PARALLEL") == "1" else threading.Lock()
        self.ch = HttpSession(url) if url else session.Session(str(data_dir / "clickhouse"))
        for ddl in SCHEMA:
            self.ch.query(ddl)
        if not self.cluster:
            for ddl in UPGRADES:
                self.ch.query(ddl)
        self._backfill_rollups()
        self.meta_lock = threading.Lock()      # guards the SQLite file (views, alerts, audit) in every mode
        self.meta = sqlite3.connect(data_dir / "views.sqlite", check_same_thread=False)
        self.meta.execute(
            "CREATE TABLE IF NOT EXISTS views (name TEXT PRIMARY KEY, sql TEXT NOT NULL, "
            "chart TEXT NOT NULL DEFAULT 'auto', time_from TEXT NOT NULL, time_to TEXT NOT NULL, "
            "created_at TEXT NOT NULL)"
        )
        self.meta.commit()

    def _backfill_rollups(self) -> None:
        """A rollup added after data was loaded starts empty (materialized views only see new inserts),
        and queries routed to it would silently return nothing. Fill any empty rollup from the raw logs."""
        count = lambda t: int(json.loads(self.ch.query(f"SELECT count() FROM {t}", "JSONCompact").data())["data"][0][0])
        if not count("logs"):
            return
        for ddl in SCHEMA:
            m = re.search(r"CREATE MATERIALIZED VIEW IF NOT EXISTS \w+ TO (\w+) AS\s+(SELECT.*)", ddl, re.S)
            if m and not count(m.group(1)):
                print(f"backfilling empty rollup {m.group(1)} from logs ...", flush=True)
                self.ch.query(f"INSERT INTO {m.group(1)} {m.group(2)}", "Null")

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
              max_seconds: float = 5.0, trusted: bool = False) -> dict:
        """trusted=True is for SQL this module built itself (user text only inside quoted literals):
        it skips the keyword guard, which would otherwise reject a search for words like "format"."""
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
        elif not trusted and ";" in sql:
            raise QueryError("one statement only")
        elif not trusted and (_FORBIDDEN_KW.search(sql) or _FORBIDDEN_FN.search(sql)):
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
            f"max_result_rows = {limit + 1}, result_overflow_mode = 'break', "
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
        table, tcol = ("logs_1h", "hour") if step >= 3600 else ("logs_1m", "minute") if rollup else ("logs", "ts")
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

    # ---- debugging helpers (what the MCP tools `diagnose`, `find_errors`, `log_context` run) ----
    ERROR_FILTER = "(level=ERROR OR level=FATAL OR level=CRITICAL OR status>=500)"

    @staticmethod
    def _terms(service: str = "", search: str = "") -> str:
        if "|" in search or "[" in search:
            raise QueryError("search takes plain search terms (words, \"phrases\", field=value), not a pipeline")
        svc = f' service="{service}"' if service else ""
        if '"' in service:
            raise QueryError("bad service name")
        return f"{svc} {search}".rstrip()

    def patterns(self, search: str, time_from, time_to, by_service: bool = True, limit: int = 15) -> list[dict]:
        """Message templates for `search`, with how each changed versus the equal-length period before."""
        f, t = parse_time(time_from), parse_time(time_to)
        spl = f"{search} | patterns {'by service ' if by_service else ''}limit={int(limit)}"
        cur = self.query(spl, f, t)
        prev = self.query(f"{search} | patterns {'by service ' if by_service else ''}limit=500", f - (t - f), f)
        names = [c["name"] for c in cur["columns"]]
        pi = [c["name"] for c in prev["columns"]]
        key = (lambda r, n: (r[n.index("service")] if by_service else "", r[n.index("pattern")]))
        before = {key(r, pi): r[pi.index("count")] for r in prev["rows"]}
        out = []
        for r in cur["rows"]:
            d = dict(zip(names, r))
            b = before.get(key(r, names), 0)
            d["count_previous_period"] = b
            d["change"] = "new" if b == 0 else f"{d['count'] / b:.1f}x"
            out.append(d)
        return out

    def find_errors(self, time_from="now-1h", time_to="now", service: str = "", search: str = "", limit: int = 15) -> dict:
        terms = f"{self.ERROR_FILTER}{self._terms(service, search)}"
        f, t = parse_time(time_from), parse_time(time_to)
        tot = self.query(f"{terms} | stats count by service | sort -count", f, t)
        return {
            "total_errors": sum(r[1] for r in tot["rows"]),
            "errors_by_service": dict(tot["rows"]),
            "patterns": self.patterns(terms, f, t, True, limit),
            "note": "pattern = message with numbers/ids masked as <*>. change compares with the equal-length "
                    "period just before. Use log_context(at=last_seen, host=sample_host) to see what happened around one.",
        }

    def context(self, at="", host: str = "", service: str = "", trace_id: str = "", before_s: int = 30,
                after_s: int = 30, limit: int = 200) -> dict:
        """Lines around a moment on one host/service, or every line of one trace."""
        limit = max(1, min(int(limit), 1000))
        cols = "ts, service, level, host, status, duration_ms, trace_id, message"
        if trace_id:
            if not re.fullmatch(r"[\w\-:.]{1,128}", trace_id):
                raise QueryError("bad trace_id")
            sql = f"SELECT {cols} FROM logs WHERE $__timeFilter(ts) AND trace_id = {q(trace_id)} ORDER BY ts LIMIT {limit}"
            c = parse_time(at) if at else int(time.time() * 1000)
            return self.query(sql, c - 86_400_000, c + 3_600_000, limit=limit, trusted=True)
        if not at or not (host or service):
            raise QueryError("give `at` (a timestamp) plus `host` or `service`, or a `trace_id`")
        c = parse_time(at)
        cond = " AND ".join(f"{k} = {q(v)}" for k, v in (("host", host), ("service", service)) if v)
        sql = f"SELECT {cols} FROM logs WHERE $__timeFilter(ts) AND {cond} ORDER BY ts LIMIT {limit}"
        return self.query(sql, c - int(before_s) * 1000, c + int(after_s) * 1000 + 1, limit=limit, trusted=True)

    def diagnose(self, time_from="now-1h", time_to="now", service: str = "") -> dict:
        """What is failing, since when, and what the failures look like - in one call."""
        f, t = parse_time(time_from), parse_time(time_to)
        if t <= f:
            raise QueryError("time range is empty")
        span = t - f
        err = "if(level IN ('ERROR', 'FATAL', 'CRITICAL'), count, errors_5xx)"
        svc = f" AND service = {q(service)}" if service else ""
        # One pass over the 1-minute rollup: per service, per minute, for the range and the period before it.
        rows = self.query(
            f"SELECT service, toUnixTimestamp(minute) * 1000 AS m, sum(count) AS total, sum({err}) AS errors, "
            f"sum(duration_sum) AS dur FROM logs_1m WHERE $__timeFilter(minute){svc} GROUP BY service, m ORDER BY service, m",
            f - span, t, limit=50000)["rows"]
        by_svc: dict[str, list] = {}
        for name, m, total, errors, dur in rows:
            by_svc.setdefault(name, []).append((m, total, errors, dur))
        iso = lambda ms: datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        median = lambda xs: sorted(xs)[len(xs) // 2] if xs else 0.0
        services = []
        for name, mins in by_svc.items():
            cur = [x for x in mins if x[0] >= f - 59999]
            base = [x for x in mins if x[0] < f - 59999]
            total, errors, dur = (sum(x[i] for x in cur) for i in (1, 2, 3))
            btotal, berrors, bdur = (sum(x[i] for x in base) for i in (1, 2, 3))
            rate = 100 * errors / total if total else 0.0
            brate = 100 * berrors / btotal if btotal else 0.0
            # A minute is "hot" when its error rate is far above the typical minute (so a short
            # incident is caught even if the whole-range average barely moves).
            typical = median([100 * x[2] / x[1] for x in (base or cur) if x[1]])

            def is_hot(x):   # far above the typical rate AND more errors than chance explains at this volume
                expected = x[1] * typical / 100
                return (x[1] and x[2] >= 5 and 100 * x[2] / x[1] > max(3 * typical, typical + 5)
                        and x[2] > expected + 4 * max(expected, 1) ** 0.5)

            def burst(minutes):
                """Largest group of flagged minutes that sit close together (gaps <= 3 min). A lone odd
                minute is noise, not an incident, and must not stretch the window (found by eval_debug.py)."""
                groups, run = [], []
                for x in minutes:
                    if run and x[0] - run[-1][0] > 4 * 60000:
                        groups.append(run)
                        run = []
                    run.append(x)
                groups.append(run)
                best = max(groups, key=len)
                return best if len(best) >= 2 else []

            hot = burst([x for x in cur if is_hot(x)])
            # Latency: minutes whose average duration is far above the typical minute, errors or not.
            typ_ms = median([x[3] / x[1] for x in (base or cur) if x[1]])
            slow = burst([x for x in cur if x[1] >= 20 and x[3] / x[1] > max(3 * typ_ms, typ_ms + 100)])
            status = ("spiking" if hot else "slow" if slow else
                      "elevated" if errors >= 20 and rate >= 1.3 * brate and rate - brate >= 0.5 else "normal")
            d = {
                "service": name, "status": status, "events": total, "errors": errors,
                "error_rate_pct": round(rate, 2), "baseline_error_rate_pct": round(brate, 2),
                "typical_minute_error_rate_pct": round(typical, 2),
                "avg_duration_ms": round(dur / total, 1) if total else None,
                "baseline_avg_duration_ms": round(bdur / btotal, 1) if btotal else None,
                "_excess": sum(x[2] - x[1] * typical / 100 for x in hot) if hot else errors - (berrors * total / btotal if btotal else 0),
            }
            if hot:
                peak = max(hot, key=lambda x: x[2] / x[1])
                d.update({
                    "spike_from": iso(max(f, hot[0][0])), "spike_to": iso(min(t, hot[-1][0] + 60000)),
                    "spike_minutes": len(hot), "peak_minute": iso(peak[0]),
                    "peak_error_rate_pct": round(100 * peak[2] / peak[1], 1),
                    "spike_avg_duration_ms": round(sum(x[3] for x in hot) / sum(x[1] for x in hot), 1),
                    "_win": (max(f, hot[0][0]), min(t, hot[-1][0] + 60000)),
                })
            if slow:
                d.update({
                    "slow_from": iso(max(f, slow[0][0])), "slow_to": iso(min(t, slow[-1][0] + 60000)), "slow_minutes": len(slow),
                    "peak_minute_avg_duration_ms": round(max(x[3] / x[1] for x in slow), 1),
                    "typical_minute_avg_duration_ms": round(typ_ms, 1),
                })
                d.setdefault("_win", (max(f, slow[0][0]), min(t, slow[-1][0] + 60000)))
                if not hot:
                    d["_excess"] = sum(x[3] - x[1] * typ_ms for x in slow) / 1000
            services.append(d)
        services.sort(key=lambda s: (s["status"] == "normal", -s["_excess"]))
        flagged = [s for s in services if s["status"] != "normal"]
        for s in flagged[:3]:
            lo, hi = s.get("_win", (f, t))
            s["top_error_patterns"] = [
                {k: p[k] for k in ("pattern", "count", "change", "last_seen", "sample", "sample_host", "sample_trace_id") if k in p}
                for p in self.patterns(f'{self.ERROR_FILTER} service="{s["service"]}"', lo, hi, False, 5)]
        for s in services:
            s.pop("_excess"), s.pop("_win", None)
        if flagged:
            top = flagged[0]
            summary = (f"{top['service']}: " + (
                f"error rate peaked at {top['peak_error_rate_pct']}% (typical minute {top['typical_minute_error_rate_pct']}%) "
                f"between {top['spike_from']} and {top['spike_to']} UTC, avg latency {top['spike_avg_duration_ms']} ms then "
                f"vs {top['baseline_avg_duration_ms']} ms baseline" if "spike_from" in top else
                f"slow without extra errors: average latency peaked at {top['peak_minute_avg_duration_ms']} ms (typical minute "
                f"{top['typical_minute_avg_duration_ms']} ms) between {top['slow_from']} and {top['slow_to']} UTC" if "slow_from" in top else
                f"error rate {top['error_rate_pct']}% vs {top['baseline_error_rate_pct']}% in the previous period")
                       + (f"; top pattern: {top['top_error_patterns'][0]['pattern']}" if top.get("top_error_patterns") else "")
                       + (f". {len(flagged) - 1} other service(s) also above baseline." if len(flagged) > 1 else "."))
        else:
            summary = "No service is erroring meaningfully above its previous-period baseline."
        return {
            "summary": summary,
            "compared_with": "the equal-length period immediately before the requested range; a minute counts as a "
                             "spike when its error rate is >3x (and >5 points above) the typical minute and beyond chance for "
                             "its volume; at least two such minutes are needed. 'slow' = two or more minutes with average "
                             "latency >3x typical",
            "services": services,
            "next_steps": ["log_context(at=<last_seen>, host=<sample_host>) for the lines around a failure",
                           "find_errors(service=..., time_from=<spike_from>, time_to=<spike_to>) for every pattern",
                           "timeseries(metric='error_rate_pct', group_by='service') for the chart"],
        }

    # ---- ingest: POST your own log lines (the POC's stand-in for a collector) ----
    def ingest(self, events: list) -> dict:
        """Append log events. Each is an object with `message` and optionally ts (ISO-8601 or epoch
        seconds/millis; default now), service, level, host, status, duration_ms, trace_id.
        key=value fields, the pattern and all rollups are derived automatically on insert."""
        if not isinstance(events, list) or not events:
            raise QueryError("send a JSON array of events, or {\"events\": [...]}")
        if len(events) > 10000:
            raise QueryError("at most 10,000 events per request")
        now_ms = int(time.time() * 1000)
        lines = []
        for i, ev in enumerate(events):
            if isinstance(ev, str):
                ev = {"message": ev}
            if not isinstance(ev, dict) or not str(ev.get("message", "")).strip():
                raise QueryError(f"event {i}: needs a non-empty `message`")
            try:
                ms = parse_time(ev["ts"], now_ms) if ev.get("ts") not in (None, "") else now_ms
                row = {
                    "ts": datetime.fromtimestamp(ms / 1000, timezone.utc).strftime("%Y-%m-%d %H:%M:%S.") + f"{ms % 1000:03d}",
                    "service": str(ev.get("service", "unknown"))[:200], "level": str(ev.get("level", "INFO")).upper()[:20],
                    "host": str(ev.get("host", ""))[:200], "status": max(0, min(int(ev.get("status", 0) or 0), 65535)),
                    "duration_ms": max(0, min(int(ev.get("duration_ms", 0) or 0), 4294967295)),
                    "trace_id": str(ev.get("trace_id", ""))[:200], "message": str(ev["message"])[:65536],
                }
            except (TypeError, ValueError) as e:
                raise QueryError(f"event {i}: {e}") from None
            lines.append(json.dumps(row, ensure_ascii=False))
        self.raw("INSERT INTO logs (ts, service, level, host, status, duration_ms, trace_id, message) FORMAT JSONEachRow\n"
                 + "\n".join(lines), "Null")
        return {"ingested": len(lines)}

    # ---- log search (the Search tab): newest lines + hit timeline + facets ----
    SEARCH_WINDOWS = [900, 3600, 6 * 3600, 86400, 7 * 86400, 30 * 86400]   # seconds, newest first

    def search(self, text: str = "", time_from="now-1h", time_to="now", limit: int = 100, before: dict | None = None,
               parts=("lines", "histogram", "facets"), _max: int = 1000) -> dict:
        """Plain log search. `text` uses search syntax only (words, "phrases", field=value, AND/OR/NOT).

        lines      newest-first, found by scanning backwards in growing time windows so a common term
                   over a long range returns after reading only the most recent data; `before`
                   ({"ts", "trace_id"} of the last line shown) pages to older results
        histogram  hits per time bucket by level     facets  top services / levels / hosts
        """
        text = (text or "").strip()
        if "|" in text or "[" in text:
            raise QueryError("Search takes search terms only (words, \"phrases\", field=value, AND/OR/NOT). "
                             "Use the Query tab for pipelines.")
        c = Compiler()
        try:
            c.c_search(re.sub(r"(?i)^search\b", "", text), first=True)
        except SplError as e:
            raise QueryError(f"search: {e}") from None
        f, t = parse_time(c.time_from or time_from), parse_time(c.time_to or time_to)
        if t <= f:
            raise QueryError("time range is empty: 'to' must be after 'from'")
        cond = " AND ".join(w for w in c.base_where if w != "1") or "1"
        limit = max(1, min(int(limit), _max))
        out: dict = {"range": {"from_ms": f, "to_ms": t}, "timings_ms": {}}

        if "lines" in parts:
            t0 = time.perf_counter()
            page = ""
            hi = t
            if before:
                if not re.fullmatch(r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d(\.\d{1,3})?", str(before.get("ts", ""))):
                    raise QueryError("bad paging cursor")
                page = f" AND (ts, trace_id) < (toDateTime64({q(before['ts'])}, 3, 'UTC'), {q(before.get('trace_id', ''))})"
                hi = min(t, parse_time(before["ts"].replace(" ", "T") + "Z") + 1)
            sql = ("SELECT ts, service, level, host, status, duration_ms, trace_id, message, attrs FROM logs\n"
                   f"WHERE $__timeFilter(ts) AND ({cond}){page}\nORDER BY ts DESC, trace_id DESC LIMIT ")
            rows, cols, scanned, windows = [], [], 0, 0
            for size in self.SEARCH_WINDOWS + [None]:
                lo = f if size is None else max(f, hi - size * 1000)
                if hi <= lo:
                    break
                r = self.query(sql + str(limit + 1 - len(rows)), lo, hi, limit=limit + 1, trusted=True)
                cols, windows, scanned = r["columns"], windows + 1, scanned + r["stats"]["rows_read"]
                rows += r["rows"]
                hi = lo
                if len(rows) > limit or lo <= f:
                    break
            out["lines"] = {"columns": [x["name"] for x in cols], "rows": rows[:limit], "has_more": len(rows) > limit,
                            "windows_scanned": windows, "rows_scanned": scanned}
            out["timings_ms"]["lines"] = round((time.perf_counter() - t0) * 1000, 1)

        want_h, want_f = "histogram" in parts, "facets" in parts
        if (want_h or want_f) and c.base_uses <= {"service", "level", "host", "status"} and not c.extras:
            # Filters on rollup dimensions only: timeline and facets come from the rollup tables.
            if want_h:
                t0 = time.perf_counter()
                r = self.query(f"{text} | timechart count by level", f, t)
                out["histogram"] = {"rows": r["rows"], "interval_s": r["range"]["interval_s"]}
                out["timings_ms"]["histogram"] = round((time.perf_counter() - t0) * 1000, 1)
            if want_f:
                t0 = time.perf_counter()
                out["facets"] = {fld: self.query(f"{text} | stats count by {fld} | sort -count | head 12", f, t)["rows"]
                                 for fld in ("level", "service", "host")}
                out["timings_ms"]["facets"] = round((time.perf_counter() - t0) * 1000, 1)
        elif want_h or want_f:
            # Text or search-time-field search: one scan of the matching rows feeds timeline and all facets.
            t0 = time.perf_counter()
            r = self.query(
                "SELECT toStartOfInterval(ts, INTERVAL $__interval second) AS t, level, service, host, count() AS c, "
                "grouping(service) AS gs, grouping(host) AS gh FROM logs\n"
                f"WHERE $__timeFilter(ts) AND ({cond})\n"
                "GROUP BY GROUPING SETS ((t, level), (service), (host)) ORDER BY t, level", f, t, limit=50000, trusted=True)
            hist, by_level, by_service, by_host = [], {}, [], []
            for tt, lvl, svc, host, n, gs, gh in r["rows"]:
                if gs == 0:
                    by_service.append([svc, n])
                elif gh == 0:
                    by_host.append([host, n])
                else:
                    hist.append([tt, lvl, n])
                    by_level[lvl] = by_level.get(lvl, 0) + n
            top = lambda rows: sorted(rows, key=lambda x: -x[1])[:12]
            out["histogram"] = {"rows": hist, "interval_s": r["range"]["interval_s"]}
            out["facets"] = {"level": top([[k, v] for k, v in by_level.items()]), "service": top(by_service), "host": top(by_host)}
            ms = round((time.perf_counter() - t0) * 1000, 1)
            out["timings_ms"]["histogram"] = out["timings_ms"]["facets"] = ms
            out["timings_ms"]["histogram_and_facets_one_scan"] = ms
        if "facets" in out:
            out["total"] = sum(n for _, n in out["facets"]["level"])
        return out

    def fields(self, text: str = "", time_from="now-1h", time_to="now", sample: int = 2000) -> dict:
        """Field sidebar for the Search tab: every field seen in the newest `sample` matching lines
        (table columns and key=value fields from the message), how many lines have it, and its top values."""
        t0 = time.perf_counter()
        r = self.search(text, time_from, time_to, limit=min(int(sample), 5000), parts=("lines",), _max=5000)
        rows = r["lines"]["rows"]
        stats: dict[str, dict] = {}

        def add(name, kind, value):
            f = stats.setdefault(name, {"name": name, "kind": kind, "n": 0, "values": {}})
            f["n"] += 1
            f["values"][value] = f["values"].get(value, 0) + 1

        for row in rows:
            for i, name in ((1, "service"), (2, "level"), (3, "host"), (4, "status")):
                add(name, "column", row[i])
            for k, v in (row[8] or {}).items():
                add(k, "extracted", v)
        out = []
        for f in stats.values():
            top = sorted(f["values"].items(), key=lambda kv: -kv[1])[:8]
            out.append({"name": f["name"], "kind": f["kind"], "coverage_pct": round(100 * f["n"] / len(rows), 1),
                        "distinct": len(f["values"]), "top": [[v, c] for v, c in top]})
        out.sort(key=lambda f: (f["kind"] != "column", -f["coverage_pct"], f["name"]))
        return {"sample_size": len(rows), "fields": out, "ms": round((time.perf_counter() - t0) * 1000, 1)}

    # ---- plain-English questions ----
    def names(self) -> tuple[list[str], list[str]]:
        """Known service and host names (cached 5 minutes) so questions can refer to them."""
        if time.time() - getattr(self, "_names_at", 0) > 300:
            def col(c):
                r = json.loads(self.raw(f"SELECT DISTINCT {c} FROM logs_1h_dims WHERE hour > now() - INTERVAL 30 DAY ORDER BY {c} LIMIT 500").data())
                return [x[0] for x in r["data"] if str(x[0]).strip()]     # ingested lines may have no host
            self._names, self._names_at = (col("service"), col("host")), time.time()
        return self._names

    def ask(self, question: str) -> dict:
        import nl
        try:
            return nl.translate(question, *self.names())
        except nl.NlError as e:
            raise QueryError(str(e)) from None

    # ---- saved views ----
    def save_view(self, name: str, sql: str, chart: str = "auto", time_from="now-1h", time_to="now") -> dict:
        name = name.strip()
        if not re.fullmatch(r"[\w .:()%\-]{1,64}", name):
            raise QueryError("view name: 1-64 chars of letters, digits, space, . _ - : ( ) %")
        if chart not in ("auto", "line", "bar", "table"):
            raise QueryError("chart must be auto|line|bar|table")
        self.query(sql, time_from, time_to, limit=1)  # validate before saving
        with self.meta_lock:
            self.meta.execute(
                "INSERT INTO views VALUES (?,?,?,?,?,?) ON CONFLICT(name) DO UPDATE SET "
                "sql=excluded.sql, chart=excluded.chart, time_from=excluded.time_from, time_to=excluded.time_to",
                (name, sql, chart, str(time_from), str(time_to), datetime.now(timezone.utc).isoformat(timespec="seconds")),
            )
            self.meta.commit()
        return self.get_view(name)

    def list_views(self) -> list[dict]:
        with self.meta_lock:
            cur = self.meta.execute("SELECT name, sql, chart, time_from, time_to, created_at FROM views ORDER BY name")
            return [dict(zip(("name", "sql", "chart", "time_from", "time_to", "created_at"), r)) for r in cur]

    def get_view(self, name: str) -> dict:
        v = next((v for v in self.list_views() if v["name"] == name), None)
        if not v:
            raise QueryError(f"no saved view named {name!r}")
        return v

    def delete_view(self, name: str) -> bool:
        with self.meta_lock:
            n = self.meta.execute("DELETE FROM views WHERE name = ?", (name,)).rowcount
            self.meta.commit()
        return n > 0

    def stats(self) -> dict:
        parts = f"clusterAllReplicas({self.cluster}, system.parts)" if self.cluster else "system.parts"
        r = json.loads(self.raw(
            "SELECT table, sum(rows) AS rows, sum(bytes_on_disk) AS disk, "
            "sum(data_uncompressed_bytes) AS raw, count() AS parts "
            f"FROM (SELECT replaceRegexpOne(table, '_local$', '') AS table, rows, bytes_on_disk, data_uncompressed_bytes "
            f"FROM {parts} WHERE active AND database = currentDatabase()) GROUP BY table ORDER BY table "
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
    ("SPL: error patterns", "level=ERROR | patterns by service", "table", "now-1h"),
    ("SPL: 5xx per minute by service", "status>=500 | timechart span=1m count by service", "line", "now-1h"),
    ("Search: timeout errors", "SELECT ts, service, host, status, duration_ms, message\nFROM logs\nWHERE $__timeFilter(ts) AND hasToken(message, 'timeout')\nORDER BY ts DESC\nLIMIT 200", "table", "now-1h"),
]
