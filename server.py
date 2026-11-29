"""fastlogs server: one process = web UI + JSON API + MCP (streamable HTTP at /mcp).

    python server.py            # http://127.0.0.1:8765  (MCP: http://127.0.0.1:8765/mcp)
"""
from __future__ import annotations

import base64
import contextvars
import functools
import hmac
import json
import os
import threading
import time
from pathlib import Path

import anyio
import uvicorn
from mcp.server.mcpserver import MCPServer
from starlette.requests import Request
from starlette.responses import FileResponse, JSONResponse

from alerts import AlertError, Alerts
from engine import SCHEMA_DOC, Engine, QueryError
from seed import RATE, insert_chunk

HOST = os.environ.get("FASTLOGS_HOST", "127.0.0.1")
PORT = int(os.environ.get("FASTLOGS_PORT", "8765"))
BASE_URL = os.environ.get("FASTLOGS_URL", f"http://{HOST}:{PORT}")
WEB = Path(__file__).parent / "web"

eng = Engine()
alerts = Alerts(eng)

# Access control: FASTLOGS_TOKENS="alice:secret1,claude:secret2" (or FASTLOGS_TOKEN=secret) makes every
# /api and /mcp request require `Authorization: Bearer <secret>`; the name is what the audit log records.
TOKENS = dict(t.split(":", 1) for t in os.environ.get("FASTLOGS_TOKENS", "").split(",") if ":" in t)
if os.environ.get("FASTLOGS_TOKEN"):
    TOKENS["user"] = os.environ["FASTLOGS_TOKEN"]
WHO = contextvars.ContextVar("who", default="anonymous")


def audited(channel: str, action: str, detail, fn):
    """Run fn, record who did what, how long it took and how many rows came back."""
    t0 = time.perf_counter()
    ok, rows = True, None
    try:
        out = fn()
        if isinstance(out, dict):
            ok = "error" not in out
            rows = out.get("row_count", len(out["rows"]) if isinstance(out.get("rows"), list) else None)
        return out
    except Exception:
        ok = False
        raise
    finally:
        try:
            text = detail if isinstance(detail, str) else json.dumps(detail, default=str)
            alerts.audit(WHO.get(), channel, action, text, rows, round((time.perf_counter() - t0) * 1000, 1), ok)
        except Exception as e:      # never let bookkeeping break a request
            print("audit failed:", str(e)[:200], flush=True)
mcp = MCPServer(
    "fastlogs",
    instructions=(
        "Sub-second log analytics over ClickHouse. Every query needs a time range (from/to, e.g. "
        "'now-15m'..'now'). For debugging start with `diagnose` (what is failing, since when, top error "
        "patterns), then `find_errors` / `log_patterns` (auto-grouped message templates) and `log_context` "
        "(lines around a failure). `list_alerts` shows what is firing right now. Use `timeseries` and `search_logs` for charts and lookups, `splunk_search` for Splunk SPL "
        "(search terms | stats | timechart | eval | rex ...) and `query_logs` for custom SQL "
        "(call `describe_schema` first). Each result includes chart_url: a link that opens the "
        "same query as a graph; `save_view` persists it."
    ),
)


def chart_url(sql: str, time_from: str, time_to: str, chart: str = "auto") -> str:
    state = json.dumps({"sql": sql, "from": time_from, "to": time_to, "chart": chart})
    return f"{BASE_URL}/#q={base64.urlsafe_b64encode(state.encode()).decode()}"


def _compact(res: dict, sql: str, time_from: str, time_to: str, max_rows: int, chart: str = "auto") -> dict:
    """Trim a result for an LLM context window; the chart link carries the full picture."""
    rows = res["rows"]
    return {
        "columns": [c["name"] for c in res["columns"]],
        "rows": rows[:max_rows],
        "row_count": len(rows),
        "rows_omitted": max(0, len(rows) - max_rows),
        "truncated_at_server_cap": res["truncated"],   # True = more rows existed than the 5000-row cap; narrow the query
        "interval_s": res["range"]["interval_s"],
        "stats": res["stats"],
        "chart_url": chart_url(sql, time_from, time_to, chart),
    }


def tool(fn):
    """Register an MCP tool; QueryError becomes a readable result so the model can self-correct."""
    @functools.wraps(fn)
    def wrapper(*a, **kw):
        def run():
            try:
                return fn(*a, **kw)
            except (QueryError, AlertError) as e:
                return {"error": str(e)}
        return audited("mcp", fn.__name__, kw or list(a), run)
    return mcp.tool()(wrapper)


# ---------------------------------------------------------------- MCP tools
@tool
def describe_schema() -> str:
    """Tables, columns, macros and charting conventions. Read before writing SQL for query_logs."""
    return SCHEMA_DOC


@tool
def timeseries(metric: str = "count", group_by: str = "", service: str = "", level: str = "",
               time_from: str = "now-1h", time_to: str = "now", max_rows: int = 300) -> dict:
    """Time-bucketed metric over a time range (auto bucket size, auto rollup table).

    metric: count | errors | error_rate_pct | avg_duration_ms | p50_duration_ms | p95_duration_ms | p99_duration_ms
    group_by: '' | 'service' | 'level'.  time_from/time_to: 'now-15m', 'now-7d', ISO-8601 or epoch.
    """
    sql = eng.timeseries_sql(metric, group_by, service, level, time_from, time_to)
    return _compact(eng.query(sql, time_from, time_to), sql, time_from, time_to, max_rows, "line")


@tool
def search_logs(text: str = "", service: str = "", level: str = "", time_from: str = "now-15m",
                time_to: str = "now", limit: int = 50) -> dict:
    """Newest-first log lines in a time range. `text` words are ANDed whole-token matches
    (case-sensitive) served by the full-text index; service/level are exact filters."""
    sql = eng.search_sql(text, service, level, limit)
    return _compact(eng.query(sql, time_from, time_to, trusted=True), sql, time_from, time_to, limit, "table")


@tool
def diagnose(time_from: str = "now-1h", time_to: str = "now", service: str = "") -> dict:
    """START HERE when asked "what's wrong / why is X failing / any errors?". One call returns: which
    services are erroring above their baseline (previous equal-length period), when the spike started
    and ended, the top error message patterns in that window (auto-grouped, no regex needed) with a
    sample line, host and trace id, plus latency vs baseline. Optionally limit to one service."""
    return eng.diagnose(time_from, time_to, service)


@tool
def find_errors(time_from: str = "now-1h", time_to: str = "now", service: str = "", search: str = "",
                limit: int = 15) -> dict:
    """All errors (level ERROR/FATAL or status>=500) in a time range, auto-grouped into message patterns
    (numbers and ids masked as <*>), with count, first/last seen, a sample line, and change versus the
    previous period ("new" = never seen before it). `service` narrows to one service (the equivalent of
    a Splunk index/sourcetype here); `search` adds plain search terms, e.g. `timeout` or `host=web-3`."""
    return eng.find_errors(time_from, time_to, service, search, limit)


@tool
def log_patterns(search: str = "", time_from: str = "now-1h", time_to: str = "now", by_service: bool = True,
                 limit: int = 20) -> dict:
    """Group ANY log lines matching `search` (search terms like `level=WARN retry` or `"connection
    refused"`; empty = everything) into message patterns with counts and change vs the previous period.
    Use to see what kinds of messages exist without reading thousands of lines."""
    Engine._terms("", search)
    return {"patterns": eng.patterns(search, time_from, time_to, by_service, limit)}


@tool
def log_context(at: str = "", host: str = "", service: str = "", trace_id: str = "", before_s: int = 30,
                after_s: int = 30, limit: int = 200) -> dict:
    """The lines AROUND a failure, oldest first: everything on `host` (and/or `service`) from before_s
    seconds before `at` to after_s seconds after it. `at` is a timestamp such as the last_seen value
    from find_errors/diagnose. Or pass `trace_id` alone to get every line of one request/trace."""
    r = eng.context(at, host, service, trace_id, before_s, after_s, limit)
    return {"columns": [c["name"] for c in r["columns"]], "rows": r["rows"], "row_count": len(r["rows"]),
            "truncated": r["truncated"], "stats": r["stats"]}


@tool
def ask_logs(question: str, max_rows: int = 100) -> dict:
    """Answer a plain-English question about the logs, e.g. "p95 latency by service over the last 6 hours"
    or "which hosts had the most 5xx errors yesterday". Translates it to a query, runs it, and returns the
    generated query (so it can be refined with splunk_search) together with the rows and a chart link."""
    t = eng.ask(question)
    r = eng.query(t["query"], t["time_from"], t["time_to"])
    return {"query": t["query"], "time_from": t["time_from"], "time_to": t["time_to"], "explanation": t["explanation"],
            "translated_by": t["engine"], **_compact(r, t["query"], t["time_from"], t["time_to"], max_rows, t["chart"])}


@tool
def list_alerts() -> list[dict]:
    """Alerts and their current state (ok / firing / error), what is firing (label -> value), the last value
    and when each was last checked. Check this first when asked "is anything alerting?"."""
    return alerts.list()


@tool
def create_alert(name: str, query: str, op: str = ">", threshold: float = 0, time_from: str = "now-5m",
                 interval_s: int = 60, webhook: str = "") -> dict:
    """Create or replace an alert: `query` (SPL or SQL returning a numeric column, e.g.
    `status>=500 | stats count by service`) is re-run every interval_s seconds over the window
    time_from..now; it fires for each row whose last numeric column satisfies `op threshold`
    (op: > >= < <= == !=). `webhook` (optional http URL) receives a JSON POST on every state change."""
    return alerts.create(name, query, op, threshold, time_from, interval_s, webhook)


@tool
def alert_history(limit: int = 50) -> list[dict]:
    """Recent alert state changes (firing / resolved / error), newest first."""
    return alerts.events(limit)


@tool
def splunk_search(query: str, time_from: str = "now-1h", time_to: str = "now", max_rows: int = 100) -> dict:
    """Run a Splunk SPL search, translated to ClickHouse SQL on the fly. Examples:
    `level=ERROR timeout | stats count by service`, `status>=500 | timechart span=1m count by service`,
    `"connection refused" | rex "to (?<dep>\\S+)" | top dep`. earliest=/latest= inside the query
    override time_from/time_to. See describe_schema for fields and the supported command list."""
    return _compact(eng.query(query, time_from, time_to), query, time_from, time_to, max_rows)


@tool
def query_logs(sql: str, time_from: str = "now-1h", time_to: str = "now", max_rows: int = 200) -> dict:
    """Run read-only ClickHouse SQL. Must contain $__timeFilter(ts) (or $__timeFilter(minute) on
    logs_1m). $__bucket(col) gives an auto-sized time bucket. Capped at 5s / 5000 rows."""
    return _compact(eng.query(sql, time_from, time_to), sql, time_from, time_to, max_rows)


@tool
def save_view(name: str, sql: str, chart: str = "auto", time_from: str = "now-1h", time_to: str = "now") -> dict:
    """Save (or overwrite) a named analytical view: SQL + time range + chart type (auto|line|bar|table)."""
    v = eng.save_view(name, sql, chart, time_from, time_to)
    return {**v, "chart_url": f"{BASE_URL}/?view={name.replace(' ', '%20')}"}


@tool
def list_views() -> list[dict]:
    """All saved analytical views."""
    return eng.list_views()


@tool
def run_view(name: str, time_from: str = "", time_to: str = "", max_rows: int = 200) -> dict:
    """Run a saved view, optionally overriding its time range."""
    v = eng.get_view(name)
    f, t = time_from or v["time_from"], time_to or v["time_to"]
    return _compact(eng.query(v["sql"], f, t), v["sql"], f, t, max_rows, v["chart"])


# ---------------------------------------------------------------- HTTP API for the UI
async def _call(fn, *a, _audit: str = "", **kw):
    try:
        run = (lambda: audited("ui", _audit, [x for x in a if isinstance(x, (str, int, float))], lambda: fn(*a, **kw))) if _audit \
            else (lambda: fn(*a, **kw))
        return JSONResponse(await anyio.to_thread.run_sync(run))
    except (QueryError, AlertError) as e:
        return JSONResponse({"error": str(e)}, status_code=400)


@mcp.custom_route("/", methods=["GET"])
async def index(_: Request):
    return FileResponse(WEB / "index.html", headers={"Cache-Control": "no-store"})


@mcp.custom_route("/api/query", methods=["POST"])
async def api_query(req: Request):
    b = await req.json()
    return await _call(eng.query, b.get("sql", ""), b.get("from", "now-1h"), b.get("to", "now"),
                       int(b.get("limit", 5000)), _audit="query")


@mcp.custom_route("/api/search", methods=["POST"])
async def api_search(req: Request):
    b = await req.json()
    parts = tuple(b.get("parts") or ("lines", "histogram", "facets"))
    return await _call(eng.search, b.get("q", ""), b.get("from", "now-1h"), b.get("to", "now"), int(b.get("limit", 100)),
                       b.get("before"), parts, _audit="search" if "lines" in parts and not b.get("before") else "")


@mcp.custom_route("/api/fields", methods=["POST"])
async def api_fields(req: Request):
    b = await req.json()
    return await _call(eng.fields, b.get("q", ""), b.get("from", "now-1h"), b.get("to", "now"))


@mcp.custom_route("/api/context", methods=["POST"])
async def api_context(req: Request):
    b = await req.json()
    return await _call(eng.context, b.get("at", ""), b.get("host", ""), b.get("service", ""), b.get("trace_id", ""),
                       int(b.get("before_s", 30)), int(b.get("after_s", 30)), int(b.get("limit", 200)))


@mcp.custom_route("/api/ask", methods=["POST"])
async def api_ask(req: Request):
    b = await req.json()
    return await _call(eng.ask, b.get("question", ""), _audit="ask")


@mcp.custom_route("/api/views", methods=["GET", "POST"])
async def api_views(req: Request):
    if req.method == "GET":
        return await _call(eng.list_views)
    b = await req.json()
    return await _call(eng.save_view, b.get("name", ""), b.get("sql", ""), b.get("chart", "auto"),
                       b.get("from", "now-1h"), b.get("to", "now"))


@mcp.custom_route("/api/views/{name}", methods=["DELETE"])
async def api_view_delete(req: Request):
    return await _call(lambda: {"deleted": eng.delete_view(req.path_params["name"])})


@mcp.custom_route("/api/ingest", methods=["POST"])
async def api_ingest(req: Request):
    b = await req.json()
    events = b.get("events") if isinstance(b, dict) else b
    return await _call(lambda n: eng.ingest(events), len(events) if isinstance(events, list) else 0, _audit="ingest")


@mcp.custom_route("/api/alerts", methods=["GET", "POST"])
async def api_alerts(req: Request):
    if req.method == "GET":
        return await _call(lambda: {"alerts": alerts.list(), "events": alerts.events(50)})
    b = await req.json()
    return await _call(alerts.create, b.get("name", ""), b.get("query", ""), b.get("op", ">"), float(b.get("threshold", 0)),
                       b.get("from", "now-5m"), int(b.get("interval_s", 60)), b.get("webhook", ""), _audit="create_alert")


@mcp.custom_route("/api/alerts/{name}", methods=["DELETE", "POST"])
async def api_alert_one(req: Request):
    name = req.path_params["name"]
    if req.method == "DELETE":
        return await _call(lambda n: {"deleted": alerts.delete(n)}, name, _audit="delete_alert")
    return await _call(alerts.check, name)


@mcp.custom_route("/api/audit", methods=["GET"])
async def api_audit(req: Request):
    return await _call(lambda: {"entries": alerts.audit_log(int(req.query_params.get("limit", 200))), "auth": bool(TOKENS)})


@mcp.custom_route("/api/stats", methods=["GET"])
async def api_stats(_: Request):
    return await _call(eng.stats)


@mcp.custom_route("/api/schema", methods=["GET"])
async def api_schema(_: Request):
    return JSONResponse({"schema": SCHEMA_DOC})


class Auth:
    """ASGI wrapper: checks the bearer token on /api and /mcp, and tags the request with who is calling."""

    def __init__(self, inner):
        self.inner = inner

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or not (scope["path"].startswith("/api/") or scope["path"].startswith("/mcp")):
            return await self.inner(scope, receive, send)
        who = "anonymous"
        if TOKENS:
            given = dict(scope["headers"]).get(b"authorization", b"").decode(errors="replace").removeprefix("Bearer ").strip()
            who = next((name for name, tok in TOKENS.items() if hmac.compare_digest(tok, given)), None)
            if not who:
                body = b'{"error": "missing or wrong access token (send Authorization: Bearer <token>)"}'
                await send({"type": "http.response.start", "status": 401, "headers": [
                    (b"content-type", b"application/json"), (b"www-authenticate", b"Bearer"), (b"content-length", str(len(body)).encode())]})
                return await send({"type": "http.response.body", "body": body})
        token = WHO.set(who)
        try:
            await self.inner(scope, receive, send)
        finally:
            WHO.reset(token)


app = Auth(mcp.streamable_http_app(stateless_http=True, json_response=True, host=HOST))

def live_ingest(period: float = 2.0) -> None:
    """Keep the demo data flowing: backfill the gap since the last row, then append every 2s.
    Also shows ingest + rollup maintenance running alongside queries."""
    try:
        last = int(json.loads(eng.raw("SELECT toUnixTimestamp64Milli(max(ts)) FROM logs").data())["data"][0][0])
    except Exception:
        last = 0
    now = int(time.time() * 1000)
    last = max(last, now - 86_400_000) if last else now
    salt = now
    while True:
        now = int(time.time() * 1000)
        n = (now - last) * RATE // 1000
        if n > 0:
            insert_chunk(eng, n, last, now - last, salt)
            last, salt = now, salt + 1
        time.sleep(period)


def warm_up() -> None:
    """Touch the text index and marks of every part once, so the first user search is not the
    one that pays for loading them (measured: seconds on large parts)."""
    try:
        eng.raw("SELECT count() FROM logs WHERE ts > now() - INTERVAL 30 DAY AND hasToken(message, 'warmup')", "Null")
        eng.raw("SELECT count(), sum(duration_ms) FROM logs WHERE ts > now() - INTERVAL 1 DAY", "Null")
    except Exception as e:  # warm-up is best effort
        print("warm-up skipped:", str(e)[:200])


if __name__ == "__main__":
    threading.Thread(target=warm_up, daemon=True).start()
    alerts.start()
    if os.environ.get("FASTLOGS_LIVE", "1") != "0":
        threading.Thread(target=live_ingest, daemon=True).start()
    print(f"fastlogs UI  {BASE_URL}/\nfastlogs MCP {BASE_URL}/mcp")
    uvicorn.run(app, host=HOST, port=PORT, log_level="warning")
