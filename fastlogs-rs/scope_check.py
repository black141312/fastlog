"""Check that a token limited to a service prefix (FASTLOGS_TOKENS=name:secret:prefix) cannot read or write
another client's data through any endpoint. Starts the Rust server itself and stops it.

    cargo build --release --manifest-path fastlogs-rs/Cargo.toml
    python fastlogs-rs/scope_check.py     # from the repo root; needs FASTLOGS_CLICKHOUSE_URL
"""
import json, os, secrets, shutil, subprocess, sys, time, urllib.error, urllib.request

PORT, TMP = 8787, "/tmp/fastlogs-scope"
R = secrets.token_hex(3)  # fresh names per run, so old rows in the database cannot confuse the counts
ACME, GLOBEX = f"acme{R}-", f"globex{R}-"
TOK = {n: secrets.token_hex(16) for n in ("admin", "acme", "globex")}
BASE = f"http://127.0.0.1:{PORT}"
shutil.rmtree(TMP, ignore_errors=True)
os.makedirs(TMP)
ENV = {**os.environ, "FASTLOGS_PORT": str(PORT), "FASTLOGS_DATA": TMP, "FASTLOGS_ALERTS": "0",
       "FASTLOGS_TOKENS": f"admin:{TOK['admin']},acme:{TOK['acme']}:{ACME},globex:{TOK['globex']}:{GLOBEX}"}
NOW = int(time.time() * 1000)
RANGE = {"from": NOW - 3_600_000, "to": NOW + 600_000}
failed = 0


def check(name, ok, detail=""):
    global failed
    failed += not ok
    print(f"{'ok  ' if ok else 'FAIL'} {name}" + (f"   {str(detail)[:300]}" if detail and not ok else ""), flush=True)


def api(who, path, body=None):
    """(HTTP status, response text)"""
    req = urllib.request.Request(BASE + path, None if body is None else json.dumps(body).encode(), {"content-type": "application/json", "authorization": f"Bearer {TOK[who]}"})
    try:
        return 200, urllib.request.urlopen(req, timeout=30).read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()[:400]


def events(prefix, n=30):
    c = prefix.rstrip("-")
    return [{"ts": NOW - i * 1000, "service": prefix + "web", "level": "ERROR" if i % 3 == 0 else "INFO", "host": f"{c}-host", "status": 500 if i % 3 == 0 else 200,
             "trace_id": f"{c}-trace-{i}", "message": f"{c}secret payment {i} failed for card {i}"} for i in range(n)]


def mcp(who, tool, args):
    return api(who, "/mcp", {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": tool, "arguments": args}})


srv = subprocess.Popen(["./fastlogs-rs/target/release/fastlogs"], env=ENV, stdout=open(f"{TMP}/server.log", "a"), stderr=subprocess.STDOUT)
try:
    for _ in range(400):
        try:
            if api("admin", "/api/schema")[0] == 200:
                break
        except OSError:
            time.sleep(0.05)
    else:
        sys.exit(f"the server did not start, see {TMP}/server.log")

    # writing
    check("scoped token writes its own service", api("acme", "/api/ingest", events(ACME))[0] == 200)
    check("other client writes its own service", api("globex", "/api/ingest", events(GLOBEX))[0] == 200)
    code, text = api("acme", "/api/ingest", events(GLOBEX, 2))
    check("scoped token cannot write another client's service", code == 400 and "must start with" in text, text)
    code, text = api("acme", "/api/ingest", [{"message": "no service given"}])
    check("scoped token cannot write without a service name", code == 400 and "must start with" in text, text)
    span = lambda p: [{"trace_id": p + "t1", "span_id": "s1", "kind": "llm", "name": "chat", "service": p + "bot", "model": "m", "input": p + "prompt", "output": p + "answer"}]
    check("scoped token writes its own AI spans", api("acme", "/api/ai/ingest", span(ACME))[0] == 200 and api("globex", "/api/ai/ingest", span(GLOBEX))[0] == 200)
    check("scoped token cannot write another client's AI spans", api("acme", "/api/ai/ingest", span(GLOBEX))[0] == 400)
    for _ in range(100):  # until all rows are visible
        code, text = api("admin", "/api/query", {"sql": f"SELECT count() FROM logs WHERE $__timeFilter(ts) AND (startsWith(service, '{ACME}') OR startsWith(service, '{GLOBEX}'))", **RANGE})
        if code == 200 and json.loads(text)["rows"][0][0] == 60:
            break
        time.sleep(0.1)
    check("admin token sees both clients' 60 rows", code == 200 and json.loads(text)["rows"][0][0] == 60, text)

    # reading: every endpoint, asked as acme, must show acme's data and nothing of globex's
    g, a = GLOBEX.rstrip("-"), ACME.rstrip("-")
    reads = {
        "SPL stats by service": ("/api/query", {"sql": "| stats count by service", **RANGE}),
        "SPL raw lines": ("/api/query", {"sql": "| head 200", **RANGE}),
        "SPL timechart on the 1-minute rollup": ("/api/query", {"sql": "| timechart span=5m count by service", **RANGE}),
        "SPL timechart on the hourly rollup": ("/api/query", {"sql": "| timechart span=1h count by host", **RANGE}),
        "search": ("/api/search", {"q": "", **RANGE}),
        "search_logs": ("/api/search_logs", {"text": "payment", **RANGE}),
        "fields": ("/api/fields", {"q": "", **RANGE}),
        "patterns": ("/api/patterns", {"search": "", **RANGE}),
        "find_errors": ("/api/find_errors", RANGE),
        "diagnose": ("/api/diagnose", RANGE),
        "timeseries by service": ("/api/timeseries", {"metric": "count", "group_by": "service", **RANGE}),
        "AI search": ("/api/ai/search", RANGE),
        "AI usage by service": ("/api/ai/usage", {"group_by": "service", **RANGE}),
    }
    for name, (path, body) in reads.items():
        code, text = api("acme", path, body)
        check(f"{name}: own data only", code == 200 and a in text and g not in text, f"{code} {'LEAK ' if g in text else ''}{text}")
        code, text = api("admin", path, body)
        check(f"{name}: admin still sees the other client", code == 200 and g in text, f"{code} {text}")

    # asking for the other client's data by name must come back empty
    rows = lambda text: json.loads(text).get("rows", "?")
    for name, path, body in [("search_logs for the other client's word", "/api/search_logs", {"text": f"{g}secret", **RANGE}),
                             ("search_logs for the other client's service", "/api/search_logs", {"text": "payment", "service": GLOBEX + "web", **RANGE}),
                             ("SPL filter on the other client's service", "/api/query", {"sql": f'service="{GLOBEX}web" | head 10', **RANGE}),
                             ("context of the other client's trace", "/api/context", {"trace_id": f"{g}-trace-1", "at": NOW}),
                             ("context around a time on the other client's host", "/api/context", {"at": NOW, "host": f"{g}-host", "before_s": 600}),
                             ("AI trace of the other client", "/api/ai/trace", {"trace_id": GLOBEX + "t1", "at": NOW})]:
        code, text = api("acme", path, body)
        # the response repeats the query text, so only the returned rows and spans are looked at
        got = json.loads(text) if code == 200 else {}
        check(f"{name}: empty", code == 200 and got.get("rows", []) == [] and got.get("spans", []) == [], f"{code} {text}")
    code, text = api("acme", "/api/context", {"trace_id": f"{a}-trace-1", "at": NOW})
    check("context of the token's own trace still works", code == 200 and len(rows(text)) == 1, text)

    # raw SQL and shared things are closed to a scoped token
    for sql in ("SELECT count() FROM logs WHERE $__timeFilter(ts)", "SELECT service FROM logs_1h_dims WHERE $__timeFilter(hour)",
                "SELECT query FROM system.query_log WHERE $__timeFilter(event_time)", "WITH 1 AS x SELECT message FROM default.logs WHERE $__timeFilter(ts)"):
        code, text = api("acme", "/api/query", {"sql": sql, **RANGE})
        check(f"raw SQL refused: {sql[:45]}", code == 400 and "raw SQL" in text and g not in text, f"{code} {text}")
    check("raw SQL still works for the admin token", api("admin", "/api/query", {"sql": "SELECT count() FROM logs WHERE $__timeFilter(ts)", **RANGE})[0] == 200)
    for path in ("/api/stats", "/api/views", "/api/alerts", "/api/audit"):
        check(f"{path} refused for a scoped token, open for admin", api("acme", path)[0] == 403 and api("admin", path)[0] == 200)
    check("saving a view refused", api("acme", "/api/views", {"name": "v", "sql": "| stats count", **RANGE})[0] == 403)

    # the MCP server
    code, text = mcp("acme", "find_errors", {})
    check("MCP find_errors: own data only", code == 200 and a in text and g not in text, text)
    code, text = mcp("acme", "query_logs", {"sql": "SELECT service FROM logs WHERE $__timeFilter(ts)"})
    check("MCP raw SQL refused", code == 200 and "raw SQL" in text and g not in text, text)
    code, text = mcp("acme", "query_logs", {"sql": "| stats count by service"})
    check("MCP SPL: own data only", code == 200 and a in text and g not in text, text)
    code, text = mcp("acme", "timeseries", {})
    check("MCP timeseries works for a scoped token", code == 200 and '"isError":false' in text and "raw SQL" not in text and g not in text, text)
    code, text = mcp("acme", "diagnose", {})
    check("MCP diagnose: own data only", code == 200 and a in text and g not in text, text)
    for tool, args in (("list_views", {}), ("list_alerts", {}), ("alert_history", {})):
        code, text = mcp("acme", tool, args)
        check(f"MCP {tool} refused", code == 200 and "not available" in text, text)

    # the Ask box knows service names; the admin fills the shared name cache first
    api("admin", "/api/ask", {"question": f"how many errors for {GLOBEX}web"})
    code, text = api("acme", "/api/ask", {"question": f"how many errors for {GLOBEX}web in the last hour"})
    check("Ask does not recognise the other client's service name", f"service={GLOBEX}web" not in text, text)
    code, text = api("acme", "/api/ask", {"question": f"how many errors for {ACME}web in the last hour"})
    check("Ask recognises the token's own service name", f"service={ACME}web" in text, text)
    code, text = api("admin", "/api/ask", {"question": f"how many errors for {GLOBEX}web in the last hour"})
    check("Ask still recognises it for admin", f"service={GLOBEX}web" in text, text)
finally:
    srv.terminate()
    srv.wait()
print(f"{'FAILED: ' + str(failed) if failed else 'all passed'}")
sys.exit(1 if failed else 0)
