"""End-to-end checks for access tokens, the audit log, ingest and alerts: `python test_ops.py`.

Starts its own server on port 8799 (with FASTLOGS_DATA as given, tokens for two identities and live
ingest off) plus a local webhook receiver, and drives everything over HTTP. Takes about a minute
because it waits for an alert to fire and then to resolve.
"""
import json
import os
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer

BASE, HOOK_PORT = "http://127.0.0.1:8799", 8798
hooks = []


class Hook(BaseHTTPRequestHandler):
    def do_POST(self):
        hooks.append(json.loads(self.rfile.read(int(self.headers["content-length"]))))
        self.send_response(200)
        self.end_headers()

    def log_message(self, *a):
        pass


threading.Thread(target=HTTPServer(("127.0.0.1", HOOK_PORT), Hook).serve_forever, daemon=True).start()
env = {**os.environ, "FASTLOGS_PORT": "8799", "FASTLOGS_LIVE": "0", "FASTLOGS_TOKENS": "alice:tok-alice,claude:tok-claude"}
srv = subprocess.Popen([sys.executable, "server.py"], env=env, stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT)


def call(path, body=None, token="tok-alice", method=None, mcp=False):
    headers = {"content-type": "application/json"}
    if mcp:
        headers["accept"] = "application/json, text/event-stream"
    if token:
        headers["authorization"] = f"Bearer {token}"
    req = urllib.request.Request(BASE + path, json.dumps(body).encode() if body is not None else None, headers, method=method)
    try:
        r = urllib.request.urlopen(req, timeout=30)
        return r.status, json.loads(r.read() or b"{}")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"{}")


def tool(name, args, token="tok-claude"):
    code, r = call("/mcp", {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": name, "arguments": args}}, token, mcp=True)
    if code != 200 or not r.get("result", {}).get("content"):
        return code, r
    items = [json.loads(c["text"]) for c in r["result"]["content"]]      # a list result arrives as one item per element
    return code, (items[0] if len(items) == 1 and isinstance(items[0], dict) and "name" not in items[0] else items)


fails = 0
STARTED = time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime())


def check(name, cond, extra=""):
    global fails
    fails += not cond
    print(f"{'PASS' if cond else 'FAIL'} {name} {extra if not cond else ''}")


try:
    for _ in range(90):
        try:
            if urllib.request.urlopen(BASE + "/", timeout=2).status == 200:
                break
        except Exception:
            time.sleep(1)
    # ---- access tokens
    check("page itself loads without a token", urllib.request.urlopen(BASE + "/").status == 200)
    check("API without a token is refused (401)", call("/api/views", token=None)[0] == 401)
    check("API with a wrong token is refused", call("/api/query", {"sql": "| stats count"}, token="nope")[0] == 401)
    check("MCP without a token is refused", call("/mcp", {"jsonrpc": "2.0", "id": 1, "method": "tools/list"}, None, mcp=True)[0] == 401)
    check("API with a valid token works", call("/api/query", {"sql": "| stats count", "from": "now-1h"})[0] == 200)
    code, t = tool("splunk_search", {"query": "level=ERROR | stats count by service", "time_from": "now-1h"})
    check("MCP with a valid token works", code == 200 and "rows" in t, str(t)[:200])

    # ---- ingest (derived fields, patterns, rollups all happen on insert)
    svc = f"opstest{int(time.time()) % 100000}"
    code, r = call("/api/ingest", {"events": [{"service": svc, "level": "info", "status": 200, "host": svc + "-1",
                                               "message": f"order placed order={i} amount=19.99"} for i in range(5)]})
    check("ingest accepts events", code == 200 and r.get("ingested") == 5, str(r))
    code, r = call("/api/query", {"sql": f"service={svc} | stats count, dc(order) AS orders, max(amount) AS amt", "from": "now-5m"})
    check("ingested lines are searchable with their key=value fields", code == 200 and r["rows"] == [[5, 5, 19.99]], str(r.get("rows")))
    check("ingest rejects a line without a message", call("/api/ingest", [{"service": svc}])[0] == 400)

    # ---- alerts: ok -> firing -> resolved, with webhook calls and one alert covering several groups
    q = f"service={svc} level=ERROR | stats count by host"
    code, a = call("/api/alerts", {"name": "ops test errors", "query": q, "op": ">", "threshold": 3, "from": "now-20s",
                                   "interval_s": 5, "webhook": f"http://127.0.0.1:{HOOK_PORT}/hook"})
    check("alert is created and starts ok", code == 200 and a.get("state") == "ok", str(a))
    check("alert query without a number is rejected", call("/api/alerts", {"name": "bad", "query": f"service={svc} | head 5"})[0] == 400)
    call("/api/ingest", {"events": [{"service": svc, "level": "ERROR", "status": 503, "host": f"{svc}-{1 + i % 2}",
                                     "message": f"upstream timeout calling redis after {900 + i}ms"} for i in range(12)]})
    t0 = time.time()
    while time.time() - t0 < 15 and not any(h["state"] == "firing" for h in hooks):
        time.sleep(0.5)
    fired = next((h for h in hooks if h["state"] == "firing"), None)
    check("alert fires within one check interval and calls the webhook", fired is not None, f"hooks={hooks}")
    check("it reports each group that crossed the threshold", bool(fired) and fired["firing"] == {f"{svc}-1": 6.0, f"{svc}-2": 6.0}, str(fired))
    code, t = tool("list_alerts", {})
    lst = t if isinstance(t, list) else [t]
    check("MCP list_alerts shows it firing", code == 200 and any(x["name"] == "ops test errors" and x["state"] == "firing" for x in lst), str(t)[:300])
    t0 = time.time()
    while time.time() - t0 < 40 and not any(h["state"] == "ok" for h in hooks):
        time.sleep(1)
    check("alert resolves once the errors leave the window, and calls the webhook again", any(h["state"] == "ok" for h in hooks))
    code, d = call("/api/alerts")
    kinds = [e["kind"] for e in d["events"] if e["name"] == "ops test errors"]
    check("history records firing then resolved", kinds[:2] == ["resolved", "firing"], str(kinds))
    check("alert can be deleted", call("/api/alerts/ops%20test%20errors", method="DELETE")[1].get("deleted") is True)

    # ---- audit log: who did what, through which door
    code, d = call("/api/audit?limit=300")
    ent = [e for e in d["entries"] if e["ts"] >= STARTED]      # only this run: the data dir may hold older history
    who = {(e["who"], e["channel"], e["action"]) for e in ent}
    check("audit records UI actions under the token's name", ("alice", "ui", "query") in who and ("alice", "ui", "ingest") in who, str(sorted(who)))
    check("audit records MCP tool calls under the other token's name", ("claude", "mcp", "splunk_search") in who and ("claude", "mcp", "list_alerts") in who, str(sorted(who)))
    e = next(x for x in ent if x["action"] == "splunk_search")
    check("audit entry has the query text, row count and duration", "level=ERROR" in e["detail"] and e["rows"] is not None and e["ms"] is not None, str(e))
    check("refused requests are not logged as anyone", not any(x["who"] not in ("alice", "claude") for x in ent))
finally:
    srv.terminate()
print(f"\n{20} checks, {fails} failed")
sys.exit(1 if fails else 0)
