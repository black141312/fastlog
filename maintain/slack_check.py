"""Check of the Slack card: its layout, posting and updating, signed button clicks, approve, decline and resolve.
Slack, GitHub and fastlog are stand-ins inside this file; nothing leaves the machine.

    python3 maintain/slack_check.py
"""
import hashlib, hmac, http.server, json, os, sys, tempfile, threading, time, urllib.error, urllib.parse, urllib.request

calls = []  # (method, body) the stand-in Slack received


class Slack(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        body = json.loads(self.rfile.read(int(self.headers["content-length"])))
        calls.append((self.path.rsplit("/", 1)[-1], body, self.headers.get("authorization")))
        out = json.dumps({"ok": True, "ts": body.get("ts", "111.222"), "channel": "C123"}).encode()
        self.send_response(200)
        self.send_header("content-length", str(len(out)))
        self.end_headers()
        self.wfile.write(out)

    def log_message(self, *a):
        pass


srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Slack)
threading.Thread(target=srv.serve_forever, daemon=True).start()
tmp = tempfile.mkdtemp()
os.environ.update(FASTLOGS_URL="http://127.0.0.1:1", MAINTAIN_CLIENTS="", MAINTAIN_DIR=tmp, MAINTAIN_SLACK_TOKEN="xoxb-test", MAINTAIN_SLACK_CHANNEL="#demo",
                  MAINTAIN_SLACK_SECRET="shh", MAINTAIN_SLACK_API=f"http://127.0.0.1:{srv.server_port}", MAINTAIN_SLACK_APPROVERS="U1", MAINTAIN_RESOLVE_AFTER="1",
                  MAINTAIN_PUBLIC_URL="https://logs.example.com", MAINTAIN_SILENCE="0", MAINTAIN_4XX_MIN="0")
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import maintainer as m

failed = 0


def check(name, ok, detail=""):
    global failed
    failed += not ok
    print(("ok   " if ok else "FAIL ") + name + ("" if ok else f"   {str(detail)[:900]}"), flush=True)


s = {"at": time.time(), "service": "shop", "pattern": "<*>-<*> ERROR GET /readme failed: TypeError <b> (x.py:<*> in f)", "count": 19, "status": "pr opened", "phase": "approval",
     "pr": "https://github.com/example/shop/pull/7", "repo": tmp, "repo_url": "", "errors": ["07:13:01 GET /readme failed <x>"],
     "change": "`c6d7e05` Tidy up", "steps": [[time.time(), "Detected · 19 errors"], [time.time(), "Fix ready · <https://github.com/example/shop/pull/7|pull request #7>"]]}
b = json.dumps(m.card_blocks("abc123", s))
check("card: headline without the masked start, escaped; latest change; steps; waiting line",
      "*shop \\u00b7 GET /readme failed: TypeError &lt;b&gt; (x.py:\\u2026 in f)*" in b and "Latest change before it: `c6d7e05` Tidy up" in b and "Detected \\u00b7 19 errors" in b and "Waiting for approval" in b, b)
ids = [e.get("action_id") for blk in m.card_blocks("abc123", s) if blk["type"] == "actions" for e in blk["elements"]]
check("card: approve, decline, show errors and the two links while waiting; errors folded away", ids == ["approve", "decline", "errors", "link_pr", "link_ui"] and "07:13:01" not in b, ids)
b = json.dumps(m.card_blocks("abc123", {**s, "expanded": True, "phase": "merged"}))
check("card: expanded shows the kept error lines escaped; no approve button after the merge", "07:13:01 GET /readme failed &lt;x&gt;" in b and "Hide errors" in b and '"approve"' not in b, b)

m.card("abc123", s)
m.card("abc123", s)
check("slack: first a post with the bot token, then an update of the same message in the channel id Slack returned",
      [c[0] for c in calls] == ["chat.postMessage", "chat.update"] and calls[0][2] == "Bearer xoxb-test" and calls[0][1]["channel"] == "#demo"
      and calls[1][1]["channel"] == "C123" and calls[1][1]["ts"] == "111.222", calls)

# the click listener
lst = http.server.ThreadingHTTPServer(("127.0.0.1", 0), m.Clicks)
threading.Thread(target=lst.serve_forever, daemon=True).start()


def click(action, uid="U1", secret="shh", ts=None, iid="abc123"):
    ts = str(int(ts or time.time()))
    body = urllib.parse.urlencode({"payload": json.dumps({"user": {"id": uid, "username": "aditya <b>"}, "actions": [{"action_id": action, "value": iid}]})}).encode()
    sig = "v0=" + hmac.new(secret.encode(), b"v0:" + ts.encode() + b":" + body, hashlib.sha256).hexdigest()
    try:
        return urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{lst.server_port}/", body, {"x-slack-request-timestamp": ts, "x-slack-signature": sig})).status
    except urllib.error.HTTPError as e:
        return e.code


check("clicks: a wrong signature and an old timestamp are refused and queue nothing", click("approve", secret="other") == 401 and click("approve", ts=time.time() - 900) == 401 and m.CLICKS.empty())
check("clicks: a signed click is accepted and queued", click("errors") == 200 and m.CLICKS.get_nowait() == ("errors", "abc123", "aditya <b>", "U1"))

ran = []
m.sh = lambda cmd, repo, token="": (ran.append(cmd), (0, ""))[1]
c, spath = {"name": ""}, os.path.join(tmp, "state.json")
m.save({"abc123": s}, spath)
load = lambda: json.load(open(spath))["abc123"]
click("errors"); m.clicked([c])
check("show errors: the card is expanded and nothing is merged", load().get("expanded") is True and not ran and "07:13:01" in json.dumps(calls[-1][1]))
click("approve", uid="U2"); m.clicked([c])
check("approve by someone not in MAINTAIN_SLACK_APPROVERS does nothing", load()["phase"] == "approval" and not ran)
click("approve"); m.clicked([c])
st = load()
check("approve: the pull request is merged with gh, the card says who approved, buttons gone",
      ran == [m.GH + ["pr", "merge", s["pr"], "--merge"]] and st["phase"] == "merged" and "Approved by aditya &lt;b&gt; \u00b7 merged" in st["steps"][-1][1]
      and '"approve"' not in json.dumps(calls[-1][1]) and "Watching the logs" in json.dumps(calls[-1][1]), (ran, st))
click("approve"); m.clicked([c])
check("a second approve click does nothing", len(ran) == 1)

# resolve: the error is still logged -> stays open; gone -> resolved
seen = [{"pattern": s["pattern"], "service": "shop", "count": 3}]
m.api = lambda c, path, body=None: {"patterns": [p for p in seen if int(p["count"]) < 5] if isinstance((body or {}).get("from"), int) else [], "rows": []}
time.sleep(1.2)
m.run_once(c)
check("after the merge: still logged, so not resolved", load()["phase"] == "merged")
seen.clear()
m.run_once(c)
st = load()
check("after the merge: no longer logged, so resolved, and the card says so", st["phase"] == "resolved" and "Resolved" in st["steps"][-1][1] and "large_green_circle" in json.dumps(calls[-1][1]), st)

# decline
s2 = {**s, "steps": list(s["steps"]), "slack_ts": "", "pr": "https://github.com/example/shop/pull/8"}
m.save({"dec456": s2}, spath)
click("decline", iid="dec456"); m.clicked([c])
st = json.load(open(spath))["dec456"]
check("decline: the pull request is closed with gh and the card says who declined", ran[-1] == m.GH + ["pr", "close", s2["pr"]] and st["phase"] == "declined" and "Declined by" in st["steps"][-1][1], (ran, st))

print("all passed" if not failed else f"FAILED: {failed}")
sys.exit(1 if failed else 0)
