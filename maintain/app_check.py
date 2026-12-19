"""Check the maintainer's parts that talk to the outside: GitHub App tokens, alert formats (Slack, PagerDuty) and the
rule that a signed-up client's webhook is only called at a public address. A stand-in for the GitHub API on
127.0.0.1: no network, no ClickHouse, no fastlog server.

    python maintain/app_check.py     # needs the openssl command
"""
import base64, http.server, json, os, shutil, subprocess, sys, threading, time

TMP = "/tmp/fastlogs-app"
shutil.rmtree(TMP, ignore_errors=True)
os.makedirs(TMP)
subprocess.run(["openssl", "genrsa", "-out", f"{TMP}/app.pem", "2048"], check=True, capture_output=True)
subprocess.run(["openssl", "rsa", "-in", f"{TMP}/app.pem", "-pubout", "-out", f"{TMP}/pub.pem"], check=True, capture_output=True)
with open(f"{TMP}/git.py", "w") as f:
    f.write("import json, os, sys\nprint(json.dumps({'argv': sys.argv[1:], 'token': os.environ.get('GH_TOKEN', '')}))\n")
calls, hooks, failed = [], [], 0


def check(name, ok, detail=""):
    global failed
    failed += not ok
    print(f"{'ok  ' if ok else 'FAIL'} {name}" + (f"   {str(detail)[:400]}" if detail and not ok else ""), flush=True)


class GitHub(http.server.BaseHTTPRequestHandler):
    """The two GitHub API calls an app makes. The app is installed on example/shop only."""
    def answer(self):
        body = self.rfile.read(int(self.headers.get("content-length", 0)))
        head, payload, sig = self.headers.get("authorization", "").removeprefix("Bearer ").split(".")
        with open(f"{TMP}/sig", "wb") as f:
            f.write(base64.urlsafe_b64decode(sig + "=="))
        signed = subprocess.run(["openssl", "dgst", "-sha256", "-verify", f"{TMP}/pub.pem", "-signature", f"{TMP}/sig"], input=f"{head}.{payload}".encode(), capture_output=True).returncode == 0
        claims = json.loads(base64.urlsafe_b64decode(payload + "=="))
        calls.append({"path": self.path, "signed": signed, "claims": claims, "body": body.decode()})
        out = {"/repos/example/shop/installation": {"id": 77}, "/app/installations/77/access_tokens": {"token": "ghs_test"}}.get(self.path)
        self.send_response(200 if out and signed else 404)
        self.end_headers()
        self.wfile.write(json.dumps(out or {"message": "Not Found"}).encode())
    do_GET = do_POST = answer
    log_message = lambda *a: None


class Hook(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        hooks.append(json.loads(self.rfile.read(int(self.headers["content-length"]))))
        self.send_response(200)
        self.end_headers()
    log_message = lambda *a: None


for port, handler in ((8795, GitHub), (8796, Hook)):
    threading.Thread(target=http.server.HTTPServer(("127.0.0.1", port), handler).serve_forever, daemon=True).start()
os.environ.update(FASTLOGS_URL="http://127.0.0.1:1", MAINTAIN_GH_API="http://127.0.0.1:8795", MAINTAIN_GH_APP_ID="12345", MAINTAIN_GH_APP_KEY=f"{TMP}/app.pem",
                  MAINTAIN_GIT=f"{sys.executable} {TMP}/git.py", MAINTAIN_CLIENTS="")
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import maintainer as m

try:
    tok = m.app_token("https://github.com/example/shop")
    check("a repo with the app installed gets a token", tok == "ghs_test", calls)
    check("both calls carried a token signed with the app's key", len(calls) == 2 and all(c["signed"] for c in calls), calls)
    c0 = calls[0]["claims"] if calls else {}
    check("the signed claim names the app and lasts under ten minutes", c0.get("iss") == "12345" and 0 < c0.get("exp", 0) - time.time() <= 600, c0)
    check("the token is asked for that one repository only", len(calls) == 2 and json.loads(calls[1]["body"]) == {"repositories": ["shop"]}, calls)
    m.app_token("https://github.com/example/shop")
    check("the token is reused, not asked for on every round", len(calls) == 2, len(calls))
    check("a repo without the app installed gets no token", m.app_token("https://github.com/someone/else") == "")
    check("a .git ending is the same repo", m.app_token("https://github.com/example/shop.git") == "ghs_test")
    m.APP_KEY = f"{TMP}/missing.pem"
    check("a missing key file gives no token and no crash", m.app_token("https://github.com/example/other") == "")

    out = json.loads(m.sh(m.GIT + ["push", "-u", "origin", "fix/x"], TMP, "ghs_test")[1])
    check("git gets the token through its environment, never on the command line", out["token"] == "ghs_test" and "ghs_test" not in " ".join(out["argv"])
          and out["argv"][-4:] == ["push", "-u", "origin", "fix/x"] and any("credential.helper=!" in a for a in out["argv"]), out)
    out = json.loads(m.sh(m.GIT + ["status"], TMP)[1])
    check("without a token git runs as before", out == {"argv": ["status"], "token": os.environ.get("GH_TOKEN", "")}, out)

    one, two = [("acme-shop", "/r/shop", "u1")], [("acme-shop", "/r/shop", "u1"), ("acme-shop-admin", "/r/admin", "u2")]
    check("one repo serves every service; with several the longest matching name wins; no match is no repo; a clients-file client keeps its repo",
          [m.pick({"repos": one}, "acme-api"), m.pick({"repos": two}, "Acme-Shop-Admin-worker"), m.pick({"repos": two}, "acme-shop"), m.pick({"repos": two}, "acme-api"), m.pick({"repos": []}, "acme-api"), m.pick({"repo": "/x"}, "any")]
          == [("/r/shop", "u1"), ("/r/admin", "u2"), ("/r/shop", "u1"), ("", ""), ("", ""), ("/x", "")])

    s = {"service": "acme-api", "pattern": "db timeout after <*> ms", "count": 12, "status": "pr opened", "pr": "https://github.com/example/shop/pull/3"}
    url, body = m.alert({"name": "acme", "webhook": "https://hooks.slack.com/services/T0/B0/xyz"}, "outcome", "abc123", s)
    blocks = json.dumps(body.get("blocks"))
    check("Slack gets a headline, the error with its marks escaped, and a link to the pull request", url.endswith("/xyz") and sorted(body) == ["blocks", "text"]
          and "db timeout" in body["text"] and "Fix ready for acme-api" in blocks and "db timeout after &lt;*&gt; ms" in blocks
          and "<https://github.com/example/shop/pull/3|*Review the pull request*>" in blocks and "Seen 12 times" in blocks, body)
    line = {"service": "shop", "pattern": "<*>-<*>-<*> <*>,<*> ERROR GET /readme failed: TypeError <b> & co", "count": 19, "status": "agent running"}
    opened = json.dumps(m.slack_blocks("opened", "abc123", line))
    check("Slack: the masked timestamp and level are dropped from the error line, the rest is kept and escaped",
          "```GET /readme failed: TypeError &lt;b&gt; &amp; co```" in opened and "New error in shop" in opened and "Looking for the cause" in opened, opened)
    diag = json.dumps(m.slack_blocks("outcome", "abc123", {**line, "status": "agent ok", "solution": "worked on it\n## Summary\nThe **disk** on db-1 is full."}))
    long = "## Summary\n**Cause:** the parser returns None.\n\n**Log lines showing it:**\n```\nGET /readme failed\n```\n\nEvery request does this.\n\n**What was changed:**\n- a guard\n\n" + "**Notes:** " + "word " * 300
    trimmed = json.dumps(m.slack_blocks("outcome", "abc123", {**line, "status": "pr opened", "pr": "https://github.com/example/shop/pull/3", "solution": long}))
    check("Slack: a long summary is cut to its labelled cause and change, without the log quotes, and capped",
          "*Cause:* the parser returns None." in trimmed and "*What was changed:*" in trimmed and "Log lines" not in trimmed and "Every request" not in trimmed
          and trimmed.count("word ") < 150 and "\\u2026" in trimmed, trimmed)
    quiet = json.dumps(m.slack_blocks("opened", "abc123", {"service": "shop", "pattern": "no log lines for 10 minutes", "count": 0, "status": "reported"}))
    check("Slack: an outcome without a pull request shows the agent's summary; a quiet service has its own headline",
          "No fix for shop" in diag and "The *disk* on db-1 is full." in diag and "worked on it" not in diag and "shop went quiet" in quiet and "Seen" not in quiet, diag + quiet)
    url, body = m.alert({"name": "acme", "webhook": "https://events.pagerduty.com/v2/enqueue?routing_key=R0UT1NGKEY"}, "outcome", "abc123", s)
    check("PagerDuty gets an Events API v2 trigger; the key is in the body, not the address",
          url == "https://events.pagerduty.com/v2/enqueue" and body["routing_key"] == "R0UT1NGKEY" and body["event_action"] == "trigger" and body["dedup_key"] == "fastlog-abc123"
          and body["payload"]["source"] == "acme-api" and body["payload"]["severity"] == "error" and "db timeout" in body["payload"]["summary"]
          and body["links"][0]["href"].endswith("/pull/3"), body)
    url, body = m.alert({"name": "acme", "webhook": "https://ops.example.test/hook"}, "opened", "abc123", s)
    check("any other address gets our own JSON", url == "https://ops.example.test/hook" and body["event"] == "opened" and body["client"] == "acme" and body["incident"] == "abc123", body)

    check("addresses of this machine and private networks are not public",
          not any(m.public(u) for u in ("http://127.0.0.1:8796/x", "https://localhost/x", "https://10.0.0.5/x", "https://192.168.1.1/x", "https://169.254.169.254/latest", "https://[::1]/x", "https://no-such-host.invalid/x", "nonsense")))
    check("a public address is public", m.public("https://8.8.8.8/x"))
    m.notify({"name": "acme", "webhook": "http://127.0.0.1:8796/hook", "untrusted": True}, "opened", "abc123", s)
    check("a signed-up client's webhook at a local address is not called", hooks == [], hooks)
    m.notify({"name": "acme", "webhook": "http://127.0.0.1:8796/hook"}, "opened", "abc123", s)
    check("the operator's own webhook at a local address still is", len(hooks) == 1 and hooks[0]["incident"] == "abc123", hooks)
finally:
    shutil.rmtree(TMP, ignore_errors=True)
print(f"{'FAILED: ' + str(failed) if failed else 'all passed'}")
sys.exit(1 if failed else 0)
