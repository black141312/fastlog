"""Check self-serve sign-up end to end: a client signs up on the Rust server, gets a token limited to its own
services, and the maintainer (MAINTAIN_CLIENTS=server) picks it up, clones its repo and handles its incidents,
including a burst of 404s and a service that went quiet. Fake git, gh and agent: no network, no model.

    cargo build --release --manifest-path fastlogs-rs/Cargo.toml
    python maintain/signup_check.py     # from the repo root; needs FASTLOGS_CLICKHOUSE_URL
"""
import json, os, secrets, shutil, sqlite3, subprocess, sys, time, urllib.error, urllib.request

PORT, TMP = 8788, "/tmp/fastlogs-signup"
BASE, ADMIN, CODE = f"http://127.0.0.1:{PORT}", secrets.token_hex(16), secrets.token_hex(8)
R = "".join(secrets.choice("abcdefghij") for _ in range(6))  # fresh names per run
N1, N2, N3 = f"one{R}", f"two{R}", f"three{R}"
shutil.rmtree(TMP, ignore_errors=True)
os.makedirs(f"{TMP}/meta")
for name, code in {"git.py": "import os, sys\nopen(os.path.join(os.path.dirname(__file__), 'git.log'), 'a').write(repr(sys.argv[1:]) + '\\n')\n"
                             "if sys.argv[1] == 'clone': os.makedirs(sys.argv[-1])\nprint('main')\n",
                   "gh.py": "import os, sys\nopen(os.path.join(os.path.dirname(__file__), 'gh.log'), 'a').write(repr(sys.argv[1:]) + '\\n')\nprint('https://example.test/pull/7')\n",
                   "agent.py": "open('ran.txt', 'a').write('x')\nprint('## Summary')\nprint('fixed')\n"}.items():
    with open(f"{TMP}/{name}", "w") as f:
        f.write(code)
ENV = {**os.environ, "FASTLOGS_PORT": str(PORT), "FASTLOGS_DATA": f"{TMP}/meta", "FASTLOGS_ALERTS": "0", "FASTLOGS_TOKENS": f"admin:{ADMIN}",
       "FASTLOGS_SIGNUP_CODE": CODE, "FASTLOGS_URL": BASE, "FASTLOGS_TOKEN": ADMIN, "MAINTAIN_CLIENTS": "server", "MAINTAIN_DIR": f"{TMP}/inc",
       "MAINTAIN_MAX_PER_HOUR": "10", "MAINTAIN_AGENT": f"{sys.executable} {TMP}/agent.py", "MAINTAIN_GIT": f"{sys.executable} {TMP}/git.py",
       "MAINTAIN_GH": f"{sys.executable} {TMP}/gh.py", "FASTLOGS_SLACK_FORWARD": "http://127.0.0.1:8791/"}
NOW = int(time.time() * 1000)
RANGE = {"from": NOW - 3_600_000, "to": NOW + 600_000}
failed = 0


def check(name, ok, detail=""):
    global failed
    failed += not ok
    print(f"{'ok  ' if ok else 'FAIL'} {name}" + (f"   {str(detail)[:400]}" if detail and not ok else ""), flush=True)


def api(path, body=None, token=None, headers=None, method=None):
    """(HTTP status, response text)"""
    h = {"content-type": "application/json", **({"authorization": f"Bearer {token}"} if token else {}), **(headers or {})}
    try:
        return 200, urllib.request.urlopen(urllib.request.Request(BASE + path, None if body is None else json.dumps(body).encode(), h, method=method), timeout=30).read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()[:400]


def start():
    srv = subprocess.Popen(["./fastlogs-rs/target/release/fastlogs"], env=ENV, stdout=open(f"{TMP}/server.log", "a"), stderr=subprocess.STDOUT)
    for _ in range(400):
        try:
            if api("/signup")[0] == 200:
                return srv
        except OSError:
            time.sleep(0.05)
    sys.exit(f"the server did not start, see {TMP}/server.log")


def signup(name, **more):
    return api("/api/signup", {"code": CODE, "name": name, **more})


def events(svc, n, text, level="ERROR", status=0, ago_ms=0):
    return [{"ts": NOW - ago_ms - (n - i) * 10, "service": svc, "level": level, "host": "web-1", "status": status, "message": text.format(i=1000 + i)} for i in range(n)]


srv = start()
try:
    code, text = api("/signup")
    check("the sign-up page is served without a token", code == 200 and "Create my token" in text)
    check("with sign-up on, the API needs a token even before any client exists", api("/api/schema")[0] == 401)
    check("wrong sign-up code is refused", api("/api/signup", {"code": "nope", "name": N1})[0] == 403)
    for what, body in {"a name with other characters": {"name": "Bad-Name"}, "a name that is too short": {"name": "ab"},
                       "a repo that is not a GitHub address": {"name": N1, "repo": "https://evil.example/x/y"},
                       "a repo that looks like an option": {"name": N1, "repo": "--upload-pack=touch /tmp/x"},
                       "a list of repos with one bad address": {"name": N1, "repo": "https://github.com/example/shop https://evil.example/x/y"},
                       "a webhook that is not https": {"name": N1, "webhook": "http://127.0.0.1:8080/hook"}}.items():
        check(f"{what} is refused", api("/api/signup", {"code": CODE, **body})[0] == 400)
    check("nothing was created by the refused sign-ups", json.loads(api("/api/clients", token=ADMIN)[1])["clients"] == [])

    code, text = signup(N1)
    one = json.loads(text) if code == 200 else {}
    check("sign-up returns a token and the client's service prefix", code == 200 and len(one.get("token", "")) == 48 and one.get("service_prefix") == N1 + "-", text)
    code, text = signup(N2, repo="https://github.com/example/shop\nhttps://github.com/example/billing", automerge=True)
    two = json.loads(text) if code == 200 else {}
    check("second client signs up with two repos", code == 200 and two.get("token") not in (None, one.get("token")), text)
    code, text = signup(N3, webhook="https://hooks.example.test/abc")
    T3 = json.loads(text).get("token", "z") if code == 200 else "z"
    check("third client signs up with a webhook", code == 200, text)
    stored = [r[0] for r in sqlite3.connect(f"{TMP}/meta/views.sqlite").execute("SELECT secret FROM clients")]
    check("the server's file holds a hash of each token, not the token", len(stored) == 3 and all(len(x) == 64 for x in stored) and one.get("token") not in stored
          and one.get("token", "x").encode() not in open(f"{TMP}/meta/views.sqlite", "rb").read(), stored)
    check("a taken name is refused", signup(N1)[0] == 409)
    T1, T2 = one.get("token", "x"), two.get("token", "y")

    check("the new token writes its own services", api("/api/ingest", events(N1 + "-api", 10, "db timeout after {i} ms"), T1)[0] == 200)
    check("the new token cannot write another client's services", api("/api/ingest", events(N2 + "-api", 2, "x {i}"), T1)[0] == 400)
    check("a client token cannot list the clients", api("/api/clients", token=T1)[0] == 403)
    code, text = api("/api/clients", token=ADMIN)
    listed = {c["name"]: c for c in json.loads(text)["clients"]} if code == 200 else {}
    check("the admin token lists the clients with repo and webhook, without tokens",
          sorted(listed) == sorted([N1, N2, N3]) and listed[N2]["repo"] == "https://github.com/example/shop https://github.com/example/billing" and listed[N3]["webhook"].endswith("/abc")
          and listed[N2]["automerge"] == 1 and listed[N1]["automerge"] == 0
          and T1 not in text and T2 not in text and "secret" not in text, text)

    srv.terminate()
    srv.wait()
    srv = start()
    check("after a server restart the client's token still works", api("/api/schema", token=T1)[0] == 200)

    api("/api/ingest", events(N2 + "-shop-web", 10, "cache node {i} unreachable"), T2)
    api("/api/ingest", events(N2 + "-billing", 10, "invoice {i} rejected by ledger"), T2)
    api("/api/ingest", events(N2 + "-other", 10, "queue {i} stuck"), T2)
    api("/api/ingest", events(N1 + "-api", 25, "GET /missing/{i} not found", "INFO", 404), T1)
    api("/api/ingest", events(N1 + "-quiet", 30, "heartbeat {i}", "INFO", 200, ago_ms=15 * 60_000), T1)
    for _ in range(100):  # until all rows are visible
        code, text = api("/api/query", {"sql": f"SELECT count() FROM logs WHERE $__timeFilter(ts) AND (startsWith(service, '{N1}-') OR startsWith(service, '{N2}-'))", **RANGE}, ADMIN)
        if code == 200 and json.loads(text)["rows"][0][0] == 95:
            break
        time.sleep(0.1)
    check("all 95 test events are stored", code == 200 and json.loads(text)["rows"][0][0] == 95, text)

    by_service = {"sql": "| stats count by service", **RANGE}
    code, text = api("/api/query", by_service, ADMIN, {"x-fastlogs-scope": N1 + "-"})
    check("admin token with X-Fastlogs-Scope sees that client only", code == 200 and N1 in text and N2 not in text, text)
    check("a scope header with other characters is refused", api("/api/query", by_service, ADMIN, {"x-fastlogs-scope": "a' OR 1=1 --"})[0] == 400)
    code, text = api("/api/query", by_service, T2, {"x-fastlogs-scope": N1 + "-"})
    check("a client token cannot widen itself with the scope header", code == 200 and N2 in text and N1 not in text, text)

    p = subprocess.run([sys.executable, "maintain/maintainer.py", "--once"], env=ENV, capture_output=True, text=True)
    print("    | " + (p.stdout + p.stderr).strip().replace("\n", "\n    | "), flush=True)
    state = lambda n: list(json.load(open(f"{TMP}/inc/{n}/state.json")).values()) if os.path.exists(f"{TMP}/inc/{n}/state.json") else []
    s1, s2 = state(N1), state(N2)
    pats = lambda s: sorted(x["pattern"] for x in s)
    check("maintainer serves the signed-up clients", p.returncode == 0)
    check("client without a repo: its error is reported, no agent", any("db timeout" in x["pattern"] and x["status"] == "reported" for x in s1), pats(s1))
    check("a burst of 404s becomes an incident", any("missing" in x["pattern"] for x in s1), pats(s1))
    check("a service that went quiet becomes an incident", any(x["service"] == N1 + "-quiet" and "no log lines" in x["pattern"] for x in s1), pats(s1))
    check("no incident for the services that are still logging", len(s1) == 3 and len(s2) == 3, f"{pats(s1)} {pats(s2)}")
    gitlog = open(f"{TMP}/git.log").read() if os.path.exists(f"{TMP}/git.log") else ""
    repo2, repo2b = f"{TMP}/inc/{N2}/repo-example-shop", f"{TMP}/inc/{N2}/repo-example-billing"
    check("client with repos: each was cloned into the client's own folder", f"['clone', '-q', '--', 'https://github.com/example/shop', '{repo2}']" in gitlog
          and f"['clone', '-q', '--', 'https://github.com/example/billing', '{repo2b}']" in gitlog, gitlog)
    of = lambda word: next((x for x in s2 if word in x["pattern"]), {"status": "missing"})
    ran = lambda d: open(f"{d}/ran.txt").read() if os.path.exists(f"{d}/ran.txt") else ""
    check("an error in service <name>-shop-web is fixed in the shop repo, one in <name>-billing in the billing repo",
          ran(repo2) == "x" and ran(repo2b) == "x" and of("cache node")["status"].startswith("pr opened") and of("invoice")["status"].startswith("pr opened"), [x["status"] for x in s2])
    check("an error in a service that matches no repo is reported, no agent", of("queue")["status"] == "reported", of("queue"))
    s2 = [of("cache node")]
    ghlog = open(f"{TMP}/gh.log").read() if os.path.exists(f"{TMP}/gh.log") else ""
    check("the client chose auto-merge: GitHub is asked to merge once checks pass", s2 and s2[0]["status"] == "pr opened, merges when checks pass"
          and "['pr', 'merge', 'https://example.test/pull/7', '--auto', '--merge']" in ghlog, ghlog)
    check("the clone is brought up to date before the agent runs", "['pull', '-q', '--ff-only']" in gitlog, gitlog)
    check("the agent ran nowhere else", not os.path.exists("ran.txt") and not os.path.exists(f"{TMP}/inc/{N1}/ran.txt"))
    check("each client's incidents hold only its own errors", not any("cache node" in x["pattern"] for x in s1) and not any("db timeout" in x["pattern"] or "missing" in x["pattern"] for x in state(N2)))

    check("the admin token cannot be rotated", api("/api/rotate", {}, ADMIN)[0] == 400)
    code, text = api("/api/rotate", {}, T1)
    new = json.loads(text).get("token", "") if code == 200 else ""
    check("a client swaps its token for a new one", code == 200 and len(new) == 48 and new != T1, text)
    check("the old token stops working, the new one works", api("/api/schema", token=T1)[0] == 401 and api("/api/schema", token=new)[0] == 200)
    code, text = api("/api/query", by_service, new)
    check("the new token is limited to the same client", code == 200 and N1 in text and N2 not in text, text)
    code, text = api("/api/repos", {"repo": "https://github.com/example/one, https://github.com/example/two"}, new)
    check("a client replaces its list of repos", code == 200 and json.loads(api("/api/clients", token=ADMIN)[1])["clients"][0]["repo"] == "https://github.com/example/one https://github.com/example/two", text)
    check("a bad address in that list is refused, and so is the admin token", api("/api/repos", {"repo": "https://github.com/example/one ../x"}, new)[0] == 400 and api("/api/repos", {"repo": ""}, ADMIN)[0] == 400)
    check("a client cannot remove a client", api(f"/api/clients/{N3}", token=T2, method="DELETE")[0] == 403)
    code, text = api(f"/api/clients/{N3}", token=ADMIN, method="DELETE")
    check("the admin removes a client and its token stops working", code == 200 and json.loads(text)["deleted"] is True and api("/api/schema", token=T3)[0] == 401, text)
    srv.terminate()
    srv.wait()
    srv = start()
    check("after a restart: rotated token works, old and removed ones do not",
          [api("/api/schema", token=x)[0] for x in (new, T1, T3)] == [200, 401, 401])
    # Slack's button clicks: passed on to the maintainer's listener without a token, body and signature untouched
    import http.server, threading
    got = []

    class Listener(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            body = self.rfile.read(int(self.headers["content-length"]))
            got.append((body, self.headers.get("x-slack-signature"), self.headers.get("x-slack-request-timestamp")))
            self.send_response(401 if body == b"bad" else 200)
            self.send_header("content-length", "0")
            self.end_headers()

        def log_message(self, *a):
            pass

    threading.Thread(target=http.server.ThreadingHTTPServer(("127.0.0.1", 8791), Listener).serve_forever, daemon=True).start()

    def slack_post(body):
        try:
            return urllib.request.urlopen(urllib.request.Request(BASE + "/api/slack/actions", body, {"x-slack-signature": "v0=abc", "x-slack-request-timestamp": "123",
                                                                                                     "content-type": "application/x-www-form-urlencoded"}), timeout=10).status
        except urllib.error.HTTPError as e:
            return e.code
    check("slack clicks reach the maintainer's listener without a token, with body and signature unchanged; its refusal comes back as 401",
          slack_post(b"payload=%7B%7D") == 200 and got[0] == (b"payload=%7B%7D", "v0=abc", "123") and slack_post(b"bad") == 401, got)
finally:
    srv.terminate()
    srv.wait()
print(f"{'FAILED: ' + str(failed) if failed else 'all passed'}")
sys.exit(1 if failed else 0)
