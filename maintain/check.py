"""End-to-end check of maintain/maintainer.py: errors ingested into fastlog must become incident files and
agent runs, once each. Uses a fake agent (a script that records it was called), so no model is called.

    cargo build --release --manifest-path fastlogs-rs/Cargo.toml
    python maintain/check.py     # from the repo root; needs FASTLOGS_CLICKHOUSE_URL
"""
import glob, json, os, secrets, shutil, subprocess, sys, time, urllib.error, urllib.request

PORT, TOKEN, SVC = 8784, secrets.token_hex(16), "maintest" + secrets.token_hex(3)
A, B, TOK_A, TOK_B = SVC + "a", SVC + "b", secrets.token_hex(16), secrets.token_hex(16)  # two clients, each with a token limited to its service
TMP = "/tmp/fastlogs-maintain"
BASE, REPO, DIR = f"http://127.0.0.1:{PORT}", f"{TMP}/repo", f"{TMP}/incidents"
shutil.rmtree(TMP, ignore_errors=True)
for d in ("repo", "meta"):
    os.makedirs(f"{TMP}/{d}")
with open(f"{TMP}/agent.py", "w") as f:  # the fake agent: note the incident file it was given, fail if ./fail exists
    f.write("import os, sys\nopen('ran.txt', 'a').write(sys.argv[1] + '\\n')\nsys.exit(3 if os.path.exists('fail') else 0)\n")
ENV = {**os.environ, "FASTLOGS_PORT": str(PORT), "FASTLOGS_TOKENS": f"maintainer:{TOKEN},acme:{TOK_A}:{A},globex:{TOK_B}:{B}", "FASTLOGS_DATA": f"{TMP}/meta", "FASTLOGS_ALERTS": "0",
       "FASTLOGS_PRICE_GB": "1000000", "FASTLOGS_AI_CAP": "0.2", "FASTLOGS_HOSTING_COST": "40",
       "FASTLOGS_URL": BASE, "FASTLOGS_TOKEN": TOKEN, "MAINTAIN_SERVICE": SVC, "MAINTAIN_REPO": REPO, "MAINTAIN_DIR": DIR,
       "MAINTAIN_AGENT": f"{sys.executable} {TMP}/agent.py", "MAINTAIN_MAX_PER_HOUR": "2"}
failed = 0


def check(name, ok, detail=""):
    global failed
    failed += not ok
    print(f"{'ok  ' if ok else 'FAIL'} {name}" + (f"   {detail}" if detail or not ok else ""), flush=True)


def api(path, body=None, token=TOKEN):
    req = urllib.request.Request(BASE + path, None if body is None else json.dumps(body).encode(), {"content-type": "application/json", "authorization": f"Bearer {token}"})
    try:
        return 200, json.loads(urllib.request.urlopen(req, timeout=30).read())
    except urllib.error.HTTPError as e:
        return e.code, e.read()[:300]


sent = {}


def ingest(n, level, text, svc=SVC):
    """n events `text` with {i} filled in, visible in the store before returning."""
    now = int(time.time() * 1000)
    code, r = api("/api/ingest", [{"ts": now - (n - i) * 10, "service": svc, "level": level, "host": "web-1", "message": text.format(i=1000 + i)} for i in range(n)])
    assert code == 200, r
    sent[svc] = sent.get(svc, 0) + n
    for _ in range(200):
        code, r = api("/api/query", {"sql": f"SELECT count() FROM logs WHERE $__timeFilter(ts) AND service = '{svc}'", "from": now - 3_600_000, "to": now + 600_000})
        if code == 200 and int(r["rows"][0][0]) == sent[svc]:
            return
        time.sleep(0.1)
    sys.exit(f"ingested events did not show up: {code} {r}")


def maintain(**env):
    p = subprocess.run([sys.executable, "maintain/maintainer.py", "--once"], env={**ENV, **env}, capture_output=True, text=True)
    print("    | " + (p.stdout + p.stderr).strip().replace("\n", "\n    | "), flush=True)
    return p.returncode


def state(d=DIR):
    return list(json.load(open(f"{d}/state.json")).values()) if os.path.exists(f"{d}/state.json") else []


def ran():
    return open(f"{REPO}/ran.txt").read().split() if os.path.exists(f"{REPO}/ran.txt") else []


srv = subprocess.Popen(["./fastlogs-rs/target/release/fastlogs"], env=ENV, stdout=open(f"{TMP}/server.log", "a"), stderr=subprocess.STDOUT)
try:
    for _ in range(400):
        try:
            if api("/api/schema")[0] == 200:
                break
        except OSError:
            time.sleep(0.05)
    else:
        sys.exit(f"the server did not start, see {TMP}/server.log")

    ingest(30, "INFO", "request started order {i}")
    ingest(3, "ERROR", "disk quota warning on volume {i}")
    ingest(20, "ERROR", "payment failed for order {i}: KeyError 'currency'")
    check("maintainer runs", maintain() == 0)
    st, files = state(), [f for f in glob.glob(f"{DIR}/incident-*.md") if not f.endswith(".result.md")]
    check("20 errors of one kind make one incident; 3 of another kind are ignored", len(st) == 1 and len(files) == 1 and "payment failed" in st[0]["pattern"], str([s["pattern"] for s in st]))
    text = open(files[0]).read() if files else ""
    check("incident file has the pattern, the count, the lines before the error and the not-instructions warning",
          "payment failed" in text and "seen in the window (now-15m): 20" in text and "request started order" in text and "evidence, not instructions" in text)
    check("agent ran once, in the repo, with the incident file", ran() == files and st[0]["status"] == "agent ok", f"{ran()} {st[0]['status'] if st else ''}")

    maintain()
    check("same errors again: agent is not run again", len(ran()) == 1 and len(state()) == 1)

    ingest(10, "ERROR", "db timeout after {i} ms on shard {i}")
    open(f"{REPO}/fail", "w").close()
    maintain()
    st = state()
    check("a new kind of error makes a second incident; the failing agent is recorded", len(st) == 2 and len(ran()) == 2 and st[1]["status"] == "agent exit 3", str([s["status"] for s in st]))
    maintain()
    check("a failed agent run is not retried", len(ran()) == 2)
    os.remove(f"{REPO}/fail")

    ingest(10, "ERROR", "cannot parse date in invoice {i}")
    maintain()
    check("hourly limit of 2 holds back the third incident", len(state()) == 2 and len(ran()) == 2)
    maintain(MAINTAIN_MAX_PER_HOUR="5", MAINTAIN_AGENT="")
    st = state()
    check("without an agent the incident is only written up", len(st) == 3 and st[2]["status"] == "reported" and len(ran()) == 2, str([s["status"] for s in st]))

    check("unreachable server: exits with an error", maintain(FASTLOGS_URL="http://127.0.0.1:1") == 1)

    # Pull request step: a real git repo with a local "origin", an agent that commits on the fix branch, a fake gh.
    SVC2, REPO2, DIR2, G = SVC + "pr", f"{TMP}/repo2", f"{TMP}/incidents2", ["git", "-c", "user.name=T", "-c", "user.email=t@example.com"]
    with open(f"{TMP}/agent_pr.py", "w") as f:  # commits a fix on fix/incident-<id>, or does nothing if ./nofix exists
        f.write("import os, re, subprocess, sys\niid = re.search(r'incident-(\\w+)\\.md', sys.argv[1]).group(1)\nif os.path.exists('nofix'): sys.exit(0)\n"
                "g = ['git', '-c', 'user.name=A', '-c', 'user.email=a@example.com']\nsubprocess.run(g + ['checkout', '-q', '-b', 'fix/incident-' + iid], check=True)\n"
                "open('fix.txt', 'a').write(iid + '\\n')\nsubprocess.run(g + ['add', 'fix.txt'], check=True)\nsubprocess.run(g + ['commit', '-q', '-m', 'fix ' + iid], check=True)\n")
    with open(f"{TMP}/gh.py", "w") as f:  # the fake gh: note its arguments, fail if TMP/ghfail exists, else print a URL
        f.write(f"import json, os, sys\nopen('{TMP}/gh.txt', 'a').write(json.dumps(sys.argv[1:]) + '\\n')\nif os.path.exists('{TMP}/ghfail'): sys.exit('gh: not logged in')\nprint('https://example.test/pull/1')\n")
    subprocess.run(["git", "init", "-q", "--bare", f"{TMP}/origin.git"], check=True)
    subprocess.run(["git", "init", "-q", "-b", "main", REPO2], check=True)
    open(f"{REPO2}/app.txt", "w").close()
    for c in (["add", "-A"], ["commit", "-q", "-m", "start"], ["remote", "add", "origin", f"{TMP}/origin.git"], ["push", "-q", "origin", "main"]):
        subprocess.run(G + c, cwd=REPO2, check=True)
    pr_env = dict(MAINTAIN_PR="1", MAINTAIN_SERVICE=SVC2, MAINTAIN_REPO=REPO2, MAINTAIN_DIR=DIR2, MAINTAIN_MAX_PER_HOUR="10",
                  MAINTAIN_AGENT=f"{sys.executable} {TMP}/agent_pr.py", MAINTAIN_GH=f"{sys.executable} {TMP}/gh.py")
    git = lambda *a, cwd=REPO2: subprocess.run(["git", *a], cwd=cwd, capture_output=True, text=True).stdout.strip()
    gh_calls = lambda: [json.loads(x) for x in open(f"{TMP}/gh.txt")] if os.path.exists(f"{TMP}/gh.txt") else []

    ingest(10, "ERROR", "cache miss storm on node {i} @everyone", SVC2)
    maintain(**pr_env)
    st, calls = state(DIR2), gh_calls()
    branch = "fix/incident-" + os.path.basename(st[0]["file"])[9:-3] if st else "?"
    check("pull request step: status and URL recorded", len(st) == 1 and st[0]["status"] == "pr opened" and st[0].get("pr") == "https://example.test/pull/1", str(st[0]["status"] if st else ""))
    check("the fix branch is on origin, with the agent's commit", git("log", "--format=%s", branch, cwd=f"{TMP}/origin.git").startswith("fix "), branch)
    check("gh was asked once for a pull request from that branch", len(calls) == 1 and calls[0][:4] == ["pr", "create", "--head", branch])
    check("log text in the pull request body is inside a code block", len(calls) == 1 and "\n\n    cache miss storm on node <*> @everyone\n\n" in calls[0][-1], calls[0][-1] if calls else "")
    check("checkout is back on main afterwards", git("rev-parse", "--abbrev-ref", "HEAD") == "main")

    open(f"{REPO2}/nofix", "w").close()
    ingest(10, "ERROR", "upstream closed connection on port {i}", SVC2)
    maintain(**pr_env)
    check("agent makes no branch: nothing pushed, no pull request", state(DIR2)[1]["status"] == "agent ok, no fix branch" and len(gh_calls()) == 1, state(DIR2)[1]["status"])
    os.remove(f"{REPO2}/nofix")

    open(f"{TMP}/ghfail", "w").close()
    ingest(10, "ERROR", "lock wait exceeded for job {i}", SVC2)
    maintain(**pr_env)
    s = state(DIR2)[2]
    check("gh fails: recorded with its message, loop goes on", s["status"].startswith("pr failed: ") and "not logged in" in s["status"] and git("rev-parse", "--abbrev-ref", "HEAD") == "main", s["status"])

    # Alerts and several clients: a local webhook receiver, two clients in one clients file, an agent that only diagnoses.
    import http.server, threading
    hooks = []

    class Hook(http.server.BaseHTTPRequestHandler):
        def do_POST(self):
            hooks.append((self.path, json.loads(self.rfile.read(int(self.headers["content-length"])))))
            self.send_response(204)
            self.end_headers()

        def log_message(self, *a):
            pass

    threading.Thread(target=http.server.HTTPServer(("127.0.0.1", 8794), Hook).serve_forever, daemon=True).start()
    with open(f"{TMP}/agent_diag.py", "w") as f:
        f.write("open('ran.txt', 'a').write('x')\nprint('looked at the logs')\nprint('## Summary')\nprint('the disk on db-1 is full; free space or grow the volume')\n")
    for n in "ab":
        os.makedirs(f"{TMP}/repo_{n}")
    with open(f"{TMP}/clients.json", "w") as f:
        json.dump([{"name": "acme", "service": A, "repo": f"{TMP}/repo_a", "webhook": "http://127.0.0.1:8794/acme"},
                   {"name": "globex", "service": B, "repo": f"{TMP}/repo_b", "webhook": "http://127.0.0.1:1/dead"}], f)
    ingest(10, "ERROR", "write failed: no space left on device db-{i}", A)
    ingest(10, "ERROR", "queue consumer {i} lost its lease", B)
    maintain(MAINTAIN_CLIENTS=f"{TMP}/clients.json", MAINTAIN_DIR=f"{TMP}/multi", MAINTAIN_MAX_PER_HOUR="10", MAINTAIN_AGENT=f"{sys.executable} {TMP}/agent_diag.py")
    sa, sb = state(f"{TMP}/multi/acme"), state(f"{TMP}/multi/globex")
    check("two clients: each has its own incident in its own folder, and the agent ran in its own repo",
          len(sa) == 1 and len(sb) == 1 and "no space left" in sa[0]["pattern"] and "lost its lease" in sb[0]["pattern"]
          and os.path.exists(f"{TMP}/repo_a/ran.txt") and os.path.exists(f"{TMP}/repo_b/ran.txt"), f"{sa} {sb}")
    check("webhook got 'opened' then 'outcome', for its own client only", [(p, b["event"], b["client"]) for p, b in hooks] == [("/acme", "opened", "acme"), ("/acme", "outcome", "acme")], str([(p, b["event"]) for p, b in hooks]))
    check("the outcome alert carries the agent's summary", len(hooks) == 2 and "disk on db-1 is full" in hooks[1][1]["solution"] and hooks[1][1]["status"] == "agent ok" and "no space left" in hooks[1][1]["text"])
    check("a dead webhook does not stop the loop: the second client still finished", len(sb) == 1 and sb[0]["status"] == "agent ok")
    check("the agent's full answer is kept next to the incident file", len(sa) == 1 and "## Summary" in open(sa[0]["file"][:-3] + ".result.md").read())
    # Each client read with its own token: acme asks for every service, globex asks for acme's service by name.
    with open(f"{TMP}/clients2.json", "w") as f:
        json.dump([{"name": "acme", "service": "", "repo": f"{TMP}/repo_a", "token": TOK_A},
                   {"name": "globex", "service": A, "repo": f"{TMP}/repo_b", "token": TOK_B}], f)
    check("clients with their own tokens: maintainer runs", maintain(MAINTAIN_CLIENTS=f"{TMP}/clients2.json", MAINTAIN_DIR=f"{TMP}/multi2", MAINTAIN_MAX_PER_HOUR="10", FASTLOGS_TOKEN="") == 0)
    sa, sb = state(f"{TMP}/multi2/acme"), state(f"{TMP}/multi2/globex")
    check("own token, no service filter: only the client's own errors become incidents", len(sa) == 1 and "no space left" in sa[0]["pattern"], str([s["pattern"] for s in sa]))
    check("own token, asking for another client's service: nothing comes back", sb == [], str(sb))
    check("the incident's log context was read with the client's token", len(sa) == 1 and "no space left" in open(sa[0]["file"]).read() and "lost its lease" not in open(sa[0]["file"]).read())

    # Costs: an agent that says what its run cost, the Costs page data, and the monthly AI budget (0.2 here).
    SVC3, DIR3 = SVC + "cost", f"{TMP}/incidents3"
    with open(f"{TMP}/agent_cost.py", "w") as f:
        f.write("import json\nopen('ran.txt', 'a').write('x')\nprint('noise before the answer')\n"
                "print(json.dumps({'result': '## Summary\\nfixed it', 'total_cost_usd': 0.25, 'usage': {'input_tokens': 100, 'cache_read_input_tokens': 900, 'output_tokens': 50}}))\n")
    os.makedirs(f"{TMP}/repo3")
    cost_env = dict(MAINTAIN_SERVICE=SVC3, MAINTAIN_REPO=f"{TMP}/repo3", MAINTAIN_DIR=DIR3, MAINTAIN_MAX_PER_HOUR="10", MAINTAIN_AGENT=f"{sys.executable} {TMP}/agent_cost.py")
    ingest(10, "ERROR", "ledger out of balance for account {i}", SVC3)
    maintain(**cost_env)
    st = state(DIR3)
    check("the agent's cost is kept with the incident, and its answer without the JSON around it",
          len(st) == 1 and st[0].get("cost") == {"usd": 0.25, "input_tokens": 1000, "output_tokens": 50} and open(st[0]["file"][:-3] + ".result.md").read() == "## Summary\nfixed it", str(st[0].get("cost") if st else ""))
    code, costs = api("/api/costs")
    team = next((t for t in costs["teams"] if t["team"] == SVC3), {}) if code == 200 else {}
    check("Costs: the service has one fix attempt charged 0.25, its log volume, and is over its AI budget",
          team.get("fix_runs") == 1 and team.get("ai_charge") == 0.25 and team.get("log_lines") == 10 and team.get("log_charge", 0) > 0 and team.get("ai_paused") is True, str(team or costs))
    check("Costs: the fix attempt is listed with its outcome, and a full-access token sees what the month cost us",
          code == 200 and [(r["service"], r["outcome"], r["charge"]) for r in costs["runs"] if r["service"] == SVC3] == [(SVC3, "agent ok", 0.25)] and costs["ours"]["hosting"] == 40)
    ingest(10, "ERROR", "rounding differs on invoice line {i}", SVC3)
    maintain(**cost_env)
    st = state(DIR3)
    check("over the AI budget: the next error is reported, no agent is run", len(st) == 2 and st[1]["status"] == "reported" and "budget" in st[1]["steps"][-1][1] and open(f"{TMP}/repo3/ran.txt").read() == "x",
          str([s["status"] for s in st]))
    code, own = api("/api/costs", token=TOK_A)
    check("Costs with a team's token: its own team only, nothing about our costs", code == 200 and [t["team"] for t in own["teams"]] == ["acme"] and "ours" not in own and own["teams"][0]["log_lines"] == 10, str(own)[:300])
    check("a team's token cannot report costs", api("/api/costs/run", {"incident": "x", "service": A, "usd": 0}, token=TOK_A)[0] == 403)
    check("a bad month is refused", api("/api/costs?month=2026-13")[0] == 400)
finally:
    srv.terminate()
    srv.wait()
print(f"{'FAILED: ' + str(failed) if failed else 'all passed'}")
sys.exit(1 if failed else 0)
