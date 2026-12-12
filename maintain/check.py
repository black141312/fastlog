"""End-to-end check of maintain/maintainer.py: errors ingested into fastlog must become incident files and
agent runs, once each. Uses a fake agent (a script that records it was called), so no model is called.

    cargo build --release --manifest-path fastlogs-rs/Cargo.toml
    python maintain/check.py     # from the repo root; needs FASTLOGS_CLICKHOUSE_URL
"""
import glob, json, os, secrets, shutil, subprocess, sys, time, urllib.error, urllib.request

PORT, TOKEN, SVC = 8784, secrets.token_hex(16), "maintest" + secrets.token_hex(3)
TMP = "/tmp/fastlogs-maintain"
BASE, REPO, DIR = f"http://127.0.0.1:{PORT}", f"{TMP}/repo", f"{TMP}/incidents"
shutil.rmtree(TMP, ignore_errors=True)
for d in ("repo", "meta"):
    os.makedirs(f"{TMP}/{d}")
with open(f"{TMP}/agent.py", "w") as f:  # the fake agent: note the incident file it was given, fail if ./fail exists
    f.write("import os, sys\nopen('ran.txt', 'a').write(sys.argv[1] + '\\n')\nsys.exit(3 if os.path.exists('fail') else 0)\n")
ENV = {**os.environ, "FASTLOGS_PORT": str(PORT), "FASTLOGS_TOKENS": f"maintainer:{TOKEN}", "FASTLOGS_DATA": f"{TMP}/meta", "FASTLOGS_ALERTS": "0",
       "FASTLOGS_URL": BASE, "FASTLOGS_TOKEN": TOKEN, "MAINTAIN_SERVICE": SVC, "MAINTAIN_REPO": REPO, "MAINTAIN_DIR": DIR,
       "MAINTAIN_AGENT": f"{sys.executable} {TMP}/agent.py", "MAINTAIN_MAX_PER_HOUR": "2"}
failed = 0


def check(name, ok, detail=""):
    global failed
    failed += not ok
    print(f"{'ok  ' if ok else 'FAIL'} {name}" + (f"   {detail}" if detail or not ok else ""), flush=True)


def api(path, body=None):
    req = urllib.request.Request(BASE + path, None if body is None else json.dumps(body).encode(), {"content-type": "application/json", "authorization": f"Bearer {TOKEN}"})
    try:
        return 200, json.loads(urllib.request.urlopen(req, timeout=30).read())
    except urllib.error.HTTPError as e:
        return e.code, e.read()[:300]


sent = 0


def ingest(n, level, text):
    """n events `text` with {i} filled in, visible in the store before returning."""
    global sent
    now = int(time.time() * 1000)
    code, r = api("/api/ingest", [{"ts": now - (n - i) * 10, "service": SVC, "level": level, "host": "web-1", "message": text.format(i=1000 + i)} for i in range(n)])
    assert code == 200, r
    sent += n
    for _ in range(200):
        code, r = api("/api/query", {"sql": f"SELECT count() FROM logs WHERE $__timeFilter(ts) AND service = '{SVC}'", "from": now - 3_600_000, "to": now + 600_000})
        if code == 200 and int(r["rows"][0][0]) == sent:
            return
        time.sleep(0.1)
    sys.exit(f"ingested events did not show up: {code} {r}")


def maintain(**env):
    p = subprocess.run([sys.executable, "maintain/maintainer.py", "--once"], env={**ENV, **env}, capture_output=True, text=True)
    print("    | " + (p.stdout + p.stderr).strip().replace("\n", "\n    | "), flush=True)
    return p.returncode


def state():
    return list(json.load(open(f"{DIR}/state.json")).values()) if os.path.exists(f"{DIR}/state.json") else []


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
    st, files = state(), glob.glob(f"{DIR}/incident-*.md")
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
finally:
    srv.terminate()
    srv.wait()
print(f"{'FAILED: ' + str(failed) if failed else 'all passed'}")
sys.exit(1 if failed else 0)
