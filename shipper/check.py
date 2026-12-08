"""End-to-end check of shipper/vector.yaml: log lines written to a file must arrive in fastlog exactly once,
also across a server outage and a restart of Vector. Starts the Rust server and Vector itself and stops them.

    cargo build --release --manifest-path fastlogs-rs/Cargo.toml
    python shipper/check.py     # from the repo root; needs FASTLOGS_CLICKHOUSE_URL and `vector` on PATH (or VECTOR=/path/to/vector)
"""
import json, os, secrets, subprocess, sys, time, urllib.error, urllib.request

PORT, TOKEN, SVC = 8783, secrets.token_hex(16), "shiptest" + secrets.token_hex(3)
TMP = "/tmp/fastlogs-ship"
LOG, BASE = f"{TMP}/logs/app.log", f"http://127.0.0.1:{PORT}"
for d in ("logs", "vector", "meta"):
    os.makedirs(f"{TMP}/{d}", exist_ok=True)
ENV = {**os.environ, "FASTLOGS_PORT": str(PORT), "FASTLOGS_TOKENS": f"shipper:{TOKEN}", "FASTLOGS_DATA": f"{TMP}/meta", "FASTLOGS_ALERTS": "0",
       "FASTLOGS_URL": BASE, "FASTLOGS_TOKEN": TOKEN, "FASTLOGS_SERVICE": SVC, "FASTLOGS_LOG_FILES": f"{TMP}/logs/*.log", "VECTOR_DATA_DIR": f"{TMP}/vector"}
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


def count(where="", svc=SVC):
    now = int(time.time() * 1000)
    code, r = api("/api/query", {"sql": f"SELECT count() c FROM logs WHERE $__timeFilter(ts) AND service = '{svc}' {where}", "from": now - 7_200_000, "to": now + 600_000})
    return int(r["rows"][0][0]) if code == 200 else f"HTTP {code} {r}"


def arrived(n, secs):
    """Seconds until exactly n events are there, and still n three seconds later (so none came twice)."""
    t0 = time.time()
    while (c := count()) != n and time.time() - t0 < secs:
        time.sleep(0.25)
    took = time.time() - t0
    time.sleep(3)
    return count(), took


def server():
    p = subprocess.Popen(["./fastlogs-rs/target/release/fastlogs"], env=ENV, stdout=open(f"{TMP}/server.log", "a"), stderr=subprocess.STDOUT)
    for _ in range(400):
        try:
            if api("/api/schema")[0] == 200:
                return p
        except OSError:
            time.sleep(0.05)
    sys.exit("the server did not start, see " + TMP + "/server.log")


def vector():
    return subprocess.Popen([os.environ.get("VECTOR", "vector"), "--dangerously-allow-env-var-interpolation", "--config", "shipper/vector.yaml"], env=ENV, stdout=open(f"{TMP}/vector.log", "a"), stderr=subprocess.STDOUT)


def write(lines):
    with open(LOG, "a") as f:
        f.write("".join(l + "\n" for l in lines))


def stop(p):
    p.terminate()
    p.wait(30)


srv, vec = server(), vector()
try:
    check("a wrong token is refused", api("/api/stats", token="nope")[0] == 401)

    # 1. delivery and field mapping
    old = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(time.time() - 1800))
    write([f"INFO request {i} served in 12ms" for i in range(1000)] + [
        "2026-12-08 10:00:00 ERROR upstream timeout calling redis",
        "", "   ",                                                                    # dropped
        json.dumps({"msg": "payment declined", "level": "warn", "status": 503, "duration_ms": 41, "trace_id": "t-" + SVC}),
        json.dumps({"message": "bad numbers", "status": 99999, "duration_ms": -5, "timestamp": "not a time"}),
        json.dumps({"message": "half an hour ago", "time": old}),
        json.dumps({"message": "other service", "service": SVC + "-b"}),
        json.dumps({"message": ""}),                                                 # dropped
    ])
    n = 1004
    got, took = arrived(n, 60)
    check(f"{n} events arrive, blank lines and empty messages dropped", got == n, f"got {got} after {took:.1f} s")
    check("plain line: level from the text", count("AND level = 'ERROR' AND message LIKE '%redis%'") == 1)
    check("plain line: host is set", count("AND host = ''") == 0)
    check("JSON line: msg, level, status, duration_ms, trace_id", count(f"AND message = 'payment declined' AND level = 'WARN' AND status = 503 AND duration_ms = 41 AND trace_id = 't-{SVC}'") == 1)
    check("JSON line: numbers the server would reject are left out", count("AND message = 'bad numbers' AND status = 0 AND duration_ms = 0") == 1)
    check("JSON line: its own timestamp is kept", count("AND message = 'half an hour ago' AND ts < now() - INTERVAL 20 MINUTE") == 1)
    check("JSON line: its own service is kept", count(svc=SVC + "-b") == 1)

    # 2. the server is down while logs are written
    stop(srv)
    write([f"INFO written while the server was down {i}" for i in range(500)])
    time.sleep(8)
    srv = server()
    n += 500
    got, took = arrived(n, 120)
    check("500 events written during a server outage arrive once", got == n, f"got {got}, {took:.1f} s after the server was back")

    # 3. Vector is down while logs are written
    stop(vec)
    write([f"INFO written while vector was down {i}" for i in range(300)])
    vec = vector()
    n += 300
    got, took = arrived(n, 60)
    check("300 events written while Vector was stopped arrive once", got == n, f"got {got} after {took:.1f} s")

    # 4. a burst
    burst = 200_000
    write([f"INFO burst line {i} user={i % 977} bytes={i * 7 % 4096}" for i in range(burst)])
    n += burst
    got, took = arrived(n, 300)
    check(f"{burst:,} events written at once arrive once", got == n, f"got {got} after {took:.1f} s = {burst / took:,.0f} events/s")
finally:
    stop(vec)
    stop(srv)
    if failed:
        print("--- last lines of vector.log\n" + "".join(open(f"{TMP}/vector.log").readlines()[-25:]))
print(f"{'FAILED: ' + str(failed) if failed else 'all checks passed'}")
sys.exit(1 if failed else 0)
