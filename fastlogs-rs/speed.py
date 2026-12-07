"""Same requests against the Python server and the Rust server, one at a time: requests/s, latency, server CPU.
Starts both itself (ports 8781 and 8782, throwaway metadata in /tmp/fastlogs-bench) and stops them at the end.

    cargo build --release --manifest-path fastlogs-rs/Cargo.toml
    python fastlogs-rs/speed.py       # from the repo root; needs FASTLOGS_CLICKHOUSE_URL and seeded data
"""
import http.client, json, multiprocessing as mp, os, statistics, subprocess, sys, time, urllib.request

SECS, CONC = 4.0, (1, 32)
CH = os.environ["FASTLOGS_CLICKHOUSE_URL"]
T = int(urllib.request.urlopen(CH, b"SELECT toUnixTimestamp64Milli(max(ts)) FROM logs").read())
F = T - 6 * 3_600_000
HDR = {"content-type": "application/json", "accept": "application/json, text/event-stream"}
q = lambda sql, **kw: ("POST", "/api/query", {"sql": sql, "from": F, "to": T, **kw})
CASES = [  # name, (method, path, body)
    ("web page", ("GET", "/", None)),
    ("schema text (no database)", ("GET", "/api/schema", None)),
    ("saved views (SQLite)", ("GET", "/api/views", None)),
    ("SQL: count by service", q("SELECT service, count() c FROM logs WHERE $__timeFilter(ts) GROUP BY service ORDER BY c DESC, service")),
    ("SQL: 1,000 rows back", q("SELECT ts, service, host, level, message FROM logs WHERE $__timeFilter(ts) ORDER BY ts DESC LIMIT 1000", limit=1000)),
    ("SPL: errors by service", q("level=ERROR | stats count by service")),
    ("search 'timeout'", ("POST", "/api/search", {"q": "timeout", "from": F, "to": T, "limit": 100})),
    ("ask (rules)", ("POST", "/api/ask", {"question": "error rate by service in the last 6 hours"})),
    ("MCP tool call: timeseries", ("POST", "/mcp", {"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": {"name": "timeseries", "arguments": {}}})),
]


def once(port, method, path, body):
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=60)
    c.request(method, path, None if body is None else json.dumps(body), HDR)
    r = c.getresponse()
    return r.status, r.read()


def worker(port, method, path, body, secs, out):
    c = http.client.HTTPConnection("127.0.0.1", port, timeout=60)   # keep-alive; reconnects by itself if the server closes
    body = None if body is None else json.dumps(body)
    lat, bad, end = [], 0, time.perf_counter() + secs
    while (t0 := time.perf_counter()) < end:
        c.request(method, path, body, HDR)
        r = c.getresponse()
        r.read()
        bad += r.status != 200
        lat.append(time.perf_counter() - t0)
    out.put((lat, bad))


def cpu(pid):  # user + system CPU seconds of the server process, all threads
    f = open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split()
    return (int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK")


def rss(pid):
    return next(int(l.split()[1]) / 1024 for l in open(f"/proc/{pid}/status") if l.startswith("VmRSS"))


def load(pid, port, req, conc):
    ctx, out = mp.get_context("fork"), None
    out = ctx.Queue()
    c0 = cpu(pid)
    ps = [ctx.Process(target=worker, args=(port, *req, SECS, out)) for _ in range(conc)]
    [p.start() for p in ps]
    got = [out.get() for _ in ps]
    [p.join() for p in ps]
    lat = sorted(x for l, _ in got for x in l)
    return {"rps": len(lat) / SECS, "p50": statistics.median(lat) * 1000, "p99": lat[int(len(lat) * 0.99)] * 1000,
            "cpu_ms": (cpu(pid) - c0) / len(lat) * 1000, "bad": sum(b for _, b in got), "n": len(lat)}


def start(name, port, cmd):
    env = {**os.environ, "FASTLOGS_PORT": str(port), "FASTLOGS_LIVE": "0", "FASTLOGS_DATA": f"/tmp/fastlogs-bench/{name}"}
    os.makedirs(env["FASTLOGS_DATA"], exist_ok=True)
    t0 = time.perf_counter()
    p = subprocess.Popen(cmd, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT)
    while True:
        try:
            if once(port, "GET", "/api/schema", None)[0] == 200:
                break
        except OSError:
            time.sleep(0.005)
    return p, (time.perf_counter() - t0) * 1000


if __name__ == "__main__":
    S = {}
    for name, port, cmd in (("python", 8781, [sys.executable, "server.py"]), ("rust", 8782, ["./fastlogs-rs/target/release/fastlogs"])):
        p, ms = start(name, port, cmd)
        S[name] = (p.pid, port)
        print(f"{name:7} ready after {ms:6.0f} ms, memory at idle {rss(p.pid):5.0f} MB")
    print(f"\neach line: {SECS:.0f} s of load; time range 6 h; client = N processes with one kept-alive connection each\n")
    print(f"{'case':28} {'conn':>4} {'server':7} {'req/s':>8} {'p50 ms':>8} {'p99 ms':>8} {'CPU ms/req':>10} {'bytes':>7} {'errors':>6}")
    for cname, req in CASES:
        size = {}
        for name, (pid, port) in S.items():
            code, raw = once(port, *req)
            size[name] = len(raw) if code == 200 else f"HTTP {code}"
            [once(port, *req) for _ in range(20)]   # warm caches on both sides
        for conc in CONC:
            for name, (pid, port) in S.items():
                r = load(pid, port, req, conc)
                print(f"{cname:28} {conc:4} {name:7} {r['rps']:8.0f} {r['p50']:8.2f} {r['p99']:8.2f} {r['cpu_ms']:10.3f} {size[name]!s:>7} {r['bad']:6}", flush=True)
    print()
    for name, (pid, _) in S.items():
        print(f"{name:7} memory after the run {rss(pid):5.0f} MB")
        os.kill(pid, 15)
