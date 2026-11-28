"""Plain-English translator checks: `python test_nl.py` (server stopped).

Each question must translate (with the built-in rules, no network) to the expected query and
time range, and the query must run. The Claude path is checked with a stub client: valid answers
pass through, a query that does not compile is sent back once with the error, refusals and
missing credentials fall back to the rules.
"""
import sys
import time
import types

import nl
from engine import Engine, QueryError

eng = Engine()
services, hosts = eng.names()
NOW = time.time()

CASES = [  # question -> (query, time_from)
    ("show me errors in the last 15 minutes", "level=ERROR | head 100", "now-15m"),
    ("how many errors by service in the last 6 hours", "level=ERROR | stats count by service | sort -count", "now-6h"),
    ("which services had the most errors yesterday", "level=ERROR | stats count by service | sort -count", None),
    ("errors over time for payments past 24 hours", "service=payments level=ERROR | timechart count", "now-24h"),
    ("5xx per minute by service", "status>=500 | timechart span=1m count by service", "now-1h"),
    ("p95 latency by service over the last 7 days", "| stats p95(duration_ms) AS p95_ms by service | sort -p95_ms", "now-7d"),
    ("average response time per hour for search last 3 days", "service=search | timechart span=1h avg(duration_ms) AS avg_ms", "now-3d"),
    ("latency trend by host for payments in the last 2 hours", "service=payments | timechart p95(duration_ms) AS p95_ms by host", "now-2h"),
    ("error rate by service in the past week", "| stats count(eval(status>=500)) AS errors, count AS total by service | eval error_rate_pct=round(100*errors/total, 2) | sort -error_rate_pct", "now-1w"),
    ("error rate over time for payments last 6 hours", "service=payments | timechart count(eval(status>=500)) AS errors, count AS total | eval error_rate_pct=round(100*errors/total, 2) | fields _time, error_rate_pct", "now-6h"),
    ("what errors are happening in payments", "service=payments level=ERROR | patterns", "now-1h"),
    ("what kinds of warnings do we have today", "level=WARN | patterns by service", None),
    ("top 5 hosts with failures in the last day", "(level=ERROR OR status>=500) | top limit=5 host", "now-1d"),
    ('find "connection refused" in orders last 30 minutes', 'service=orders "connection refused" | head 100', "now-30m"),
    ("logs mentioning deadlock in the last hour", "deadlock | head 100", "now-1h"),
    ("requests slower than 2 seconds by service last 12 hours", "duration_ms>2000 | stats count by service | sort -count", "now-12h"),
    ("how many 503s per host for api-gateway", "service=api-gateway status=503 | stats count by host | sort -count", "now-1h"),
    ("count of requests by status code last 90 days", "| stats count by status | sort -count", "now-90d"),
    ("log volume by level per day for the last 3 months", "| timechart span=1d count by level", "now-90d"),
    ("show latest logs for auth", "service=auth | head 100", "now-1h"),
    ("number of unique users in the past 2 hours", "| stats dc(user) AS unique_users", "now-2h"),
    ("warnings for user 42 in the last week", "level=WARN user=42 | head 100", "now-1w"),
    ("errors 2 months ago", "level=ERROR | head 100", None),
    ("daily error count for billing this year", "service=billing level=ERROR | timechart span=1d count", "now-365d"),
]
REJECT = ["hello there", "what is the meaning of life", ""]

fails = 0
for question, want, want_from in CASES:
    try:
        t = nl.rules(question, services, hosts, NOW)
        ok = t["query"] == want and (want_from is None or t["time_from"] == want_from)
        r = eng.query(t["query"], t["time_from"], t["time_to"], limit=5)
        tag = "PASS" if ok else "DIFF"
        fails += not ok
        print(f"{tag} {r['stats']['total_ms']:6.0f} ms  {question}\n       -> {t['query']}   [{t['time_from']} .. {t['time_to']}]")
        if not ok:
            print(f"       expected: {want}   [{want_from}]")
    except Exception as e:
        fails += 1
        print(f"FAIL {question}\n       {str(e)[:300]}")
for question in REJECT:
    try:
        nl.translate(question, services, hosts)
        fails += 1
        print(f"FAIL (accepted) {question!r}")
    except nl.NlError as e:
        print(f"rejected {question!r} -> {str(e)[:70]}")

# ---- Claude path with a stub client (no network): plumbing, retry-on-compile-error, fallbacks
calls = []


def stub(answers):
    it = iter(answers)

    class Messages:
        def parse(self, **kw):
            calls.append(kw)
            a = next(it)
            fmt = kw["output_format"]
            return types.SimpleNamespace(stop_reason=a.get("stop", "end_turn"), model="stub-model", content=[],
                                         parsed_output=fmt(**a["out"]) if "out" in a else None)
    return types.SimpleNamespace(beta=types.SimpleNamespace(messages=Messages()))


import anthropic  # noqa: E402

good = {"query": "level=ERROR | stats count by host", "time_from": "now-2h", "time_to": "now", "chart": "bar", "explanation": "x"}
bad = {**good, "query": "level=ERROR | transaction trace_id"}
real = anthropic.Anthropic


def check(name, cond):
    global fails
    fails += not cond
    print(f"{'PASS' if cond else 'FAIL'} claude-path: {name}")


try:
    anthropic.Anthropic = lambda: stub([{"out": good}])
    t = nl.claude("errors by host", services, hosts)
    k = calls[-1]
    check("valid answer passes through", t["query"] == good["query"] and t["engine"].startswith("claude"))
    check("request shape (model, cached system, low effort, fallbacks, question in user turn)",
          k["model"] == nl.MODEL and k["system"][0]["cache_control"] == {"type": "ephemeral"}
          and k["output_config"] == {"effort": "low"} and k["fallbacks"] == "default"
          and "errors by host" in k["messages"][0]["content"] and "thinking" not in k and "temperature" not in k)
    anthropic.Anthropic = lambda: stub([{"out": bad}, {"out": good}])
    n = len(calls)
    t = nl.claude("errors by host", services, hosts)
    check("non-compiling query is sent back once with the error", t["query"] == good["query"] and len(calls) == n + 2
          and "does not compile" in calls[-1]["messages"][-1]["content"])
    anthropic.Anthropic = lambda: stub([{"out": bad}, {"out": bad}])
    try:
        nl.claude("errors by host", services, hosts)
        check("two bad answers raise", False)
    except nl.NlError:
        check("two bad answers raise", True)
    anthropic.Anthropic = lambda: stub([{"stop": "refusal"}])
    nl.claude_available = lambda: True
    t = nl.translate("how many errors by service in the last 6 hours", services, hosts)
    check("refusal falls back to rules and says so", t["engine"] == "rules" and "Claude was unavailable" in t["explanation"])
finally:
    anthropic.Anthropic = real
print(f"\n{len(CASES) + len(REJECT) + 5} checks, {fails} failed")
sys.exit(1 if fails else 0)
