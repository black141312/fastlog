"""Plain-English questions -> a runnable query (SPL) + time range + chart type.

Two translators behind one function, `translate()`:

* Claude (when the Anthropic SDK finds credentials, e.g. ANTHROPIC_API_KEY): handles free-form
  questions. The answer is schema-constrained, compiled by the SPL translator, and retried once
  with the compiler's error if it does not compile.
* Rules (always available, no network): a keyword parser for the common shapes - errors / levels,
  services and hosts, time phrases, counts, latency percentiles, error rate, "by X", "over time",
  "top N", "patterns". Deterministic and instant, but it only understands what is listed here.

Either way the caller gets the generated SPL back, so the user sees and can edit the real query.
"""
from __future__ import annotations

import os
import re
import time
from datetime import datetime, timezone
from typing import Literal

from spl import SplError, compile_spl

MODEL = os.environ.get("FASTLOGS_NL_MODEL", "claude-opus-5-5")

SYSTEM = """You translate questions about application logs into one Splunk SPL query for the fastlogs engine.

Fields on every event: _time, service, level (DEBUG|INFO|WARN|ERROR), host, status (HTTP code, number),
duration_ms (number), trace_id, message. Any other name used as field=value is extracted from key=value text
inside the message at search time (for example user=42, bytes>1000, retry=3).

Search (before the first pipe): bare words and "quoted phrases" match the message text, case-insensitively;
field=value, != < > <= >=, field IN (a, b), AND / OR / NOT, parentheses, * wildcards.
Do NOT put earliest= / latest= in the query: return the time range in time_from / time_to instead.

Commands after a pipe: stats, timechart [span=1m|5m|1h|1d], chart, top [limit=N], rare, where, eval, rex
"(?<name>regex)", regex, sort [-]field, head N, tail N, dedup, table, fields, rename, bin, eventstats,
streamstats, fillnull, patterns [by field] [limit=N].
Aggregations: count, count(eval(<condition>)), dc(f), sum(f), avg(f), min(f), max(f), median(f), p50/p95/p99(f),
stdev(f), values(f), earliest(f), latest(f).
Eval functions: if, case, coalesce, round, floor, ceil, abs, len, lower, upper, substr, replace, match, like,
tonumber, tostring, strftime, isnull, isnotnull, min, max, pow, sqrt.
Not available: subsearches, join, lookup, transaction, spath, append, macros.

How to shape the query:
- "errors" means level=ERROR; "5xx" or "server errors" means status>=500; "failures" means (level=ERROR OR status>=500).
- A trend, graph, "over time", "per minute/hour/day" -> timechart (omit span to get an automatic bucket size).
- A breakdown ("by service", "which host") -> stats ... by <field> | sort -<measure>.
- Error rate -> ... | stats count(eval(status>=500)) AS errors, count AS total by X
  | eval error_rate_pct=round(100*errors/total, 2).
- "What kinds of errors / what is failing / group similar messages" -> level=ERROR | patterns by service.
- Asking to see log lines -> a search ending in | head 100 (newest first is the default order).
- Latency without a named statistic -> p95(duration_ms).
- Prefer count, sum(duration_ms) and avg(duration_ms) grouped by service, level, host or status for ranges of
  days or more: those are answered from pre-aggregated tables and stay fast.

time_from / time_to: relative like now-15m, now-6h, now-7d, now-90d, or an absolute UTC time
"YYYY-MM-DD HH:MM:SS". Default to now-1h .. now when the question gives no time. The user message tells you
the current UTC time and the known service and host names - use those exact spellings.

chart: line for timechart, bar for a single breakdown, table for log lines and patterns, auto otherwise.
explanation: one short sentence saying what the query returns, in plain words."""

UNIT = {"s": "s", "sec": "s", "second": "s", "m": "m", "min": "m", "minute": "m", "h": "h", "hr": "h", "hour": "h",
        "d": "d", "day": "d", "w": "w", "week": "w", "month": "M", "year": "Y"}
NUM = {"a": 1, "an": 1, "one": 1, "two": 2, "three": 3, "four": 4, "five": 5, "six": 6, "seven": 7, "eight": 8,
       "nine": 9, "ten": 10, "twelve": 12, "fifteen": 15, "thirty": 30, "couple of": 2, "few": 3}
_N = r"(\d+|" + "|".join(sorted(NUM, key=len, reverse=True)) + r")"
_U = r"(seconds?|secs?|minutes?|mins?|hours?|hrs?|days?|weeks?|months?|years?|[smhdw])\b"


class NlError(ValueError):
    pass


def _rel(n: int, unit: str) -> str:
    u = UNIT[re.sub(r"s$", "", unit) if len(unit) > 1 else unit]
    if u == "M":
        n, u = n * 30, "d"
    elif u == "Y":
        n, u = n * 365, "d"
    return f"now-{n}{u}"


def _num(s: str) -> int:
    return int(s) if s.isdigit() else NUM[s]


def _iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


def parse_time_phrase(q: str, now: float | None = None) -> tuple[str, str, str]:
    """Find a time phrase. Returns (time_from, time_to, question with the phrase removed)."""
    now = now or time.time()
    day = now - now % 86400
    m = re.search(rf"\b(?:in|over|for|during|within)?\s*(?:the\s+)?(?:last|past|previous)\s+{_N}?\s*{_U}", q)
    if m:
        return _rel(_num(m.group(1)) if m.group(1) else 1, m.group(2)), "now", q[:m.start()] + " " + q[m.end():]
    m = re.search(rf"\b{_N}\s*{_U}\s+ago\b", q)
    if m:   # "3 months ago" -> the 24 hours around that moment
        unit = UNIT[re.sub(r"s$", "", m.group(2)) if len(m.group(2)) > 1 else m.group(2)]
        secs = _num(m.group(1)) * {"s": 1, "m": 60, "h": 3600, "d": 86400, "w": 604800, "M": 2592000, "Y": 31536000}[unit]
        half = 43200 if secs >= 86400 else max(secs // 2, 300)
        return _iso(now - secs - half), _iso(now - secs + half), q[:m.start()] + " " + q[m.end():]
    for pat, rng in ((r"\byesterday\b", (_iso(day - 86400), _iso(day))), (r"\btoday\b", (_iso(day), "now")),
                     (r"\bthis week\b", ("now-7d", "now")), (r"\bthis month\b", ("now-30d", "now")),
                     (r"\bthis year\b", ("now-365d", "now"))):
        m = re.search(pat, q)
        if m:
            return rng[0], rng[1], q[:m.start()] + " " + q[m.end():]
    m = re.search(r"\b(?:since|from)\s+(\d{4}-\d{2}-\d{2}(?:[ t]\d{2}:\d{2}(?::\d{2})?)?)(?:\s+(?:to|until|till)\s+(\d{4}-\d{2}-\d{2}(?:[ t]\d{2}:\d{2}(?::\d{2})?)?))?", q)
    if m:
        return m.group(1), m.group(2) or "now", q[:m.start()] + " " + q[m.end():]
    return "now-1h", "now", q


FIELD_WORDS = {"service": "service", "services": "service", "app": "service", "apps": "service", "host": "host",
               "hosts": "host", "server": "host", "servers": "host", "machine": "host", "node": "host",
               "level": "level", "levels": "level", "severity": "level", "status": "status",
               "status code": "status", "status codes": "status", "code": "status", "user": "user", "users": "user"}


def rules(question: str, services=(), hosts=(), now: float | None = None) -> dict:
    """Keyword translator. Raises NlError when nothing in the question is recognised."""
    q = " " + re.sub(r"[?!]+", " ", question.strip().lower()) + " "
    phrases = re.findall(r'"([^"]+)"', question)
    q = re.sub(r'"[^"]+"', " ", q)
    time_from, time_to, q = parse_time_phrase(q, now)
    terms, notes, hit = [], [], False

    services, hosts = [x for x in services if x and x.strip()], [x for x in hosts if x and x.strip()]
    for s in sorted(services, key=len, reverse=True):
        if re.search(rf"(?<![\w-]){re.escape(s.lower())}(?![\w-])", q):
            terms.append(f"service={s}")
            q = re.sub(rf"(?<![\w-]){re.escape(s.lower())}(?![\w-])", " ", q)
            hit = True
            break
    for h in sorted(hosts, key=len, reverse=True):
        if re.search(rf"(?<![\w-]){re.escape(h.lower())}(?![\w-])", q):
            terms.append(f"host={h}")
            hit = True
            break

    rate = bool(re.search(r"\b(error|failure) rate\b", q))
    m = re.search(r"\bstatus(?: code)?s?\s*(?:=|is|of)?\s*(\d{3})\b|\b([1-5]\d\d)s\b", q)
    if m:
        terms.append(f"status={m.group(1) or m.group(2)}")
        hit = True
    elif re.search(r"\b5xx\b|\bserver errors?\b", q):
        terms.append("status>=500")
        hit = True
    elif re.search(r"\b4xx\b|\bclient errors?\b", q):
        terms.append("status>=400 status<500")
        hit = True
    elif rate:
        hit = True
    elif re.search(r"\b(fail(ure|ures|ing|ed|s)?|broken|problems?|issues?)\b", q):
        terms.append("(level=ERROR OR status>=500)")
        hit = True
    elif re.search(r"\b(errors?|exceptions?|crash(es|ed|ing)?)\b", q):
        terms.append("level=ERROR")
        hit = True
    elif re.search(r"\bwarn(ing|ings|s)?\b", q):
        terms.append("level=WARN")
        hit = True
    elif re.search(r"\bdebug\b", q):
        terms.append("level=DEBUG")
        hit = True

    m = re.search(r"\b(?:slower than|longer than|more than|over|above|exceed(?:s|ing)?|>)\s*(\d+(?:\.\d+)?)\s*(ms|milliseconds?|s|secs?|seconds?)\b", q)
    if m:
        ms = float(m.group(1)) * (1 if m.group(2).startswith("m") else 1000)
        terms.append(f"duration_ms>{int(ms)}")
        hit = True
    elif re.search(r"\bslow(est)?\b", q) and not re.search(r"\bslow query\b", q):
        notes.append("slow = over 500 ms")
        terms.append("duration_ms>500")
        hit = True
    for m in re.finditer(r"\b(?:containing|contains?|mention(?:s|ing)?|matching|with (?:the )?(?:word|text|message)|saying|about)\s+([a-z0-9_.\-/]+)", q):
        if m.group(1) not in FIELD_WORDS and m.group(1) not in ("the", "a", "an", "errors", "error"):
            terms.append(m.group(1))
            hit = True
    for m in re.finditer(r"\b(user|retry|bytes)\s*(?:=|is|id)?\s*(\d+)\b", q):
        terms.append(f"{m.group(1)}={m.group(2)}")
        hit = True
    terms += [f'"{p}"' for p in phrases]
    hit = hit or bool(phrases)

    by = []
    for m in re.finditer(r"\b(?:by|per|for each|for every|across|grouped by|split by|broken down by)\s+(status codes?|[a-z]+)", q):
        f = FIELD_WORDS.get(m.group(1))
        if f and f not in by:
            by.append(f)
    m = re.search(r"\bwhich\s+(status codes?|[a-z]+)", q)
    if m and FIELD_WORDS.get(m.group(1)) and FIELD_WORDS[m.group(1)] not in by:
        by.append(FIELD_WORDS[m.group(1)])

    agg = None
    m = re.search(r"\bp(50|90|95|99)\b|\b(50|90|95|99)(?:th)? percentile\b", q)
    if m:
        agg = f"p{m.group(1) or m.group(2)}(duration_ms) AS p{m.group(1) or m.group(2)}_ms"
    elif re.search(r"\bmedian\b", q):
        agg = "median(duration_ms) AS median_ms"
    elif re.search(r"\b(max|maximum|longest|slowest)\b.*\b(latency|duration|response time|time)\b", q):
        agg = "max(duration_ms) AS max_ms"
    elif re.search(r"\b(avg|average|mean)\b", q):
        agg = "avg(duration_ms) AS avg_ms"
    elif re.search(r"\b(latency|latencies|duration|response times?|how slow|performance)\b", q):
        agg = "p95(duration_ms) AS p95_ms"
        notes.append("latency = p95")
    elif re.search(r"\b(unique|distinct)\s+(users?|hosts?|services?)\b", q):
        f = FIELD_WORDS[re.search(r"\b(?:unique|distinct)\s+(users?|hosts?|services?)\b", q).group(1)]
        agg = f"dc({f}) AS unique_{f}s"
    counting = bool(re.search(r"\b(how many|count|number of|volume|total|how much|how often)\b", q))

    span = None
    m = re.search(r"\b(?:per|every|each)\s+(minute|hour|day|week)\b|\b(minutely|hourly|daily|weekly)\b", q)
    if m:
        span = {"minute": "1m", "minutely": "1m", "hour": "1h", "hourly": "1h", "day": "1d", "daily": "1d",
                "week": "7d", "weekly": "7d"}[m.group(1) or m.group(2)]
    trend = bool(span or re.search(r"\b(over time|trend|trends|trending|graph|chart|plot|timeline|time series|timechart|history|spike|spikes)\b", q))
    top = re.search(rf"\btop\s+{_N}?\s*(status codes?|[a-z]+)?", q)
    patterns = bool(re.search(r"\b(patterns?|kinds? of|types? of|categor(y|ies)|group similar|what (errors|failures|is failing|went wrong|is wrong|is broken))\b", q))
    listing = bool(re.search(r"\b(show|list|find|see|get|display|give me|latest|recent|newest|logs?|lines|messages|events)\b", q))

    if not (hit or agg or counting or trend or top or patterns or by or listing):
        raise NlError("I couldn't work out a query from that. Try naming what to look for (errors, a service, "
                      "a word in the message), a measure (count, p95 latency, error rate) and a time range.")
    search = " ".join(terms)
    span_s = f"span={span} " if span else ""

    if patterns:
        if not terms or all(t.startswith(("service=", "host=")) for t in terms):
            search = (search + " level=ERROR").strip()
        query = f"{search} | patterns{'' if any(t.startswith('service=') for t in terms) else ' by service'}"
        chart, what = "table", "groups matching log lines into message patterns"
    elif rate:
        cond = "status>=500"
        g = by[:1]
        calc = f"count(eval({cond})) AS errors, count AS total"
        post = "| eval error_rate_pct=round(100*errors/total, 2)"
        if trend:
            query = f"{search} | timechart {span_s}{calc}{' by ' + g[0] if g else ''} {post} | fields _time, {g[0] + ', ' if g else ''}error_rate_pct"
            chart = "line"
        else:
            g = g or ["service"]
            query = f"{search} | stats {calc} by {g[0]} {post} | sort -error_rate_pct"
            chart = "bar"
        what = "share of requests answered with a 5xx status"
    elif top and (top.group(2) and FIELD_WORDS.get(top.group(2)) or by):
        f = FIELD_WORDS.get(top.group(2) or "") or by[0]
        query = f"{search} | top limit={_num(top.group(1)) if top.group(1) else 10} {f}"
        chart, what = "bar", f"most frequent {f} values"
    elif trend:
        query = f"{search} | timechart {span_s}{agg or 'count'}{' by ' + by[0] if by else ''}"
        chart, what = "line", "a time series"
    elif agg or counting or by:
        a = agg or "count"
        measure = a.split(" AS ")[-1] if " AS " in a else "count"
        query = f"{search} | stats {a}{' by ' + ', '.join(by) if by else ''}" + (f" | sort -{measure}" if by else "")
        chart, what = ("bar" if len(by) == 1 else "table"), "an aggregate" + (f" by {', '.join(by)}" if by else "")
    else:
        query = f"{search} | head 100"
        chart, what = "table", "the newest matching log lines"
    query = re.sub(r"\s+", " ", query).strip()
    try:
        compile_spl(query)
    except SplError as e:  # a rule produced something the engine rejects: surface it, never guess
        raise NlError(f"could not build a valid query from that ({e})") from None
    note = f" ({'; '.join(notes)})" if notes else ""
    return {"query": query, "time_from": time_from, "time_to": time_to, "chart": chart,
            "explanation": f"Shows {what}{note}.", "engine": "rules"}


def claude_available() -> bool:
    try:
        import anthropic  # noqa: F401
    except ImportError:
        return False
    return bool(os.environ.get("ANTHROPIC_API_KEY") or os.environ.get("ANTHROPIC_AUTH_TOKEN")
                or os.environ.get("ANTHROPIC_PROFILE") or os.environ.get("ANTHROPIC_FEDERATION_RULE_ID"))


def claude(question: str, services=(), hosts=(), now: float | None = None) -> dict:
    """Ask Claude for the query. Raises NlError if it declines or cannot produce a valid query."""
    import anthropic
    from pydantic import BaseModel

    class Translation(BaseModel):
        query: str
        time_from: str
        time_to: str
        chart: Literal["auto", "line", "bar", "table"]
        explanation: str

    client = anthropic.Anthropic()
    context = (f"Current UTC time: {_iso(now or time.time())}\n"
               f"Known services: {', '.join(services) or '(unknown)'}\n"
               f"Known hosts: {', '.join(list(hosts)[:60]) or '(unknown)'}\n\nQuestion: {question}")
    messages = [{"role": "user", "content": context}]
    last_error = ""
    for _attempt in range(2):
        try:
            resp = client.beta.messages.parse(
                model=MODEL,
                max_tokens=4000,
                # Stable instructions first and cached; the volatile bits (time, names, question) are in the user turn.
                system=[{"type": "text", "text": SYSTEM, "cache_control": {"type": "ephemeral"}}],
                messages=messages,
                output_format=Translation,
                output_config={"effort": "low"},      # a short, well-specified translation: keep it quick
                betas=["server-side-fallback-2026-07-01"],
                fallbacks="default",                  # if the model declines, the API retries on a fallback model
            )
        except anthropic.AuthenticationError as e:
            raise NlError(f"Claude credentials were rejected ({e.message})") from None
        except anthropic.RateLimitError:
            raise NlError("Claude is rate limited right now") from None
        except anthropic.APIStatusError as e:
            raise NlError(f"Claude API error {e.status_code}: {e.message}") from None
        except anthropic.APIConnectionError:
            raise NlError("could not reach the Claude API") from None
        if resp.stop_reason == "refusal":
            raise NlError("Claude declined to translate that question")
        if resp.stop_reason == "max_tokens" or resp.parsed_output is None:
            raise NlError("Claude did not return a complete answer")
        t = resp.parsed_output
        try:
            compile_spl(t.query)
            return {**t.model_dump(), "engine": f"claude ({resp.model})"}
        except SplError as e:
            last_error = str(e)
            messages += [{"role": "assistant", "content": resp.content},
                         {"role": "user", "content": f"That query does not compile: {last_error}\n"
                                                     "Return a corrected answer using only the supported syntax."}]
    raise NlError(f"Claude's query did not compile: {last_error}")


def translate(question: str, services=(), hosts=(), now: float | None = None) -> dict:
    """Claude when credentials are configured, otherwise (or if it fails) the built-in rules."""
    if not question or not question.strip():
        raise NlError("ask a question, e.g. 'errors by service in the last 6 hours'")
    if claude_available():
        try:
            return claude(question, services, hosts, now)
        except NlError as e:
            out = rules(question, services, hosts, now)
            out["explanation"] += f" (Claude was unavailable: {e}; used built-in rules.)"
            return out
    return rules(question, services, hosts, now)
