//! Plain-English questions -> a runnable query (SPL) + time range + chart type. Port of nl.py.
//!
//! Two translators behind `translate()`:
//! * Claude, when ANTHROPIC_API_KEY (or ANTHROPIC_AUTH_TOKEN) is set: free-form questions. The answer is
//!   schema-constrained, compiled by the SPL translator, and retried once with the compiler's error.
//! * Rules (always available, no network): a keyword parser for the common shapes. Deterministic, and
//!   it must give the same answer as nl.py's rules; fastlogs-rs/check.py compares the two.
use crate::engine::{Engine, QueryError, Res};
use crate::spl::compile_spl;
use chrono::DateTime;
use regex::{Captures, Regex};
use serde_json::{json, Value};
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant};

const SYSTEM: &str = r#"You translate questions about application logs into one Splunk SPL query for the fastlogs engine.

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
explanation: one short sentence saying what the query returns, in plain words."#;

type R<T> = Result<T, String>;

const N: &str = r"(\d+|couple of|fifteen|twelve|thirty|three|seven|eight|four|five|nine|one|two|six|ten|few|an|a)";
const U: &str = r"(seconds?|secs?|minutes?|mins?|hours?|hrs?|days?|weeks?|months?|years?|[smhdw])\b";

macro_rules! re {
    ($name:ident, $pat:expr) => {
        static $name: LazyLock<Regex> = LazyLock::new(|| Regex::new(&$pat).unwrap());
    };
}
re!(LAST, format!(r"\b(?:in|over|for|during|within)?\s*(?:the\s+)?(?:last|past|previous)\s+{N}?\s*{U}"));
re!(AGO, format!(r"\b{N}\s*{U}\s+ago\b"));
re!(SINCE, r"\b(?:since|from)\s+(\d{4}-\d{2}-\d{2}(?:[ t]\d{2}:\d{2}(?::\d{2})?)?)(?:\s+(?:to|until|till)\s+(\d{4}-\d{2}-\d{2}(?:[ t]\d{2}:\d{2}(?::\d{2})?)?))?");
re!(PUNCT, r"[?!]+");
re!(PHRASE, r#""([^"]+)""#);
re!(RATE, r"\b(error|failure) rate\b");
re!(STATUS, r"\bstatus(?: code)?s?\s*(?:=|is|of)?\s*(\d{3})\b|\b([1-5]\d\d)s\b");
re!(S5XX, r"\b5xx\b|\bserver errors?\b");
re!(S4XX, r"\b4xx\b|\bclient errors?\b");
re!(FAIL, r"\b(fail(ure|ures|ing|ed|s)?|broken|problems?|issues?)\b");
re!(ERRORS, r"\b(errors?|exceptions?|crash(es|ed|ing)?)\b");
re!(WARN, r"\bwarn(ing|ings|s)?\b");
re!(DEBUG, r"\bdebug\b");
re!(SLOWER, r"\b(?:slower than|longer than|more than|over|above|exceed(?:s|ing)?|>)\s*(\d+(?:\.\d+)?)\s*(ms|milliseconds?|s|secs?|seconds?)\b");
re!(SLOW, r"\bslow(est)?\b");
re!(SLOW_QUERY, r"\bslow query\b");
re!(CONTAINS, r"\b(?:containing|contains?|mention(?:s|ing)?|matching|with (?:the )?(?:word|text|message)|saying|about)\s+([a-z0-9_.\-/]+)");
re!(KV, r"\b(user|retry|bytes)\s*(?:=|is|id)?\s*(\d+)\b");
re!(BY, r"\b(?:by|per|for each|for every|across|grouped by|split by|broken down by)\s+(status codes?|[a-z]+)");
re!(WHICH, r"\bwhich\s+(status codes?|[a-z]+)");
re!(PCT, r"\bp(50|90|95|99)\b|\b(50|90|95|99)(?:th)? percentile\b");
re!(MEDIAN, r"\bmedian\b");
re!(MAX, r"\b(max|maximum|longest|slowest)\b.*\b(latency|duration|response time|time)\b");
re!(AVG, r"\b(avg|average|mean)\b");
re!(LATENCY, r"\b(latency|latencies|duration|response times?|how slow|performance)\b");
re!(UNIQUE, r"\b(?:unique|distinct)\s+(users?|hosts?|services?)\b");
re!(COUNTING, r"\b(how many|count|number of|volume|total|how much|how often)\b");
re!(SPAN, r"\b(?:per|every|each)\s+(minute|hour|day|week)\b|\b(minutely|hourly|daily|weekly)\b");
re!(TREND, r"\b(over time|trend|trends|trending|graph|chart|plot|timeline|time series|timechart|history|spike|spikes)\b");
re!(TOP, format!(r"\btop\s+{N}?\s*(status codes?|[a-z]+)?"));
re!(PATTERNS, r"\b(patterns?|kinds? of|types? of|categor(y|ies)|group similar|what (errors|failures|is failing|went wrong|is wrong|is broken))\b");
re!(LISTING, r"\b(show|list|find|see|get|display|give me|latest|recent|newest|logs?|lines|messages|events)\b");
re!(SPACES, r"\s+");

/// "minutes" / "mins" / "m" -> the one-letter unit; months and years are "M" and "Y".
fn unit(u: &str) -> &'static str {
    match if u.len() > 1 { u.strip_suffix('s').unwrap_or(u) } else { u } {
        "s" | "sec" | "second" => "s",
        "m" | "min" | "minute" => "m",
        "h" | "hr" | "hour" => "h",
        "d" | "day" => "d",
        "w" | "week" => "w",
        "month" => "M",
        _ => "Y",
    }
}

fn rel(n: i64, u: &str) -> String {
    match unit(u) {
        "M" => format!("now-{}d", n.saturating_mul(30)),
        "Y" => format!("now-{}d", n.saturating_mul(365)),
        u => format!("now-{n}{u}"),
    }
}

fn num(s: &str) -> R<i64> {
    Ok(match s {
        "a" | "an" | "one" => 1,
        "two" | "couple of" => 2,
        "three" | "few" => 3,
        "four" => 4,
        "five" => 5,
        "six" => 6,
        "seven" => 7,
        "eight" => 8,
        "nine" => 9,
        "ten" => 10,
        "twelve" => 12,
        "fifteen" => 15,
        "thirty" => 30,
        digits => digits.parse().map_err(|_| format!("could not read the number {digits}"))?,
    })
}

fn iso(ts: f64) -> String {
    DateTime::from_timestamp(ts.floor() as i64, 0).map(|d| d.format("%Y-%m-%d %H:%M:%S").to_string()).unwrap_or_default()
}

fn g<'a>(c: &'a Captures, i: usize) -> Option<&'a str> {
    c.get(i).map(|m| m.as_str())
}

/// The question with the matched text replaced by one space.
fn cut(q: &str, c: &Captures) -> String {
    let m = c.get(0).unwrap();
    format!("{} {}", &q[..m.start()], &q[m.end()..])
}

/// Find a time phrase. Returns (time_from, time_to, question with the phrase removed).
fn parse_time_phrase(q: &str, now: f64) -> R<(String, String, String)> {
    let day = now - now % 86400.0;
    if let Some(c) = LAST.captures(q) {
        let n = g(&c, 1).map(num).transpose()?.unwrap_or(1);
        return Ok((rel(n, &c[2]), "now".into(), cut(q, &c)));
    }
    if let Some(c) = AGO.captures(q) {
        // "3 months ago" -> the 24 hours around that moment
        let per = match unit(&c[2]) { "s" => 1, "m" => 60, "h" => 3600, "d" => 86400, "w" => 604800, "M" => 2592000, _ => 31536000 };
        let secs = num(&c[1])?.saturating_mul(per);
        let half = if secs >= 86400 { 43200 } else { (secs / 2).max(300) };
        return Ok((iso(now - secs as f64 - half as f64), iso(now - secs as f64 + half as f64), cut(q, &c)));
    }
    static WORDS: LazyLock<Vec<(Regex, u8)>> = LazyLock::new(|| {
        [r"\byesterday\b", r"\btoday\b", r"\bthis week\b", r"\bthis month\b", r"\bthis year\b"].iter().zip(0..).map(|(p, i)| (Regex::new(p).unwrap(), i)).collect()
    });
    for (pat, i) in WORDS.iter() {
        if let Some(c) = pat.captures(q) {
            let (from, to) = match i {
                0 => (iso(day - 86400.0), iso(day)),
                1 => (iso(day), "now".into()),
                2 => ("now-7d".into(), "now".into()),
                3 => ("now-30d".into(), "now".into()),
                _ => ("now-365d".into(), "now".into()),
            };
            return Ok((from, to, cut(q, &c)));
        }
    }
    if let Some(c) = SINCE.captures(q) {
        return Ok((c[1].to_string(), g(&c, 2).unwrap_or("now").to_string(), cut(q, &c)));
    }
    Ok(("now-1h".into(), "now".into(), q.to_string()))
}

fn field_word(w: &str) -> Option<&'static str> {
    Some(match w {
        "service" | "services" | "app" | "apps" => "service",
        "host" | "hosts" | "server" | "servers" | "machine" | "node" => "host",
        "level" | "levels" | "severity" => "level",
        "status" | "status code" | "status codes" | "code" => "status",
        "user" | "users" => "user",
        _ => return None,
    })
}

/// Where `name` stands as a whole word (not inside a longer name such as `auth-2` or `my_auth`).
/// nl.py uses a regex with look-around, which the regex crate does not have.
fn word_spans(q: &str, name: &str) -> Vec<(usize, usize)> {
    let part = |c: char| c.is_alphanumeric() || c == '_' || c == '-';
    let (mut out, mut i) = (Vec::new(), 0);
    while let Some(p) = q[i..].find(name) {
        let (s, e) = (i + p, i + p + name.len());
        if !q[..s].chars().next_back().is_some_and(part) && !q[e..].chars().next().is_some_and(part) {
            out.push((s, e));
            i = e;
        } else {
            i = s + q[s..].chars().next().map_or(1, char::len_utf8);
        }
    }
    out
}

fn by_length(names: &[String]) -> Vec<&String> {
    let mut v: Vec<&String> = names.iter().filter(|x| !x.trim().is_empty()).collect();
    v.sort_by_key(|x| std::cmp::Reverse(x.chars().count())); // longest first, so `api-gateway` wins over `api`
    v
}

/// Keyword translator. Fails when nothing in the question is recognised.
pub fn rules(question: &str, services: &[String], hosts: &[String], now: f64) -> R<Value> {
    let q = format!(" {} ", PUNCT.replace_all(&question.trim().to_lowercase(), " "));
    let phrases: Vec<&str> = PHRASE.captures_iter(question).map(|c| c.get(1).unwrap().as_str()).collect();
    let q = PHRASE.replace_all(&q, " ").into_owned();
    let (time_from, time_to, mut q) = parse_time_phrase(&q, now)?;
    let (mut terms, mut notes, mut hit): (Vec<String>, Vec<&str>, bool) = (Vec::new(), Vec::new(), false);

    for s in by_length(services) {
        let spans = word_spans(&q, &s.to_lowercase());
        if !spans.is_empty() {
            terms.push(format!("service={s}"));
            for (a, b) in spans.into_iter().rev() {
                q.replace_range(a..b, " ");
            }
            hit = true;
            break;
        }
    }
    for h in by_length(hosts) {
        if !word_spans(&q, &h.to_lowercase()).is_empty() {
            terms.push(format!("host={h}"));
            hit = true;
            break;
        }
    }
    let q = q.as_str();

    let rate = RATE.is_match(q);
    let level = if let Some(c) = STATUS.captures(q) {
        Some(format!("status={}", g(&c, 1).or(g(&c, 2)).unwrap()))
    } else if S5XX.is_match(q) {
        Some("status>=500".into())
    } else if S4XX.is_match(q) {
        Some("status>=400 status<500".into())
    } else if rate {
        hit = true;
        None
    } else if FAIL.is_match(q) {
        Some("(level=ERROR OR status>=500)".into())
    } else if ERRORS.is_match(q) {
        Some("level=ERROR".into())
    } else if WARN.is_match(q) {
        Some("level=WARN".into())
    } else if DEBUG.is_match(q) {
        Some("level=DEBUG".into())
    } else {
        None
    };
    if let Some(t) = level {
        terms.push(t);
        hit = true;
    }

    if let Some(c) = SLOWER.captures(q) {
        let ms = c[1].parse::<f64>().unwrap_or(0.0) * if c[2].starts_with('m') { 1.0 } else { 1000.0 };
        terms.push(format!("duration_ms>{}", ms as i64));
        hit = true;
    } else if SLOW.is_match(q) && !SLOW_QUERY.is_match(q) {
        notes.push("slow = over 500 ms");
        terms.push("duration_ms>500".into());
        hit = true;
    }
    for c in CONTAINS.captures_iter(q) {
        if field_word(&c[1]).is_none() && !["the", "a", "an", "errors", "error"].contains(&&c[1]) {
            terms.push(c[1].to_string());
            hit = true;
        }
    }
    for c in KV.captures_iter(q) {
        terms.push(format!("{}={}", &c[1], &c[2]));
        hit = true;
    }
    terms.extend(phrases.iter().map(|p| format!("\"{p}\"")));
    hit = hit || !phrases.is_empty();

    let mut by: Vec<&str> = Vec::new();
    for c in BY.captures_iter(q).chain(WHICH.captures(q)) {
        if let Some(f) = field_word(&c[1]).filter(|f| !by.contains(f)) {
            by.push(f);
        }
    }

    let mut agg: Option<String> = None;
    if let Some(c) = PCT.captures(q) {
        let p = g(&c, 1).or(g(&c, 2)).unwrap();
        agg = Some(format!("p{p}(duration_ms) AS p{p}_ms"));
    } else if MEDIAN.is_match(q) {
        agg = Some("median(duration_ms) AS median_ms".into());
    } else if MAX.is_match(q) {
        agg = Some("max(duration_ms) AS max_ms".into());
    } else if AVG.is_match(q) {
        agg = Some("avg(duration_ms) AS avg_ms".into());
    } else if LATENCY.is_match(q) {
        agg = Some("p95(duration_ms) AS p95_ms".into());
        notes.push("latency = p95");
    } else if let Some(c) = UNIQUE.captures(q) {
        let f = field_word(&c[1]).unwrap();
        agg = Some(format!("dc({f}) AS unique_{f}s"));
    }
    let counting = COUNTING.is_match(q);

    let span = SPAN.captures(q).map(|c| match g(&c, 1).or(g(&c, 2)).unwrap() {
        "minute" | "minutely" => "1m",
        "hour" | "hourly" => "1h",
        "day" | "daily" => "1d",
        _ => "7d",
    });
    let trend = span.is_some() || TREND.is_match(q);
    let top = TOP.captures(q);
    let top_field = top.as_ref().and_then(|c| g(c, 2)).and_then(field_word);
    let patterns = PATTERNS.is_match(q);
    let listing = LISTING.is_match(q);

    if !(hit || agg.is_some() || counting || trend || top.is_some() || patterns || !by.is_empty() || listing) {
        return Err("I couldn't work out a query from that. Try naming what to look for (errors, a service, \
                    a word in the message), a measure (count, p95 latency, error rate) and a time range."
            .into());
    }
    let mut search = terms.join(" ");
    let span_s = span.map(|s| format!("span={s} ")).unwrap_or_default();
    let by_first = by.first().map(|f| format!(" by {f}")).unwrap_or_default();
    let has_service = terms.iter().any(|t| t.starts_with("service="));

    let (query, chart, what): (String, &str, String);
    if patterns {
        if terms.iter().all(|t| t.starts_with("service=") || t.starts_with("host=")) {
            search = format!("{search} level=ERROR").trim().to_string();
        }
        query = format!("{search} | patterns{}", if has_service { "" } else { " by service" });
        (chart, what) = ("table", "groups matching log lines into message patterns".into());
    } else if rate {
        let calc = "count(eval(status>=500)) AS errors, count AS total";
        let post = "| eval error_rate_pct=round(100*errors/total, 2)";
        if trend {
            let keep = by.first().map(|f| format!("{f}, ")).unwrap_or_default();
            query = format!("{search} | timechart {span_s}{calc}{by_first} {post} | fields _time, {keep}error_rate_pct");
            chart = "line";
        } else {
            query = format!("{search} | stats {calc} by {} {post} | sort -error_rate_pct", by.first().unwrap_or(&"service"));
            chart = "bar";
        }
        what = "share of requests answered with a 5xx status".into();
    } else if top.is_some() && (top_field.is_some() || !by.is_empty()) {
        let f = top_field.unwrap_or_else(|| by[0]);
        let limit = top.as_ref().and_then(|c| g(c, 1)).map(num).transpose()?.unwrap_or(10);
        query = format!("{search} | top limit={limit} {f}");
        (chart, what) = ("bar", format!("most frequent {f} values"));
    } else if trend {
        query = format!("{search} | timechart {span_s}{}{by_first}", agg.as_deref().unwrap_or("count"));
        (chart, what) = ("line", "a time series".into());
    } else if agg.is_some() || counting || !by.is_empty() {
        let a = agg.as_deref().unwrap_or("count");
        let measure = if a.contains(" AS ") { a.rsplit(" AS ").next().unwrap() } else { "count" };
        let group = if by.is_empty() { String::new() } else { format!(" by {}", by.join(", ")) };
        query = format!("{search} | stats {a}{group}{}", if by.is_empty() { String::new() } else { format!(" | sort -{measure}") });
        (chart, what) = (if by.len() == 1 { "bar" } else { "table" }, format!("an aggregate{group}"));
    } else {
        query = format!("{search} | head 100");
        (chart, what) = ("table", "the newest matching log lines".into());
    }
    let query = SPACES.replace_all(&query, " ").trim().to_string();
    // a rule produced something the engine rejects: surface it, never guess
    compile_spl(&query, None).map_err(|e| format!("could not build a valid query from that ({e})"))?;
    let note = if notes.is_empty() { String::new() } else { format!(" ({})", notes.join("; ")) };
    Ok(json!({"query": query, "time_from": time_from, "time_to": time_to, "chart": chart, "explanation": format!("Shows {what}{note}."), "engine": "rules"}))
}

fn env(k: &str) -> Option<String> {
    std::env::var(k).ok().filter(|v| !v.is_empty())
}

pub fn claude_available() -> bool {
    // ponytail: API key or bearer token only. Sign-in profiles (`ant auth login`) and workload identity
    // federation are resolved by the Anthropic SDKs, and there is no official SDK for Rust.
    env("ANTHROPIC_API_KEY").is_some() || env("ANTHROPIC_AUTH_TOKEN").is_some()
}

/// Ask Claude for the query. Fails if it declines or cannot produce a valid query.
pub async fn claude(http: &reqwest::Client, question: &str, services: &[String], hosts: &[String], now: f64) -> R<Value> {
    let or_unknown = |v: Vec<&str>| if v.is_empty() { "(unknown)".to_string() } else { v.join(", ") };
    let context = format!(
        "Current UTC time: {}\nKnown services: {}\nKnown hosts: {}\n\nQuestion: {question}",
        iso(now),
        or_unknown(services.iter().map(String::as_str).collect()),
        or_unknown(hosts.iter().take(60).map(String::as_str).collect())
    );
    let text = json!({"type": "string"});
    let schema = json!({
        "type": "object", "additionalProperties": false, "required": ["query", "time_from", "time_to", "chart", "explanation"],
        "properties": {"query": text, "time_from": text, "time_to": text, "chart": {"type": "string", "enum": ["auto", "line", "bar", "table"]}, "explanation": text},
    });
    let base = env("ANTHROPIC_BASE_URL").unwrap_or_else(|| "https://api.anthropic.com".into());
    let mut messages = vec![json!({"role": "user", "content": context})];
    let mut last_error = String::new();
    for _attempt in 0..2 {
        let body = json!({
            "model": env("FASTLOGS_NL_MODEL").unwrap_or_else(|| "claude-opus-5-5".into()),
            "max_tokens": 4000,
            // Stable instructions first and cached; the volatile bits (time, names, question) are in the user turn.
            "system": [{"type": "text", "text": SYSTEM, "cache_control": {"type": "ephemeral"}}],
            "messages": messages,
            // a short, well-specified translation: keep it quick
            "output_config": {"effort": "low", "format": {"type": "json_schema", "schema": schema}},
            "fallbacks": "default", // if the model declines, the API retries on a fallback model
        });
        let mut req = http
            .post(format!("{}/v1/messages", base.trim_end_matches('/')))
            .timeout(Duration::from_secs(120))
            .header("anthropic-version", "2026-10-21")
            .header("anthropic-beta", "server-side-fallback-2026-07-01");
        req = match env("ANTHROPIC_API_KEY") {
            Some(key) => req.header("x-api-key", key),
            None => req.bearer_auth(env("ANTHROPIC_AUTH_TOKEN").unwrap_or_default()),
        };
        // ponytail: one attempt per call; the Python SDK retries overloads twice. Any failure here falls back to the rules.
        let resp = req.header("content-type", "application/json").body(body.to_string()).send().await.map_err(|_| "could not reach the Claude API".to_string())?;
        let status = resp.status().as_u16();
        let resp: Value = serde_json::from_str(&resp.text().await.unwrap_or_default()).map_err(|_| format!("Claude API error {status}: unreadable answer"))?;
        let message = resp["error"]["message"].as_str().unwrap_or("");
        match status {
            200..=299 => {}
            401 | 403 => return Err(format!("Claude credentials were rejected ({message})")),
            429 => return Err("Claude is rate limited right now".into()),
            _ => return Err(format!("Claude API error {status}: {message}")),
        }
        if resp["stop_reason"] == "refusal" {
            return Err("Claude declined to translate that question".into());
        }
        let answer = resp["content"].as_array().into_iter().flatten().find(|b| b["type"] == "text").and_then(|b| b["text"].as_str());
        let parsed = answer.and_then(|a| serde_json::from_str::<Value>(a).ok()).filter(|t| {
            ["query", "time_from", "time_to", "explanation"].iter().all(|k| t[k].is_string()) && ["auto", "line", "bar", "table"].contains(&t["chart"].as_str().unwrap_or(""))
        });
        let Some(t) = parsed.filter(|_| resp["stop_reason"] != "max_tokens") else {
            return Err("Claude did not return a complete answer".into());
        };
        match compile_spl(t["query"].as_str().unwrap_or(""), None) {
            Ok(_) => {
                return Ok(json!({"query": t["query"], "time_from": t["time_from"], "time_to": t["time_to"], "chart": t["chart"], "explanation": t["explanation"],
                                 "engine": format!("claude ({})", resp["model"].as_str().unwrap_or("?"))}));
            }
            Err(e) => {
                last_error = e;
                messages.push(json!({"role": "assistant", "content": resp["content"]}));
                messages.push(json!({"role": "user", "content": format!("That query does not compile: {last_error}\nReturn a corrected answer using only the supported syntax.")}));
            }
        }
    }
    Err(format!("Claude's query did not compile: {last_error}"))
}

/// Claude when credentials are configured, otherwise (or if it fails) the built-in rules.
pub async fn translate(http: &reqwest::Client, question: &str, services: &[String], hosts: &[String], now: f64) -> R<Value> {
    if question.trim().is_empty() {
        return Err("ask a question, e.g. 'errors by service in the last 6 hours'".into());
    }
    if claude_available() {
        return match claude(http, question, services, hosts, now).await {
            Ok(t) => Ok(t),
            Err(e) => {
                let mut out = rules(question, services, hosts, now)?;
                out["explanation"] = json!(format!("{} (Claude was unavailable: {e}; used built-in rules.)", out["explanation"].as_str().unwrap_or("")));
                Ok(out)
            }
        };
    }
    rules(question, services, hosts, now)
}

/// Known service and host names (cached 5 minutes) so questions can refer to them.
pub async fn names(eng: &Engine) -> Res<(Vec<String>, Vec<String>)> {
    static CACHE: Mutex<Option<(Instant, Vec<String>, Vec<String>)>> = Mutex::new(None);
    // A scoped token gets only its own names, and they never enter the shared cache.
    let filter = crate::engine::scope_filter();
    if filter.is_empty() {
        if let Some((_, s, h)) = CACHE.lock().unwrap().as_ref().filter(|c| c.0.elapsed() < Duration::from_secs(300)) {
            return Ok((s.clone(), h.clone()));
        }
    }
    let mut cols = Vec::new();
    for c in ["service", "host"] {
        let sql = format!("SELECT DISTINCT {c} FROM logs_1h_dims WHERE hour > now() - INTERVAL 30 DAY ORDER BY {c} LIMIT 500{}", if filter.is_empty() { String::new() } else { format!(" SETTINGS {filter}") });
        let r: Value = serde_json::from_str(&eng.raw(&sql, "JSONCompact").await.map_err(QueryError)?).map_err(|e| QueryError(e.to_string()))?;
        // ingested lines may have no host
        cols.push(r["data"].as_array().into_iter().flatten().filter_map(|x| x[0].as_str()).filter(|x| !x.trim().is_empty()).map(String::from).collect::<Vec<_>>());
    }
    let (hosts, services) = (cols.pop().unwrap(), cols.pop().unwrap());
    if filter.is_empty() {
        *CACHE.lock().unwrap() = Some((Instant::now(), services.clone(), hosts.clone()));
    }
    Ok((services, hosts))
}

/// What /api/ask and the ask_logs tool call.
pub async fn ask(eng: &Engine, http: &reqwest::Client, question: &str) -> Res<Value> {
    let (services, hosts) = names(eng).await?;
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0.0, |d| d.as_secs_f64());
    translate(http, question, &services, &hosts, now).await.map_err(QueryError)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rules_cases() {
        let names = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        let (services, hosts) = (names(&["api", "api-gateway", "auth", "billing", "orders", "payments", "search"]), names(&["payments-1", "auth-2"]));
        let now = 1_796_600_000.0; // 2026-12-06 23:33:20 UTC
        let t = |q: &str| rules(q, &services, &hosts, now).map(|v| (v["query"].as_str().unwrap().to_string(), v["time_from"].as_str().unwrap().to_string()));
        let ok = |q: &str, query: &str, from: &str| assert_eq!(t(q), Ok((query.to_string(), from.to_string())), "{q}");
        // from test_nl.py
        ok("how many errors by service in the last 6 hours", "level=ERROR | stats count by service | sort -count", "now-6h");
        ok("errors over time for payments past 24 hours", "service=payments level=ERROR | timechart count", "now-24h");
        ok("error rate over time for payments last 6 hours",
           "service=payments | timechart count(eval(status>=500)) AS errors, count AS total | eval error_rate_pct=round(100*errors/total, 2) | fields _time, error_rate_pct", "now-6h");
        ok("top 5 hosts with failures in the last day", "(level=ERROR OR status>=500) | top limit=5 host", "now-1d");
        ok("find \"connection refused\" in orders last 30 minutes", "service=orders \"connection refused\" | head 100", "now-30m");
        ok("how many 503s per host for api-gateway", "service=api-gateway status=503 | stats count by host | sort -count", "now-1h");
        ok("log volume by level per day for the last 3 months", "| timechart span=1d count by level", "now-90d");
        ok("what errors are happening in payments", "service=payments level=ERROR | patterns", "now-1h");
        // whole-word names, and absolute ranges
        ok("errors on auth-2", "host=auth-2 level=ERROR | head 100", "now-1h");
        ok("errors yesterday", "level=ERROR | head 100", "2026-12-05 00:00:00");
        ok("errors 2 hours ago", "level=ERROR | head 100", "2026-12-06 20:33:20");
        assert!(t("hello there").is_err() && t("what is the meaning of life").is_err());
    }
}
