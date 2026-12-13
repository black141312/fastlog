//! Port of engine.py (stage 1): time parsing, macros, the query guard, the query builders that do
//! not need the SPL compiler, ingest and stats. Talks to a real ClickHouse server over HTTP.
//!
//! SPL queries are compiled by spl.rs; search/fields, patterns, find_errors and diagnose are in tools.rs. Saved views, alerts and the audit log come with alerts.py.
use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};
use regex::Regex;
use serde_json::{json, Value};
use std::sync::LazyLock;
use std::time::Instant;

#[derive(Debug)]
pub struct QueryError(pub String);
pub type Res<T> = Result<T, QueryError>;

pub fn err<T>(m: impl Into<String>) -> Res<T> {
    Err(QueryError(m.into()))
}

pub fn now_ms() -> i64 {
    Utc::now().timestamp_millis()
}

fn re(p: &str) -> Regex {
    Regex::new(p).unwrap()
}

const STEPS: [i64; 18] = [1, 2, 5, 10, 15, 30, 60, 120, 300, 600, 900, 1800, 3600, 7200, 10800, 21600, 43200, 86400];
static REL: LazyLock<Regex> = LazyLock::new(|| re(r"^now(?:\s*-\s*(\d+)\s*([smhdw]))?$"));
static NUM: LazyLock<Regex> = LazyLock::new(|| re(r"^\d+(\.\d+)?$"));
static IS_SQL: LazyLock<Regex> = LazyLock::new(|| re(r"(?is)^\s*(select|with)\b"));
static TIME_FILTER: LazyLock<Regex> = LazyLock::new(|| re(r"\$__timeFilter\(\s*([\w.]+)\s*\)"));
static BUCKET: LazyLock<Regex> = LazyLock::new(|| re(r"\$__bucket\(\s*([\w.]+)\s*\)"));
static FORBIDDEN_FN: LazyLock<Regex> = LazyLock::new(|| {
    re(r"(?i)\b(file|url|urlCluster|s3|s3Cluster|gcs|hdfs|remote|remoteSecure|cluster|mysql|postgresql|sqlite|odbc|jdbc|mongodb|redis|executable|python|azureBlobStorage|deltaLake|iceberg|hudi|input|fileCluster|merge|loop)\s*\(")
});
static FORBIDDEN_KW: LazyLock<Regex> = LazyLock::new(|| re(r"(?i)\b(FORMAT|SETTINGS|INTO\s+OUTFILE)\b"));
static CH_MSG: LazyLock<Regex> = LazyLock::new(|| re(r"(?s)DB::Exception: (.*?)(?:\(version|\. Stack trace|$)"));
static MV: LazyLock<Regex> = LazyLock::new(|| re(r"(?s)CREATE MATERIALIZED VIEW IF NOT EXISTS \w+ TO (\w+) AS\s+(SELECT.*)"));
static TOKEN: LazyLock<Regex> = LazyLock::new(|| re(r"[A-Za-z0-9]+"));
static TRACE_ID: LazyLock<Regex> = LazyLock::new(|| re(r"^[\w\-:.]{1,128}$"));

/// 'now', 'now-15m', ISO-8601, or epoch seconds/millis -> epoch millis (UTC).
pub fn parse_time(v: &Value, now: i64) -> Res<i64> {
    if let Some(n) = v.as_f64() {
        return Ok(if n > 1e11 { n as i64 } else { (n * 1000.0) as i64 });
    }
    let s = v.as_str().unwrap_or("").trim();
    if let Some(c) = REL.captures(&s.to_lowercase()) {
        let back = match (c.get(1), c.get(2)) {
            (Some(n), Some(u)) => {
                let unit = match u.as_str() { "s" => 1, "m" => 60, "h" => 3600, "d" => 86400, _ => 604800 };
                n.as_str().parse::<i64>().unwrap_or(i64::MAX / 2_000_000).saturating_mul(unit * 1000)
            }
            _ => 0,
        };
        return Ok(now.saturating_sub(back));
    }
    if NUM.is_match(s) {
        return parse_time(&json!(s.parse::<f64>().unwrap_or(0.0)), now);
    }
    let t = s.replace(' ', "T");
    if let Ok(d) = DateTime::parse_from_rfc3339(&t) {
        return Ok(d.timestamp_millis());
    }
    for f in ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%dT%H:%M"] {
        if let Ok(d) = NaiveDateTime::parse_from_str(&t, f) {
            return Ok(d.and_utc().timestamp_millis());
        }
    }
    if let Ok(d) = NaiveDate::parse_from_str(&t, "%Y-%m-%d") {
        return Ok(d.and_hms_opt(0, 0, 0).unwrap().and_utc().timestamp_millis());
    }
    err(format!("bad time '{s}': use 'now', 'now-15m', 'now-7d', ISO-8601 or epoch"))
}

pub fn pick_interval(from_ms: i64, to_ms: i64) -> i64 {
    let span = ((to_ms - from_ms) / 1000).max(1) as f64;
    STEPS.iter().copied().find(|s| span / *s as f64 <= 300.0).unwrap_or(86400)
}

/// Quote a string literal for ClickHouse.
pub fn q(s: &str) -> String {
    format!("'{}'", s.replace('\\', "\\\\").replace('\'', "\\'"))
}

pub fn iso_ms(ms: i64) -> String {
    DateTime::<Utc>::from_timestamp_millis(ms).unwrap_or_default().format("%Y-%m-%d %H:%M:%S%.3f").to_string()
}

/// Expand $__timeFilter / $__bucket / $__interval / $__from / $__to for a time range.
pub fn expand(sql: &str, from: &Value, to: &Value) -> Res<(String, Value)> {
    let now = now_ms();
    let (f, t) = (parse_time(from, now)?, parse_time(to, now)?);
    if t <= f {
        return err("time range is empty: 'to' must be after 'from'");
    }
    let step = pick_interval(f, t);
    let lo = format!("fromUnixTimestamp64Milli(toInt64({f}), 'UTC')");
    let hi = format!("fromUnixTimestamp64Milli(toInt64({t}), 'UTC')");
    let out = TIME_FILTER.replace_all(sql, format!("(${{1}} >= {lo} AND ${{1}} < {hi})"));
    let out = BUCKET.replace_all(&out, format!("toStartOfInterval(${{1}}, INTERVAL {step} second)"));
    let out = out.replace("$__interval", &step.to_string()).replace("$__from", &lo).replace("$__to", &hi);
    Ok((out, json!({"from_ms": f, "to_ms": t, "interval_s": step})))
}

/// The read-only guard for SQL that did not come from this module.
fn guard(sql: &str) -> Res<()> {
    if sql.contains(';') {
        return err("one statement only");
    }
    if FORBIDDEN_KW.is_match(sql) || FORBIDDEN_FN.is_match(sql) {
        return err("FORMAT / SETTINGS / external table functions are not allowed");
    }
    Ok(())
}

fn ch_msg(m: &str) -> String {
    let s = CH_MSG.captures(m).map(|c| c[1].to_string()).unwrap_or_else(|| m.to_string());
    s.trim().chars().take(600).collect()
}

/// (name, expression on raw logs, expression on a rollup)
const METRICS: [(&str, &str, &str); 7] = [
    ("count", "count()", "sum(count)"),
    ("errors", "countIf(status >= 500)", "sum(errors_5xx)"),
    ("error_rate_pct", "round(100 * countIf(status >= 500) / count(), 3)", "round(100 * sum(errors_5xx) / sum(count), 3)"),
    ("avg_duration_ms", "round(avg(duration_ms), 2)", "round(sum(duration_sum) / sum(count), 2)"),
    ("p50_duration_ms", "round(quantileTDigest(0.5)(duration_ms), 1)", "round(quantilesTDigestMerge(0.5, 0.95, 0.99)(duration_q)[1], 1)"),
    ("p95_duration_ms", "round(quantileTDigest(0.95)(duration_ms), 1)", "round(quantilesTDigestMerge(0.5, 0.95, 0.99)(duration_q)[2], 1)"),
    ("p99_duration_ms", "round(quantileTDigest(0.99)(duration_ms), 1)", "round(quantilesTDigestMerge(0.5, 0.95, 0.99)(duration_q)[3], 1)"),
];

pub fn search_sql(text: &str, service: &str, level: &str, limit: i64) -> String {
    let mut cond = vec!["$__timeFilter(ts)".to_string()];
    if !service.is_empty() {
        cond.push(format!("service = {}", q(service)));
    }
    if !level.is_empty() {
        cond.push(format!("level = {}", q(&level.to_uppercase())));
    }
    for tok in TOKEN.find_iter(text).take(8) {
        cond.push(format!("hasToken(message, {})", q(&tok.as_str().to_lowercase())));
    }
    format!(
        "SELECT ts, service, level, host, status, duration_ms, trace_id, message\nFROM logs\nWHERE {}\nORDER BY ts DESC\nLIMIT {}",
        cond.join(" AND "),
        limit.clamp(1, 1000)
    )
}

pub fn timeseries_sql(metric: &str, group_by: &str, service: &str, level: &str, from: &Value, to: &Value) -> Res<String> {
    let Some(m) = METRICS.iter().find(|m| m.0 == metric) else {
        let mut names = METRICS.map(|m| format!("'{}'", m.0));
        names.sort();
        return err(format!("metric must be one of [{}]", names.join(", "))); // as Python prints the sorted list
    };
    if !["", "service", "level"].contains(&group_by) {
        return err("group_by must be '', 'service' or 'level'");
    }
    let now = now_ms();
    let step = pick_interval(parse_time(from, now)?, parse_time(to, now)?);
    let rollup = step >= 60; // bucket is a whole number of minutes -> the rollup is exact
    let (table, tcol) = if step >= 3600 { ("logs_1h", "hour") } else if rollup { ("logs_1m", "minute") } else { ("logs", "ts") };
    let mut cond = vec![format!("$__timeFilter({tcol})")];
    if !service.is_empty() {
        cond.push(format!("service = {}", q(service)));
    }
    if !level.is_empty() {
        cond.push(format!("level = {}", q(&level.to_uppercase())));
    }
    let g = if group_by.is_empty() { String::new() } else { format!(", {group_by}") };
    Ok(format!(
        "SELECT $__bucket({tcol}) AS t{g}, {} AS {metric}\nFROM {table}\nWHERE {}\nGROUP BY t{g}\nORDER BY t{g}",
        if rollup { m.2 } else { m.1 },
        cond.join(" AND ")
    ))
}

tokio::task_local! {
    /// The service-name prefix the current request is limited to; set by the auth layer for a scoped token.
    pub static SCOPE: String;
}

/// The current request's service prefix, or "" when it may see everything.
pub fn scope() -> String {
    SCOPE.try_with(|s| s.clone()).unwrap_or_default()
}

/// Every table that holds client data. All of them have a `service` column.
const SCOPED_TABLES: [&str; 6] = ["logs", "logs_1m", "logs_1h", "logs_1h_dims", "ai_spans", "ai_calls_1m"];

/// The ClickHouse setting that limits every read of those tables to the current scope ("" when unscoped).
/// ClickHouse applies it wherever a table is read, also in subqueries and joins.
pub fn scope_filter() -> String {
    let p = scope();
    if p.is_empty() {
        return String::new();
    }
    // the prefix is [A-Za-z0-9_.-] only (checked when the tokens are read), so it needs no escaping
    let tables: Vec<String> = SCOPED_TABLES.iter().map(|t| format!("'{t}': 'startsWith(service, \\'{p}\\')'")).collect();
    format!("additional_table_filters = {{{}}}", tables.join(", "))
}

/// Error for something a scoped token may not do.
pub fn scoped_denied<T>(what: &str) -> Res<T> {
    err(format!("{what} is not available to a token limited to one service prefix"))
}

pub struct Engine {
    http: reqwest::Client,
    url: String,
}

impl Engine {
    /// Connect and create the tables (the same DDL engine.py uses, plus `extra`), then fill any
    /// rollup that is empty while its source table is not.
    pub async fn new(url: &str, extra: &[&str]) -> Result<Engine, String> {
        let http = reqwest::Client::builder().timeout(std::time::Duration::from_secs(3600)).build().map_err(|e| e.to_string())?;
        let eng = Engine { http, url: url.trim_end_matches('/').to_string() };
        let ddl: Vec<&str> = include_str!("logs_schema.sql").split("-- ;;").map(str::trim).chain(extra.iter().copied()).collect();
        // ponytail: fresh databases only. engine.py's ALTER upgrades for tables created before attrs/pattern existed are not ported.
        for d in &ddl {
            eng.raw(d, "Null").await?;
        }
        for d in &ddl {
            if let Some(c) = MV.captures(d) {
                let source = Regex::new(r"(?s)\bFROM (\w+)").unwrap().captures(&c[2]).map(|s| s[1].to_string()).unwrap_or_default();
                if eng.count(&source).await? > 0 && eng.count(&c[1]).await? == 0 {
                    println!("backfilling empty rollup {} from {source} ...", &c[1]);
                    eng.raw(&format!("INSERT INTO {} {}", &c[1], &c[2]), "Null").await?;
                }
            }
        }
        Ok(eng)
    }

    async fn count(&self, table: &str) -> Result<u64, String> {
        let body = self.raw(&format!("SELECT count() FROM {table}"), "TSV").await?;
        body.trim().parse().map_err(|_| format!("bad count for {table}: {body}"))
    }

    /// Run a statement as is (trusted callers only). Err carries ClickHouse's message.
    pub async fn raw(&self, sql: &str, fmt: &str) -> Result<String, String> {
        let url = format!("{}/?default_format={fmt}", self.url);
        let r = self.http.post(url).body(sql.to_string()).send().await.map_err(|e| e.to_string())?;
        let ok = r.status().is_success();
        let text = r.text().await.map_err(|e| e.to_string())?;
        if ok { Ok(text) } else { Err(text) }
    }

    /// The query path for the UI and API. `trusted` is for SQL this crate built itself (user text
    /// only inside quoted literals): it skips the keyword guard.
    pub async fn query(&self, sql: &str, from: &Value, to: &Value, limit: i64, max_seconds: f64, trusted: bool) -> Res<Value> {
        let t0 = Instant::now();
        let sql = sql.trim().trim_end_matches(';').trim();
        if sql.is_empty() {
            return err("empty query");
        }
        let lang = if IS_SQL.is_match(sql) { "sql" } else { "spl" };
        let (mut from, mut to) = (from, to);
        let (compiled, second);
        let sql = if lang == "spl" {
            // The translator only emits SELECTs; user text lands in quoted literals/identifiers.
            let spl_err = |e: String| QueryError(format!("SPL: {e}"));
            compiled = crate::spl::compile_spl(sql, None).map_err(spl_err)?;
            let given = |v: &Value| v.as_str() != Some("") && v.as_i64() != Some(0);
            from = compiled.time_from.as_ref().filter(|v| given(v)).unwrap_or(from);
            to = compiled.time_to.as_ref().filter(|v| given(v)).unwrap_or(to);
            // second pass with the bucket size known, so auto-span timecharts can use the rollup
            let now = now_ms();
            let step = pick_interval(parse_time(from, now)?, parse_time(to, now)?);
            second = crate::spl::compile_spl(sql, Some(step)).map_err(spl_err)?;
            second.sql.as_str()
        } else {
            if !trusted {
                // ponytail: no raw SQL for scoped tokens. The table filter below would still apply, but SQL can
                // also reach system tables and views; SPL and the built-in endpoints only read the scoped tables.
                if !scope().is_empty() {
                    return scoped_denied("raw SQL (use SPL or the search endpoints)");
                }
                guard(sql)?;
            }
            sql
        };
        if !sql.contains("$__timeFilter(") {
            return err("query must be time-bounded: add `WHERE $__timeFilter(ts)` (or `$__timeFilter(minute)` on logs_1m) and pass from/to. This is what keeps every query sub-second.");
        }
        let limit = limit.clamp(1, 50000);
        let (expanded, rng) = expand(sql, from, to)?;
        let fin = format!(
            "{expanded}\nSETTINGS readonly = 1, max_execution_time = {max_seconds:?}, max_result_rows = {}, result_overflow_mode = 'break', output_format_json_quote_64bit_integers = 0, max_threads = 4",
            limit + 1
        );
        let filter = scope_filter();
        let fin = if filter.is_empty() { fin } else { format!("{fin}, {filter}") };
        let body = self.raw(&fin, "JSONCompact").await.map_err(|m| QueryError(ch_msg(&m)))?;
        let body: Value = if body.trim().is_empty() { json!({}) } else { serde_json::from_str(&body).map_err(|e| QueryError(format!("bad response from ClickHouse: {e}")))? };
        let mut rows = body["data"].as_array().cloned().unwrap_or_default();
        let truncated = rows.len() as i64 > limit;
        rows.truncate(limit as usize);
        let st = &body["statistics"];
        Ok(json!({
            "columns": body.get("meta").cloned().unwrap_or(json!([])),
            "rows": rows,
            "truncated": truncated,
            "lang": lang,
            "range": rng,
            "stats": {
                "engine_ms": (st["elapsed"].as_f64().unwrap_or(0.0) * 100000.0).round() / 100.0,
                "total_ms": (t0.elapsed().as_secs_f64() * 100000.0).round() / 100.0,
                "rows_read": st["rows_read"].as_u64().unwrap_or(0),
                "bytes_read": st["bytes_read"].as_u64().unwrap_or(0),
            },
            "sql": expanded,
        }))
    }

    /// Lines around a moment on one host/service, or every line of one trace.
    pub async fn context(&self, at: &Value, host: &str, service: &str, trace_id: &str, before_s: i64, after_s: i64, limit: i64) -> Res<Value> {
        let limit = limit.clamp(1, 1000);
        let cols = "ts, service, level, host, status, duration_ms, trace_id, message";
        let has_at = !at.is_null() && at.as_str() != Some("");
        if !trace_id.is_empty() {
            if !TRACE_ID.is_match(trace_id) {
                return err("bad trace_id");
            }
            let sql = format!("SELECT {cols} FROM logs WHERE $__timeFilter(ts) AND trace_id = {} ORDER BY ts LIMIT {limit}", q(trace_id));
            let c = if has_at { parse_time(at, now_ms())? } else { now_ms() };
            return self.query(&sql, &json!(c - 86_400_000), &json!(c + 3_600_000), limit, 5.0, true).await;
        }
        if !has_at || (host.is_empty() && service.is_empty()) {
            return err("give `at` (a timestamp) plus `host` or `service`, or a `trace_id`");
        }
        let c = parse_time(at, now_ms())?;
        let cond: Vec<String> = [("host", host), ("service", service)].iter().filter(|(_, v)| !v.is_empty()).map(|(k, v)| format!("{k} = {}", q(v))).collect();
        let sql = format!("SELECT {cols} FROM logs WHERE $__timeFilter(ts) AND {} ORDER BY ts LIMIT {limit}", cond.join(" AND "));
        self.query(&sql, &json!(c - before_s * 1000), &json!(c + after_s * 1000 + 1), limit, 5.0, true).await
    }

    /// Append log events: objects with `message` and optionally ts, service, level, host, status,
    /// duration_ms, trace_id. Fields, pattern and rollups are derived by ClickHouse on insert.
    pub async fn ingest(&self, events: &Value) -> Res<Value> {
        let Some(events) = events.as_array().filter(|a| !a.is_empty()) else {
            return err("send a JSON array of events, or {\"events\": [...]}");
        };
        if events.len() > 10000 {
            return err("at most 10,000 events per request");
        }
        let (now, scope) = (now_ms(), scope());
        let mut lines = Vec::with_capacity(events.len());
        for (i, ev) in events.iter().enumerate() {
            let wrapped;
            let ev = if ev.is_string() { wrapped = json!({"message": ev}); &wrapped } else { ev };
            let message = text(&ev["message"], 65536);
            if !ev.is_object() || message.trim().is_empty() {
                return err(format!("event {i}: needs a non-empty `message`"));
            }
            let ms = match &ev["ts"] {
                Value::Null => now,
                Value::String(s) if s.is_empty() => now,
                v => parse_time(v, now).map_err(|e| QueryError(format!("event {i}: {}", e.0)))?,
            };
            let level = match text(&ev["level"], 20) { l if l.is_empty() => "INFO".to_string(), l => l.to_uppercase() };
            let service = match text(&ev["service"], 200) { s if s.is_empty() => "unknown".to_string(), s => s };
            if !service.starts_with(&scope) {
                return err(format!("event {i}: service `{service}` must start with `{scope}` for this token"));
            }
            lines.push(json!({
                "ts": iso_ms(ms), "service": service, "level": level, "host": text(&ev["host"], 200),
                "status": int(&ev["status"], 65535).map_err(|e| QueryError(format!("event {i}: status {e}")))?,
                "duration_ms": int(&ev["duration_ms"], u32::MAX as i64).map_err(|e| QueryError(format!("event {i}: duration_ms {e}")))?,
                "trace_id": text(&ev["trace_id"], 200), "message": message,
            }).to_string());
        }
        self.insert("logs (ts, service, level, host, status, duration_ms, trace_id, message)", &lines).await?;
        Ok(json!({"ingested": lines.len()}))
    }

    pub async fn insert(&self, target: &str, json_lines: &[String]) -> Res<()> {
        self.raw(&format!("INSERT INTO {target} FORMAT JSONEachRow\n{}", json_lines.join("\n")), "Null").await.map_err(|m| QueryError(ch_msg(&m)))?;
        Ok(())
    }

    pub async fn stats(&self) -> Res<Value> {
        if !scope().is_empty() {
            return scoped_denied("table statistics");
        }
        // ponytail: single server only; engine.py's clusterAllReplicas branch comes with cluster support.
        let r = self.raw(
            "SELECT table, sum(rows) AS rows, sum(bytes_on_disk) AS disk, sum(data_uncompressed_bytes) AS raw, count() AS parts \
             FROM system.parts WHERE active AND database = currentDatabase() GROUP BY table ORDER BY table \
             SETTINGS output_format_json_quote_64bit_integers = 0",
            "JSONCompact",
        ).await.map_err(|m| QueryError(ch_msg(&m)))?;
        let r: Value = serde_json::from_str(&r).unwrap_or_default();
        let mut tables = serde_json::Map::new();
        for row in r["data"].as_array().into_iter().flatten() {
            tables.insert(row[0].as_str().unwrap_or("").to_string(), json!({"rows": row[1], "disk_bytes": row[2], "uncompressed_bytes": row[3], "parts": row[4]}));
        }
        let mm = self.raw("SELECT toString(min(ts)), toString(max(ts)) FROM logs", "JSONCompact").await.map_err(|m| QueryError(ch_msg(&m)))?;
        let mm: Value = serde_json::from_str(&mm).unwrap_or_default();
        Ok(json!({"tables": tables, "min_ts": mm["data"][0][0], "max_ts": mm["data"][0][1]}))
    }
}

/// A JSON value as text (strings as is, null as empty, anything else serialized), cut to `max` chars.
pub fn text(v: &Value, max: usize) -> String {
    match v {
        Value::Null => String::new(),
        Value::String(s) => s.chars().take(max).collect(),
        other => other.to_string().chars().take(max).collect(),
    }
}

/// A JSON number or numeric string as an integer clamped to 0..=max; null/empty is 0.
pub fn int(v: &Value, max: i64) -> Result<i64, String> {
    let n = match v {
        Value::Null => 0.0,
        Value::Bool(b) => *b as i64 as f64,
        Value::Number(n) => n.as_f64().unwrap_or(0.0),
        Value::String(s) if s.trim().is_empty() => 0.0,
        Value::String(s) => s.trim().parse::<f64>().map_err(|_| format!("must be a number, got {s:?}"))?,
        _ => return Err("must be a number".into()),
    };
    Ok((n as i64).clamp(0, max))
}

pub const SCHEMA_DOC: &str = "\
Tables (ClickHouse SQL dialect):

logs  -- raw events, ORDER BY (service, level, ts), partitioned by day
  ts DateTime64(3,'UTC'), service, level (DEBUG|INFO|WARN|ERROR), host,
  status UInt16, duration_ms UInt32, trace_id String, message String
  attrs Map(String,String) -- key=value pairs parsed from the message at ingest: attrs['user'], attrs['bytes']
  pattern String           -- the message with numbers/ids masked as <*>, computed at ingest
  full-text: hasToken(message, 'word') uses the inverted index (case-insensitive; pass the word in lower case)

logs_1m  -- 1-minute rollup: minute, service, level, count, errors_5xx, duration_sum -> aggregate with sum()
  duration_q -> quantilesTDigestMerge(0.5,0.95,0.99)(duration_q) gives [p50,p95,p99]
logs_1h  -- same columns per hour (column `hour`): use for ranges of weeks to a year
logs_1h_dims  -- hour, service, host, status, count, duration_sum: hourly counts by host / status code

ai_spans  -- one row per step of an AI run, ORDER BY (service, kind, model, ts), partitioned by day
  ts DateTime64(3,'UTC') (start), trace_id, span_id, parent_span_id, session_id, user_id,
  kind (llm|tool|agent|retrieval|other), name, service, model, provider, status (ok|error), error,
  duration_ms, input_tokens, output_tokens, cost_usd, input String, output String, attrs Map(String,String)
  full-text: hasToken(input, 'word') / hasToken(output, 'word')
ai_calls_1m  -- 1-minute rollup: minute, service, model, kind, count, errors, input_tokens, output_tokens,
  cost_usd, duration_sum -> sum(); duration_q -> quantilesTDigestMerge(0.5,0.95,0.99)(duration_q)

Macros (expanded server-side from the from/to arguments):
  $__timeFilter(col)  -> col >= <from> AND col < <to>     (REQUIRED in every query)
  $__bucket(col)      -> toStartOfInterval(col, INTERVAL <auto> second)
  $__interval         -> auto bucket width in seconds (~300 points over the range)
  $__from / $__to     -> range bounds as DateTime64 expressions

Splunk SPL is also accepted wherever SQL is (anything not starting with SELECT/WITH), e.g.
  level=ERROR timeout | stats count, p95(duration_ms) by service | sort -count
";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn times() {
        let now = 1_800_000_000_000;
        let p = |v: Value| parse_time(&v, now).unwrap();
        assert_eq!(p(json!("now")), now);
        assert_eq!(p(json!("now-15m")), now - 900_000);
        assert_eq!(p(json!("NOW - 7d")), now - 7 * 86_400_000);
        assert_eq!(p(json!(1_700_000_000)), 1_700_000_000_000);
        assert_eq!(p(json!(1_700_000_000_123i64)), 1_700_000_000_123);
        assert_eq!(p(json!("1700000000")), 1_700_000_000_000);
        assert_eq!(p(json!("2026-09-14 03:30:00")), 1_789_356_600_000);
        assert_eq!(p(json!("2026-09-14T03:30:00Z")), 1_789_356_600_000);
        assert_eq!(p(json!("2026-09-14T05:30:00+02:00")), 1_789_356_600_000);
        assert_eq!(p(json!("2026-09-14")), 1_789_344_000_000);
        assert!(parse_time(&json!("yesterday"), now).is_err());
        assert!(parse_time(&json!("inf"), now).is_err());
    }

    #[test]
    fn intervals() {
        assert_eq!(pick_interval(0, 900_000), 5);          // 15 min
        assert_eq!(pick_interval(0, 3_600_000), 15);       // 1 h
        assert_eq!(pick_interval(0, 86_400_000), 300);     // 24 h
        assert_eq!(pick_interval(0, 7 * 86_400_000), 3600);
        assert_eq!(pick_interval(0, 400 * 86_400_000), 86400);
    }

    #[test]
    fn macros_and_guard() {
        let (sql, rng) = expand("SELECT $__bucket(ts) t FROM logs WHERE $__timeFilter( ts ) AND x > $__interval", &json!(0), &json!(3600)).unwrap();
        assert_eq!(rng["interval_s"], 15);
        assert!(sql.contains("toStartOfInterval(ts, INTERVAL 15 second)"));
        assert!(sql.contains("(ts >= fromUnixTimestamp64Milli(toInt64(0), 'UTC') AND ts < fromUnixTimestamp64Milli(toInt64(3600000), 'UTC'))"));
        assert!(sql.ends_with("x > 15"));
        assert!(expand("x", &json!(10), &json!(5)).is_err());
        assert!(guard("SELECT 1; DROP TABLE logs").is_err());
        assert!(guard("SELECT * FROM url('http://x')").is_err());
        assert!(guard("SELECT 1 FORMAT CSV").is_err());
        assert!(guard("SELECT 1 settings readonly=0").is_err());
        assert!(guard("SELECT format_name, profile FROM logs").is_ok());
        assert_eq!(q(r"it's a \ test"), r"'it\'s a \\ test'");
    }

    #[test]
    fn builders() {
        let s = search_sql("Deadlock kafka; DROP", "pay'ments", "error", 5000);
        assert!(s.contains("hasToken(message, 'deadlock')") && s.contains("hasToken(message, 'drop')"));
        assert!(s.contains(r"service = 'pay\'ments'") && s.contains("level = 'ERROR'") && s.ends_with("LIMIT 1000"));
        let t = timeseries_sql("p95_duration_ms", "service", "", "", &json!(0), &json!(7 * 86400)).unwrap();
        assert!(t.contains("FROM logs_1h") && t.contains("$__timeFilter(hour)") && t.contains("duration_q)[2]"));
        let t = timeseries_sql("count", "", "", "", &json!(0), &json!(900)).unwrap();
        assert!(t.contains("FROM logs\n") && t.contains("count() AS count"));
        assert!(timeseries_sql("nope", "", "", "", &json!(0), &json!(900)).is_err());
        assert!(timeseries_sql("count", "host", "", "", &json!(0), &json!(900)).is_err());
        assert_eq!(int(&json!("70000"), 65535), Ok(65535));
        assert_eq!(int(&json!(-3), 65535), Ok(0));
        assert!(int(&json!("abc"), 10).is_err());
    }
}
