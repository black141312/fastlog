//! AI observability: full agent traces. One row per step of a run (an LLM call, a tool call, an
//! agent step, a retrieval), linked by trace_id / span_id / parent_span_id, with prompts and
//! responses stored and full-text indexed, and a per-minute rollup for cost, tokens and latency.
use crate::engine::{err, int, iso_ms, now_ms, parse_time, q, text, Engine, QueryError, Res};
use serde_json::{json, Value};
use std::collections::HashMap;

pub const SCHEMA: [&str; 3] = [
    "CREATE TABLE IF NOT EXISTS ai_spans (
        ts             DateTime64(3, 'UTC') CODEC(Delta(8), ZSTD(1)),
        trace_id       String CODEC(ZSTD(1)),
        span_id        String CODEC(ZSTD(1)),
        parent_span_id String CODEC(ZSTD(1)),
        session_id     String CODEC(ZSTD(1)),
        user_id        String CODEC(ZSTD(1)),
        kind           LowCardinality(String),
        name           LowCardinality(String),
        service        LowCardinality(String),
        model          LowCardinality(String),
        provider       LowCardinality(String),
        status         LowCardinality(String),
        error          String CODEC(ZSTD(3)),
        duration_ms    UInt32 CODEC(T64, ZSTD(1)),
        input_tokens   UInt32 CODEC(T64, ZSTD(1)),
        output_tokens  UInt32 CODEC(T64, ZSTD(1)),
        cost_usd       Float64 CODEC(ZSTD(1)),
        input          String CODEC(ZSTD(3)),
        output         String CODEC(ZSTD(3)),
        attrs          Map(LowCardinality(String), String),
        INDEX idx_input input TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(input)),
        INDEX idx_output output TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(output)),
        INDEX idx_trace trace_id TYPE bloom_filter(0.01) GRANULARITY 1,
        INDEX idx_session session_id TYPE bloom_filter(0.01) GRANULARITY 1
    )
    ENGINE = MergeTree
    PARTITION BY toDate(ts)
    ORDER BY (service, kind, model, ts)",
    "CREATE TABLE IF NOT EXISTS ai_calls_1m (
        minute        DateTime('UTC'),
        service       LowCardinality(String),
        model         LowCardinality(String),
        kind          LowCardinality(String),
        count         SimpleAggregateFunction(sum, UInt64),
        errors        SimpleAggregateFunction(sum, UInt64),
        input_tokens  SimpleAggregateFunction(sum, UInt64),
        output_tokens SimpleAggregateFunction(sum, UInt64),
        cost_usd      SimpleAggregateFunction(sum, Float64),
        duration_sum  SimpleAggregateFunction(sum, UInt64),
        duration_q    AggregateFunction(quantilesTDigest(0.5, 0.95, 0.99), UInt32)
    )
    ENGINE = AggregatingMergeTree
    PARTITION BY toYYYYMM(minute)
    ORDER BY (service, model, kind, minute)",
    "CREATE MATERIALIZED VIEW IF NOT EXISTS ai_calls_1m_mv TO ai_calls_1m AS
    SELECT
        toStartOfMinute(ts) AS minute, service, model, kind,
        count() AS count,
        countIf(status = 'error') AS errors,
        sum(input_tokens) AS input_tokens,
        sum(output_tokens) AS output_tokens,
        sum(cost_usd) AS cost_usd,
        sum(duration_ms) AS duration_sum,
        quantilesTDigestState(0.5, 0.95, 0.99)(duration_ms) AS duration_q
    FROM ai_spans GROUP BY minute, service, model, kind",
];

const KINDS: [&str; 5] = ["llm", "tool", "agent", "retrieval", "other"];
const COLS: &str = "ts, trace_id, span_id, parent_span_id, session_id, user_id, kind, name, service, model, provider, status, error, duration_ms, input_tokens, output_tokens, cost_usd, input, output, attrs";

fn ch(e: QueryError, i: usize) -> QueryError {
    QueryError(format!("span {i}: {}", e.0))
}

/// Append spans. Each needs trace_id and span_id; everything else is optional:
/// ts (start; default now), parent_span_id, session_id, user_id, kind (llm|tool|agent|retrieval|other),
/// name, service, model, provider, status (ok|error), error, duration_ms, input_tokens, output_tokens,
/// cost_usd, input, output (text or any JSON, e.g. a messages array), attrs (object).
pub async fn ingest(eng: &Engine, spans: &Value) -> Res<Value> {
    let Some(spans) = spans.as_array().filter(|a| !a.is_empty()) else {
        return err("send a JSON array of spans, or {\"spans\": [...]}");
    };
    if spans.len() > 10000 {
        return err("at most 10,000 spans per request");
    }
    let now = now_ms();
    let mut lines = Vec::with_capacity(spans.len());
    for (i, s) in spans.iter().enumerate() {
        let (trace_id, span_id) = (text(&s["trace_id"], 200), text(&s["span_id"], 200));
        if !s.is_object() || trace_id.is_empty() || span_id.is_empty() {
            return err(format!("span {i}: needs `trace_id` and `span_id`"));
        }
        let ms = match &s["ts"] {
            Value::Null => now,
            Value::String(t) if t.is_empty() => now,
            v => parse_time(v, now).map_err(|e| ch(e, i))?,
        };
        let kind = match text(&s["kind"], 20).to_lowercase() { k if k.is_empty() => "other".to_string(), k => k };
        if !KINDS.contains(&kind.as_str()) {
            return err(format!("span {i}: kind must be one of {KINDS:?}"));
        }
        let error = text(&s["error"], 65536);
        let status = match text(&s["status"], 20).to_lowercase() {
            st if st.is_empty() => if error.is_empty() { "ok" } else { "error" }.to_string(),
            st if st == "ok" || st == "error" => st,
            _ => return err(format!("span {i}: status must be ok or error")),
        };
        let num = |k: &str| int(&s[k], u32::MAX as i64).map_err(|e| QueryError(format!("span {i}: {k} {e}")));
        let cost = match &s["cost_usd"] {
            Value::Null => 0.0,
            v => v.as_f64().filter(|c| c.is_finite() && *c >= 0.0).ok_or_else(|| QueryError(format!("span {i}: cost_usd must be a number >= 0")))?,
        };
        let attrs: serde_json::Map<String, Value> = match &s["attrs"] {
            Value::Null => Default::default(),
            Value::Object(m) => m.iter().take(100).map(|(k, v)| (k.chars().take(200).collect(), json!(text(v, 4096)))).collect(),
            _ => return err(format!("span {i}: attrs must be an object")),
        };
        let service = match text(&s["service"], 200) { v if v.is_empty() => "unknown".to_string(), v => v };
        let scope = crate::engine::scope();
        if !service.starts_with(&scope) {
            return err(format!("span {i}: service `{service}` must start with `{scope}` for this token"));
        }
        lines.push(json!({
            "ts": iso_ms(ms), "trace_id": trace_id, "span_id": span_id, "parent_span_id": text(&s["parent_span_id"], 200),
            "session_id": text(&s["session_id"], 200), "user_id": text(&s["user_id"], 200),
            "kind": kind, "name": text(&s["name"], 200), "service": service,
            "model": text(&s["model"], 200), "provider": text(&s["provider"], 200), "status": status, "error": error,
            "duration_ms": num("duration_ms")?, "input_tokens": num("input_tokens")?, "output_tokens": num("output_tokens")?,
            "cost_usd": cost,
            // ponytail: prompts and responses are cut at 1M chars each; raise if real traces need more.
            "input": text(&s["input"], 1_000_000), "output": text(&s["output"], 1_000_000), "attrs": attrs,
        }).to_string());
    }
    eng.insert(&format!("ai_spans ({COLS})"), &lines).await?;
    Ok(json!({"ingested": lines.len()}))
}

/// Depth of every span in its tree (roots and orphans are 0). Cycles are cut at 64 levels.
pub fn depths(ids: &[(String, String)]) -> Vec<u32> {
    let parent: HashMap<&str, &str> = ids.iter().map(|(id, p)| (id.as_str(), p.as_str())).collect();
    ids.iter()
        .map(|(id, _)| {
            let (mut d, mut cur) = (0, id.as_str());
            while let Some(p) = parent.get(cur).filter(|p| !p.is_empty() && parent.contains_key(**p)) {
                d += 1;
                cur = p;
                if d >= 64 {
                    break;
                }
            }
            d
        })
        .collect()
}

/// Every span of one run, oldest first, with its depth in the call tree and totals for the run.
/// Looks from 24 h before `at` to 1 h after it (`at` defaults to now).
pub async fn trace(eng: &Engine, trace_id: &str, at: &Value) -> Res<Value> {
    if trace_id.is_empty() || trace_id.len() > 200 {
        return err("give a `trace_id`");
    }
    let c = if at.is_null() || at.as_str() == Some("") { now_ms() } else { parse_time(at, now_ms())? };
    let sql = format!("SELECT {COLS} FROM ai_spans WHERE $__timeFilter(ts) AND trace_id = {} ORDER BY ts, span_id LIMIT 5000", q(trace_id));
    let r = eng.query(&sql, &json!(c - 86_400_000), &json!(c + 3_600_000), 5000, 5.0, true).await?;
    let names: Vec<&str> = COLS.split(", ").collect();
    let rows = r["rows"].as_array().cloned().unwrap_or_default();
    let ids: Vec<(String, String)> = rows.iter().map(|x| (text(&x[2], 200), text(&x[3], 200))).collect();
    let (mut tin, mut tout, mut cost, mut errors, mut llm, mut tools) = (0u64, 0u64, 0.0, 0u64, 0u64, 0u64);
    let (mut start, mut end) = (i64::MAX, i64::MIN);
    let spans: Vec<Value> = rows.iter().zip(depths(&ids)).map(|(row, depth)| {
        let mut o: serde_json::Map<String, Value> = names.iter().zip(row.as_array().into_iter().flatten()).map(|(k, v)| (k.to_string(), v.clone())).collect();
        o.insert("depth".into(), json!(depth));
        tin += o["input_tokens"].as_u64().unwrap_or(0);
        tout += o["output_tokens"].as_u64().unwrap_or(0);
        cost += o["cost_usd"].as_f64().unwrap_or(0.0);
        errors += (o["status"] == "error") as u64;
        llm += (o["kind"] == "llm") as u64;
        tools += (o["kind"] == "tool") as u64;
        if let Ok(ms) = parse_time(&o["ts"], 0) {
            start = start.min(ms);
            end = end.max(ms + o["duration_ms"].as_i64().unwrap_or(0));
        }
        Value::Object(o)
    }).collect();
    Ok(json!({
        "trace_id": trace_id,
        "totals": {"spans": spans.len(), "llm_calls": llm, "tool_calls": tools, "errors": errors, "input_tokens": tin, "output_tokens": tout,
                   "cost_usd": (cost * 1e6_f64).round() / 1e6, "wall_ms": if spans.is_empty() { 0 } else { end - start }},
        "spans": spans, "truncated": r["truncated"], "stats": r["stats"],
    }))
}

/// Calls, errors, tokens, cost and latency over time from the per-minute rollup.
/// group_by: '' | model | service | kind. Optional exact filters: kind, model, service.
pub async fn usage(eng: &Engine, b: &Value, from: &Value, to: &Value) -> Res<Value> {
    let group_by = b["group_by"].as_str().unwrap_or("");
    if !["", "model", "service", "kind"].contains(&group_by) {
        return err("group_by must be '', 'model', 'service' or 'kind'");
    }
    let mut cond = vec!["$__timeFilter(minute)".to_string()];
    for k in ["kind", "model", "service"] {
        if let Some(v) = b[k].as_str().filter(|v| !v.is_empty()) {
            cond.push(format!("{k} = {}", q(v)));
        }
    }
    let g = if group_by.is_empty() { String::new() } else { format!(", {group_by}") };
    let sql = format!(
        "SELECT $__bucket(minute) AS t{g}, sum(count) AS calls, sum(errors) AS errors, sum(input_tokens) AS input_tokens, \
         sum(output_tokens) AS output_tokens, round(sum(cost_usd), 6) AS cost_usd, round(sum(duration_sum) / sum(count), 1) AS avg_ms, \
         round(quantilesTDigestMerge(0.5, 0.95, 0.99)(duration_q)[2], 1) AS p95_ms\nFROM ai_calls_1m\nWHERE {}\nGROUP BY t{g}\nORDER BY t{g}",
        cond.join(" AND ")
    );
    eng.query(&sql, from, to, 5000, 5.0, true).await
}

/// Newest spans whose prompt or response contains every word of `q` (whole words, case-insensitive).
/// Optional exact filters: kind, model, service, status, session_id, user_id.
pub async fn search(eng: &Engine, b: &Value, from: &Value, to: &Value) -> Res<Value> {
    let mut cond = vec!["$__timeFilter(ts)".to_string()];
    for k in ["kind", "model", "service", "status", "session_id", "user_id"] {
        if let Some(v) = b[k].as_str().filter(|v| !v.is_empty()) {
            cond.push(format!("{k} = {}", q(v)));
        }
    }
    let words = b["q"].as_str().unwrap_or("");
    for tok in words.split(|c: char| !c.is_ascii_alphanumeric()).filter(|t| !t.is_empty()).take(8) {
        let t = q(&tok.to_lowercase());
        cond.push(format!("(hasToken(input, {t}) OR hasToken(output, {t}))"));
    }
    let limit = b["limit"].as_i64().unwrap_or(50).clamp(1, 1000);
    let sql = format!("SELECT {COLS} FROM ai_spans\nWHERE {}\nORDER BY ts DESC\nLIMIT {limit}", cond.join(" AND "));
    eng.query(&sql, from, to, limit, 5.0, true).await
}

#[cfg(test)]
mod tests {
    use super::depths;

    #[test]
    fn tree_depth() {
        let s = |a: &str, b: &str| (a.to_string(), b.to_string());
        // agent -> llm, agent -> tool -> llm; an orphan whose parent is missing; a two-span cycle
        let ids = [s("a", ""), s("l1", "a"), s("t", "a"), s("l2", "t"), s("orphan", "gone"), s("x", "y"), s("y", "x")];
        let d = depths(&ids);
        assert_eq!(&d[..5], &[0, 1, 1, 2, 0]);
        assert_eq!(d[5], 64);
    }
}
