//! MCP server at POST /mcp (streamable HTTP, stateless, plain JSON answers), as in server.py:
//! the same 16 tools with the same arguments, plus three for AI traces.
//!
//! ponytail: JSON-RPC written by hand (initialize, ping, tools/list, tools/call) instead of an MCP
//! crate; it is four methods. No server-sent events, sessions, resources or prompts - the Python
//! server does not use them either. Add a crate if any of those is needed.
use crate::engine::{self, Res};
use crate::meta::py_scalar;
use crate::{ai, nl, App, Who};
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json};
use serde_json::{json, Map, Value};
use std::sync::Arc;

const INSTRUCTIONS: &str = "Sub-second log analytics over ClickHouse. Every query needs a time range (from/to, e.g. \
'now-15m'..'now'). For debugging start with `diagnose` (what is failing, since when, top error \
patterns), then `find_errors` / `log_patterns` (auto-grouped message templates) and `log_context` \
(lines around a failure). `list_alerts` shows what is firing right now. Use `timeseries` and `search_logs` for charts and lookups, `splunk_search` for Splunk SPL \
(search terms | stats | timechart | eval | rex ...) and `query_logs` for custom SQL \
(call `describe_schema` first). Each result includes chart_url: a link that opens the \
same query as a graph; `save_view` persists it. For AI agents and LLM calls use `ai_usage` (calls, tokens, cost, latency), \
`ai_search` (find runs by words in the prompt or response) and `ai_trace` (every step of one run).";

/// (name, arguments, description). An argument is `name:type=default` or `name:type!` (required);
/// types: s string, i integer, n number, b boolean.
const TOOLS: &[(&str, &str, &str)] = &[
    ("describe_schema", "", "Tables, columns, macros and charting conventions. Read before writing SQL for query_logs."),
    ("timeseries", "metric:s=count|group_by:s=|service:s=|level:s=|time_from:s=now-1h|time_to:s=now|max_rows:i=300",
     "Time-bucketed metric over a time range (auto bucket size, auto rollup table).\n\n\
      metric: count | errors | error_rate_pct | avg_duration_ms | p50_duration_ms | p95_duration_ms | p99_duration_ms\n\
      group_by: '' | 'service' | 'level'.  time_from/time_to: 'now-15m', 'now-7d', ISO-8601 or epoch."),
    ("search_logs", "text:s=|service:s=|level:s=|time_from:s=now-15m|time_to:s=now|limit:i=50",
     "Newest-first log lines in a time range. `text` words are ANDed whole-token matches served by the full-text index; service/level are exact filters."),
    ("diagnose", "time_from:s=now-1h|time_to:s=now|service:s=",
     "START HERE when asked \"what's wrong / why is X failing / any errors?\". One call returns: which services are erroring above their baseline \
      (previous equal-length period), when the spike started and ended, the top error message patterns in that window (auto-grouped, no regex needed) \
      with a sample line, host and trace id, plus latency vs baseline. Optionally limit to one service."),
    ("find_errors", "time_from:s=now-1h|time_to:s=now|service:s=|search:s=|limit:i=15",
     "All errors (level ERROR/FATAL or status>=500) in a time range, auto-grouped into message patterns (numbers and ids masked as <*>), with count, \
      first/last seen, a sample line, and change versus the previous period (\"new\" = never seen before it). `service` narrows to one service \
      (the equivalent of a Splunk index/sourcetype here); `search` adds plain search terms, e.g. `timeout` or `host=web-3`."),
    ("log_patterns", "search:s=|time_from:s=now-1h|time_to:s=now|by_service:b=true|limit:i=20",
     "Group ANY log lines matching `search` (search terms like `level=WARN retry` or `\"connection refused\"`; empty = everything) into message patterns \
      with counts and change vs the previous period. Use to see what kinds of messages exist without reading thousands of lines."),
    ("log_context", "at:s=|host:s=|service:s=|trace_id:s=|before_s:i=30|after_s:i=30|limit:i=200",
     "The lines AROUND a failure, oldest first: everything on `host` (and/or `service`) from before_s seconds before `at` to after_s seconds after it. \
      `at` is a timestamp such as the last_seen value from find_errors/diagnose. Or pass `trace_id` alone to get every line of one request/trace."),
    ("ask_logs", "question:s!|max_rows:i=100",
     "Answer a plain-English question about the logs, e.g. \"p95 latency by service over the last 6 hours\" or \"which hosts had the most 5xx errors yesterday\". \
      Translates it to a query, runs it, and returns the generated query (so it can be refined with splunk_search) together with the rows and a chart link."),
    ("list_alerts", "",
     "Alerts and their current state (ok / firing / error), what is firing (label -> value), the last value and when each was last checked. \
      Check this first when asked \"is anything alerting?\"."),
    ("create_alert", "name:s!|query:s!|op:s=>|threshold:n=0|time_from:s=now-5m|interval_s:i=60|webhook:s=",
     "Create or replace an alert: `query` (SPL or SQL returning a numeric column, e.g. `status>=500 | stats count by service`) is re-run every interval_s \
      seconds over the window time_from..now; it fires for each row whose last numeric column satisfies `op threshold` (op: > >= < <= == !=). \
      `webhook` (optional http URL) receives a JSON POST on every state change."),
    ("alert_history", "limit:i=50", "Recent alert state changes (firing / resolved / error), newest first."),
    ("splunk_search", "query:s!|time_from:s=now-1h|time_to:s=now|max_rows:i=100",
     "Run a Splunk SPL search, translated to ClickHouse SQL on the fly. Examples: `level=ERROR timeout | stats count by service`, \
      `status>=500 | timechart span=1m count by service`, `\"connection refused\" | rex \"to (?<dep>\\S+)\" | top dep`. earliest=/latest= inside the query \
      override time_from/time_to. See describe_schema for fields and the supported command list."),
    ("query_logs", "sql:s!|time_from:s=now-1h|time_to:s=now|max_rows:i=200",
     "Run read-only ClickHouse SQL. Must contain $__timeFilter(ts) (or $__timeFilter(minute) on logs_1m). $__bucket(col) gives an auto-sized time bucket. \
      Capped at 5s / 5000 rows."),
    ("save_view", "name:s!|sql:s!|chart:s=auto|time_from:s=now-1h|time_to:s=now",
     "Save (or overwrite) a named analytical view: SQL + time range + chart type (auto|line|bar|table)."),
    ("list_views", "", "All saved analytical views."),
    ("run_view", "name:s!|time_from:s=|time_to:s=|max_rows:i=200", "Run a saved view, optionally overriding its time range."),
    // ---- AI observability (not in server.py)
    ("ai_usage", "group_by:s=|kind:s=|model:s=|service:s=|time_from:s=now-1h|time_to:s=now|max_rows:i=300",
     "LLM and agent activity over time from the per-minute rollup: calls, errors, input/output tokens, cost in USD, average and p95 latency. \
      group_by: '' | 'model' | 'service' | 'kind'. Optional exact filters: kind (llm | tool | agent | retrieval), model, service. \
      Use for \"what did we spend\", \"which model is slow or failing\"."),
    ("ai_search", "q:s=|kind:s=|model:s=|service:s=|status:s=|session_id:s=|user_id:s=|time_from:s=now-1h|time_to:s=now|limit:i=20",
     "Newest AI spans (one LLM call, tool call, agent step or retrieval each) whose prompt or response contains every word of `q` (whole words, \
      case-insensitive). Optional exact filters: kind, model, service, status (ok | error), session_id, user_id. Long prompts and responses are cut; \
      take a trace_id from the result to ai_trace."),
    ("ai_trace", "trace_id:s!|at:s=",
     "Every step of one AI run, oldest first: spans with their depth in the call tree, model, tokens, cost, latency, status, prompt and response, \
      plus totals for the run. Looks from 24 h before `at` to 1 h after it (`at` defaults to now). Long prompts and responses are cut."),
];

fn params(spec: &str) -> Vec<(&str, char, Option<Value>)> {
    spec.split('|').filter(|p| !p.is_empty()).map(|p| {
        let (name, rest) = p.split_once(':').unwrap();
        let ty = rest.chars().next().unwrap();
        let default = rest[1..].strip_prefix('=').map(|d| match ty {
            'i' => json!(d.parse::<i64>().unwrap()),
            'n' => json!(d.parse::<f64>().unwrap()),
            'b' => json!(d == "true"),
            _ => json!(d),
        });
        (name, ty, default)
    }).collect()
}

fn schema(spec: &str) -> Value {
    let (mut props, mut required) = (Map::new(), Vec::new());
    for (name, ty, default) in params(spec) {
        let ty = match ty { 'i' => "integer", 'n' => "number", 'b' => "boolean", _ => "string" };
        match default {
            Some(d) => props.insert(name.into(), json!({"type": ty, "default": d})),
            None => {
                required.push(name);
                props.insert(name.into(), json!({"type": ty}))
            }
        };
    }
    json!({"type": "object", "properties": props, "required": required})
}

/// The arguments with defaults filled in, or what is wrong with them.
fn arguments(spec: &str, given: &Value) -> Result<Map<String, Value>, String> {
    let mut out = Map::new();
    for (name, ty, default) in params(spec) {
        let v = match (given.get(name).filter(|v| !v.is_null()), default) {
            (Some(v), _) => {
                let ok = match ty {
                    'i' => v.is_i64(),
                    'n' => v.is_number(),
                    'b' => v.is_boolean(),
                    _ => v.is_string(),
                };
                if !ok {
                    return Err(format!("argument `{name}` must be {}", match ty { 'i' => "an integer", 'n' => "a number", 'b' => "true or false", _ => "a string" }));
                }
                v.clone()
            }
            (None, Some(d)) => d,
            (None, None) => return Err(format!("argument `{name}` is required")),
        };
        out.insert(name.into(), v);
    }
    Ok(out)
}

/// URL-safe base64 with padding (Python's base64.urlsafe_b64encode).
fn b64(data: &[u8]) -> String {
    const A: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::new();
    for c in data.chunks(3) {
        let n = (c[0] as u32) << 16 | (*c.get(1).unwrap_or(&0) as u32) << 8 | *c.get(2).unwrap_or(&0) as u32;
        for k in 0..4 {
            out.push(if k <= c.len() { A[(n >> (18 - 6 * k) & 63) as usize] as char } else { '=' });
        }
    }
    out
}

/// A link that opens the same query as a graph in the web UI.
fn chart_url(base: &str, sql: &str, from: &Value, to: &Value, chart: &str) -> String {
    let state = format!("{{\"sql\": {}, \"from\": {}, \"to\": {}, \"chart\": {}}}", py_scalar(&json!(sql)), py_scalar(from), py_scalar(to), py_scalar(&json!(chart)));
    format!("{base}/#q={}", b64(state.as_bytes()))
}

/// Trim a result for an LLM context window; the chart link carries the full picture.
fn compact(res: &Value, max_rows: i64, url: Option<String>) -> Value {
    let rows = res["rows"].as_array().map(Vec::as_slice).unwrap_or_default();
    let keep = max_rows.clamp(0, rows.len() as i64) as usize;
    let mut out = json!({
        "columns": res["columns"].as_array().into_iter().flatten().map(|c| c["name"].clone()).collect::<Vec<_>>(),
        "rows": rows[..keep],
        "row_count": rows.len(),
        "rows_omitted": rows.len() - keep,
        "truncated_at_server_cap": res["truncated"], // true = more rows existed than the 5000-row cap; narrow the query
        "interval_s": res["range"]["interval_s"],
        "stats": res["stats"],
    });
    if let Some(u) = url {
        out["chart_url"] = json!(u);
    }
    out
}

/// Cut a prompt or response to a size a model can read; the HTTP API returns the full text.
fn clip(v: &mut Value) {
    const MAX: usize = 4000;
    if let Some(s) = v.as_str().filter(|s| s.len() > MAX) {
        let n = s.chars().count();
        if n > MAX {
            *v = json!(format!("{}... [{} more characters cut; full text: POST /api/ai/trace]", s.chars().take(MAX).collect::<String>(), n - MAX));
        }
    }
}

async fn call(a: &App, name: &str, p: &Map<String, Value>) -> Res<Value> {
    let s = |k: &str| p.get(k).and_then(Value::as_str).unwrap_or("");
    let i = |k: &str| p.get(k).and_then(Value::as_i64).unwrap_or(0);
    let v = |k: &str| p.get(k).cloned().unwrap_or(Value::Null);
    let (eng, from, to) = (&a.eng, v("time_from"), v("time_to"));
    let url = |sql: &str, from: &Value, to: &Value, chart: &str| Some(chart_url(&a.base, sql, from, to, chart));
    if !engine::scope().is_empty() && matches!(name, "list_alerts" | "create_alert" | "alert_history" | "save_view" | "list_views" | "run_view") {
        return engine::scoped_denied("saved views and alerts");
    }
    Ok(match name {
        "describe_schema" => json!(engine::SCHEMA_DOC),
        "timeseries" => {
            let sql = engine::timeseries_sql(s("metric"), s("group_by"), s("service"), s("level"), &from, &to)?;
            compact(&eng.query(&sql, &from, &to, 5000, 5.0, true).await?, i("max_rows"), url(&sql, &from, &to, "line"))
        }
        "search_logs" => {
            let sql = engine::search_sql(s("text"), s("service"), s("level"), i("limit"));
            compact(&eng.query(&sql, &from, &to, 5000, 5.0, true).await?, i("limit"), url(&sql, &from, &to, "table"))
        }
        "diagnose" => eng.diagnose(&from, &to, s("service")).await?,
        "find_errors" => eng.find_errors(&from, &to, s("service"), s("search"), i("limit")).await?,
        "log_patterns" => {
            crate::tools::terms("", s("search"))?; // plain search terms only
            json!({"patterns": eng.patterns(s("search"), &from, &to, p["by_service"] == true, i("limit")).await?})
        }
        "log_context" => {
            let r = eng.context(&v("at"), s("host"), s("service"), s("trace_id"), i("before_s"), i("after_s"), i("limit")).await?;
            let rows = r["rows"].as_array().map_or(0, Vec::len);
            json!({"columns": r["columns"].as_array().into_iter().flatten().map(|c| c["name"].clone()).collect::<Vec<_>>(),
                   "rows": r["rows"], "row_count": rows, "truncated": r["truncated"], "stats": r["stats"]})
        }
        "ask_logs" => {
            let t = nl::ask(eng, &a.http, s("question")).await?;
            let query = t["query"].as_str().unwrap_or("");
            let r = eng.query(query, &t["time_from"], &t["time_to"], 5000, 5.0, false).await?;
            let mut out = compact(&r, i("max_rows"), url(query, &t["time_from"], &t["time_to"], t["chart"].as_str().unwrap_or("auto")));
            for (k, from) in [("query", "query"), ("time_from", "time_from"), ("time_to", "time_to"), ("explanation", "explanation"), ("translated_by", "engine")] {
                out[k] = t[from].clone();
            }
            out
        }
        "list_alerts" => json!(a.meta.list_alerts()?),
        "create_alert" => a.meta.create_alert(eng, s("name"), s("query"), s("op"), p["threshold"].as_f64().unwrap_or(0.0), &from, i("interval_s"), s("webhook")).await?,
        "alert_history" => json!(a.meta.events(i("limit"))?),
        "splunk_search" | "query_logs" => {
            let sql = s(if name == "query_logs" { "sql" } else { "query" });
            compact(&eng.query(sql, &from, &to, 5000, 5.0, false).await?, i("max_rows"), url(sql, &from, &to, "auto"))
        }
        "save_view" => {
            let mut view = a.meta.save_view(eng, s("name"), s("sql"), s("chart"), &from, &to).await?;
            view["chart_url"] = json!(format!("{}/?view={}", a.base, s("name").replace(' ', "%20")));
            view
        }
        "list_views" => json!(a.meta.list_views()?),
        "run_view" => {
            let view = a.meta.get_view(s("name"))?;
            let from = if s("time_from").is_empty() { view["time_from"].clone() } else { from };
            let to = if s("time_to").is_empty() { view["time_to"].clone() } else { to };
            let sql = view["sql"].as_str().unwrap_or("");
            compact(&eng.query(sql, &from, &to, 5000, 5.0, false).await?, i("max_rows"), url(sql, &from, &to, view["chart"].as_str().unwrap_or("auto")))
        }
        "ai_usage" => compact(&ai::usage(eng, &Value::Object(p.clone()), &from, &to).await?, i("max_rows"), None),
        "ai_search" => {
            let mut r = ai::search(eng, &Value::Object(p.clone()), &from, &to).await?;
            let long: Vec<usize> = r["columns"].as_array().into_iter().flatten().enumerate().filter(|(_, c)| c["name"] == "input" || c["name"] == "output").map(|(k, _)| k).collect();
            for row in r["rows"].as_array_mut().into_iter().flatten() {
                long.iter().for_each(|&k| clip(&mut row[k]));
            }
            compact(&r, i("limit"), None)
        }
        "ai_trace" => {
            let mut r = ai::trace(eng, s("trace_id"), &v("at")).await?;
            for span in r["spans"].as_array_mut().into_iter().flatten() {
                clip(&mut span["input"]);
                clip(&mut span["output"]);
            }
            r
        }
        _ => return engine::err(format!("Unknown tool: {name}")),
    })
}

/// One tools/call: check the arguments, run the tool, record it in the audit log.
/// A rejected query comes back as {"error": ...} in a normal result, so the model can correct itself.
async fn call_tool(a: &App, who: &Who, req: &Value) -> Value {
    let name = req["name"].as_str().unwrap_or("");
    let failed = |m: String| json!({"content": [{"type": "text", "text": m}], "isError": true});
    let Some((_, spec, _)) = TOOLS.iter().find(|t| t.0 == name) else {
        return failed(format!("Unknown tool: {name}"));
    };
    let args = match arguments(spec, &req["arguments"]) {
        Ok(args) => args,
        Err(e) => return failed(format!("Error executing tool {name}: {e}")),
    };
    // what Python's json.dumps(kwargs) writes
    let detail = if args.is_empty() { "[]".to_string() } else {
        format!("{{{}}}", params(spec).iter().map(|(k, ..)| format!("\"{k}\": {}", py_scalar(&args[*k]))).collect::<Vec<_>>().join(", "))
    };
    let out = crate::audit_run(a, who, "mcp", name, &detail, call(a, name, &args)).await.unwrap_or_else(|e| json!({"error": e.0}));
    let text = match &out {
        Value::String(s) => s.clone(),
        other => other.to_string(),
    };
    let structured = if out.is_object() { out } else { json!({"result": out}) };
    json!({"content": [{"type": "text", "text": text}], "structuredContent": structured, "isError": false})
}

pub async fn handle(State(a): State<Arc<App>>, Extension(who): Extension<Who>, Json(req): Json<Value>) -> Response {
    let method = req["method"].as_str().unwrap_or("");
    let Some(id) = req.get("id").filter(|id| !id.is_null()) else {
        return StatusCode::ACCEPTED.into_response(); // a notification (e.g. notifications/initialized): nothing to answer
    };
    let result = match method {
        "initialize" => {
            let asked = req["params"]["protocolVersion"].as_str().unwrap_or("");
            let version = if ["2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05"].contains(&asked) { asked } else { "2025-06-18" };
            Ok(json!({"protocolVersion": version, "capabilities": {"tools": {"listChanged": false}},
                      "serverInfo": {"name": "fastlogs", "version": env!("CARGO_PKG_VERSION")}, "instructions": INSTRUCTIONS}))
        }
        "ping" => Ok(json!({})),
        "tools/list" => Ok(json!({"tools": TOOLS.iter().map(|(name, spec, doc)| json!({"name": name, "description": doc, "inputSchema": schema(spec)})).collect::<Vec<_>>()})),
        "tools/call" => Ok(call_tool(&a, &who, &req["params"]).await),
        _ => Err(json!({"code": -32601, "message": "Method not found", "data": method})),
    };
    Json(match result {
        Ok(r) => json!({"jsonrpc": "2.0", "id": id, "result": r}),
        Err(e) => json!({"jsonrpc": "2.0", "id": id, "error": e}),
    }).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tools_and_helpers() {
        for (name, spec, _) in TOOLS {
            let given = Value::Object(params(spec).iter().filter(|p| p.2.is_none()).map(|p| (p.0.to_string(), json!("x"))).collect());
            assert!(arguments(spec, &given).is_ok(), "{name}"); // every spec parses and its defaults have the declared type
        }
        let spec = TOOLS.iter().find(|t| t.0 == "create_alert").unwrap().1;
        assert_eq!(schema(spec)["required"], json!(["name", "query"]));
        assert_eq!(schema(spec)["properties"]["threshold"], json!({"type": "number", "default": 0.0}));
        let a = arguments(spec, &json!({"name": "n", "query": "q", "threshold": 5})).unwrap();
        assert_eq!((a["op"].clone(), a["interval_s"].clone(), a["threshold"].clone()), (json!(">"), json!(60), json!(5)));
        assert!(arguments(spec, &json!({"name": "n"})).is_err() && arguments(spec, &json!({"name": "n", "query": "q", "interval_s": "60"})).is_err());
        assert_eq!((b64(b"a"), b64(b"hi"), b64(b"hi?"), b64(&[0xfb, 0xff])), ("YQ==".into(), "aGk=".into(), "aGk_".into(), "-_8=".into()));
        // python: base64.urlsafe_b64encode(json.dumps({"sql": "café", "from": "now-1h", "to": "now", "chart": "auto"}).encode())
        assert_eq!(chart_url("http://h", "caf\u{e9}", &json!("now-1h"), &json!("now"), "auto"),
                   "http://h/#q=eyJzcWwiOiAiY2FmXHUwMGU5IiwgImZyb20iOiAibm93LTFoIiwgInRvIjogIm5vdyIsICJjaGFydCI6ICJhdXRvIn0=");
        let mut long = json!("x".repeat(5000));
        clip(&mut long);
        assert!(long.as_str().unwrap().len() < 4100 && long.as_str().unwrap().contains("1000 more characters"));
        let r = json!({"columns": [{"name": "a"}], "rows": [[1], [2], [3]], "truncated": false, "range": {"interval_s": 60}, "stats": {}});
        let c = compact(&r, 2, None);
        assert_eq!((c["rows"].clone(), c["row_count"].clone(), c["rows_omitted"].clone(), c["columns"].clone()), (json!([[1], [2]]), json!(3), json!(1), json!(["a"])));
    }
}
