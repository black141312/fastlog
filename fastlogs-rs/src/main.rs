//! fastlogs server in Rust (stage 1 of the port from server.py).
//!
//!     FASTLOGS_CLICKHOUSE_URL=http://127.0.0.1:8121 cargo run --release      # http://127.0.0.1:8765
//!
//! Ported: /api/query (SQL and SPL), /api/search, /api/fields, /api/timeseries, /api/search_logs,
//! /api/context, /api/ingest, /api/stats, /api/schema, bearer-token access control.
//! New: /api/ai/{ingest,trace,usage,search}; /api/{patterns,find_errors,diagnose} (MCP tools in Python).
//! /api/views, /api/alerts, /api/audit (same SQLite file as the Python server) and the alert loop.
//! /api/ask (plain English -> query, nl.rs) and the MCP server at /mcp (mcp.rs).
//! /api/costs: what the month cost each team (costs.rs); /api/costs/run: the maintainer reports a fix attempt's cost.
mod ai;
mod costs;
mod engine;
mod mcp;
mod meta;
mod nl;
mod spl;
mod tools;

use axum::extract::{DefaultBodyLimit, Path, Query, Request, State};
use axum::http::{header, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Extension, Json, Router};
use engine::{Engine, QueryError};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::time::Instant;

struct App {
    eng: Engine,
    meta: meta::Meta,
    tokens: std::sync::RwLock<Vec<(String, String, String)>>, // (name, SHA-256 of the secret, service prefix it is limited to or "")
    signup_code: String, // FASTLOGS_SIGNUP_CODE; "" = no sign-up
    web: String,
    base: String,          // public URL of this server, for chart links in MCP results
    http: reqwest::Client, // for the Claude API
}
type St = State<Arc<App>>;
type R = Result<Json<Value>, QueryError>;

/// Who is calling: the name of the matching access token, or "anonymous" when tokens are off.
#[derive(Clone)]
struct Who(String);

/// Run a request, then record who did what, how long it took and how many rows came back.
async fn audited(a: &App, who: &Who, action: &str, detail: &[&Value], run: impl Future<Output = Result<Value, QueryError>>) -> R {
    audit_run(a, who, "ui", action, &meta::py_list(detail), run).await.map(Json)
}

/// The same for either channel: "ui" (the HTTP API) or "mcp" (a tool call).
async fn audit_run(a: &App, who: &Who, channel: &str, action: &str, detail: &str, run: impl Future<Output = Result<Value, QueryError>>) -> Result<Value, QueryError> {
    let t0 = Instant::now();
    let out = run.await;
    let rows = out.as_ref().ok().and_then(|v| v.get("row_count").and_then(Value::as_i64).or_else(|| v.get("rows").and_then(Value::as_array).map(|r| r.len() as i64)));
    let ok = matches!(&out, Ok(v) if v.get("error").is_none());
    let ms = (t0.elapsed().as_secs_f64() * 10000.0).round() / 10.0;
    if let Err(e) = a.meta.audit(&who.0, channel, action, detail, rows, ms, ok) {
        eprintln!("audit failed: {}", e.0); // never let bookkeeping break a request
    }
    out
}

impl IntoResponse for QueryError {
    fn into_response(self) -> Response {
        (StatusCode::BAD_REQUEST, Json(json!({"error": self.0}))).into_response()
    }
}

fn s<'a>(b: &'a Value, k: &str) -> &'a str {
    b[k].as_str().unwrap_or("")
}
fn i(b: &Value, k: &str, default: i64) -> i64 {
    b[k].as_i64().unwrap_or(default)
}
/// A time argument from the request body, or its default (e.g. "now-1h").
fn t(b: &Value, k: &str, default: &str) -> Value {
    match &b[k] {
        Value::Null => json!(default),
        Value::String(x) if x.is_empty() => json!(default),
        v => v.clone(),
    }
}

async fn api_query(State(a): St, Extension(who): Extension<Who>, Json(b): Json<Value>) -> R {
    let (from, to, limit) = (t(&b, "from", "now-1h"), t(&b, "to", "now"), i(&b, "limit", 5000));
    audited(&a, &who, "query", &[&b["sql"], &from, &to, &json!(limit)], a.eng.query(s(&b, "sql"), &from, &to, limit, 5.0, false)).await
}

async fn api_ask(State(a): St, Extension(who): Extension<Who>, Json(b): Json<Value>) -> R {
    audited(&a, &who, "ask", &[&b["question"]], nl::ask(&a.eng, &a.http, s(&b, "question"))).await
}

async fn api_views(State(a): St) -> R {
    Ok(Json(json!(a.meta.list_views()?)))
}

async fn api_view_save(State(a): St, Json(b): Json<Value>) -> R {
    let chart = if b["chart"].is_null() { "auto" } else { s(&b, "chart") };
    Ok(Json(a.meta.save_view(&a.eng, s(&b, "name"), s(&b, "sql"), chart, &t(&b, "from", "now-1h"), &t(&b, "to", "now")).await?))
}

async fn api_view_delete(State(a): St, Path(name): Path<String>) -> R {
    Ok(Json(json!({"deleted": a.meta.delete_view(&name)?})))
}

async fn api_alerts(State(a): St) -> R {
    Ok(Json(json!({"alerts": a.meta.list_alerts()?, "events": a.meta.events(50)?})))
}

async fn api_alert_create(State(a): St, Extension(who): Extension<Who>, Json(b): Json<Value>) -> R {
    let op = if b["op"].is_null() { ">" } else { s(&b, "op") };
    let (threshold, from, interval) = (b["threshold"].as_f64().unwrap_or(0.0), t(&b, "from", "now-5m"), i(&b, "interval_s", 60));
    let detail = [&b["name"], &b["query"], &json!(op), &json!(threshold), &from, &json!(interval), &json!(s(&b, "webhook"))];
    audited(&a, &who, "create_alert", &detail, a.meta.create_alert(&a.eng, s(&b, "name"), s(&b, "query"), op, threshold, &from, interval, s(&b, "webhook"))).await
}

async fn api_alert_delete(State(a): St, Extension(who): Extension<Who>, Path(name): Path<String>) -> R {
    audited(&a, &who, "delete_alert", &[&json!(name)], async { Ok(json!({"deleted": a.meta.delete_alert(&name)?})) }).await
}

async fn api_alert_check(State(a): St, Path(name): Path<String>) -> R {
    Ok(Json(a.meta.check(&a.eng, &name).await?))
}

async fn api_audit(State(a): St, Query(p): Query<HashMap<String, String>>) -> R {
    let limit = p.get("limit").and_then(|l| l.parse().ok()).unwrap_or(200);
    Ok(Json(json!({"entries": a.meta.audit_log(limit)?, "auth": !a.signup_code.is_empty() || !a.tokens.read().unwrap_or_else(|p| p.into_inner()).is_empty()})))
}

async fn api_timeseries(State(a): St, Json(b): Json<Value>) -> R {
    let (from, to) = (t(&b, "from", "now-1h"), t(&b, "to", "now"));
    let metric = if s(&b, "metric").is_empty() { "count" } else { s(&b, "metric") };
    let sql = engine::timeseries_sql(metric, s(&b, "group_by"), s(&b, "service"), s(&b, "level"), &from, &to)?;
    Ok(Json(a.eng.query(&sql, &from, &to, 5000, 5.0, true).await?))
}

async fn api_search_logs(State(a): St, Json(b): Json<Value>) -> R {
    let sql = engine::search_sql(s(&b, "text"), s(&b, "service"), s(&b, "level"), i(&b, "limit", 50));
    Ok(Json(a.eng.query(&sql, &t(&b, "from", "now-15m"), &t(&b, "to", "now"), 5000, 5.0, true).await?))
}

async fn api_context(State(a): St, Json(b): Json<Value>) -> R {
    Ok(Json(a.eng.context(&b["at"], s(&b, "host"), s(&b, "service"), s(&b, "trace_id"), i(&b, "before_s", 30), i(&b, "after_s", 30), i(&b, "limit", 200)).await?))
}

async fn api_search(State(a): St, Extension(who): Extension<Who>, Json(b): Json<Value>) -> R {
    let parts: Vec<&str> = b["parts"].as_array().filter(|p| !p.is_empty()).map(|p| p.iter().filter_map(|x| x.as_str()).collect()).unwrap_or(vec!["lines", "histogram", "facets"]);
    let (from, to, limit) = (t(&b, "from", "now-1h"), t(&b, "to", "now"), i(&b, "limit", 100));
    let paging = b["before"].as_object().is_some_and(|c| !c.is_empty());
    let run = a.eng.search(s(&b, "q"), &from, &to, limit, &b["before"], &parts, 1000);
    if parts.contains(&"lines") && !paging {
        // one audit entry per search, not one per page or per panel
        return audited(&a, &who, "search", &[&b["q"], &from, &to, &json!(limit)], run).await;
    }
    Ok(Json(run.await?))
}

async fn api_fields(State(a): St, Json(b): Json<Value>) -> R {
    Ok(Json(a.eng.fields(s(&b, "q"), &t(&b, "from", "now-1h"), &t(&b, "to", "now"), 2000).await?))
}

// The next three are MCP tools in server.py; here they are plain HTTP until MCP is ported.
async fn api_patterns(State(a): St, Json(b): Json<Value>) -> R {
    let by_service = b["by_service"].as_bool().unwrap_or(true);
    tools::terms("", s(&b, "search"))?; // plain search terms only, as the log_patterns tool
    Ok(Json(json!({"patterns": a.eng.patterns(s(&b, "search"), &t(&b, "from", "now-1h"), &t(&b, "to", "now"), by_service, i(&b, "limit", 15)).await?})))
}

async fn api_find_errors(State(a): St, Json(b): Json<Value>) -> R {
    Ok(Json(a.eng.find_errors(&t(&b, "from", "now-1h"), &t(&b, "to", "now"), s(&b, "service"), s(&b, "search"), i(&b, "limit", 15)).await?))
}

async fn api_diagnose(State(a): St, Json(b): Json<Value>) -> R {
    Ok(Json(a.eng.diagnose(&t(&b, "from", "now-1h"), &t(&b, "to", "now"), s(&b, "service")).await?))
}

async fn api_ingest(State(a): St, Extension(who): Extension<Who>, Json(b): Json<Value>) -> R {
    let events = if b.is_object() { &b["events"] } else { &b };
    audited(&a, &who, "ingest", &[&json!(events.as_array().map_or(0, |e| e.len()))], a.eng.ingest(events)).await
}

async fn api_stats(State(a): St) -> R {
    Ok(Json(a.eng.stats().await?))
}

async fn api_schema() -> Json<Value> {
    Json(json!({"schema": engine::SCHEMA_DOC}))
}

async fn ai_ingest(State(a): St, Json(b): Json<Value>) -> R {
    Ok(Json(ai::ingest(&a.eng, if b.is_object() { &b["spans"] } else { &b }).await?))
}

async fn ai_trace(State(a): St, Json(b): Json<Value>) -> R {
    Ok(Json(ai::trace(&a.eng, s(&b, "trace_id"), &b["at"]).await?))
}

async fn ai_usage(State(a): St, Json(b): Json<Value>) -> R {
    Ok(Json(ai::usage(&a.eng, &b, &t(&b, "from", "now-1h"), &t(&b, "to", "now")).await?))
}

async fn ai_search(State(a): St, Json(b): Json<Value>) -> R {
    Ok(Json(ai::search(&a.eng, &b, &t(&b, "from", "now-1h"), &t(&b, "to", "now")).await?))
}

async fn index(State(a): St) -> Response {
    match tokio::fs::read_to_string(&a.web).await {
        Ok(page) => ([(header::CACHE_CONTROL, "no-store")], Html(page)).into_response(),
        Err(_) => (StatusCode::NOT_FOUND, "web UI not found; set FASTLOGS_WEB to web/index.html").into_response(),
    }
}

/// Compare without leaking where the first difference is.
fn same(a: &str, b: &str) -> bool {
    a.len() == b.len() && a.bytes().zip(b.bytes()).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// With FASTLOGS_TOKENS set, every /api and /mcp request needs `Authorization: Bearer <secret>`.
/// A token written `name:secret:prefix` only reads and writes services whose name starts with the prefix.
async fn auth(State(a): St, mut req: Request, next: Next) -> Response {
    let (mut who, mut scope) = ("anonymous".to_string(), String::new());
    let tokens = a.tokens.read().unwrap_or_else(|p| p.into_inner()).clone(); // ponytail: copied per request; share an Arc if the list gets long
    // With sign-up on, tokens are required even before the first client exists. /api/signup has its own code.
    let on = !tokens.is_empty() || !a.signup_code.is_empty();
    if on && req.uri().path() != "/api/signup" && req.uri().path() != "/api/slack/actions" && (req.uri().path().starts_with("/api/") || req.uri().path().starts_with("/mcp")) {
        let given = req.headers().get(header::AUTHORIZATION).and_then(|v| v.to_str().ok()).unwrap_or("");
        let given = hash(given.strip_prefix("Bearer ").unwrap_or(given).trim());
        // every token is checked, so timing does not reveal which name matched
        let found = tokens.iter().fold(None, |hit: Option<&(String, String, String)>, t| if same(&t.1, &given) { hit.or(Some(t)) } else { hit });
        let Some((name, _, prefix)) = found else {
            return (
                StatusCode::UNAUTHORIZED,
                [(header::WWW_AUTHENTICATE, "Bearer")],
                Json(json!({"error": "missing or wrong access token (send Authorization: Bearer <token>)"})),
            ).into_response();
        };
        (who, scope) = (name.clone(), prefix.clone());
        // A full-access token may act as one client for a request (the maintainer does, per client).
        if let Some(h) = req.headers().get("x-fastlogs-scope").filter(|_| scope.is_empty()) {
            match h.to_str().ok().filter(|p| !p.is_empty() && prefix_ok(p)) {
                Some(p) => scope = p.to_string(),
                None => return (StatusCode::BAD_REQUEST, Json(json!({"error": "X-Fastlogs-Scope must be a service prefix of letters, digits, `_`, `.` and `-`"}))).into_response(),
            }
        }
        // Views, alerts, the audit log, table statistics and the client list are shared by all clients: not for scoped tokens.
        let path = req.uri().path();
        if !scope.is_empty() && ["/api/views", "/api/alerts", "/api/audit", "/api/stats", "/api/clients", "/api/costs/run"].iter().any(|p| path.starts_with(p)) {
            return (StatusCode::FORBIDDEN, Json(json!({"error": "not available to a token limited to one service prefix"}))).into_response();
        }
    }
    req.extensions_mut().insert(Who(who)); // the audit log records this name
    engine::SCOPE.scope(scope, next.run(req)).await
}

/// Slack sends button clicks here. They go on unchanged to the maintainer (FASTLOGS_SLACK_FORWARD), which checks
/// Slack's signature and acts on them; this server only gives it the one public address. No token: Slack has none.
async fn slack_actions(State(a): St, headers: axum::http::HeaderMap, body: axum::body::Bytes) -> StatusCode {
    let to = env("FASTLOGS_SLACK_FORWARD", "");
    if to.is_empty() || body.len() > 1 << 20 {
        return StatusCode::NOT_FOUND;
    }
    let mut req = a.http.post(&to).timeout(std::time::Duration::from_secs(3)).body(body);
    for k in ["x-slack-signature", "x-slack-request-timestamp", "content-type"] {
        if let Some(v) = headers.get(k) {
            req = req.header(k, v.as_bytes());
        }
    }
    match req.send().await {
        Ok(r) if r.status().is_success() => StatusCode::OK,
        Ok(r) if r.status().as_u16() == 401 => StatusCode::UNAUTHORIZED,
        _ => StatusCode::BAD_GATEWAY,
    }
}

fn prefix_ok(p: &str) -> bool {
    p.chars().all(|c| c.is_ascii_alphanumeric() || "_.-".contains(c))
}

/// SHA-256 as hex. Tokens are only ever kept and compared in this form.
fn hash(s: &str) -> String {
    ring::digest::digest(&ring::digest::SHA256, s.as_bytes()).as_ref().iter().map(|x| format!("{x:02x}")).collect()
}

/// 24 random bytes as hex.
fn new_secret() -> std::io::Result<String> {
    use std::io::Read;
    let mut b = [0u8; 24];
    std::fs::File::open("/dev/urandom")?.read_exact(&mut b)?; // ponytail: Linux only, like the rest of the setup
    Ok(b.iter().map(|x| format!("{x:02x}")).collect())
}

/// Self-serve sign-up: {code, name, repo?, webhook?} -> a token limited to services named `<name>-...`.
/// Only with FASTLOGS_SIGNUP_CODE set, and only for callers who know that code.
async fn api_signup(State(a): St, Json(b): Json<Value>) -> Response {
    use regex::Regex;
    use std::sync::LazyLock;
    static NAME: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^[a-z][a-z0-9]{2,29}$").unwrap());
    static HOOK: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^https://[!-~]{4,500}$").unwrap());
    let bad = |code: StatusCode, m: &str| (code, Json(json!({"error": m}))).into_response();
    if a.signup_code.is_empty() {
        return bad(StatusCode::NOT_FOUND, "sign-up is not enabled on this server");
    }
    if !same(&a.signup_code, s(&b, "code")) {
        tokio::time::sleep(std::time::Duration::from_secs(1)).await; // slows guessing of the code
        return bad(StatusCode::FORBIDDEN, "wrong sign-up code");
    }
    let (name, webhook) = (s(&b, "name"), s(&b, "webhook"));
    if !NAME.is_match(name) {
        return bad(StatusCode::BAD_REQUEST, "name: 3 to 30 lowercase letters and digits, starting with a letter");
    }
    let Some(repo) = repos(&b["repo"]) else {
        return bad(StatusCode::BAD_REQUEST, REPO_HELP);
    };
    if !webhook.is_empty() && !HOOK.is_match(webhook) {
        return bad(StatusCode::BAD_REQUEST, "webhook: an https:// address, or leave it out");
    }
    let prefix = format!("{name}-");
    let Ok(secret) = new_secret() else {
        return bad(StatusCode::INTERNAL_SERVER_ERROR, "could not make a token");
    };
    let mut tokens = a.tokens.write().unwrap_or_else(|p| p.into_inner());
    // no two clients may see each other's services: neither prefix may be the start of the other
    if tokens.iter().any(|t| t.0 == name || (!t.2.is_empty() && (t.2.starts_with(&prefix) || prefix.starts_with(&t.2)))) {
        return bad(StatusCode::CONFLICT, "that name is taken");
    }
    if let Err(e) = a.meta.add_client(name, &hash(&secret), &prefix, &repo, webhook, b["automerge"].as_bool().unwrap_or(false)) {
        return bad(StatusCode::INTERNAL_SERVER_ERROR, &e.0);
    }
    tokens.push((name.to_string(), hash(&secret), prefix.clone()));
    let _ = a.meta.audit(name, "ui", "signup", "", None, 0.0, true);
    // the token is shown this once
    Json(json!({"name": name, "token": secret, "service_prefix": prefix, "url": a.base, "mcp": format!("{}/mcp", a.base)})).into_response()
}

/// The signed-up clients, without their tokens. Full-access tokens only (the auth layer refuses scoped ones).
async fn api_clients(State(a): St) -> R {
    Ok(Json(json!({"clients": a.meta.list_clients()?})))
}

const REPO_HELP: &str = "repo: up to 20 GitHub addresses like https://github.com/owner/name, separated by spaces or new lines, or leave it out";

/// A client's repositories as one string, addresses separated by single spaces. None if any is not a GitHub repo address.
fn repos(v: &Value) -> Option<String> {
    use regex::Regex;
    use std::sync::LazyLock;
    static REPO: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^https://github\.com/[A-Za-z0-9_.-]{1,100}/[A-Za-z0-9_.-]{1,100}$").unwrap());
    let list: Vec<&str> = v.as_str().unwrap_or("").split(|c: char| c.is_whitespace() || c == ',').filter(|r| !r.is_empty()).collect();
    (list.len() <= 20 && list.iter().all(|r| REPO.is_match(r))).then(|| list.join(" "))
}

/// A signed-up client replaces its list of repositories: {repo: "address address ..."}.
async fn api_repos(State(a): St, Extension(who): Extension<Who>, Json(b): Json<Value>) -> R {
    let Some(repo) = repos(&b["repo"]) else {
        return engine::err(REPO_HELP);
    };
    if !a.meta.set_client_repos(&who.0, &repo)? {
        return engine::err("only a client made by sign-up has repositories, set with its own token");
    }
    let _ = a.meta.audit(&who.0, "ui", "set_repos", &repo, None, 0.0, true);
    Ok(Json(json!({"name": who.0, "repo": repo})))
}

/// A signed-up client swaps its token for a new one; the old one stops working at once.
async fn api_rotate(State(a): St, Extension(who): Extension<Who>) -> R {
    let secret = new_secret().map_err(|e| QueryError(format!("could not make a token: {e}")))?;
    let mut tokens = a.tokens.write().unwrap_or_else(|p| p.into_inner());
    if !a.meta.set_client_secret(&who.0, &hash(&secret))? {
        return engine::err("only a token made by sign-up can be rotated, with that token itself");
    }
    for t in tokens.iter_mut().filter(|t| t.0 == who.0) {
        t.1 = hash(&secret);
    }
    let _ = a.meta.audit(&who.0, "ui", "rotate_token", "", None, 0.0, true);
    Ok(Json(json!({"name": who.0, "token": secret})))
}

/// Remove a client: its token stops working at once. Its logs stay. Full-access tokens only.
async fn api_client_delete(State(a): St, Extension(who): Extension<Who>, Path(name): Path<String>) -> R {
    let mut tokens = a.tokens.write().unwrap_or_else(|p| p.into_inner());
    let deleted = a.meta.delete_client(&name)?;
    if deleted {
        tokens.retain(|t| t.0 != name); // sign-up refuses a name any other token has, so this is that client's only
        let _ = a.meta.audit(&who.0, "ui", "delete_client", &name, None, 0.0, true);
    }
    Ok(Json(json!({"deleted": deleted})))
}

/// What a month cost: per team, per day, and each fix attempt. `?month=2026-12` (default: this month, UTC).
/// A token limited to one service prefix sees its own team only; a full-access token sees the installation.
async fn api_costs(State(a): St, Extension(who): Extension<Who>, Query(p): Query<HashMap<String, String>>) -> R {
    let month = p.get("month").cloned().unwrap_or_else(|| chrono::Utc::now().format("%Y-%m").to_string());
    let first = chrono::NaiveDate::parse_from_str(&format!("{month}-01"), "%Y-%m-%d").ok().filter(|_| month.len() == 7);
    let Some((first, next)) = first.and_then(|f| Some((f, f.checked_add_months(chrono::Months::new(1))?))) else {
        return engine::err("month: a year and month like 2026-12");
    };
    let scope = engine::scope();
    let teams: Vec<(String, String)> = if scope.is_empty() {
        a.tokens.read().unwrap_or_else(|p| p.into_inner()).iter().filter(|t| !t.2.is_empty()).map(|t| (t.0.clone(), t.2.clone())).collect()
    } else {
        vec![(who.0.clone(), scope.clone())]
    };
    // ponytail: reads every message of the month to add up its length. Keep bytes in the hourly rollup when this gets slow.
    let sql = "SELECT service, toString(toDate(ts)) AS day, count() AS lines, sum(length(message)) AS bytes FROM logs WHERE $__timeFilter(ts) GROUP BY service, day ORDER BY day, service";
    let logs = a.eng.query(sql, &json!(first.to_string()), &json!(next.to_string()), 50000, 30.0, true).await?;
    let runs = a.meta.fix_runs(&month, &scope)?;
    Ok(Json(costs::bill(&month, &teams, logs["rows"].as_array().map_or(&[][..], |r| r), &runs, &costs::Rates::from_env(), scope.is_empty())))
}

/// The maintainer reports what a fix attempt cost: {incident, service, ts (epoch seconds), usd, input_tokens,
/// output_tokens, outcome}. Sent again when the outcome changes. Full-access tokens only (the auth layer refuses scoped ones).
async fn api_cost_run(State(a): St, Json(b): Json<Value>) -> R {
    let (incident, service, usd) = (s(&b, "incident"), s(&b, "service"), b["usd"].as_f64().unwrap_or(0.0));
    if incident.is_empty() || incident.len() > 64 || service.len() > 200 || !usd.is_finite() || !(0.0..=100000.0).contains(&usd) {
        return engine::err("incident: 1 to 64 characters; service: up to 200; usd: 0 or more");
    }
    let at = b["ts"].as_f64().and_then(|t| chrono::DateTime::<chrono::Utc>::from_timestamp(t as i64, 0)).unwrap_or_else(chrono::Utc::now);
    let outcome: String = s(&b, "outcome").chars().take(200).collect();
    a.meta.save_fix_run(incident, &at.format("%Y-%m-%d %H:%M:%S").to_string(), service, usd, i(&b, "input_tokens", 0), i(&b, "output_tokens", 0), &outcome)?;
    Ok(Json(json!({"saved": incident})))
}

async fn signup_page(State(a): St) -> Response {
    match tokio::fs::read_to_string(std::path::Path::new(&a.web).with_file_name("signup.html")).await {
        Ok(page) => ([(header::CACHE_CONTROL, "no-store")], Html(page)).into_response(),
        Err(_) => (StatusCode::NOT_FOUND, "signup.html not found next to the web UI page").into_response(),
    }
}

fn env(k: &str, default: &str) -> String {
    std::env::var(k).ok().filter(|v| !v.is_empty()).unwrap_or_else(|| default.to_string())
}

#[tokio::main]
async fn main() {
    let url = env("FASTLOGS_CLICKHOUSE_URL", "");
    if url.is_empty() {
        eprintln!("set FASTLOGS_CLICKHOUSE_URL, e.g. http://127.0.0.1:8121 (the Rust server needs a real ClickHouse server)");
        std::process::exit(2);
    }
    let eng = match Engine::new(&url, &ai::SCHEMA).await {
        Ok(e) => e,
        Err(e) => {
            eprintln!("cannot set up ClickHouse at {url}: {e}");
            std::process::exit(1);
        }
    };
    // name:secret, or name:secret:prefix to limit the token to services whose name starts with prefix
    let mut tokens: Vec<(String, String, String)> = env("FASTLOGS_TOKENS", "").split(',').filter_map(|p| p.split_once(':')).map(|(n, rest)| {
        let (secret, prefix) = rest.split_once(':').unwrap_or((rest, ""));
        (n.to_string(), hash(secret), prefix.to_string())
    }).collect();
    if let Some(bad) = tokens.iter().find(|t| !prefix_ok(&t.2)) {
        eprintln!("FASTLOGS_TOKENS: the service prefix of token `{}` may only contain letters, digits, `_`, `.` and `-`", bad.0);
        std::process::exit(2);
    }
    if let Ok(tok) = std::env::var("FASTLOGS_TOKEN") {
        if !tok.is_empty() {
            tokens.push(("user".into(), hash(&tok), String::new()));
        }
    }
    let meta = meta::Meta::open(&env("FASTLOGS_DATA", "data")).unwrap_or_else(|e| {
        eprintln!("cannot open the views/alerts/audit store: {e}");
        std::process::exit(1);
    });
    tokens.extend(meta.client_tokens().unwrap_or_else(|e| {
        eprintln!("cannot read the signed-up clients: {}", e.0);
        std::process::exit(1);
    }));
    let (tokens, signup_code) = (std::sync::RwLock::new(tokens), env("FASTLOGS_SIGNUP_CODE", ""));
    let addr = format!("{}:{}", env("FASTLOGS_HOST", "127.0.0.1"), env("FASTLOGS_PORT", "8765"));
    let base = env("FASTLOGS_URL", &format!("http://{addr}"));
    let app = Arc::new(App { eng, meta, tokens, signup_code, web: env("FASTLOGS_WEB", "web/index.html"), base: base.clone(), http: reqwest::Client::new() });
    // Alerts are evaluated once a second. Set FASTLOGS_ALERTS=0 on all but one server sharing a data
    // directory (a second Rust instance, or the Python server), or each would fire every alert.
    if env("FASTLOGS_ALERTS", "1") != "0" {
        let app = app.clone();
        tokio::spawn(async move {
            loop {
                match app.meta.due() {
                    Ok(due) => {
                        for name in due {
                            if let Err(e) = app.meta.check(&app.eng, &name).await {
                                eprintln!("alert loop: {}", e.0);
                            }
                        }
                    }
                    Err(e) => eprintln!("alert loop: {}", e.0),
                }
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            }
        });
    }
    let router = Router::new()
        .route("/api/views", get(api_views).post(api_view_save))
        .route("/api/views/{name}", axum::routing::delete(api_view_delete))
        .route("/api/alerts", get(api_alerts).post(api_alert_create))
        .route("/api/alerts/{name}", post(api_alert_check).delete(api_alert_delete))
        .route("/api/audit", get(api_audit))
        .route("/", get(index))
        .route("/signup", get(signup_page))
        .route("/api/signup", post(api_signup))
        .route("/api/clients", get(api_clients))
        .route("/api/clients/{name}", axum::routing::delete(api_client_delete))
        .route("/api/rotate", post(api_rotate))
        .route("/api/repos", post(api_repos))
        .route("/api/slack/actions", post(slack_actions))
        .route("/api/costs", get(api_costs))
        .route("/api/costs/run", post(api_cost_run))
        .route("/mcp", post(mcp::handle))
        .route("/api/ask", post(api_ask))
        .route("/api/query", post(api_query))
        .route("/api/timeseries", post(api_timeseries))
        .route("/api/search_logs", post(api_search_logs))
        .route("/api/context", post(api_context))
        .route("/api/search", post(api_search))
        .route("/api/fields", post(api_fields))
        .route("/api/patterns", post(api_patterns))
        .route("/api/find_errors", post(api_find_errors))
        .route("/api/diagnose", post(api_diagnose))
        .route("/api/ingest", post(api_ingest))
        .route("/api/stats", get(api_stats))
        .route("/api/schema", get(api_schema))
        .route("/api/ai/ingest", post(ai_ingest))
        .route("/api/ai/trace", post(ai_trace))
        .route("/api/ai/usage", post(ai_usage))
        .route("/api/ai/search", post(ai_search))
        .layer(DefaultBodyLimit::max(64 << 20))
        .layer(middleware::from_fn_with_state(app.clone(), auth))
        .with_state(app);
    let listener = tokio::net::TcpListener::bind(&addr).await.unwrap_or_else(|e| {
        eprintln!("cannot listen on {addr}: {e}");
        std::process::exit(1);
    });
    println!("fastlogs (rust) UI  {base}/\nfastlogs (rust) MCP {base}/mcp");
    axum::serve(listener, router).await.unwrap();
}
