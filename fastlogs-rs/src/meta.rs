//! Saved views, alerts and the audit log: port of alerts.py and of engine.py's saved views.
//!
//! Everything lives in the same SQLite file, with the same tables, as the Python server
//! (`$FASTLOGS_DATA/views.sqlite`), so either server reads what the other wrote.
//!
//! An alert is a query (SPL or SQL) re-run on a schedule over a sliding window, and a condition on
//! the result. If the query returns several rows (e.g. `... | stats count by service`) each row is
//! checked on its own: the value is the last numeric column and the label is the non-numeric ones.
//! State changes are recorded in alert_events and, if the alert has a webhook, POSTed there as JSON.
use crate::engine::{err, Engine, QueryError, Res};
use crate::spl::repr;
use chrono::{DateTime, Utc};
use regex::Regex;
use rusqlite::types::ValueRef;
use rusqlite::{params, Connection, ToSql};
use serde_json::{json, Map, Value};
use std::sync::{LazyLock, Mutex};
use std::time::Duration;

static NAME: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^[\w .:()%\-]{1,64}$").unwrap());
static NUMERIC: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^(Nullable\()?(U?Int|Float|Decimal)").unwrap());
static HTTP_URL: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^https?://").unwrap());
const OPS: [&str; 6] = [">", ">=", "<", "<=", "==", "!="];

const SCHEMA: &str = "
    CREATE TABLE IF NOT EXISTS views (name TEXT PRIMARY KEY, sql TEXT NOT NULL, chart TEXT NOT NULL DEFAULT 'auto',
        time_from TEXT NOT NULL, time_to TEXT NOT NULL, created_at TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS alerts (
        name TEXT PRIMARY KEY, query TEXT NOT NULL, time_from TEXT NOT NULL, op TEXT NOT NULL,
        threshold REAL NOT NULL, interval_s INTEGER NOT NULL, webhook TEXT NOT NULL DEFAULT '',
        enabled INTEGER NOT NULL DEFAULT 1, state TEXT NOT NULL DEFAULT 'pending',
        firing TEXT NOT NULL DEFAULT '{}', last_value REAL, last_checked REAL NOT NULL DEFAULT 0,
        since TEXT, last_error TEXT NOT NULL DEFAULT '', created_at TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS alert_events (
        id INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT NOT NULL, name TEXT NOT NULL, kind TEXT NOT NULL,
        value REAL, firing TEXT NOT NULL DEFAULT '{}', detail TEXT NOT NULL DEFAULT '');
    CREATE TABLE IF NOT EXISTS audit (
        id INTEGER PRIMARY KEY AUTOINCREMENT, ts TEXT NOT NULL, who TEXT NOT NULL, channel TEXT NOT NULL,
        action TEXT NOT NULL, detail TEXT NOT NULL DEFAULT '', rows INTEGER, ms REAL, ok INTEGER NOT NULL);
    CREATE TABLE IF NOT EXISTS clients (
        name TEXT PRIMARY KEY, secret TEXT NOT NULL, prefix TEXT NOT NULL, repo TEXT NOT NULL DEFAULT '',
        webhook TEXT NOT NULL DEFAULT '', created_at TEXT NOT NULL, automerge INTEGER NOT NULL DEFAULT 0);
    CREATE TABLE IF NOT EXISTS fix_runs (
        incident TEXT PRIMARY KEY, ts TEXT NOT NULL, service TEXT NOT NULL, usd REAL NOT NULL DEFAULT 0,
        input_tokens INTEGER NOT NULL DEFAULT 0, output_tokens INTEGER NOT NULL DEFAULT 0, outcome TEXT NOT NULL DEFAULT '');
";

fn now() -> String {
    Utc::now().format("%Y-%m-%d %H:%M:%S").to_string()
}

fn db_err(e: rusqlite::Error) -> QueryError {
    QueryError(format!("metadata store: {e}"))
}

/// A JSON value the way Python's str() shows it (strings bare, null as None).
pub fn pystr(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Null => "None".into(),
        other => other.to_string(),
    }
}

/// Python's json.dumps() of one scalar: non-ASCII as \uXXXX.
pub fn py_scalar(v: &Value) -> String {
    let mut out = String::new();
    for c in v.to_string().chars() {
        if c.is_ascii() {
            out.push(c);
        } else {
            for u in c.encode_utf16(&mut [0; 2]) {
                out += &format!("\\u{u:04x}");
            }
        }
    }
    out
}

/// Python's json.dumps() of a list of scalars: ", " between items.
pub fn py_list(items: &[&Value]) -> String {
    format!("[{}]", items.iter().filter(|v| v.is_string() || v.is_number() || v.is_boolean()).map(|v| py_scalar(v)).collect::<Vec<_>>().join(", "))
}

/// Python's `{x:g}` for the values a threshold usually has.
fn g(x: f64) -> String {
    // ponytail: whole numbers under 1e6 and plain decimals only; `:g` switches to 1e+06 style beyond that, this does not.
    if x.fract() == 0.0 && x.abs() < 1e6 { format!("{}", x as i64) } else { format!("{x}") }
}

fn select(db: &Connection, sql: &str, p: &[&dyn ToSql]) -> Res<Vec<Map<String, Value>>> {
    let mut st = db.prepare(sql).map_err(db_err)?;
    let cols: Vec<String> = st.column_names().iter().map(|c| c.to_string()).collect();
    let mut rows = st.query(p).map_err(db_err)?;
    let mut out = Vec::new();
    while let Some(r) = rows.next().map_err(db_err)? {
        let mut m = Map::new();
        for (i, c) in cols.iter().enumerate() {
            let v = match r.get_ref(i).map_err(db_err)? {
                ValueRef::Integer(n) => json!(n),
                ValueRef::Real(f) => json!(f),
                ValueRef::Text(t) => json!(String::from_utf8_lossy(t)),
                _ => Value::Null,
            };
            m.insert(c.clone(), v);
        }
        out.push(m);
    }
    Ok(out)
}

fn holds(op: &str, v: f64, threshold: f64) -> bool {
    match op {
        ">" => v > threshold,
        ">=" => v >= threshold,
        "<" => v < threshold,
        "<=" => v <= threshold,
        "==" => v == threshold,
        _ => v != threshold,
    }
}

pub struct Meta {
    db: Mutex<Connection>,
    http: reqwest::Client,
}

impl Meta {
    pub fn open(data_dir: &str) -> Result<Meta, String> {
        std::fs::create_dir_all(data_dir).map_err(|e| format!("{data_dir}: {e}"))?;
        let db = Connection::open(format!("{data_dir}/views.sqlite")).map_err(|e| e.to_string())?;
        db.busy_timeout(Duration::from_secs(5)).map_err(|e| e.to_string())?; // the Python server may hold the file
        db.execute_batch(SCHEMA).map_err(|e| e.to_string())?;
        Ok(Meta { db: Mutex::new(db), http: reqwest::Client::new() })
    }

    /// Run `f` with the database. Never held across an await, so a slow query cannot block it.
    fn with<T>(&self, f: impl FnOnce(&Connection) -> Result<T, rusqlite::Error>) -> Res<T> {
        f(&self.db.lock().unwrap_or_else(|p| p.into_inner())).map_err(db_err)
    }

    // ------------------------------------------------------------ saved views
    pub async fn save_view(&self, eng: &Engine, name: &str, sql: &str, chart: &str, from: &Value, to: &Value) -> Res<Value> {
        let name = name.trim();
        if !NAME.is_match(name) {
            return err("view name: 1-64 chars of letters, digits, space, . _ - : ( ) %");
        }
        if !["auto", "line", "bar", "table"].contains(&chart) {
            return err("chart must be auto|line|bar|table");
        }
        eng.query(sql, from, to, 1, 5.0, false).await?; // validate before saving
        let created = Utc::now().format("%Y-%m-%dT%H:%M:%S+00:00").to_string();
        self.with(|db| {
            db.execute(
                "INSERT INTO views VALUES (?,?,?,?,?,?) ON CONFLICT(name) DO UPDATE SET \
                 sql=excluded.sql, chart=excluded.chart, time_from=excluded.time_from, time_to=excluded.time_to",
                params![name, sql, chart, pystr(from), pystr(to), created],
            )
        })?;
        self.get_view(name)
    }

    pub fn list_views(&self) -> Res<Vec<Map<String, Value>>> {
        select(&self.db.lock().unwrap_or_else(|p| p.into_inner()), "SELECT name, sql, chart, time_from, time_to, created_at FROM views ORDER BY name", &[])
    }

    pub fn get_view(&self, name: &str) -> Res<Value> {
        let v = self.list_views()?.into_iter().find(|v| v["name"] == name);
        v.map(Value::Object).ok_or_else(|| QueryError(format!("no saved view named {}", repr(name))))
    }

    pub fn delete_view(&self, name: &str) -> Res<bool> {
        Ok(self.with(|db| db.execute("DELETE FROM views WHERE name = ?", params![name]))? > 0)
    }

    // ------------------------------------------------------------ alerts
    #[allow(clippy::too_many_arguments)]
    pub async fn create_alert(&self, eng: &Engine, name: &str, query: &str, op: &str, threshold: f64, time_from: &Value, interval_s: i64, webhook: &str) -> Res<Value> {
        let name = name.trim();
        if !NAME.is_match(name) {
            return err("alert name: 1-64 chars of letters, digits, space, . _ - : ( ) %");
        }
        if !OPS.contains(&op) {
            return err(format!("op must be one of {}", OPS.join(" ")));
        }
        if !webhook.is_empty() && !HTTP_URL.is_match(webhook) {
            return err("webhook must be an http(s) URL");
        }
        let (interval_s, time_from) = (interval_s.clamp(5, 86400), pystr(time_from));
        self.measure(eng, query, &time_from).await?; // must run and produce a number before it is saved
        self.with(|db| {
            db.execute(
                "INSERT INTO alerts (name, query, time_from, op, threshold, interval_s, webhook, created_at) \
                 VALUES (?,?,?,?,?,?,?,?) ON CONFLICT(name) DO UPDATE SET query=excluded.query, time_from=excluded.time_from, \
                 op=excluded.op, threshold=excluded.threshold, interval_s=excluded.interval_s, webhook=excluded.webhook, \
                 state='pending', firing='{}', last_error='', last_checked=0",
                params![name, query, time_from, op, threshold, interval_s, webhook, now()],
            )
        })?;
        self.check(eng, name).await
    }

    pub fn list_alerts(&self) -> Res<Vec<Map<String, Value>>> {
        let mut rows = select(
            &self.db.lock().unwrap_or_else(|p| p.into_inner()),
            "SELECT name, query, time_from, op, threshold, interval_s, webhook, enabled, state, firing, \
             last_value, last_checked, since, last_error, created_at FROM alerts ORDER BY name",
            &[],
        )?;
        for r in &mut rows {
            r["firing"] = serde_json::from_str(r["firing"].as_str().unwrap_or("{}")).unwrap_or(json!({}));
            let at = r["last_checked"].as_f64().unwrap_or(0.0);
            r["last_checked"] = if at == 0.0 { Value::Null } else { json!(DateTime::<Utc>::from_timestamp(at as i64, 0).unwrap_or_default().format("%Y-%m-%d %H:%M:%S").to_string()) };
        }
        Ok(rows)
    }

    pub fn get_alert(&self, name: &str) -> Res<Map<String, Value>> {
        self.list_alerts()?.into_iter().find(|a| a["name"] == name).ok_or_else(|| QueryError(format!("no alert named {}", repr(name))))
    }

    pub fn delete_alert(&self, name: &str) -> Res<bool> {
        Ok(self.with(|db| db.execute("DELETE FROM alerts WHERE name = ?", params![name]))? > 0)
    }

    pub fn events(&self, limit: i64) -> Res<Vec<Map<String, Value>>> {
        let mut rows = select(
            &self.db.lock().unwrap_or_else(|p| p.into_inner()),
            "SELECT ts, name, kind, value, firing, detail FROM alert_events ORDER BY id DESC LIMIT ?",
            &[&limit.clamp(1, 1000)],
        )?;
        for r in &mut rows {
            r["firing"] = serde_json::from_str(r["firing"].as_str().unwrap_or("{}")).unwrap_or(json!({}));
        }
        Ok(rows)
    }

    /// Run the query over [time_from, now] -> (label, value) for every row with a numeric value.
    async fn measure(&self, eng: &Engine, query: &str, time_from: &str) -> Res<Vec<(String, f64)>> {
        let r = eng.query(query, &json!(time_from), &json!("now"), 1000, 5.0, false).await?;
        let cols: Vec<(&str, &str)> = r["columns"].as_array().into_iter().flatten().map(|c| (c["name"].as_str().unwrap_or(""), c["type"].as_str().unwrap_or(""))).collect();
        let nums: Vec<usize> = (0..cols.len()).filter(|i| NUMERIC.is_match(cols[*i].1)).collect();
        let Some(&last) = nums.last().filter(|_| !cols.iter().any(|c| c.0 == "message")) else {
            // raw log lines are not a measurement
            return err("the alert query must return a numeric column (e.g. `... | stats count` or `... | stats count by service`)");
        };
        let mut out: Vec<(String, f64)> = Vec::new();
        for row in r["rows"].as_array().into_iter().flatten() {
            let Some(v) = row[last].as_f64().or_else(|| row[last].as_str().and_then(|s| s.parse().ok())) else { continue };
            let label: Vec<String> = (0..cols.len()).filter(|i| !nums.contains(i)).map(|i| pystr(&row[i])).collect();
            let label = if label.is_empty() { cols[last].0.to_string() } else { label.join(" · ") };
            match out.iter_mut().find(|o| o.0 == label) {
                Some(o) => o.1 = v,
                None => out.push((label, v)),
            }
        }
        Ok(out)
    }

    /// Evaluate one alert now, record a state change, and call its webhook if the state changed.
    pub async fn check(&self, eng: &Engine, name: &str) -> Res<Value> {
        let a = self.get_alert(name)?;
        let text = |k: &str| a[k].as_str().unwrap_or("").to_string();
        let (op, threshold, before) = (text("op"), a["threshold"].as_f64().unwrap_or(0.0), text("state"));
        // a broken query must not stop the other alerts
        let (values, error) = match self.measure(eng, &text("query"), &text("time_from")).await {
            Ok(v) => (v, String::new()),
            Err(e) => (Vec::new(), e.0.chars().take(300).collect()),
        };
        let firing: Map<String, Value> = values.iter().filter(|v| holds(&op, v.1, threshold)).map(|(k, v)| (k.clone(), json!(v))).collect();
        let state = if !error.is_empty() { "error" } else if !firing.is_empty() { "firing" } else { "ok" };
        let high = [">", ">=", "!=", "=="].contains(&op.as_str());
        let worst = values.iter().map(|v| v.1).reduce(|a, b| if high { a.max(b) } else { a.min(b) });
        let changed = state != before && !(before == "pending" && state == "ok");
        let since = if state != before { Some(now()) } else { a["since"].as_str().map(str::to_string) };
        let firing_json = Value::Object(firing).to_string();
        let checked = Utc::now().timestamp_millis() as f64 / 1000.0;
        self.with(|db| {
            db.execute(
                "UPDATE alerts SET state=?, firing=?, last_value=?, last_checked=?, since=?, last_error=? WHERE name=?",
                params![state, firing_json, worst, checked, since, error, name],
            )?;
            if changed {
                let kind = if state == "ok" { "resolved" } else { state };
                db.execute(
                    "INSERT INTO alert_events (ts, name, kind, value, firing, detail) VALUES (?,?,?,?,?,?)",
                    params![now(), name, kind, worst, firing_json, error],
                )?;
            }
            Ok(())
        })?;
        let out = self.get_alert(name)?;
        if changed && !text("webhook").is_empty() {
            self.notify(&text("webhook"), &out).await;
        }
        Ok(Value::Object(out))
    }

    async fn notify(&self, url: &str, a: &Map<String, Value>) {
        let body = json!({
            "alert": a["name"], "state": a["state"], "firing": a["firing"], "value": a["last_value"],
            "condition": format!("{} {} over {}", pystr(&a["op"]), g(a["threshold"].as_f64().unwrap_or(0.0)), pystr(&a["time_from"])),
            "query": a["query"], "at": now(),
        });
        let sent = self.http.post(url).header("content-type", "application/json").body(body.to_string()).timeout(Duration::from_secs(5)).send().await;
        if let Err(e) = sent.and_then(|r| r.error_for_status()) {
            let msg = format!("webhook failed: {}", e.to_string().chars().take(200).collect::<String>());
            let _ = self.with(|db| db.execute("UPDATE alerts SET last_error=? WHERE name=?", params![msg, pystr(&a["name"])]));
        }
    }

    /// Names of enabled alerts whose interval has passed.
    pub fn due(&self) -> Res<Vec<String>> {
        let now = Utc::now().timestamp_millis() as f64 / 1000.0;
        let rows = select(&self.db.lock().unwrap_or_else(|p| p.into_inner()), "SELECT name FROM alerts WHERE enabled = 1 AND ? - last_checked >= interval_s", &[&now])?;
        Ok(rows.iter().map(|r| pystr(&r["name"])).collect())
    }

    // ------------------------------------------------------------ signed-up clients
    // `secret` is the SHA-256 of the token, never the token: reading this file does not give anyone access.
    // ponytail: unsalted, which is enough for 192 random bits; a token a person chose would need a slow salted hash.
    pub fn add_client(&self, name: &str, secret: &str, prefix: &str, repo: &str, webhook: &str, automerge: bool) -> Res<()> {
        self.with(|db| db.execute("INSERT INTO clients (name, secret, prefix, repo, webhook, created_at, automerge) VALUES (?,?,?,?,?,?,?)", params![name, secret, prefix, repo, webhook, now(), automerge as i64]))?;
        Ok(())
    }

    /// Replace a client's token hash. False if there is no such client.
    pub fn set_client_secret(&self, name: &str, secret: &str) -> Res<bool> {
        Ok(self.with(|db| db.execute("UPDATE clients SET secret = ? WHERE name = ?", params![secret, name]))? > 0)
    }

    /// Replace a client's repositories (addresses separated by spaces). False if there is no such client.
    pub fn set_client_repos(&self, name: &str, repos: &str) -> Res<bool> {
        Ok(self.with(|db| db.execute("UPDATE clients SET repo = ? WHERE name = ?", params![repos, name]))? > 0)
    }

    /// Remove a client (its logs stay). False if there is no such client.
    pub fn delete_client(&self, name: &str) -> Res<bool> {
        Ok(self.with(|db| db.execute("DELETE FROM clients WHERE name = ?", params![name]))? > 0)
    }

    /// Without the secrets.
    pub fn list_clients(&self) -> Res<Vec<Map<String, Value>>> {
        select(&self.db.lock().unwrap_or_else(|p| p.into_inner()), "SELECT name, prefix, repo, webhook, automerge, created_at FROM clients ORDER BY created_at, name", &[])
    }

    /// (name, token hash, prefix) of every signed-up client, for the auth layer at startup.
    pub fn client_tokens(&self) -> Res<Vec<(String, String, String)>> {
        self.with(|db| {
            let mut st = db.prepare("SELECT name, secret, prefix FROM clients")?;
            let rows = st.query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?.collect();
            rows
        })
    }

    // ------------------------------------------------------------ what each fix attempt cost
    /// One row per incident handed to the coding agent; sent again when its outcome changes (merged, declined, resolved).
    pub fn save_fix_run(&self, incident: &str, ts: &str, service: &str, usd: f64, input_tokens: i64, output_tokens: i64, outcome: &str) -> Res<()> {
        self.with(|db| db.execute("INSERT OR REPLACE INTO fix_runs (incident, ts, service, usd, input_tokens, output_tokens, outcome) VALUES (?,?,?,?,?,?,?)",
            params![incident, ts, service, usd, input_tokens, output_tokens, outcome]))?;
        Ok(())
    }

    /// The fix attempts of one month ("2026-12") for services starting with `prefix`, newest first.
    pub fn fix_runs(&self, month: &str, prefix: &str) -> Res<Vec<Map<String, Value>>> {
        select(&self.db.lock().unwrap_or_else(|p| p.into_inner()),
            "SELECT incident, ts, service, usd, input_tokens, output_tokens, outcome FROM fix_runs WHERE substr(ts, 1, 7) = ? AND substr(service, 1, length(?)) = ? ORDER BY ts DESC",
            &[&month, &prefix, &prefix])
    }

    // ------------------------------------------------------------ audit log
    #[allow(clippy::too_many_arguments)]
    pub fn audit(&self, who: &str, channel: &str, action: &str, detail: &str, rows: Option<i64>, ms: f64, ok: bool) -> Res<()> {
        let detail: String = detail.chars().take(1000).collect();
        self.with(|db| db.execute("INSERT INTO audit (ts, who, channel, action, detail, rows, ms, ok) VALUES (?,?,?,?,?,?,?,?)", params![now(), who, channel, action, detail, rows, ms, ok as i64]))?;
        Ok(())
    }

    pub fn audit_log(&self, limit: i64) -> Res<Vec<Map<String, Value>>> {
        select(&self.db.lock().unwrap_or_else(|p| p.into_inner()), "SELECT ts, who, channel, action, detail, rows, ms, ok FROM audit ORDER BY id DESC LIMIT ?", &[&limit.clamp(1, 2000)])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn store_and_helpers() {
        let dir = std::env::temp_dir().join(format!("fastlogs-meta-{}", std::process::id()));
        let m = Meta::open(dir.to_str().unwrap()).unwrap();
        m.audit("alice", "ui", "query", "[\"x\"]", Some(3), 1.5, true).unwrap();
        m.audit("bob", "ui", "ingest", &"é".repeat(2000), None, 0.2, false).unwrap();
        let log = m.audit_log(10).unwrap();
        assert_eq!((log.len(), &log[1]["who"], &log[1]["rows"], &log[0]["rows"], &log[0]["ok"]), (2, &json!("alice"), &json!(3), &Value::Null, &json!(0)));
        assert_eq!(log[0]["detail"].as_str().unwrap().chars().count(), 1000);
        assert!(m.list_views().unwrap().is_empty() && m.list_alerts().unwrap().is_empty() && m.due().unwrap().is_empty());
        assert_eq!(m.get_view("it's").unwrap_err().0, "no saved view named \"it's\"");
        assert!(!m.delete_alert("nope").unwrap());
        m.save_fix_run("a1", "2026-12-03 10:00:00", "pay-api", 0.5, 10, 20, "agent running").unwrap();
        m.save_fix_run("a1", "2026-12-03 10:00:00", "pay-api", 0.75, 10, 20, "merged").unwrap(); // the same incident again replaces it
        m.save_fix_run("b2", "2026-11-30 23:59:59", "pay-api", 9.0, 0, 0, "").unwrap();
        m.save_fix_run("c3", "2026-12-04 10:00:00", "ops_api", 1.0, 0, 0, "").unwrap();
        let runs = m.fix_runs("2026-12", "pay-").unwrap();
        assert_eq!((runs.len(), &runs[0]["usd"], &runs[0]["outcome"]), (1, &json!(0.75), &json!("merged")));
        assert_eq!(m.fix_runs("2026-12", "").unwrap().len(), 2);
        assert!(m.fix_runs("2026-12", "ops-").unwrap().is_empty()); // `_` in a prefix is not a wildcard
        std::fs::remove_dir_all(dir).unwrap();
        assert!(holds(">=", 3.0, 3.0) && !holds(">", 3.0, 3.0) && holds("!=", 1.0, 2.0) && holds("==", 2.0, 2.0));
        assert_eq!(py_list(&[&json!("a\"é"), &json!(5000), &Value::Null, &json!(3.0), &json!([1])]), "[\"a\\\"\\u00e9\", 5000, 3.0]");
        assert_eq!((g(3.0), g(0.5), g(-2.0)), ("3".into(), "0.5".into(), "-2".into()));
    }
}
