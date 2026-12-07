//! Port of engine.py's debugging helpers and the Search tab backend:
//! patterns, find_errors, diagnose, search, fields. fastlogs-rs/check.py compares each with Python.
use crate::engine::{err, now_ms, parse_time, q, text, Engine, QueryError, Res};
use crate::spl::Compiler;
use chrono::{DateTime, Utc};
use regex::Regex;
use serde_json::{json, Map, Value};
use std::cmp::Ordering;
use std::collections::HashMap;
use std::sync::LazyLock;
use std::time::Instant;

const ERROR_FILTER: &str = "(level=ERROR OR level=FATAL OR level=CRITICAL OR status>=500)";
const SEARCH_WINDOWS: [i64; 6] = [900, 3600, 6 * 3600, 86400, 7 * 86400, 30 * 86400]; // seconds, newest first
static CURSOR: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^\d{4}-\d\d-\d\d \d\d:\d\d:\d\d(\.\d{1,3})?$").unwrap());
static SEARCH_PREFIX: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^(?i)search\b").unwrap());

pub fn terms(service: &str, search: &str) -> Res<String> {
    if search.contains('|') || search.contains('[') {
        return err("search takes plain search terms (words, \"phrases\", field=value), not a pipeline");
    }
    if service.contains('"') {
        return err("bad service name");
    }
    let svc = if service.is_empty() { String::new() } else { format!(" service=\"{service}\"") };
    Ok(format!("{svc} {search}").trim_end().to_string())
}

/// Python's round(x, n): exact decimal rounding, not multiply-and-round.
fn round(x: f64, n: usize) -> f64 {
    format!("{x:.n$}").parse().unwrap_or(x)
}

fn iso(ms: i64) -> String {
    DateTime::<Utc>::from_timestamp_millis(ms).unwrap_or_default().format("%Y-%m-%d %H:%M:%S").to_string()
}

fn ms_since(t0: Instant) -> f64 {
    round(t0.elapsed().as_secs_f64() * 1000.0, 1)
}

fn names(r: &Value) -> Vec<String> {
    r["columns"].as_array().into_iter().flatten().map(|c| c["name"].as_str().unwrap_or("").to_string()).collect()
}

fn rows(r: &Value) -> &[Value] {
    r["rows"].as_array().map(|a| a.as_slice()).unwrap_or(&[])
}

/// A value the way Python prints it inside an f-string.
fn py(v: &Value) -> String {
    match v {
        Value::Null => "None".into(),
        Value::String(s) => s.clone(),
        Value::Number(n) if n.is_f64() => format!("{:?}", n.as_f64().unwrap()),
        other => other.to_string(),
    }
}

type Minute = [f64; 4]; // (minute ms, events, errors, duration sum)

fn median(mut xs: Vec<f64>) -> f64 {
    xs.sort_by(|a, b| a.partial_cmp(b).unwrap_or(Ordering::Equal));
    xs.get(xs.len() / 2).copied().unwrap_or(0.0)
}

/// Largest group of flagged minutes that sit close together (gaps <= 3 min). A lone odd minute is
/// noise, not an incident, and must not stretch the window.
fn burst(minutes: Vec<Minute>) -> Vec<Minute> {
    let (mut groups, mut run): (Vec<Vec<Minute>>, Vec<Minute>) = (Vec::new(), Vec::new());
    for x in minutes {
        if run.last().is_some_and(|l| x[0] - l[0] > 4.0 * 60000.0) {
            groups.push(std::mem::take(&mut run));
        }
        run.push(x);
    }
    groups.push(run);
    let mut best = Vec::new();
    for g in groups {
        if g.len() > best.len() {
            best = g; // first of the longest, like Python's max()
        }
    }
    if best.len() >= 2 { best } else { Vec::new() }
}

struct Svc {
    d: Map<String, Value>,
    normal: bool,
    excess: f64,
    win: Option<(i64, i64)>,
}

impl Engine {
    /// Message templates for `search`, with how each changed versus the equal-length period before.
    pub async fn patterns(&self, search: &str, from: &Value, to: &Value, by_service: bool, limit: i64) -> Res<Vec<Value>> {
        let now = now_ms();
        let (f, t) = (parse_time(from, now)?, parse_time(to, now)?);
        let by = if by_service { "by service " } else { "" };
        let cur = self.query(&format!("{search} | patterns {by}limit={limit}"), &json!(f), &json!(t), 5000, 5.0, false).await?;
        let prev = self.query(&format!("{search} | patterns {by}limit=500"), &json!(f - (t - f)), &json!(f), 5000, 5.0, false).await?;
        let key = |r: &Value, n: &[String]| {
            let at = |name: &str| n.iter().position(|c| c == name).map(|i| r[i].to_string()).unwrap_or_default();
            format!("{}\u{0}{}", if by_service { at("service") } else { String::new() }, at("pattern"))
        };
        let (cn, pn) = (names(&cur), names(&prev));
        let pcount = pn.iter().position(|c| c == "count").unwrap_or(0);
        let before: HashMap<String, Value> = rows(&prev).iter().map(|r| (key(r, &pn), r[pcount].clone())).collect();
        let mut out = Vec::new();
        for r in rows(&cur) {
            let mut d: Map<String, Value> = cn.iter().cloned().zip(r.as_array().cloned().unwrap_or_default()).collect();
            let b = before.get(&key(r, &cn)).cloned().unwrap_or(json!(0));
            let bf = b.as_f64().unwrap_or(0.0);
            let change = if bf == 0.0 { "new".to_string() } else { format!("{:.1}x", d["count"].as_f64().unwrap_or(0.0) / bf) };
            d.insert("count_previous_period".into(), b);
            d.insert("change".into(), json!(change));
            out.push(Value::Object(d));
        }
        Ok(out)
    }

    pub async fn find_errors(&self, from: &Value, to: &Value, service: &str, search: &str, limit: i64) -> Res<Value> {
        let terms = format!("{ERROR_FILTER}{}", terms(service, search)?);
        let now = now_ms();
        let (f, t) = (json!(parse_time(from, now)?), json!(parse_time(to, now)?));
        let tot = self.query(&format!("{terms} | stats count by service | sort -count"), &f, &t, 5000, 5.0, false).await?;
        let by_service: Map<String, Value> = rows(&tot).iter().map(|r| (r[0].as_str().unwrap_or("").to_string(), r[1].clone())).collect();
        Ok(json!({
            "total_errors": rows(&tot).iter().map(|r| r[1].as_i64().unwrap_or(0)).sum::<i64>(),
            "errors_by_service": by_service,
            "patterns": self.patterns(&terms, &f, &t, true, limit).await?,
            "note": "pattern = message with numbers/ids masked as <*>. change compares with the equal-length \
                     period just before. Use log_context(at=last_seen, host=sample_host) to see what happened around one.",
        }))
    }

    /// What is failing, since when, and what the failures look like - in one call.
    pub async fn diagnose(&self, from: &Value, to: &Value, service: &str) -> Res<Value> {
        let now = now_ms();
        let (f, t) = (parse_time(from, now)?, parse_time(to, now)?);
        if t <= f {
            return err("time range is empty");
        }
        let span = t - f;
        let e = "if(level IN ('ERROR', 'FATAL', 'CRITICAL'), count, errors_5xx)";
        let svc = if service.is_empty() { String::new() } else { format!(" AND service = {}", q(service)) };
        // One pass over the 1-minute rollup: per service, per minute, for the range and the period before it.
        let r = self.query(
            &format!("SELECT service, toUnixTimestamp(minute) * 1000 AS m, sum(count) AS total, sum({e}) AS errors, \
                      sum(duration_sum) AS dur FROM logs_1m WHERE $__timeFilter(minute){svc} GROUP BY service, m ORDER BY service, m"),
            &json!(f - span), &json!(t), 50000, 5.0, false,
        ).await?;
        let mut by_svc: Vec<(String, Vec<Minute>)> = Vec::new();
        for row in rows(&r) {
            let name = row[0].as_str().unwrap_or("");
            let x = [1, 2, 3, 4].map(|i| row[i].as_f64().unwrap_or(0.0));
            match by_svc.iter_mut().find(|s| s.0 == name) {
                Some(s) => s.1.push(x),
                None => by_svc.push((name.to_string(), vec![x])),
            }
        }
        let ff = f as f64;
        let sum = |xs: &[Minute], i: usize| xs.iter().map(|x| x[i]).sum::<f64>();
        let mut services = Vec::new();
        for (name, mins) in by_svc {
            let (cur, base): (Vec<Minute>, Vec<Minute>) = mins.into_iter().partition(|x| x[0] >= ff - 59999.0);
            let (total, errors, dur) = (sum(&cur, 1), sum(&cur, 2), sum(&cur, 3));
            let (btotal, berrors, bdur) = (sum(&base, 1), sum(&base, 2), sum(&base, 3));
            let rate = if total != 0.0 { 100.0 * errors / total } else { 0.0 };
            let brate = if btotal != 0.0 { 100.0 * berrors / btotal } else { 0.0 };
            // A minute is "hot" when its error rate is far above the typical minute (so a short
            // incident is caught even if the whole-range average barely moves).
            let reference = if base.is_empty() { &cur } else { &base };
            let typical = median(reference.iter().filter(|x| x[1] != 0.0).map(|x| 100.0 * x[2] / x[1]).collect());
            let is_hot = |x: &Minute| {
                // far above the typical rate AND more errors than chance explains at this volume
                let expected = x[1] * typical / 100.0;
                x[1] != 0.0 && x[2] >= 5.0 && 100.0 * x[2] / x[1] > (3.0 * typical).max(typical + 5.0) && x[2] > expected + 4.0 * expected.max(1.0).powf(0.5)
            };
            let hot = burst(cur.iter().copied().filter(is_hot).collect());
            // Latency: minutes whose average duration is far above the typical minute, errors or not.
            let typ_ms = median(reference.iter().filter(|x| x[1] != 0.0).map(|x| x[3] / x[1]).collect());
            let slow = burst(cur.iter().copied().filter(|x| x[1] >= 20.0 && x[3] / x[1] > (3.0 * typ_ms).max(typ_ms + 100.0)).collect());
            let status = if !hot.is_empty() {
                "spiking"
            } else if !slow.is_empty() {
                "slow"
            } else if errors >= 20.0 && rate >= 1.3 * brate && rate - brate >= 0.5 {
                "elevated"
            } else {
                "normal"
            };
            let mut d = Map::new();
            let mut put = |k: &str, v: Value| d.insert(k.to_string(), v);
            put("service", json!(name));
            put("status", json!(status));
            put("events", json!(total as i64));
            put("errors", json!(errors as i64));
            put("error_rate_pct", json!(round(rate, 2)));
            put("baseline_error_rate_pct", json!(round(brate, 2)));
            put("typical_minute_error_rate_pct", json!(round(typical, 2)));
            put("avg_duration_ms", if total != 0.0 { json!(round(dur / total, 1)) } else { Value::Null });
            put("baseline_avg_duration_ms", if btotal != 0.0 { json!(round(bdur / btotal, 1)) } else { Value::Null });
            let mut excess = if hot.is_empty() {
                errors - if btotal != 0.0 { berrors * total / btotal } else { 0.0 }
            } else {
                hot.iter().map(|x| x[2] - x[1] * typical / 100.0).sum()
            };
            let window = |xs: &[Minute]| (f.max(xs[0][0] as i64), t.min(xs[xs.len() - 1][0] as i64 + 60000));
            let mut win = None;
            if !hot.is_empty() {
                let mut peak = hot[0];
                for x in &hot {
                    if x[2] / x[1] > peak[2] / peak[1] {
                        peak = *x;
                    }
                }
                let w = window(&hot);
                put("spike_from", json!(iso(w.0)));
                put("spike_to", json!(iso(w.1)));
                put("spike_minutes", json!(hot.len()));
                put("peak_minute", json!(iso(peak[0] as i64)));
                put("peak_error_rate_pct", json!(round(100.0 * peak[2] / peak[1], 1)));
                put("spike_avg_duration_ms", json!(round(sum(&hot, 3) / sum(&hot, 1), 1)));
                win = Some(w);
            }
            if !slow.is_empty() {
                let w = window(&slow);
                put("slow_from", json!(iso(w.0)));
                put("slow_to", json!(iso(w.1)));
                put("slow_minutes", json!(slow.len()));
                put("peak_minute_avg_duration_ms", json!(round(slow.iter().map(|x| x[3] / x[1]).fold(f64::MIN, f64::max), 1)));
                put("typical_minute_avg_duration_ms", json!(round(typ_ms, 1)));
                win = win.or(Some(w));
                if hot.is_empty() {
                    excess = slow.iter().map(|x| x[3] - x[1] * typ_ms).sum::<f64>() / 1000.0;
                }
            }
            services.push(Svc { d, normal: status == "normal", excess, win });
        }
        services.sort_by(|a, b| a.normal.cmp(&b.normal).then(b.excess.partial_cmp(&a.excess).unwrap_or(Ordering::Equal)));
        let flagged = services.iter().filter(|s| !s.normal).count();
        for s in services.iter_mut().filter(|s| !s.normal).take(3) {
            let (lo, hi) = s.win.unwrap_or((f, t));
            let pats = self.patterns(&format!("{ERROR_FILTER} service=\"{}\"", s.d["service"].as_str().unwrap_or("")), &json!(lo), &json!(hi), false, 5).await?;
            let keep = ["pattern", "count", "change", "last_seen", "sample", "sample_host", "sample_trace_id"];
            let pats: Vec<Value> = pats.into_iter().map(|p| Value::Object(p.as_object().unwrap().iter().filter(|(k, _)| keep.contains(&k.as_str())).map(|(k, v)| (k.clone(), v.clone())).collect())).collect();
            s.d.insert("top_error_patterns".into(), json!(pats));
        }
        let summary = match services.first().filter(|s| !s.normal) {
            None => "No service is erroring meaningfully above its previous-period baseline.".to_string(),
            Some(top) => {
                let g = |k: &str| py(top.d.get(k).unwrap_or(&Value::Null));
                let what = if top.d.contains_key("spike_from") {
                    format!(
                        "error rate peaked at {}% (typical minute {}%) between {} and {} UTC, avg latency {} ms then vs {} ms baseline",
                        g("peak_error_rate_pct"), g("typical_minute_error_rate_pct"), g("spike_from"), g("spike_to"), g("spike_avg_duration_ms"), g("baseline_avg_duration_ms")
                    )
                } else if top.d.contains_key("slow_from") {
                    format!(
                        "slow without extra errors: average latency peaked at {} ms (typical minute {} ms) between {} and {} UTC",
                        g("peak_minute_avg_duration_ms"), g("typical_minute_avg_duration_ms"), g("slow_from"), g("slow_to")
                    )
                } else {
                    format!("error rate {}% vs {}% in the previous period", g("error_rate_pct"), g("baseline_error_rate_pct"))
                };
                let pattern = top.d.get("top_error_patterns").and_then(|p| p.get(0)).map(|p| format!("; top pattern: {}", py(&p["pattern"]))).unwrap_or_default();
                let others = if flagged > 1 { format!(". {} other service(s) also above baseline.", flagged - 1) } else { ".".to_string() };
                format!("{}: {what}{pattern}{others}", py(&top.d["service"]))
            }
        };
        Ok(json!({
            "summary": summary,
            "compared_with": "the equal-length period immediately before the requested range; a minute counts as a \
                              spike when its error rate is >3x (and >5 points above) the typical minute and beyond chance for \
                              its volume; at least two such minutes are needed. 'slow' = two or more minutes with average \
                              latency >3x typical",
            "services": services.into_iter().map(|s| Value::Object(s.d)).collect::<Vec<_>>(),
            "next_steps": ["log_context(at=<last_seen>, host=<sample_host>) for the lines around a failure",
                           "find_errors(service=..., time_from=<spike_from>, time_to=<spike_to>) for every pattern",
                           "timeseries(metric='error_rate_pct', group_by='service') for the chart"],
        }))
    }

    /// Plain log search (the Search tab). `q` is search syntax only (words, "phrases", field=value, AND/OR/NOT).
    ///
    /// lines      newest-first, found by scanning backwards in growing time windows so a common term
    ///            over a long range returns after reading only the most recent data; `before`
    ///            ({"ts", "trace_id"} of the last line shown) pages to older results
    /// histogram  hits per time bucket by level     facets  top services / levels / hosts
    #[allow(clippy::too_many_arguments)]
    pub async fn search(&self, query: &str, from: &Value, to: &Value, limit: i64, before: &Value, parts: &[&str], max: i64) -> Res<Value> {
        let query = query.trim();
        if query.contains('|') || query.contains('[') {
            return err("Search takes search terms only (words, \"phrases\", field=value, AND/OR/NOT). Use the Query tab for pipelines.");
        }
        let mut c = Compiler::new(None);
        c.c_search(&SEARCH_PREFIX.replace(query, ""), true).map_err(|e| QueryError(format!("search: {e}")))?;
        let now = now_ms();
        let given = |v: &&Value| v.as_str() != Some("") && v.as_i64() != Some(0);
        let f = parse_time(c.time_from.as_ref().filter(given).unwrap_or(from), now)?;
        let t = parse_time(c.time_to.as_ref().filter(given).unwrap_or(to), now)?;
        if t <= f {
            return err("time range is empty: 'to' must be after 'from'");
        }
        let cond: Vec<&str> = c.base_where.iter().filter(|w| *w != "1").map(|w| w.as_str()).collect();
        let cond = if cond.is_empty() { "1".to_string() } else { cond.join(" AND ") };
        let limit = limit.clamp(1, max) as usize;
        let mut out = Map::new();
        let mut timings = Map::new();
        out.insert("range".into(), json!({"from_ms": f, "to_ms": t}));

        if parts.contains(&"lines") {
            let t0 = Instant::now();
            let (mut page, mut hi) = (String::new(), t);
            if before.as_object().is_some_and(|b| !b.is_empty()) {
                let ts = text(&before["ts"], 64);
                if !CURSOR.is_match(&ts) {
                    return err("bad paging cursor");
                }
                page = format!(" AND (ts, trace_id) < (toDateTime64({}, 3, 'UTC'), {})", q(&ts), q(&text(&before["trace_id"], 1000)));
                hi = t.min(parse_time(&json!(format!("{}Z", ts.replace(' ', "T"))), now)? + 1);
            }
            let sql = format!("SELECT ts, service, level, host, status, duration_ms, trace_id, message, attrs FROM logs\nWHERE $__timeFilter(ts) AND ({cond}){page}\nORDER BY ts DESC, trace_id DESC LIMIT ");
            let (mut found, mut cols, mut scanned, mut windows) = (Vec::new(), Vec::new(), 0u64, 0);
            for size in SEARCH_WINDOWS.iter().map(Some).chain([None]) {
                let lo = size.map_or(f, |s| f.max(hi - s * 1000));
                if hi <= lo {
                    break;
                }
                let r = self.query(&format!("{sql}{}", limit + 1 - found.len()), &json!(lo), &json!(hi), limit as i64 + 1, 5.0, true).await?;
                cols = names(&r);
                windows += 1;
                scanned += r["stats"]["rows_read"].as_u64().unwrap_or(0);
                found.extend(rows(&r).iter().cloned());
                hi = lo;
                if found.len() > limit || lo <= f {
                    break;
                }
            }
            let has_more = found.len() > limit;
            found.truncate(limit);
            out.insert("lines".into(), json!({"columns": cols, "rows": found, "has_more": has_more, "windows_scanned": windows, "rows_scanned": scanned}));
            timings.insert("lines".into(), json!(ms_since(t0)));
        }

        let (want_h, want_f) = (parts.contains(&"histogram"), parts.contains(&"facets"));
        let (jf, jt) = (json!(f), json!(t));
        if (want_h || want_f) && c.rollup_only() {
            // Filters on rollup dimensions only: timeline and facets come from the rollup tables.
            if want_h {
                let t0 = Instant::now();
                let r = self.query(&format!("{query} | timechart count by level"), &jf, &jt, 5000, 5.0, false).await?;
                out.insert("histogram".into(), json!({"rows": r["rows"], "interval_s": r["range"]["interval_s"]}));
                timings.insert("histogram".into(), json!(ms_since(t0)));
            }
            if want_f {
                let t0 = Instant::now();
                let mut facets = Map::new();
                for fld in ["level", "service", "host"] {
                    let r = self.query(&format!("{query} | stats count by {fld} | sort -count | head 12"), &jf, &jt, 5000, 5.0, false).await?;
                    facets.insert(fld.into(), r["rows"].clone());
                }
                out.insert("facets".into(), Value::Object(facets));
                timings.insert("facets".into(), json!(ms_since(t0)));
            }
        } else if want_h || want_f {
            // Text or search-time-field search: one scan of the matching rows feeds timeline and all facets.
            let t0 = Instant::now();
            let r = self.query(
                &format!("SELECT toStartOfInterval(ts, INTERVAL $__interval second) AS t, level, service, host, count() AS c, \
                          grouping(service) AS gs, grouping(host) AS gh FROM logs\nWHERE $__timeFilter(ts) AND ({cond})\n\
                          GROUP BY GROUPING SETS ((t, level), (service), (host)) ORDER BY t, level"),
                &jf, &jt, 50000, 5.0, true,
            ).await?;
            let (mut hist, mut by_level, mut by_service, mut by_host): (Vec<Value>, Vec<(Value, i64)>, Vec<(Value, i64)>, Vec<(Value, i64)>) = Default::default();
            for row in rows(&r) {
                let n = row[4].as_i64().unwrap_or(0);
                if row[5].as_i64() == Some(0) {
                    by_service.push((row[2].clone(), n));
                } else if row[6].as_i64() == Some(0) {
                    by_host.push((row[3].clone(), n));
                } else {
                    hist.push(json!([row[0], row[1], n]));
                    match by_level.iter_mut().find(|l| l.0 == row[1]) {
                        Some(l) => l.1 += n,
                        None => by_level.push((row[1].clone(), n)),
                    }
                }
            }
            let top = |mut v: Vec<(Value, i64)>| {
                v.sort_by_key(|x| -x.1); // stable, like Python's sorted()
                json!(v.into_iter().take(12).map(|(k, n)| json!([k, n])).collect::<Vec<_>>())
            };
            out.insert("histogram".into(), json!({"rows": hist, "interval_s": r["range"]["interval_s"]}));
            out.insert("facets".into(), json!({"level": top(by_level), "service": top(by_service), "host": top(by_host)}));
            let ms = json!(ms_since(t0));
            for k in ["histogram", "facets", "histogram_and_facets_one_scan"] {
                timings.insert(k.into(), ms.clone());
            }
        }
        if let Some(levels) = out.get("facets").map(|f| f["level"].clone()) {
            let total: i64 = levels.as_array().into_iter().flatten().map(|r| r[1].as_i64().unwrap_or(0)).sum();
            out.insert("total".into(), json!(total));
        }
        out.insert("timings_ms".into(), Value::Object(timings));
        Ok(Value::Object(out))
    }

    /// Field sidebar for the Search tab: every field seen in the newest `sample` matching lines (table
    /// columns and key=value fields from the message), how many lines have it, and its top values.
    pub async fn fields(&self, query: &str, from: &Value, to: &Value, sample: i64) -> Res<Value> {
        struct Field {
            name: String,
            kind: &'static str,
            n: usize,
            values: Vec<(Value, usize)>,     // in first-seen order
            index: HashMap<String, usize>,   // JSON text of a value -> position in `values`
        }
        let t0 = Instant::now();
        let r = self.search(query, from, to, sample.min(5000), &Value::Null, &["lines"], 5000).await?;
        let lines = rows(&r["lines"]);
        let mut stats: Vec<Field> = Vec::new();
        let mut add = |name: &str, kind: &'static str, value: &Value| {
            let i = stats.iter().position(|f| f.name == name).unwrap_or_else(|| {
                stats.push(Field { name: name.to_string(), kind, n: 0, values: Vec::new(), index: HashMap::new() });
                stats.len() - 1
            });
            let f = &mut stats[i];
            f.n += 1;
            let at = *f.index.entry(value.to_string()).or_insert(f.values.len());
            if at == f.values.len() {
                f.values.push((value.clone(), 0));
            }
            f.values[at].1 += 1;
        };
        for row in lines {
            for (i, name) in [(1, "service"), (2, "level"), (3, "host"), (4, "status")] {
                add(name, "column", &row[i]);
            }
            for (k, v) in row[8].as_object().into_iter().flatten() {
                add(k, "extracted", v);
            }
        }
        let mut out: Vec<(bool, f64, String, Value)> = stats.into_iter().map(|mut f| {
            let distinct = f.values.len();
            f.values.sort_by_key(|v| std::cmp::Reverse(v.1));
            let top: Vec<Value> = f.values.into_iter().take(8).map(|(v, c)| json!([v, c])).collect();
            let coverage = round(100.0 * f.n as f64 / lines.len() as f64, 1);
            (f.kind != "column", coverage, f.name.clone(), json!({"name": f.name, "kind": f.kind, "coverage_pct": coverage, "distinct": distinct, "top": top}))
        }).collect();
        out.sort_by(|a, b| a.0.cmp(&b.0).then(b.1.partial_cmp(&a.1).unwrap_or(Ordering::Equal)).then(a.2.cmp(&b.2)));
        Ok(json!({"sample_size": lines.len(), "fields": out.into_iter().map(|f| f.3).collect::<Vec<_>>(), "ms": ms_since(t0)}))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn helpers() {
        assert_eq!(round(2.675, 2), 2.67); // Python's answer; multiply-and-round gives 2.68 on some inputs
        assert_eq!(round(0.125, 2), 0.12);
        assert_eq!(py(&json!(12.0)), "12.0");
        assert_eq!(py(&Value::Null), "None");
        assert_eq!(terms("auth", "timeout").unwrap(), " service=\"auth\" timeout");
        assert_eq!(terms("", "").unwrap(), "");
        assert!(terms("", "x | stats count").is_err() && terms("a\"b", "").is_err());
        assert_eq!(median(vec![3.0, 1.0, 2.0, 9.0]), 3.0);
        let m = |t: f64| [t * 60000.0, 100.0, 50.0, 0.0];
        // a lone minute is dropped; of two groups the longer wins; a 5-minute gap splits groups
        assert!(burst(vec![m(1.0)]).is_empty());
        assert_eq!(burst(vec![m(1.0), m(2.0), m(10.0), m(11.0), m(14.0), m(30.0)]).len(), 3);
        assert_eq!(iso(1_700_000_000_999), "2023-11-14 22:13:20");
    }
}
