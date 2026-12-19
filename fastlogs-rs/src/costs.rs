//! What a month cost each team of this installation: log volume (from ClickHouse) and fix attempts by the coding
//! agent (from the metadata store), priced with the installation's rates.
//!
//! One installation serves one company. A team is an access token limited to a service prefix; a service that
//! belongs to no such token is listed under its own name.
//!
//! FASTLOGS_PRICE_GB        charged per GB of log text received (default 0)
//! FASTLOGS_AI_MARKUP       percent added to what a fix attempt cost us (default 0 = passed on at cost)
//! FASTLOGS_PRICE_MONTH     the company's fixed monthly fee (default 0)
//! FASTLOGS_AI_CAP          a team's fix attempts pause for the month once its AI charge reaches this (default 0 = no cap)
//! FASTLOGS_HOSTING_COST    what this installation's servers cost us per month; only full-access tokens see it (default 0)
use serde_json::{json, Map, Value};
use std::collections::BTreeMap;

pub struct Rates {
    pub per_gb: f64,
    pub ai_markup_pct: f64,
    pub platform_month: f64,
    pub ai_cap: f64,
    pub hosting_cost: f64,
}

impl Rates {
    pub fn from_env() -> Rates {
        let n = |k: &str| std::env::var(k).ok().and_then(|v| v.trim().parse::<f64>().ok()).filter(|v| v.is_finite() && *v >= 0.0).unwrap_or(0.0);
        Rates { per_gb: n("FASTLOGS_PRICE_GB"), ai_markup_pct: n("FASTLOGS_AI_MARKUP"), platform_month: n("FASTLOGS_PRICE_MONTH"), ai_cap: n("FASTLOGS_AI_CAP"), hosting_cost: n("FASTLOGS_HOSTING_COST") }
    }
}

/// Hundredths of a cent: enough for a per-day line, and no float noise in the JSON.
fn money(x: f64) -> f64 {
    (x * 10000.0).round() / 10000.0
}

#[derive(Default)]
struct Use {
    prefix: String,
    lines: i64,
    bytes: i64,
    runs: i64,
    ai_cost: f64,
}

/// `teams`: (name, service prefix). `logs`: rows of [service, day, lines, bytes]. `runs`: rows of the fix_runs table.
/// `admin`: the caller sees the whole installation, so also the fixed fee and what the month cost us.
pub fn bill(month: &str, teams: &[(String, String)], logs: &[Value], runs: &[Map<String, Value>], r: &Rates, admin: bool) -> Value {
    // the longest matching prefix owns a service; none = the service stands for itself
    let owner = |service: &str| teams.iter().filter(|t| service.starts_with(&t.1)).max_by_key(|t| t.1.len()).cloned().unwrap_or((service.to_string(), service.to_string()));
    let ai_price = |usd: f64| usd * (1.0 + r.ai_markup_pct / 100.0);
    let log_price = |bytes: i64| bytes as f64 / 1e9 * r.per_gb;
    let mut by_team: BTreeMap<String, Use> = teams.iter().map(|t| (t.0.clone(), Use { prefix: t.1.clone(), ..Default::default() })).collect();
    let mut by_day: BTreeMap<String, (i64, f64)> = BTreeMap::new(); // day -> (log bytes, AI cost)
    for row in logs {
        let (service, day) = (row[0].as_str().unwrap_or(""), row[1].as_str().unwrap_or(""));
        let (lines, bytes) = (row[2].as_i64().unwrap_or(0), row[3].as_i64().unwrap_or(0));
        let (name, prefix) = owner(service);
        let u = by_team.entry(name).or_insert_with(|| Use { prefix, ..Default::default() });
        (u.lines, u.bytes) = (u.lines + lines, u.bytes + bytes);
        by_day.entry(day.to_string()).or_default().0 += bytes;
    }
    let mut run_rows = Vec::new();
    for run in runs {
        let text = |k: &str| run[k].as_str().unwrap_or("");
        let usd = run["usd"].as_f64().unwrap_or(0.0);
        let (name, prefix) = owner(text("service"));
        let u = by_team.entry(name.clone()).or_insert_with(|| Use { prefix, ..Default::default() });
        (u.runs, u.ai_cost) = (u.runs + 1, u.ai_cost + usd);
        by_day.entry(text("ts").chars().take(10).collect()).or_default().1 += usd;
        if run_rows.len() < 200 {
            run_rows.push(json!({"ts": text("ts"), "team": name, "service": text("service"), "incident": text("incident"), "outcome": text("outcome"),
                "input_tokens": run["input_tokens"], "output_tokens": run["output_tokens"], "charge": money(ai_price(usd))}));
        }
    }
    let (mut logs_total, mut ai_total, mut ai_cost_total) = (0.0, 0.0, 0.0);
    let team_rows: Vec<Value> = by_team.iter().map(|(name, u)| {
        let (log_charge, ai_charge) = (log_price(u.bytes), ai_price(u.ai_cost));
        (logs_total, ai_total, ai_cost_total) = (logs_total + log_charge, ai_total + ai_charge, ai_cost_total + u.ai_cost);
        let mut t = json!({"team": name, "prefix": u.prefix, "log_lines": u.lines, "log_bytes": u.bytes, "log_charge": money(log_charge), "fix_runs": u.runs,
            "ai_charge": money(ai_charge), "total": money(log_charge + ai_charge), "ai_paused": r.ai_cap > 0.0 && ai_charge >= r.ai_cap});
        if admin {
            t["ai_cost"] = json!(money(u.ai_cost));
        }
        t
    }).collect();
    let days: Vec<Value> = by_day.iter().map(|(d, (bytes, usd))| json!({"day": d, "log_bytes": bytes, "log_charge": money(log_price(*bytes)), "ai_charge": money(ai_price(*usd))})).collect();
    let platform = if admin { r.platform_month } else { 0.0 }; // the fixed fee is the company's line, not a team's
    let total = logs_total + ai_total + platform;
    let mut out = json!({
        "month": month, "currency": "USD", "teams": team_rows, "days": days, "runs": run_rows,
        "rates": {"per_gb": r.per_gb, "ai_markup_pct": r.ai_markup_pct, "ai_cap": r.ai_cap},
        "totals": {"logs": money(logs_total), "ai": money(ai_total), "total": money(total)},
    });
    if admin {
        out["rates"]["platform_month"] = json!(r.platform_month);
        out["totals"]["platform"] = json!(money(platform));
        let cost = r.hosting_cost + ai_cost_total;
        out["ours"] = json!({"hosting": money(r.hosting_cost), "ai": money(ai_cost_total), "cost": money(cost), "margin": money(total - cost)});
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bills_by_team() {
        let teams = [("pay".to_string(), "pay-".to_string()), ("ops".to_string(), "ops-".to_string())];
        let logs = [json!(["pay-api", "2026-12-01", 10, 2_000_000_000i64]), json!(["pay-web", "2026-12-02", 5, 1_000_000_000i64]), json!(["legacy", "2026-12-02", 1, 500_000_000i64])];
        let run = |service: &str, usd: f64| json!({"incident": "i", "ts": "2026-12-02 09:00:00", "service": service, "usd": usd, "input_tokens": 1, "output_tokens": 2, "outcome": "merged"}).as_object().unwrap().clone();
        let runs = [run("pay-api", 4.0), run("pay-api", 6.0), run("legacy", 1.0)];
        let r = Rates { per_gb: 0.5, ai_markup_pct: 10.0, platform_month: 100.0, ai_cap: 11.0, hosting_cost: 50.0 };
        let b = bill("2026-12", &teams, &logs, &runs, &r, true);
        let team = |n: &str| b["teams"].as_array().unwrap().iter().find(|t| t["team"] == n).unwrap().clone();
        // pay: 3 GB at 0.5 = 1.5; two attempts costing 10, charged 11, which reaches the cap
        assert_eq!((&team("pay")["log_charge"], &team("pay")["ai_charge"], &team("pay")["ai_paused"], &team("pay")["fix_runs"]), (&json!(1.5), &json!(11.0), &json!(true), &json!(2)));
        assert_eq!((&team("ops")["total"], &team("ops")["ai_paused"]), (&json!(0.0), &json!(false))); // a team with no use is still listed
        assert_eq!((&team("legacy")["log_charge"], &team("legacy")["ai_charge"]), (&json!(0.25), &json!(1.1))); // no team: under its own name
        // 1.75 logs + 12.1 AI + 100 fee; our cost is 50 hosting + 11 AI
        assert_eq!((&b["totals"]["total"], &b["ours"]["cost"], &b["ours"]["margin"]), (&json!(113.85), &json!(61.0), &json!(52.85)));
        assert_eq!(b["days"].as_array().unwrap().len(), 2);
        // a team's own view: no fixed fee, nothing about our costs
        let own = bill("2026-12", &teams[..1], &logs[..2], &runs[..2], &r, false);
        assert_eq!(own["totals"]["total"], json!(12.5));
        assert!(own["ours"].is_null() && own["teams"][0]["ai_cost"].is_null() && own["rates"]["platform_month"].is_null());
    }
}
