//! Port of spl.py: SPL (Splunk Search Processing Language) -> ClickHouse SQL.
//!
//! Each pipe stage becomes one nested SELECT over the previous one. Fields that are not table
//! columns are read from the `attrs` map (key=value pairs parsed at ingest). The output SQL is
//! meant to be byte-identical to spl.py's; fastlogs-rs/check.py compares the two on live data.
use crate::engine::q;
use chrono::{NaiveDateTime, Utc};
use regex::Regex;
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::sync::LazyLock;

type R<T> = Result<T, String>;
type Ty = &'static str; // "num" | "str" | "time" | "bool" | "null" | "x" (extracted field) | "any"
type V = (String, Ty); // (sql, type)
type Tok = (&'static str, String); // (kind, text)

macro_rules! rx {
    ($n:ident, $p:expr) => {
        static $n: LazyLock<Regex> = LazyLock::new(|| Regex::new($p).unwrap());
    };
}
rx!(IDENT, r"^[\w .%()\-:/]{1,64}$");
rx!(SPAN, r"^([0-9]+)([A-Za-z]*)$");
rx!(REL_TIME, r"^(?:([+-])([0-9]+)([a-z]+))?(?:@([a-z]+))?$");
rx!(UNSIGNED, r"^[0-9]+(\.[0-9]+)?$");
rx!(SIGNED, r"^-?\d+(\.\d+)?$");
rx!(SEARCH_OP, r"^(?:!=|<=|>=|=|<|>)");
rx!(SEARCH_WORD, r#"^[^\s()=<>!,"]+"#);
rx!(EXPR_TOK, r"^(?:(?P<span>\d+[A-Za-z]+\b)|(?P<num>\d+\.\d+|\d+)|(?P<id>[A-Za-z_]\w*(?:\.[A-Za-z_]\w*)*)|(?P<op>==|!=|<=|>=|[=<>+\-*/%.(),]))");
rx!(FIELD_NAME, r"^[A-Za-z_][\w.]*$");
rx!(ALNUM, r"[A-Za-z0-9]+");
rx!(ALNUM_ONLY, r"^[A-Za-z0-9]+$");
rx!(PERC, r"^(?:perc|p|exactperc|upperperc)(\d{1,2}(?:\.\d+)?)$");
rx!(NAMED_GROUP, r"^\(\?P?<([A-Za-z_]\w*)>");
rx!(REGEX_CMD, r#"^\s*(?:([\w.]+)\s*(!?=)\s*)?"((?:[^"\\]|\\.)*)"\s*$"#);
rx!(SEARCH_PREFIX, r"^(?i)search\b");
rx!(IS_SQL, r"(?is)^\s*(select|with)\b");

const SRC: &str = "\x00SRC\x00";
/// field -> (expression on the logs table, type)
const BASE_COLS: [(&str, &str, Ty); 8] = [
    ("_time", "ts", "time"), ("service", "service", "str"), ("level", "level", "str"), ("host", "host", "str"),
    ("status", "status", "num"), ("duration_ms", "duration_ms", "num"), ("trace_id", "trace_id", "str"), ("message", "message", "str"),
];
const IGNORED_SEARCH_FIELDS: [&str; 4] = ["index", "source", "sourcetype", "splunk_server"];
/// Long hex ids and number runs (incl. IPs, versions, durations) become <*> when templating messages.
pub const PATTERN_MASK: &str = r"(^|[_=:\s(\[,/])-?\d+(?:[.:]\d+)*|\b[0-9a-fA-F]{12,}\b|\d+(?:[.:]\d+)*";
const COMMANDS: &str = "bin, bucket, chart, dedup, eval, eventstats, fields, fillnull, head, patterns, rare, regex, rename, reverse, rex, search, sort, stats, streamstats, table, tail, timechart, top, where";
const ROLLUP_DIMS: [&str; 4] = ["service", "level", "host", "status"];

fn unit(u: &str) -> Option<i64> {
    Some(match u {
        "s" | "sec" | "secs" | "second" | "seconds" => 1,
        "m" | "min" | "mins" | "minute" | "minutes" => 60,
        "h" | "hr" | "hrs" | "hour" | "hours" => 3600,
        "d" | "day" | "days" => 86400,
        "w" | "week" | "weeks" => 604800,
        "mon" | "month" => 2592000,
        _ => return None,
    })
}

/// Python's repr() for the strings that end up in error messages.
pub fn repr(s: &str) -> String {
    let dq = s.contains('\'') && !s.contains('"');
    let mut o = String::from(if dq { '"' } else { '\'' });
    for c in s.chars() {
        match c {
            '\\' => o.push_str("\\\\"),
            '\'' if !dq => o.push_str("\\'"),
            '\n' => o.push_str("\\n"),
            '\t' => o.push_str("\\t"),
            c => o.push(c),
        }
    }
    o.push(if dq { '"' } else { '\'' });
    o
}

fn or<'a>(v: &'a str, alt: &'a str) -> &'a str {
    if v.is_empty() { alt } else { v }
}

fn ident(name: &str) -> R<String> {
    if !IDENT.is_match(name) {
        return Err(format!("unsupported field name {}", repr(name)));
    }
    Ok(format!("`{name}`"))
}

fn idents(names: &[String]) -> R<String> {
    Ok(names.iter().map(|n| ident(n)).collect::<R<Vec<_>>>()?.join(", "))
}

fn digits(s: &str) -> Option<i64> {
    if !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()) { s.parse().ok() } else { None }
}

fn span_seconds(text: &str) -> R<i64> {
    let bad = || format!("bad span {} (use e.g. 30s, 5m, 1h, 1d)", repr(text));
    let m = SPAN.captures(text).ok_or_else(bad)?;
    let u = unit(or(&m[2].to_lowercase(), "s")).ok_or_else(bad)?;
    Ok(m[1].parse::<i64>().map_err(|_| bad())?.saturating_mul(u).max(1))
}

/// Splunk time modifier -> epoch millis (or a string for engine::parse_time to validate).
pub fn spl_time(v: &str) -> R<Value> {
    let v = v.trim();
    let now = Utc::now().timestamp_millis() as f64 / 1000.0;
    if v == "now" {
        return Ok(json!((now * 1000.0) as i64));
    }
    if let Some(m) = REL_TIME.captures(v).filter(|m| m.get(2).is_some() || m.get(4).is_some()) {
        let mut t = now;
        if let Some(n) = m.get(2) {
            let u = unit(&m[3]).ok_or_else(|| format!("bad time unit in {}", repr(v)))?;
            t += (if &m[1] == "+" { 1.0 } else { -1.0 }) * n.as_str().parse::<f64>().unwrap_or(0.0) * u as f64;
        }
        if let Some(s) = m.get(4) {
            let snap = unit(s.as_str()).filter(|u| [1, 60, 3600, 86400].contains(u));
            let snap = snap.ok_or_else(|| format!("snap-to @{} is not supported (use @s, @m, @h, @d)", s.as_str()))?;
            t -= t % snap as f64;
        }
        return Ok(json!((t * 1000.0) as i64));
    }
    if UNSIGNED.is_match(v) {
        return Ok(json!((v.parse::<f64>().unwrap_or(0.0) * 1000.0) as i64));
    }
    Ok(match NaiveDateTime::parse_from_str(v, "%m/%d/%Y:%H:%M:%S") {
        Ok(d) => json!(d.and_utc().timestamp_millis()),
        Err(_) => json!(v), // ISO-8601 etc
    })
}

// ------------------------------------------------------------------ lexing
fn split_pipes(s: &str) -> R<Vec<String>> {
    let (mut parts, mut cur, mut quote) = (Vec::new(), String::new(), None);
    let mut it = s.chars();
    while let Some(c) = it.next() {
        if let Some(qc) = quote {
            cur.push(c);
            if c == '\\' {
                if let Some(n) = it.next() {
                    cur.push(n);
                }
            } else if c == qc {
                quote = None;
            }
        } else if c == '"' || c == '\'' {
            quote = Some(c);
            cur.push(c);
        } else if c == '[' {
            return Err("subsearches [...] are not supported".into());
        } else if c == '|' {
            parts.push(cur.trim().to_string());
            cur.clear();
        } else {
            cur.push(c);
        }
    }
    if quote.is_some() {
        return Err("unterminated quote".into());
    }
    parts.push(cur.trim().to_string());
    Ok(parts)
}

/// Read a quoted string starting at byte `i`; returns (content, byte index after the closing quote).
fn read_str(s: &str, i: usize) -> R<(String, usize)> {
    let mut it = s[i..].char_indices().peekable();
    let quote = it.next().unwrap().1;
    let mut out = String::new();
    while let Some((j, c)) = it.next() {
        if c == '\\' && it.peek().map(|x| x.1) == Some(quote) {
            out.push(quote);
            it.next();
        } else if c == quote {
            return Ok((out, i + j + c.len_utf8()));
        } else {
            out.push(c);
        }
    }
    Err("unterminated quote".into())
}

fn lex_search(s: &str) -> R<Vec<Tok>> {
    let (mut out, mut i) = (Vec::new(), 0);
    while let Some(c) = s[i..].chars().next() {
        if c.is_whitespace() {
            i += c.len_utf8();
        } else if c == '"' {
            let (val, n) = read_str(s, i)?;
            out.push(("str", val));
            i = n;
        } else if "(),".contains(c) {
            out.push(("op", c.to_string()));
            i += 1;
        } else if let Some(m) = SEARCH_OP.find(&s[i..]) {
            out.push(("op", m.as_str().to_string()));
            i += m.len();
        } else {
            let m = SEARCH_WORD.find(&s[i..]).ok_or_else(|| format!("unexpected {} in search", repr(&c.to_string())))?;
            out.push(("word", m.as_str().to_string()));
            i += m.len();
        }
    }
    Ok(out)
}

fn lex_expr(s: &str) -> R<Vec<Tok>> {
    let (mut out, mut i) = (Vec::new(), 0);
    while let Some(c) = s[i..].chars().next() {
        if c.is_whitespace() {
            i += c.len_utf8();
        } else if c == '"' || c == '\'' {
            let (val, n) = read_str(s, i)?;
            out.push((if c == '"' { "str" } else { "id" }, val));
            i = n;
        } else {
            let Some(m) = EXPR_TOK.captures(&s[i..]) else {
                let near: String = s[i..].chars().take(20).collect();
                return Err(format!("unexpected {} near {}", repr(&c.to_string()), repr(&near)));
            };
            let kind = ["span", "num", "id", "op"].into_iter().find(|k| m.name(k).is_some()).unwrap();
            out.push((kind, m[0].to_string()));
            i += m[0].len();
        }
    }
    Ok(out)
}

struct Toks {
    t: Vec<Tok>,
    i: usize,
}

impl Toks {
    fn peek(&self, k: usize) -> (&'static str, &str) {
        self.t.get(self.i + k).map(|t| (t.0, t.1.as_str())).unwrap_or(("end", ""))
    }
    fn next(&mut self) -> Tok {
        let t = self.peek(0);
        let t = (t.0, t.1.to_string());
        self.i += 1;
        t
    }
    fn done(&self) -> bool {
        self.i >= self.t.len()
    }
    fn op(&mut self, vals: &[&str]) -> Option<String> {
        let (k, v) = self.peek(0);
        if k == "op" && vals.contains(&v) {
            let v = v.to_string();
            self.i += 1;
            return Some(v);
        }
        None
    }
    fn is_op(&mut self, v: &str) -> bool {
        self.op(&[v]).is_some()
    }
    /// Is the next token one of these keywords (given in upper case)? `kinds` = token kinds that count.
    fn at_kw(&self, kinds: &[&str], words: &[&str]) -> bool {
        let (k, v) = self.peek(0);
        kinds.contains(&k) && words.contains(&v.to_uppercase().as_str())
    }
    fn kw(&mut self, word: &str) -> bool {
        let hit = self.at_kw(&["id", "word"], &[word]);
        self.i += hit as usize;
        hit
    }
    fn expect_op(&mut self, v: &str) -> R<()> {
        if !self.is_op(v) {
            return Err(format!("expected {} but found {}", repr(v), repr(or(self.peek(0).1, "end of command"))));
        }
        Ok(())
    }
    fn name(&mut self) -> R<String> {
        let (k, v) = self.next();
        if !["id", "str", "word"].contains(&k) {
            return Err(format!("expected a field name, found {}", repr(or(&v, "end of command"))));
        }
        Ok(v)
    }
    /// Consume `name=value` if next; returns (name, value).
    fn option(&mut self, names: &[&str]) -> Option<(String, String)> {
        let (k, v) = self.peek(0);
        let v = v.to_lowercase();
        if ["id", "word"].contains(&k) && names.contains(&v.as_str()) && self.peek(1) == ("op", "=") {
            self.i += 2;
            return Some((v, self.next().1));
        }
        None
    }
}

// ------------------------------------------------------------------ typed SQL helpers
/// Coerce (sql, type) to a number.
fn num(x: &V) -> String {
    match x.1 {
        "num" | "bool" => x.0.clone(),
        "time" => format!("toFloat64(toDateTime64({}, 3))", x.0),
        "null" => "NULL".into(),
        _ => format!("toFloat64OrNull(toString({}))", x.0),
    }
}

fn string(x: &V) -> String {
    if ["str", "x", "null"].contains(&x.1) { x.0.clone() } else { format!("toString({})", x.0) }
}

fn nums(a: &[V]) -> String {
    a.iter().map(num).collect::<Vec<_>>().join(", ")
}

/// Make branch values type-compatible (if/case/coalesce).
fn unify(vals: &[V]) -> (Vec<String>, Ty) {
    let types: BTreeSet<Ty> = vals.iter().map(|v| v.1).filter(|t| *t != "null").collect();
    let raw = || vals.iter().map(|v| v.0.clone()).collect();
    if types.len() <= 1 || types.iter().all(|t| ["str", "x"].contains(t)) {
        return (raw(), if types.len() == 1 { types.into_iter().next().unwrap() } else { "str" });
    }
    if types.iter().all(|t| ["num", "bool"].contains(t)) {
        return (raw(), "num");
    }
    (vals.iter().map(string).collect(), "str")
}

/// name, min args, max args
const FUNCS: [(&str, usize, usize); 47] = [
    ("if", 3, 3), ("case", 2, 40), ("coalesce", 1, 20), ("nullif", 2, 2), ("isnull", 1, 1), ("isnotnull", 1, 1), ("null", 0, 0),
    ("true", 0, 0), ("false", 0, 0), ("len", 1, 1), ("lower", 1, 1), ("upper", 1, 1), ("trim", 1, 1), ("ltrim", 1, 1), ("rtrim", 1, 1),
    ("substr", 2, 3), ("replace", 3, 3), ("match", 2, 2), ("like", 2, 2), ("tostring", 1, 1), ("tonumber", 1, 1), ("round", 1, 2),
    ("floor", 1, 1), ("ceil", 1, 1), ("ceiling", 1, 1), ("abs", 1, 1), ("sqrt", 1, 1), ("exp", 1, 1), ("ln", 1, 1), ("log", 1, 2),
    ("pow", 2, 2), ("min", 1, 20), ("max", 1, 20), ("random", 0, 0), ("now", 0, 0), ("time", 0, 0), ("strftime", 2, 2), ("md5", 1, 1),
    ("sha1", 1, 1), ("sha256", 1, 1), ("urldecode", 1, 1), ("cidrmatch", 2, 2), ("split", 2, 2), ("mvindex", 2, 2), ("mvcount", 1, 1),
    ("mvjoin", 2, 2), ("isnum", 1, 1),
];

fn call(f: &str, a: &[V]) -> R<V> {
    let s = |i: usize| string(&a[i]);
    let n = |i: usize| num(&a[i]);
    let str1 = |ch: &str| (format!("{ch}({})", s(0)), "str");
    let num1 = |ch: &str| (format!("{ch}({})", n(0)), "num");
    let hash = |ch: &str| (format!("lower(hex({ch}({})))", s(0)), "str");
    Ok(match f {
        "if" => {
            let (v, t) = unify(&a[1..]);
            (format!("if({}, {}, {})", a[0].0, v[0], v[1]), t)
        }
        "case" => {
            if a.len() % 2 == 1 {
                return Err("case() needs condition/value pairs".into());
            }
            let (v, t) = unify(&a.iter().skip(1).step_by(2).cloned().collect::<Vec<_>>());
            let pairs: Vec<String> = a.iter().step_by(2).zip(&v).map(|(c, v)| format!("{}, {v}", c.0)).collect();
            (format!("multiIf({}, NULL)", pairs.join(", ")), t)
        }
        "coalesce" => {
            let (v, t) = unify(a);
            (format!("coalesce({})", v.join(", ")), t)
        }
        "nullif" => (format!("nullIf({}, {})", a[0].0, a[1].0), a[0].1),
        "isnull" => (format!("isNull({})", a[0].0), "bool"),
        "isnotnull" => (format!("isNotNull({})", a[0].0), "bool"),
        "null" => ("NULL".into(), "null"),
        "true" => ("1".into(), "bool"),
        "false" => ("0".into(), "bool"),
        "len" => (format!("lengthUTF8({})", s(0)), "num"),
        "lower" => str1("lower"),
        "upper" => str1("upper"),
        "trim" => str1("trimBoth"),
        "ltrim" => str1("trimLeft"),
        "rtrim" => str1("trimRight"),
        "substr" => (format!("substringUTF8({}, {})", s(0), nums(&a[1..])), "str"),
        "replace" => (format!("replaceRegexpAll({}, {}, {})", s(0), s(1), s(2)), "str"),
        "match" => (format!("match({}, {})", s(0), s(1)), "bool"),
        "like" => (format!("like({}, {})", s(0), s(1)), "bool"),
        "tostring" => (format!("toString({})", a[0].0), "str"),
        "tonumber" => (n(0), "num"),
        "round" => (format!("round({})", nums(a)), "num"),
        "floor" => num1("floor"),
        "ceil" | "ceiling" => num1("ceil"),
        "abs" => num1("abs"),
        "sqrt" => num1("sqrt"),
        "exp" => num1("exp"),
        "ln" => num1("log"),
        "log" => (if a.len() == 1 { format!("log10({})", n(0)) } else { format!("(log({}) / log({}))", n(0), n(1)) }, "num"),
        "pow" => (format!("pow({}, {})", n(0), n(1)), "num"),
        "min" => (format!("least({})", nums(a)), "num"),
        "max" => (format!("greatest({})", nums(a)), "num"),
        "random" => ("rand()".into(), "num"),
        "now" => ("toFloat64(now())".into(), "num"),
        "time" => ("toFloat64(now64(3))".into(), "num"),
        "strftime" => {
            // Splunk %M = minute and %B = month name; ClickHouse spells those %i and %M
            let fmt = a[1].0.replace("%M", "\x01").replace("%B", "%M").replace('\x01', "%i");
            let src = if a[0].1 == "time" { a[0].0.clone() } else { format!("toDateTime(toInt64({}))", n(0)) };
            (format!("formatDateTime({src}, {fmt})"), "str")
        }
        "md5" => hash("MD5"),
        "sha1" => hash("SHA1"),
        "sha256" => hash("SHA256"),
        "urldecode" => str1("decodeURLComponent"),
        "cidrmatch" => (format!("isIPAddressInRange({}, {})", s(1), s(0)), "bool"),
        "split" => (format!("splitByString({}, {})", s(1), s(0)), "any"),
        "mvindex" => (format!("arrayElement({}, toInt64({}) + 1)", a[0].0, n(1)), "any"),
        "mvcount" => (format!("length({})", a[0].0), "num"),
        "mvjoin" => (format!("arrayStringConcat({}, {})", a[0].0, s(1)), "str"),
        _ => (format!("isNotNull({})", n(0)), "bool"), // isnum
    })
}

/// kind -> (table, time column, truncation fn, ms to add before truncating, dimensions)
fn rollup(kind: char) -> (&'static str, &'static str, &'static str, i64, &'static [&'static str]) {
    match kind {
        'm' => ("logs_1m", "minute", "toStartOfMinute", 59_999, &["service", "level"]),
        'h' => ("logs_1h", "hour", "toStartOfHour", 3_599_999, &["service", "level"]),
        _ => ("logs_1h_dims", "hour", "toStartOfHour", 3_599_999, &["service", "host", "status"]),
    }
}

/// Whole minutes/hours from a rollup table plus raw rows for the two partial edge buckets: exact,
/// but reads thousands of rows instead of the whole range.
fn rollup_base(kind: char, wher: &str) -> String {
    let (table, col, trunc, pad, dims) = rollup(kind);
    let (lo, hi) = (format!("{trunc}(addMilliseconds($__from, {pad}))"), format!("{trunc}($__to)"));
    let d = dims.join(", ");
    format!(
        "SELECT toDateTime64({col}, 3, 'UTC') AS _time, {d}, count AS c, duration_sum AS s\nFROM {table}\n\
         WHERE {col} >= {lo} AND {col} < {hi}{wher}\nUNION ALL\n\
         SELECT toDateTime64({trunc}(ts), 3, 'UTC') AS _time, {d}, toUInt64(1) AS c, toUInt64(duration_ms) AS s\nFROM logs\n\
         WHERE $__timeFilter(ts) AND (ts < {lo} OR ts >= {hi}){wher}"
    )
}

/// Insertion-ordered field -> type map (Python dict order shows up in error text and `fillnull`).
#[derive(Default)]
struct Fields(Vec<(String, Ty)>);

impl Fields {
    fn get(&self, k: &str) -> Option<Ty> {
        self.0.iter().find(|f| f.0 == k).map(|f| f.1)
    }
    fn has(&self, k: &str) -> bool {
        self.get(k).is_some()
    }
    fn set(&mut self, k: &str, t: Ty) {
        match self.0.iter_mut().find(|f| f.0 == k) {
            Some(f) => f.1 = t,
            None => self.0.push((k.to_string(), t)),
        }
    }
    fn loose(&self, k: &str) -> bool {
        matches!(self.get(k), Some("x" | "any"))
    }
}

type Agg = (String, String, Ty); // (sql, name, type)

pub struct Compiler {
    step: Option<i64>,               // auto bucket seconds for this time range, if known
    base_override: Option<String>,
    base_uses: BTreeSet<String>,     // fields the leading search filters on ("*text*" = free text)
    fields: Fields,
    extras: Vec<(String, String)>,   // auto-extracted fields: name -> expr on the logs table
    pub base_where: Vec<String>,
    inbase: bool,                    // compiling the leading search (refs resolve to table exprs)
    raw_scope: bool,                 // message still reachable -> unknown fields can be extracted
    events: bool,                    // still an event stream (no transforming command yet)
    order: Vec<(String, bool)>,      // (field, descending)
    limited: bool,
    sql: String,
    pub time_from: Option<Value>,
    pub time_to: Option<Value>,
}

impl Compiler {
    pub fn new(step: Option<i64>) -> Compiler {
        Compiler {
            step, base_override: None, base_uses: BTreeSet::new(), fields: Fields(BASE_COLS.iter().map(|b| (b.0.to_string(), b.2)).collect()),
            extras: Vec::new(), base_where: Vec::new(), inbase: false, raw_scope: true, events: true, order: Vec::new(), limited: false,
            sql: SRC.to_string(), time_from: None, time_to: None,
        }
    }

    // -------------------------------------------------- field resolution
    fn rf(&mut self, name: &str) -> R<V> {
        let name = if name == "_raw" { "message" } else { name };
        if !self.fields.has(name) {
            if !self.raw_scope || !FIELD_NAME.is_match(name) {
                let have: Vec<&str> = self.fields.0.iter().map(|f| f.0.as_str()).collect();
                return Err(format!("unknown field {} (available: {})", repr(name), have.join(", ")));
            }
            // key=value pairs are parsed once at ingest into the `attrs` map; no regex at query time
            self.extras.push((name.to_string(), format!("nullIf(attrs[{}], '')", q(name))));
            self.fields.set(name, "x");
        }
        let t = self.fields.get(name).unwrap();
        if self.inbase {
            let base = BASE_COLS.iter().find(|b| b.0 == name).map(|b| b.1.to_string());
            let e = base.or_else(|| self.extras.iter().find(|e| e.0 == name).map(|e| e.1.clone()));
            return Ok((e.unwrap_or_default(), t));
        }
        Ok((ident(name)?, t))
    }

    fn wrap(&mut self, select: &str, tail: &str) {
        let tail = if tail.is_empty() { String::new() } else { format!("\n{tail}") };
        self.sql = format!("SELECT {select}\nFROM ({}\n){tail}", self.sql);
    }

    fn add_col(&mut self, name: &str, sql: &str, typ: Ty) -> R<()> {
        let id = ident(name)?;
        if self.fields.has(name) {
            self.wrap(&format!("* REPLACE ({sql} AS {id})"), "");
        } else {
            self.wrap(&format!("*, {sql} AS {id}"), "");
        }
        self.fields.set(name, typ);
        Ok(())
    }

    fn order_sql(&self, order: &[(String, bool)]) -> R<String> {
        let terms: R<Vec<String>> = order.iter().filter(|o| self.fields.has(&o.0)).map(|(f, d)| Ok(format!("{} {}", ident(f)?, if *d { "DESC" } else { "ASC" }))).collect();
        Ok(terms?.join(", "))
    }

    fn default_order(&mut self) {
        if self.order.is_empty() && self.events && self.fields.has("_time") {
            self.order = vec![("_time".to_string(), true)];
        }
    }

    // -------------------------------------------------- expressions (eval / where)
    fn compare(&self, l: &V, op: &str, r: &V) -> V {
        let op = if op == "==" { "=" } else { op };
        let has = |t: &str| l.1 == t || r.1 == t;
        let plain = |t: Ty| ["str", "x"].contains(&t);
        let sql = if has("null") {
            format!("({} {op} {})", l.0, r.0)
        } else if has("num") || has("bool") {
            format!("({} {op} {})", num(l), num(r))
        } else if (plain(l.1) && plain(r.1)) || (l.1 == "time" && r.1 == "time") {
            format!("({} {op} {})", l.0, r.0)
        } else {
            format!("({} {op} {})", string(l), string(r))
        };
        (sql, "bool")
    }

    fn expr(&mut self, p: &mut Toks) -> R<V> {
        let mut l = self.e_and(p)?;
        while p.kw("OR") {
            l = (format!("({} OR {})", l.0, self.e_and(p)?.0), "bool");
        }
        Ok(l)
    }

    fn e_and(&mut self, p: &mut Toks) -> R<V> {
        let mut l = self.e_not(p)?;
        while p.kw("AND") {
            l = (format!("({} AND {})", l.0, self.e_not(p)?.0), "bool");
        }
        Ok(l)
    }

    fn e_not(&mut self, p: &mut Toks) -> R<V> {
        if p.kw("NOT") {
            return Ok((format!("(NOT {})", self.e_not(p)?.0), "bool"));
        }
        self.e_cmp(p)
    }

    fn e_cmp(&mut self, p: &mut Toks) -> R<V> {
        let l = self.e_add(p)?;
        if let Some(op) = p.op(&["==", "=", "!=", "<=", ">=", "<", ">"]) {
            let r = self.e_add(p)?;
            return Ok(self.compare(&l, &op, &r));
        }
        if p.kw("LIKE") {
            return Ok((format!("like({}, {})", string(&l), string(&self.e_add(p)?)), "bool"));
        }
        if p.kw("IN") {
            p.expect_op("(")?;
            let mut vals = vec![self.e_add(p)?];
            while p.is_op(",") {
                vals.push(self.e_add(p)?);
            }
            p.expect_op(")")?;
            let alts: Vec<String> = vals.iter().map(|v| self.compare(&l, "=", v).0).collect();
            return Ok((format!("({})", alts.join(" OR ")), "bool"));
        }
        Ok(l)
    }

    fn e_add(&mut self, p: &mut Toks) -> R<V> {
        let mut l = self.e_mul(p)?;
        while let Some(op) = p.op(&["+", "-", "."]) {
            let r = self.e_mul(p)?;
            l = if op == "." || (op == "+" && l.1 == "str" && r.1 == "str") {
                (format!("concat({}, {})", string(&l), string(&r)), "str")
            } else {
                (format!("({} {op} {})", num(&l), num(&r)), "num")
            };
        }
        Ok(l)
    }

    fn e_mul(&mut self, p: &mut Toks) -> R<V> {
        let mut l = self.e_unary(p)?;
        while let Some(op) = p.op(&["*", "/", "%"]) {
            l = (format!("({} {op} {})", num(&l), num(&self.e_unary(p)?)), "num");
        }
        Ok(l)
    }

    fn e_unary(&mut self, p: &mut Toks) -> R<V> {
        if p.is_op("-") {
            return Ok((format!("(-{})", num(&self.e_unary(p)?)), "num"));
        }
        let (k, v) = p.next();
        match k {
            "num" => Ok((v, "num")),
            "str" => Ok((q(&v), "str")),
            "op" if v == "(" => {
                let x = self.expr(p)?;
                p.expect_op(")")?;
                Ok(x)
            }
            "id" => {
                if !p.is_op("(") {
                    return self.rf(&v);
                }
                let mut args = Vec::new();
                if !p.is_op(")") {
                    args.push(self.expr(p)?);
                    while p.is_op(",") {
                        args.push(self.expr(p)?);
                    }
                    p.expect_op(")")?;
                }
                let f = v.to_lowercase();
                let Some(&(_, lo, hi)) = FUNCS.iter().find(|x| x.0 == f) else {
                    let mut names: Vec<&str> = FUNCS.iter().map(|x| x.0).collect();
                    names.sort();
                    return Err(format!("unsupported eval function {v}() (supported: {})", names.join(", ")));
                };
                if args.len() < lo || args.len() > hi {
                    return Err(format!("{v}() takes {lo}{} arguments", if lo == hi { String::new() } else { format!("-{hi}") }));
                }
                call(&f, &args)
            }
            _ => Err(format!("unexpected {} in expression", repr(or(&v, "end of expression")))),
        }
    }

    // -------------------------------------------------- search terms
    fn text_match(&mut self, term: &str) -> R<String> {
        let msg = self.rf("message")?.0;
        if term.chars().all(|c| c == '*') {
            return Ok("1".into());
        }
        self.base_uses.insert("*text*".into());
        if term.contains('*') {
            return Ok(format!("({msg} ILIKE {})", q(&format!("%{}%", like_pattern(term)))));
        }
        let toks: Vec<String> = ALNUM.find_iter(term).map(|t| t.as_str().to_lowercase()).collect();
        if toks.is_empty() {
            return Ok(format!("(position({msg}, {}) > 0)", q(term)));
        }
        // served by the text index
        let idx = toks.iter().take(8).map(|t| format!("hasToken({msg}, {})", q(t))).collect::<Vec<_>>().join(" AND ");
        if ALNUM_ONLY.is_match(term) {
            if self.inbase {
                // Splunk matches _raw, which would carry these fields too
                return Ok(format!("({idx} OR level = {} OR service = {})", q(&term.to_uppercase()), q(&term.to_lowercase())));
            }
            return Ok(format!("({idx})"));
        }
        Ok(format!("({idx} AND positionCaseInsensitive({msg}, {}) > 0)", q(term)))
    }

    fn field_cmp(&mut self, name: &str, op: &str, kind: &str, val: &str) -> R<String> {
        if IGNORED_SEARCH_FIELDS.contains(&name.to_lowercase().as_str()) {
            return Ok("1".into());
        }
        let v = self.rf(name)?;
        let (sql, typ) = (&v.0, v.1);
        self.base_uses.insert(name.to_string());
        let val = if name == "level" { val.to_uppercase() } else { val.to_string() };
        let numeric = SIGNED.is_match(&val) && kind != "str";
        if ["<", ">", "<=", ">="].contains(&op) {
            return Ok(if numeric { format!("({} {op} {val})", num(&v)) } else { format!("({} {op} {})", string(&v), q(&val)) });
        }
        let neg = op == "!=";
        if val.contains('*') {
            if val.chars().all(|c| c == '*') {
                return Ok(if typ == "x" { format!("({sql} IS {}NULL)", if neg { "" } else { "NOT " }) } else { (if neg { "0" } else { "1" }).to_string() });
            }
            return Ok(format!("({} {}ILIKE {})", string(&v), if neg { "NOT " } else { "" }, q(&like_pattern(&val))));
        }
        if typ == "num" && numeric {
            return Ok(format!("({sql} {op} {val})"));
        }
        if typ == "time" {
            return Ok(format!("({} {op} {})", num(&v), if numeric { val.clone() } else { q(&val) }));
        }
        if typ == "x" && !neg && self.inbase && !BASE_COLS.iter().any(|b| b.0 == name) {
            return Ok(format!("(attrs[{}] = {})", q(name), q(&val))); // plain map lookup: can use the bloom-filter index on values
        }
        Ok(format!("({} {op} {})", string(&v), q(&val)))
    }

    fn s_or(&mut self, p: &mut Toks) -> R<String> {
        let mut l = self.s_and(p)?;
        while p.kw("OR") {
            l = format!("({l} OR {})", self.s_and(p)?);
        }
        Ok(l)
    }

    fn s_and(&mut self, p: &mut Toks) -> R<String> {
        let mut parts = vec![self.s_not(p)?];
        while !p.done() && p.peek(0) != ("op", ")") && !p.at_kw(&["word"], &["OR"]) {
            p.kw("AND");
            parts.push(self.s_not(p)?);
        }
        Ok(if parts.len() > 1 { format!("({})", parts.join(" AND ")) } else { parts.remove(0) })
    }

    fn s_not(&mut self, p: &mut Toks) -> R<String> {
        if p.kw("NOT") {
            return Ok(format!("(NOT {})", self.s_not(p)?));
        }
        if p.is_op("(") {
            let x = self.s_or(p)?;
            p.expect_op(")")?;
            return Ok(x);
        }
        let (k, v) = p.next();
        if k == "str" {
            return self.text_match(&v);
        }
        if k != "word" {
            return Err(format!("unexpected {} in search", repr(or(&v, "end of search"))));
        }
        if let Some(op) = p.op(&["=", "!=", "<=", ">=", "<", ">"]) {
            let (vk, vv) = p.next();
            if !["word", "str"].contains(&vk) {
                return Err(format!("expected a value after {v}{op}"));
            }
            if v == "earliest" {
                self.time_from = Some(spl_time(&vv)?);
                return Ok("1".into());
            }
            if v == "latest" {
                self.time_to = Some(spl_time(&vv)?);
                return Ok("1".into());
            }
            return self.field_cmp(&v, &op, vk, &vv);
        }
        if p.kw("IN") {
            p.expect_op("(")?;
            let mut vals = Vec::new();
            while !p.is_op(")") {
                let (vk, vv) = p.next();
                if !["word", "str"].contains(&vk) {
                    return Err("bad IN (...) list".into());
                }
                vals.push(self.field_cmp(&v, "=", vk, &vv)?);
                p.is_op(",");
            }
            return Ok(format!("({})", if vals.is_empty() { "0".to_string() } else { vals.join(" OR ") }));
        }
        self.text_match(&v)
    }

    /// True when the leading search filters on rollup dimensions only (no free text, no extracted fields).
    pub fn rollup_only(&self) -> bool {
        self.base_uses.iter().all(|u| ROLLUP_DIMS.contains(&u.as_str())) && self.extras.is_empty()
    }

    /// `first` = the leading search, which filters the logs table directly.
    pub fn c_search(&mut self, rest: &str, first: bool) -> R<()> {
        let mut p = Toks { t: lex_search(rest)?, i: 0 };
        if p.done() {
            return Ok(());
        }
        self.inbase = first;
        let cond = self.s_or(&mut p);
        self.inbase = false;
        let cond = cond?;
        if !p.done() {
            return Err(format!("unexpected {} in search", repr(p.peek(0).1)));
        }
        if first {
            self.base_where.push(cond);
        } else {
            self.wrap("*", &format!("WHERE {cond}"));
        }
        Ok(())
    }

    // -------------------------------------------------- aggregations
    /// One stats-style aggregation -> (sql, default name, type).
    fn agg(&mut self, p: &mut Toks) -> R<Agg> {
        let fname = p.name()?;
        let f = fname.to_lowercase();
        let (mut arg, mut argname) = (None, String::new());
        if p.is_op("(") && !p.is_op(")") {
            if p.peek(0) == ("id", "eval") && p.peek(1) == ("op", "(") {
                p.i += 2;
                arg = Some(self.expr(p)?);
                argname = "eval".into();
                p.expect_op(")")?;
            } else {
                argname = p.name()?;
                arg = Some(self.rf(&argname)?);
            }
            p.expect_op(")")?;
        }
        let name = if arg.is_some() { format!("{fname}({argname})") } else { fname.clone() };
        if f == "count" || f == "c" {
            return Ok(match arg {
                None => ("count()".into(), "count".into(), "num"),
                Some(a) => (format!("{}({})", if argname == "eval" { "countIf" } else { "count" }, a.0), name, "num"),
            });
        }
        let Some(arg) = arg else {
            return Err(format!("{fname} needs a field, e.g. {fname}(duration_ms)"));
        };
        let (a, n) = (&arg.0, num(&arg));
        let num_agg = match f.as_str() {
            "sum" => "sum", "avg" | "mean" => "avg", "median" => "median", "stdev" => "stddevSamp",
            "stdevp" => "stddevPop", "var" => "varSamp", "varp" => "varPop", _ => "",
        };
        let has_t = self.fields.has("_time");
        let (sql, typ) = match f.as_str() {
            "dc" | "distinct_count" => (format!("uniqExact({a})"), "num"),
            "estdc" => (format!("uniq({a})"), "num"),
            _ if !num_agg.is_empty() => (format!("{num_agg}({n})"), "num"),
            "min" | "max" if arg.1 == "str" => (format!("{f}({a})"), "str"),
            "min" | "max" => (format!("{f}({n})"), "num"),
            "range" => (format!("(max({n}) - min({n}))"), "num"),
            _ if PERC.is_match(&f) => (format!("quantile({:?})({n})", PERC.captures(&f).unwrap()[1].parse::<f64>().unwrap_or(0.0) / 100.0), "num"),
            "first" | "latest" => (if has_t { format!("argMax({a}, `_time`)") } else { format!("any({a})") }, arg.1),
            "last" | "earliest" => (if has_t { format!("argMin({a}, `_time`)") } else { format!("anyLast({a})") }, arg.1),
            "values" => (format!("arraySort(groupUniqArray(100)({a}))"), "any"),
            "list" => (format!("groupArray(100)({a})"), "any"),
            "mode" => (format!("topK(1)({a})[1]"), arg.1),
            _ => return Err(format!("unsupported stats function {fname}()")),
        };
        Ok((sql, name, typ))
    }

    fn agg_list(&mut self, p: &mut Toks) -> R<Vec<Agg>> {
        let mut aggs = Vec::new();
        while !p.done() && !p.at_kw(&["id"], &["BY", "OVER"]) {
            let (sql, mut name, typ) = self.agg(p)?;
            if p.kw("AS") {
                name = p.name()?;
            } else if name.contains("(eval)") {
                return Err("an eval(...) aggregation needs a name: ... AS my_name".into());
            }
            aggs.push((sql, name, typ));
            p.is_op(",");
        }
        if aggs.is_empty() {
            return Err("expected an aggregation, e.g. count, avg(duration_ms), p95(duration_ms)".into());
        }
        Ok(aggs)
    }

    /// Field list after BY; `span=5m` buckets a time/numeric field. Returns field names.
    fn by_list(&mut self, p: &mut Toks, stop: &[&str]) -> R<Vec<String>> {
        let (mut names, mut span) = (Vec::new(), None);
        while !p.done() && !p.at_kw(&["id"], stop) {
            if let Some(o) = p.option(&["span"]) {
                span = Some(o.1);
            } else {
                let n = p.name()?;
                self.rf(&n)?;
                names.push(n);
            }
            p.is_op(",");
        }
        if let Some(span) = span {
            let target = if names.iter().any(|n| n == "_time") { "_time".to_string() } else { names.first().cloned().ok_or("span= needs a field to bucket")? };
            self.bucket(&target, Some(&span), None)?;
        }
        Ok(names)
    }

    fn bucket(&mut self, field: &str, span: Option<&str>, alias: Option<&str>) -> R<()> {
        let v = self.rf(field)?;
        let (new, ntyp) = if v.1 == "time" {
            let secs = match span { Some(s) => span_seconds(s)?.to_string(), None => "$__interval".to_string() };
            (format!("toStartOfInterval({}, INTERVAL {secs} second)", v.0), "time")
        } else {
            let span = span.filter(|s| digits(s).is_some()).ok_or_else(|| format!("bin on numeric field {field} needs span=<number>"))?;
            (format!("(intDiv(toInt64({}), {span}) * {span})", num(&v)), "num")
        };
        self.add_col(alias.unwrap_or(field), &new, ntyp)
    }

    fn group(&mut self, aggs: &[Agg], by: &[String]) -> R<()> {
        let nn: Vec<String> = by.iter().filter(|b| self.fields.loose(b)).map(|b| Ok(format!("{} IS NOT NULL", ident(b)?))).collect::<R<_>>()?;
        let mut cols: Vec<String> = by.iter().map(|b| ident(b)).collect::<R<_>>()?;
        for (sql, name, _) in aggs {
            cols.push(format!("{sql} AS {}", ident(name)?));
        }
        let mut tail = if nn.is_empty() { String::new() } else { format!("WHERE {}\n", nn.join(" AND ")) };
        if !by.is_empty() {
            tail += &format!("GROUP BY {}", idents(by)?);
        }
        self.wrap(&cols.join(", "), &tail);
        let mut fields = Fields::default();
        for b in by {
            fields.set(b, self.fields.get(b).unwrap_or("str"));
        }
        for (_, name, typ) in aggs {
            fields.set(name, *typ);
        }
        self.fields = fields;
        self.raw_scope = false;
        self.events = false;
        self.order = by.iter().map(|b| (b.clone(), false)).collect();
        self.limited = false;
        Ok(())
    }

    // -------------------------------------------------- commands
    fn c_stats(&mut self, rest: &str) -> R<()> {
        let mut p = Toks { t: lex_expr(rest)?, i: 0 };
        let aggs = self.agg_list(&mut p)?;
        let by = if p.kw("BY") { self.by_list(&mut p, &[])? } else { Vec::new() };
        self.group(&aggs, &by)
    }

    fn c_chart(&mut self, rest: &str) -> R<()> {
        let mut p = Toks { t: lex_expr(rest)?, i: 0 };
        let aggs = self.agg_list(&mut p)?;
        let mut by = Vec::new();
        if p.kw("OVER") {
            by.extend(self.by_list(&mut p, &["BY"])?);
        }
        if p.kw("BY") {
            by.extend(self.by_list(&mut p, &[])?);
        }
        self.group(&aggs, &by)
    }

    fn c_timechart(&mut self, rest: &str) -> R<()> {
        let mut p = Toks { t: lex_expr(rest)?, i: 0 };
        let mut span = None;
        while let Some(o) = p.option(&["span", "limit", "bins", "useother", "usenull"]) {
            if o.0 == "span" {
                span = Some(o.1);
            }
        }
        let aggs = self.agg_list(&mut p)?;
        let mut by = vec!["_time".to_string()];
        if p.kw("BY") {
            by.push(p.name()?);
            self.rf(&by[1])?;
        }
        if !self.fields.has("_time") {
            return Err("timechart needs _time (it was dropped by an earlier command)".into());
        }
        self.bucket("_time", span.as_deref(), None)?;
        self.group(&aggs, &by)
    }

    fn c_top(&mut self, rest: &str, rare: bool) -> R<()> {
        let mut p = Toks { t: lex_expr(rest)?, i: 0 };
        let (mut limit, mut fields) = (10, Vec::new());
        while !p.done() && !p.kw("BY") {
            if let Some(o) = p.option(&["limit", "showperc", "showcount", "countfield", "percentfield"]) {
                if o.0 == "limit" {
                    limit = digits(&o.1).unwrap_or(limit);
                }
            } else if p.peek(0).0 == "num" && fields.is_empty() {
                let n = p.next().1;
                limit = n.parse().map_err(|_| format!("bad limit {}", repr(&n)))?;
            } else {
                let n = p.name()?;
                self.rf(&n)?;
                fields.push(n);
            }
            p.is_op(",");
        }
        let after_by = p.i > 0 && p.t.get(p.i - 1).is_some_and(|t| t.1.to_uppercase() == "BY");
        let by = if after_by { self.by_list(&mut p, &[])? } else { Vec::new() };
        if fields.is_empty() {
            return Err("top/rare needs at least one field".into());
        }
        let keys: Vec<String> = by.iter().chain(&fields).cloned().collect();
        let part = if by.is_empty() { String::new() } else { format!("PARTITION BY {}", idents(&by)?) };
        let nn: Vec<String> = keys.iter().filter(|k| self.fields.loose(k)).map(|k| Ok(format!("{} IS NOT NULL", ident(k)?))).collect::<R<_>>()?;
        let k = idents(&keys)?;
        self.wrap(
            &format!("{k}, count() AS `count`, round(100 * count() / sum(count()) OVER ({part}), 2) AS `percent`"),
            &format!(
                "{}GROUP BY {k}\nORDER BY `count` {}\nLIMIT {}{}",
                if nn.is_empty() { String::new() } else { format!("WHERE {}\n", nn.join(" AND ")) },
                if rare { "ASC" } else { "DESC" },
                if limit == 0 { 10000 } else { limit },
                if by.is_empty() { String::new() } else { format!(" BY {}", idents(&by)?) }
            ),
        );
        let mut f = Fields::default();
        for k in &keys {
            f.set(k, self.fields.get(k).unwrap_or("str"));
        }
        f.set("count", "num");
        f.set("percent", "num");
        self.fields = f;
        self.raw_scope = false;
        self.events = false;
        self.order = vec![("count".to_string(), !rare)];
        self.limited = true;
        Ok(())
    }

    fn c_where(&mut self, rest: &str) -> R<()> {
        let mut p = Toks { t: lex_expr(rest)?, i: 0 };
        let cond = self.expr(&mut p)?;
        if !p.done() {
            return Err(format!("unexpected {} in where", repr(p.peek(0).1)));
        }
        self.wrap("*", &format!("WHERE {}", cond.0));
        Ok(())
    }

    fn c_eval(&mut self, rest: &str) -> R<()> {
        let mut p = Toks { t: lex_expr(rest)?, i: 0 };
        loop {
            let name = p.name()?;
            p.expect_op("=")?;
            let (sql, typ) = self.expr(&mut p)?;
            self.add_col(&name, &sql, match typ { "null" => "any", "bool" => "num", t => t })?;
            if !p.is_op(",") {
                break;
            }
        }
        if !p.done() {
            return Err(format!("unexpected {} in eval", repr(p.peek(0).1)));
        }
        Ok(())
    }

    fn c_head(&mut self, rest: &str, tail: bool) -> R<()> {
        let n = digits(rest.trim()).unwrap_or(10);
        self.default_order();
        let order: Vec<(String, bool)> = if tail { self.order.iter().map(|(f, d)| (f.clone(), !d)).collect() } else { self.order.clone() };
        if tail && order.is_empty() {
            return Err("tail needs a known order (use sort first)".into());
        }
        let osql = self.order_sql(&order)?;
        self.wrap("*", &format!("{}LIMIT {n}", if osql.is_empty() { String::new() } else { format!("ORDER BY {osql}\n") }));
        self.order = order;
        self.limited = true;
        Ok(())
    }

    fn c_reverse(&mut self) -> R<()> {
        self.default_order();
        if self.order.is_empty() {
            return Err("reverse needs a known order (use sort first)".into());
        }
        for o in &mut self.order {
            o.1 = !o.1;
        }
        Ok(())
    }

    fn c_sort(&mut self, rest: &str) -> R<()> {
        let mut p = Toks { t: lex_expr(rest)?, i: 0 };
        let (mut limit, mut order): (i64, Vec<(String, bool)>) = (10000, Vec::new());
        let n = match p.option(&["limit"]) {
            Some(o) => Some(o.1),
            None if p.peek(0).0 == "num" => Some(p.next().1),
            None => None,
        };
        if let Some(n) = n {
            limit = n.parse().map_err(|_| format!("bad sort limit {}", repr(&n)))?;
        }
        while !p.done() {
            let desc = p.op(&["+", "-"]).as_deref() == Some("-");
            let mut name = p.name()?;
            let low = name.to_lowercase();
            if ["num", "str", "auto", "ip"].contains(&low.as_str()) && p.is_op("(") {
                name = p.name()?;
                p.expect_op(")")?;
            } else if ["desc", "d"].contains(&low.as_str()) && p.done() && !order.is_empty() {
                for o in &mut order {
                    o.1 = !o.1;
                }
                break;
            }
            self.rf(&name)?;
            order.push((name, desc));
            p.is_op(",");
        }
        if order.is_empty() {
            return Err("sort needs a field, e.g. sort -count".into());
        }
        let mut terms = Vec::new();
        for (f, d) in &order {
            let col = ident(f)?;
            let col = if self.fields.get(f) == Some("x") { num(&(col, "x")) } else { col };
            terms.push(format!("{col} {}", if *d { "DESC" } else { "ASC" }));
        }
        self.wrap("*", &format!("ORDER BY {}\nLIMIT {}", terms.join(", "), if limit == 0 { 10000 } else { limit }));
        self.order = order;
        self.limited = true;
        Ok(())
    }

    fn c_table(&mut self, rest: &str) -> R<()> {
        let mut p = Toks { t: lex_expr(rest)?, i: 0 };
        let mut names: Vec<String> = Vec::new();
        while !p.done() {
            let n = p.name()?;
            if !names.contains(&n) {
                self.rf(&n)?;
                names.push(if n == "_raw" { "message".to_string() } else { n });
            }
            p.is_op(",");
        }
        if names.is_empty() {
            return Err("table needs field names".into());
        }
        self.default_order();
        let osql = self.order_sql(&self.order)?;
        let limit = if self.limited { "" } else { "\nLIMIT 10000" };
        self.wrap(&idents(&names)?, &if osql.is_empty() { String::new() } else { format!("ORDER BY {osql}{limit}") });
        self.limited = self.limited || !osql.is_empty();
        self.fields = Fields(names.iter().map(|n| (n.clone(), self.fields.get(n).unwrap_or("str"))).collect());
        self.order.retain(|o| names.contains(&o.0));
        self.raw_scope = self.fields.has("message");
        self.events = self.events && self.fields.has("_time");
        Ok(())
    }

    fn c_fields(&mut self, rest: &str) -> R<()> {
        let rest = rest.trim();
        let Some(minus) = rest.strip_prefix('-') else {
            return self.c_table(rest.trim_start_matches('+'));
        };
        let names: Vec<String> = lex_expr(minus)?.into_iter().filter(|t| t.0 == "id" || t.0 == "str").map(|t| t.1)
            .filter(|n| self.fields.has(n) || n == "_raw").map(|n| if n == "_raw" { "message".to_string() } else { n }).collect();
        if !names.is_empty() {
            self.wrap(&format!("* EXCEPT ({})", idents(&names)?), "");
            self.fields.0.retain(|f| !names.contains(&f.0));
            self.raw_scope = self.raw_scope && self.fields.has("message");
            self.order.retain(|o| !names.contains(&o.0));
        }
        Ok(())
    }

    fn c_rename(&mut self, rest: &str) -> R<()> {
        let mut p = Toks { t: lex_expr(rest)?, i: 0 };
        while !p.done() {
            let old = p.name()?;
            if !p.kw("AS") {
                return Err("rename syntax: rename old AS new".into());
            }
            let new = p.name()?;
            let sql = self.rf(&old)?.0;
            if self.fields.has(&new) {
                return Err(format!("rename target {} already exists", repr(&new)));
            }
            self.wrap(&format!("* EXCEPT ({sql}), {sql} AS {}", ident(&new)?), "");
            let old = if old == "_raw" { "message".to_string() } else { old };
            for name in self.fields.0.iter_mut().map(|f| &mut f.0).chain(self.order.iter_mut().map(|o| &mut o.0)) {
                if *name == old {
                    *name = new.clone();
                }
            }
            p.is_op(",");
        }
        Ok(())
    }

    fn c_dedup(&mut self, rest: &str) -> R<()> {
        let mut p = Toks { t: lex_expr(rest)?, i: 0 };
        let mut n = 1;
        if p.peek(0).0 == "num" {
            let t = p.next().1;
            n = t.parse::<i64>().map_err(|_| format!("bad dedup count {}", repr(&t)))?;
        }
        let mut names = Vec::new();
        while !p.done() && !p.kw("SORTBY") {
            if p.option(&["keepevents", "keepempty", "consecutive"]).is_some() {
                continue;
            }
            let f = p.name()?;
            self.rf(&f)?;
            names.push(f);
            p.is_op(",");
        }
        if names.is_empty() {
            return Err("dedup needs a field".into());
        }
        self.default_order();
        let osql = self.order_sql(&self.order)?;
        self.wrap("*", &format!("{}LIMIT {n} BY {}", if osql.is_empty() { String::new() } else { format!("ORDER BY {osql}\n") }, idents(&names)?));
        Ok(())
    }

    fn c_rex(&mut self, rest: &str) -> R<()> {
        let mut p = Toks { t: lex_expr(rest)?, i: 0 };
        let mut field = "message".to_string();
        while let Some(o) = p.option(&["field", "mode", "max_match"]) {
            if o.0 == "mode" {
                return Err("rex mode=sed is not supported".into());
            }
            if o.0 == "field" {
                field = o.1;
            }
        }
        let (k, rx) = p.next();
        if k != "str" {
            return Err("rex syntax: rex [field=f] \"regex with (?<name>...) groups\"".into());
        }
        let src = string(&self.rf(&field)?);
        // number the capture groups; named ones become plain groups (ClickHouse's RE2 has no (?<name>))
        let (mut names, mut out, mut i, mut in_class) = (Vec::new(), String::new(), 0, false);
        while i < rx.len() {
            let c = rx[i..].chars().next().unwrap();
            if c == '\\' {
                let two: String = rx[i..].chars().take(2).collect();
                i += two.len();
                out += &two;
                continue;
            }
            if c == '[' {
                in_class = true;
            } else if c == ']' {
                in_class = false;
            } else if c == '(' && !in_class {
                if let Some(m) = NAMED_GROUP.captures(&rx[i..]) {
                    names.push(Some(m[1].to_string()));
                    out.push('(');
                    i += m[0].len();
                    continue;
                }
                if !rx[i..].starts_with("(?") {
                    names.push(None);
                }
            }
            out.push(c);
            i += c.len_utf8();
        }
        if names.iter().all(|n| n.is_none()) {
            return Err("rex needs at least one named group: (?<name>...)".into());
        }
        for (n, name) in names.iter().enumerate() {
            if let Some(name) = name {
                self.add_col(name, &format!("nullIf(extractGroups({src}, {})[{}], '')", q(&out), n + 1), "x")?;
            }
        }
        Ok(())
    }

    fn c_regex(&mut self, rest: &str) -> R<()> {
        let m = REGEX_CMD.captures(rest).ok_or("regex syntax: regex [field=]\"pattern\"")?;
        let field = m.get(1).map_or("message", |f| f.as_str());
        let cond = format!("match({}, {})", string(&self.rf(field)?), q(&m[3]));
        self.wrap("*", &format!("WHERE {}{cond}", if m.get(2).map(|o| o.as_str()) == Some("!=") { "NOT " } else { "" }));
        Ok(())
    }

    fn c_bin(&mut self, rest: &str) -> R<()> {
        let mut p = Toks { t: lex_expr(rest)?, i: 0 };
        let (mut span, mut field, mut alias) = (None, None, None);
        while !p.done() {
            if let Some(o) = p.option(&["span", "bins", "minspan"]) {
                if o.0 == "span" {
                    span = Some(o.1);
                }
            } else if p.kw("AS") {
                alias = Some(p.name()?);
            } else {
                field = Some(p.name()?);
            }
        }
        let field = field.ok_or("bin syntax: bin [span=5m] <field> [AS new]")?;
        self.bucket(&field, span.as_deref(), alias.as_deref())
    }

    /// eventstats (whole partition) and streamstats (running, needs an order).
    fn c_window(&mut self, rest: &str, stream: bool) -> R<()> {
        let mut p = Toks { t: lex_expr(rest)?, i: 0 };
        let mut window = None;
        while let Some(o) = p.option(&["window", "current", "global", "allnum"]) {
            if o.0 == "window" {
                window = digits(&o.1).filter(|n| *n > 0).or(window);
            }
        }
        let aggs = self.agg_list(&mut p)?;
        let by = if p.kw("BY") { self.by_list(&mut p, &[])? } else { Vec::new() };
        let mut over = if by.is_empty() { String::new() } else { format!("PARTITION BY {}", idents(&by)?) };
        if stream {
            self.default_order();
            let osql = self.order_sql(&self.order)?;
            if osql.is_empty() {
                return Err("streamstats needs a known order (use sort first)".into());
            }
            let frame = match window { Some(w) => format!("{} PRECEDING", w - 1), None => "UNBOUNDED PRECEDING".to_string() };
            over += &format!(" ORDER BY {osql} ROWS BETWEEN {frame} AND CURRENT ROW");
        }
        let cols: Vec<String> = aggs.iter().map(|(sql, name, _)| Ok(format!("{sql} OVER ({over}) AS {}", ident(name)?))).collect::<R<_>>()?;
        self.wrap(&format!("*, {}", cols.join(", ")), "");
        for (_, name, typ) in &aggs {
            self.fields.set(name, *typ);
        }
        Ok(())
    }

    fn c_fillnull(&mut self, rest: &str) -> R<()> {
        let mut p = Toks { t: lex_expr(rest)?, i: 0 };
        let (mut value, mut names) = ("0".to_string(), Vec::new());
        while !p.done() {
            if p.peek(0).1.to_lowercase() == "value" && p.peek(1) == ("op", "=") {
                p.i += 2;
                value = p.next().1;
            } else {
                names.push(p.name()?);
            }
            p.is_op(",");
        }
        if names.is_empty() {
            names = self.fields.0.iter().filter(|f| f.1 == "x" || f.1 == "any").map(|f| f.0.clone()).collect();
        }
        let mut reps = Vec::new();
        for n in &names {
            let v = self.rf(n)?;
            let numeric = v.1 == "num" && SIGNED.is_match(&value);
            reps.push(format!("ifNull({}, {}) AS {}", if numeric { v.0.clone() } else { string(&v) }, if numeric { value.clone() } else { q(&value) }, ident(n)?));
            self.fields.set(if n == "_raw" { "message" } else { n }, if numeric { "num" } else { "str" });
        }
        if !reps.is_empty() {
            self.wrap(&format!("* REPLACE ({})", reps.join(", ")), "");
        }
        Ok(())
    }

    /// Group events by message template (numbers/ids masked) - no hand-written regex needed.
    fn c_patterns(&mut self, rest: &str) -> R<()> {
        let mut p = Toks { t: lex_expr(rest)?, i: 0 };
        let (mut limit, mut by) = (20, Vec::new());
        while !p.done() {
            if let Some(o) = p.option(&["limit"]) {
                limit = digits(&o.1).map_or(limit, |n| n.clamp(1, 500));
            } else if p.kw("BY") {
                by = self.by_list(&mut p, &["LIMIT"])?;
            } else {
                return Err("patterns syntax: patterns [by field, ...] [limit=N]".into());
            }
        }
        if !self.fields.has("message") || !self.fields.has("_time") {
            return Err("patterns needs the raw events (message and _time)".into());
        }
        if self.raw_scope && self.events && !self.fields.has("pattern") {
            self.extras.push(("pattern".into(), "pattern".into())); // template stored at ingest: a plain group-by
            self.fields.set("pattern", "str");
        } else {
            self.add_col("pattern", &format!("replaceRegexpAll(`message`, {}, '\\\\1<*>')", q(PATTERN_MASK)), "str")?;
        }
        let mut keys = by.clone();
        keys.push("pattern".to_string());
        let samples: Vec<&str> = ["host", "trace_id"].into_iter().filter(|f| self.fields.has(f) && !by.iter().any(|b| b == f)).collect();
        let extra: String = samples.iter().map(|f| format!(", argMax(`{f}`, `_time`) AS `sample_{f}`")).collect();
        let k = idents(&keys)?;
        self.wrap(
            &format!("{k}, count() AS `count`, min(`_time`) AS `first_seen`, max(`_time`) AS `last_seen`, argMax(`message`, `_time`) AS `sample`{extra}"),
            &format!("GROUP BY {k}\nORDER BY `count` DESC, `pattern`\nLIMIT {limit}"),
        );
        let mut f = Fields::default();
        for k in &keys {
            f.set(k, self.fields.get(k).unwrap_or("str"));
        }
        for (name, t) in [("count", "num"), ("first_seen", "time"), ("last_seen", "time"), ("sample", "str")] {
            f.set(name, t);
        }
        for s in samples {
            f.set(&format!("sample_{s}"), "str");
        }
        self.fields = f;
        self.raw_scope = false;
        self.events = false;
        self.order = vec![("count".to_string(), true)];
        self.limited = true;
        Ok(())
    }

    /// Compile `timechart`/`stats` straight off a rollup table when that is exact.
    fn try_rollup(&mut self, name: &str, rest: &str) -> R<bool> {
        if !["timechart", "stats"].contains(&name) || !self.base_uses.iter().all(|u| ROLLUP_DIMS.contains(&u.as_str())) || !self.extras.is_empty() {
            return Ok(false);
        }
        let timechart = name == "timechart";
        let mut p = Toks { t: lex_expr(rest)?, i: 0 };
        let (mut span, mut secs) = (None, 0);
        if timechart {
            while let Some(o) = p.option(&["span", "limit", "bins", "useother", "usenull"]) {
                if o.0 == "span" {
                    span = Some(o.1);
                }
            }
            secs = match &span {
                Some(s) => match span_seconds(s) { Ok(n) => n, Err(_) => return Ok(false) },
                None => self.step.unwrap_or(0),
            };
            if secs == 0 || secs % 60 != 0 {
                return Ok(false);
            }
        }
        let mut aggs: Vec<Agg> = Vec::new();
        while !p.done() && !p.at_kw(&["id"], &["BY"]) {
            let fname = p.next().1;
            let (f, mut arg) = (fname.to_lowercase(), None);
            if p.is_op("(") && !p.is_op(")") {
                arg = Some(p.next().1);
                if !p.is_op(")") {
                    return Ok(false);
                }
            }
            let (sql, default) = match (f.as_str(), arg.as_deref()) {
                ("count" | "c", None) => ("sum(c)", "count".to_string()),
                ("sum", Some("duration_ms")) => ("sum(s)", format!("{fname}(duration_ms)")),
                ("avg" | "mean", Some("duration_ms")) => ("(sum(s) / sum(c))", format!("{fname}(duration_ms)")),
                _ => return Ok(false),
            };
            aggs.push((sql.to_string(), if p.kw("AS") { p.name()? } else { default }, "num"));
            p.is_op(",");
        }
        let mut by: Vec<String> = Vec::new();
        if p.kw("BY") {
            while !p.done() {
                let b = p.next().1;
                if !ROLLUP_DIMS.contains(&b.as_str()) || by.contains(&b) {
                    return Ok(false);
                }
                by.push(b);
                p.is_op(",");
            }
        }
        if aggs.is_empty() || (timechart && by.len() > 1) {
            return Ok(false);
        }
        // hourly tables only when buckets are whole hours (timechart) or the range is long (stats)
        let hourly = if timechart { secs % 3600 == 0 } else { self.step.is_some_and(|s| s >= 3600) };
        let within = |dims: &[&str]| self.base_uses.iter().chain(&by).all(|n| dims.contains(&n.as_str()));
        let kind = if within(rollup('m').4) {
            if hourly { 'h' } else { 'm' }
        } else if within(rollup('d').4) && hourly {
            'd'
        } else {
            return Ok(false);
        };
        let wher: String = self.base_where.iter().filter(|w| *w != "1").map(|w| format!(" AND {w}")).collect();
        self.base_override = Some(rollup_base(kind, &wher));
        self.fields = Fields(vec![("_time".into(), "time"), ("c".into(), "num"), ("s".into(), "num")]);
        for d in rollup(kind).4 {
            self.fields.set(d, if *d == "status" { "num" } else { "str" });
        }
        self.raw_scope = false;
        if timechart {
            self.bucket("_time", span.as_deref(), None)?;
            by.insert(0, "_time".to_string());
        }
        self.group(&aggs, &by)?;
        Ok(true)
    }

    // -------------------------------------------------- driver
    fn compile(&mut self, text: &str) -> R<String> {
        let stages = split_pipes(text)?;
        let first = stages[0].as_str();
        self.c_search(if SEARCH_PREFIX.is_match(first) { &first[6..] } else { first }, true)?;
        for (n, st) in stages[1..].iter().enumerate() {
            if st.is_empty() {
                return Err("empty pipeline stage (stray '|')".into());
            }
            let (name, rest) = st.split_once(' ').unwrap_or((st, ""));
            let cmd = name.to_lowercase();
            if n == 0 && self.try_rollup(&cmd, rest)? {
                continue;
            }
            match cmd.as_str() {
                "search" => self.c_search(rest, false),
                "where" => self.c_where(rest),
                "eval" => self.c_eval(rest),
                "stats" => self.c_stats(rest),
                "chart" => self.c_chart(rest),
                "timechart" => self.c_timechart(rest),
                "top" => self.c_top(rest, false),
                "rare" => self.c_top(rest, true),
                "head" => self.c_head(rest, false),
                "tail" => self.c_head(rest, true),
                "reverse" => self.c_reverse(),
                "sort" => self.c_sort(rest),
                "table" => self.c_table(rest),
                "fields" => self.c_fields(rest),
                "rename" => self.c_rename(rest),
                "dedup" => self.c_dedup(rest),
                "rex" => self.c_rex(rest),
                "regex" => self.c_regex(rest),
                "bin" | "bucket" => self.c_bin(rest),
                "eventstats" => self.c_window(rest, false),
                "streamstats" => self.c_window(rest, true),
                "fillnull" => self.c_fillnull(rest),
                "patterns" => self.c_patterns(rest),
                _ => Err(format!("unsupported SPL command {}. Supported: {COMMANDS}", repr(name))),
            }?;
        }
        self.default_order();
        let osql = self.order_sql(&self.order)?;
        let cap = self.events && !self.limited; // raw events only; aggregates are never truncated
        if !osql.is_empty() || cap {
            let order = if osql.is_empty() { String::new() } else { format!("ORDER BY {osql}") };
            self.wrap("*", &format!("{order}{}", if cap { "\nLIMIT 1000" } else { "" }));
        }
        let mut cols = vec!["ts AS _time, service, level, host, status, duration_ms, trace_id, message".to_string()];
        for (n, expr) in &self.extras {
            cols.push(format!("{expr} AS {}", ident(n)?));
        }
        let wher: String = self.base_where.iter().filter(|w| *w != "1").map(|w| format!("\n  AND {w}")).collect();
        let base = format!("SELECT {}\nFROM logs\nWHERE $__timeFilter(ts){wher}", cols.join(", "));
        Ok(self.sql.replace(SRC, self.base_override.as_ref().unwrap_or(&base)))
    }
}

fn like_pattern(s: &str) -> String {
    s.replace('\\', "\\\\").replace('%', "\\%").replace('_', "\\_").replace('*', "%")
}

pub struct Compiled {
    pub sql: String,
    pub time_from: Option<Value>,
    pub time_to: Option<Value>,
}

/// `step` = the auto bucket size (seconds) for the query's time range, when the caller knows it.
pub fn compile_spl(text: &str, step: Option<i64>) -> R<Compiled> {
    let mut c = Compiler::new(step);
    let sql = c.compile(text.trim())?;
    Ok(Compiled { sql, time_from: c.time_from, time_to: c.time_to })
}

/// SQL starts with SELECT/WITH; everything else is treated as SPL.
pub fn is_spl(text: &str) -> bool {
    !IS_SQL.is_match(text)
}

#[cfg(test)]
mod tests {
    use super::*;

    // Exact parity with spl.py is checked on live data by fastlogs-rs/check.py; this is the offline smoke test.
    #[test]
    fn compiles() {
        let c = |s: &str| compile_spl(s, Some(300)).map(|c| c.sql);
        let s = c(r#"level=error "connection refused" host=payments-* user=42 | stats count, p95(duration_ms) AS p by service | sort -count"#).unwrap();
        assert!(s.contains("level = 'ERROR'") && s.contains("hasToken(message, 'connection') AND hasToken(message, 'refused')"), "{s}");
        assert!(s.contains(r"host ILIKE 'payments-%'") && s.contains("(attrs['user'] = '42')") && s.contains("quantile(0.95)(`duration_ms`) AS `p`"), "{s}");
        assert!(s.ends_with("ORDER BY `count` DESC"), "{s}");
        // rollup routing: 5-minute buckets on service/level come from logs_1m, hourly host counts from logs_1h_dims
        assert!(c("service=payments | timechart span=5m count by level").unwrap().contains("FROM logs_1m\n"));
        assert!(c("| timechart span=1h count by host").unwrap().contains("FROM logs_1h_dims\n"));
        assert!(!c("user=42 | timechart span=5m count").unwrap().contains("logs_1m"));
        assert!(c("| timechart count").unwrap().contains("INTERVAL $__interval second"));
        let s = c(r#"| rex "user (?<user>\d+) (x)" | eval a=if(duration_ms>5, "s", 1) | where a="s" | head 3"#).unwrap();
        assert!(s.contains(r"extractGroups(`message`, 'user (\\d+) (x)')[1]") && s.contains("if((`duration_ms` > 5), 's', toString(1))") && s.contains("LIMIT 3"), "{s}");
        assert_eq!(c("| stats count by service | patterns").unwrap_err(), "patterns needs the raw events (message and _time)");
        assert_eq!(c("error [search x]").unwrap_err(), "subsearches [...] are not supported");
        assert!(c("| transaction trace_id").unwrap_err().starts_with("unsupported SPL command 'transaction'. Supported: bin, bucket, chart"));
        assert!(c("| stats count by service | where nope > 1").unwrap_err().starts_with("unknown field 'nope' (available: service, count)"));
        assert!(c("| eval x=nosuchfn(1)").unwrap_err().starts_with("unsupported eval function nosuchfn() (supported: abs, case, ceil,"));
        assert_eq!(spl_time("1700000000").unwrap(), json!(1_700_000_000_000i64));
        assert_eq!(spl_time("11/14/2023:22:13:20").unwrap(), json!(1_700_000_000_000i64));
        assert_eq!(spl_time("@h").unwrap().as_i64().unwrap() % 3_600_000, 0);
        assert_eq!(span_seconds("5m").unwrap(), 300);
        assert!(is_spl("level=ERROR | stats count") && !is_spl("  WITH x AS (SELECT 1) SELECT 1"));
    }
}
