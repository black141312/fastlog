"""SPL (Splunk Search Processing Language) -> ClickHouse SQL.

Each pipe stage becomes one nested SELECT over the previous one; ClickHouse pushes
filters down and prunes unused columns, so the nesting costs nothing at run time.

Fields that are not table columns are extracted from the message at search time
(`key=value` pairs), like Splunk's automatic field discovery.

Supported commands are listed in COMMANDS at the bottom; anything else raises SplError.
"""
from __future__ import annotations

import re
import time
from datetime import datetime, timezone

SRC = "\x00SRC\x00"
BASE_COLS = {  # field -> (expression on the logs table, type)
    "_time": ("ts", "time"), "service": ("service", "str"), "level": ("level", "str"),
    "host": ("host", "str"), "status": ("status", "num"), "duration_ms": ("duration_ms", "num"),
    "trace_id": ("trace_id", "str"), "message": ("message", "str"),
}
IGNORED_SEARCH_FIELDS = {"index", "source", "sourcetype", "splunk_server"}
UNITS = {"s": 1, "sec": 1, "secs": 1, "second": 1, "seconds": 1, "m": 60, "min": 60, "mins": 60, "minute": 60,
         "minutes": 60, "h": 3600, "hr": 3600, "hrs": 3600, "hour": 3600, "hours": 3600, "d": 86400, "day": 86400,
         "days": 86400, "w": 604800, "week": 604800, "weeks": 604800, "mon": 2592000, "month": 2592000}


# Long hex ids and number runs (incl. IPs, versions, durations) become <*> when templating messages.
PATTERN_MASK = r"(^|[_=:\s(\[,/])-?\d+(?:[.:]\d+)*|\b[0-9a-fA-F]{12,}\b|\d+(?:[.:]\d+)*"


class SplError(ValueError):
    pass


def q(s) -> str:
    return "'" + str(s).replace("\\", "\\\\").replace("'", "\\'") + "'"


def ident(name: str) -> str:
    if not re.fullmatch(r"[\w .%()\-:/]{1,64}", name):
        raise SplError(f"unsupported field name {name!r}")
    return "`" + name + "`"


def span_seconds(text: str) -> int:
    m = re.fullmatch(r"(\d+)([A-Za-z]*)", text)
    if not m or (m.group(2) and m.group(2).lower() not in UNITS):
        raise SplError(f"bad span {text!r} (use e.g. 30s, 5m, 1h, 1d)")
    return max(1, int(m.group(1)) * UNITS[m.group(2).lower() or "s"])


def spl_time(v: str) -> int | str:
    """Splunk time modifier -> epoch millis (or a string the engine can parse)."""
    v = v.strip()
    now = time.time()
    if v == "now":
        return int(now * 1000)
    m = re.fullmatch(r"(?:([+-])(\d+)([a-z]+))?(?:@([a-z]+))?", v)
    if m and (m.group(2) or m.group(4)):
        t = now
        if m.group(2):
            if m.group(3) not in UNITS:
                raise SplError(f"bad time unit in {v!r}")
            t += (1 if m.group(1) == "+" else -1) * int(m.group(2)) * UNITS[m.group(3)]
        if m.group(4):
            snap = UNITS.get(m.group(4))
            if snap not in (1, 60, 3600, 86400):
                raise SplError(f"snap-to @{m.group(4)} is not supported (use @s, @m, @h, @d)")
            t -= t % snap
        return int(t * 1000)
    if re.fullmatch(r"\d+(\.\d+)?", v):
        return int(float(v) * 1000)
    try:
        return int(datetime.strptime(v, "%m/%d/%Y:%H:%M:%S").replace(tzinfo=timezone.utc).timestamp() * 1000)
    except ValueError:
        return v  # ISO-8601 etc: engine.parse_time validates


# ------------------------------------------------------------------ lexing
def split_pipes(s: str) -> list[str]:
    parts, cur, quote, i = [], [], None, 0
    while i < len(s):
        c = s[i]
        if quote:
            cur.append(c)
            if c == "\\" and i + 1 < len(s):
                cur.append(s[i + 1])
                i += 1
            elif c == quote:
                quote = None
        elif c in "\"'":
            quote = c
            cur.append(c)
        elif c == "[":
            raise SplError("subsearches [...] are not supported")
        elif c == "|":
            parts.append("".join(cur).strip())
            cur = []
        else:
            cur.append(c)
        i += 1
    if quote:
        raise SplError("unterminated quote")
    parts.append("".join(cur).strip())
    return parts


def read_str(s: str, i: int) -> tuple[str, int]:
    quote, out, i = s[i], [], i + 1
    while i < len(s):
        if s[i] == "\\" and i + 1 < len(s) and s[i + 1] == quote:
            out.append(quote)
            i += 2
        elif s[i] == quote:
            return "".join(out), i + 1
        else:
            out.append(s[i])
            i += 1
    raise SplError("unterminated quote")


def lex_search(s: str) -> list[tuple[str, str]]:
    out, i = [], 0
    while i < len(s):
        c = s[i]
        if c.isspace():
            i += 1
        elif c == '"':
            val, i = read_str(s, i)
            out.append(("str", val))
        elif c in "(),":
            out.append(("op", c))
            i += 1
        else:
            m = re.match(r"!=|<=|>=|=|<|>", s[i:])
            if m:
                out.append(("op", m.group()))
            else:
                m = re.match(r'[^\s()=<>!,"]+', s[i:])
                if not m:
                    raise SplError(f"unexpected {c!r} in search")
                out.append(("word", m.group()))
            i += len(m.group())
    return out


_EXPR_TOK = re.compile(
    r"(?P<span>\d+[A-Za-z]+\b)|(?P<num>\d+\.\d+|\d+)|(?P<id>[A-Za-z_]\w*(?:\.[A-Za-z_]\w*)*)"
    r"|(?P<op>==|!=|<=|>=|[=<>+\-*/%.(),])")


def lex_expr(s: str) -> list[tuple[str, str]]:
    out, i = [], 0
    while i < len(s):
        c = s[i]
        if c.isspace():
            i += 1
        elif c == '"':
            val, i = read_str(s, i)
            out.append(("str", val))
        elif c == "'":
            val, i = read_str(s, i)
            out.append(("id", val))
        else:
            m = _EXPR_TOK.match(s, i)
            if not m:
                raise SplError(f"unexpected {c!r} near {s[i:i + 20]!r}")
            out.append((m.lastgroup, m.group()))
            i = m.end()
    return out


class Toks:
    def __init__(self, toks):
        self.t, self.i = toks, 0

    def peek(self, k=0):
        return self.t[self.i + k] if self.i + k < len(self.t) else ("end", "")

    def next(self):
        tok = self.peek()
        self.i += 1
        return tok

    def done(self):
        return self.i >= len(self.t)

    def op(self, *vals):
        k, v = self.peek()
        if k == "op" and v in vals:
            self.i += 1
            return v
        return None

    def kw(self, *words):
        k, v = self.peek()
        if k in ("id", "word") and v.upper() in words:
            self.i += 1
            return v.upper()
        return None

    def expect_op(self, v):
        if not self.op(v):
            raise SplError(f"expected {v!r} but found {self.peek()[1] or 'end of command'!r}")

    def name(self):
        k, v = self.next()
        if k not in ("id", "str", "word"):
            raise SplError(f"expected a field name, found {v or 'end of command'!r}")
        return v

    def option(self, *names):
        """Consume `name=value` if next; returns (name, value) or None."""
        k, v = self.peek()
        if k in ("id", "word") and v.lower() in names and self.peek(1) == ("op", "="):
            self.i += 2
            return v.lower(), self.next()[1]
        return None


# ------------------------------------------------------------------ typed SQL helpers
def N(x) -> str:
    """Coerce (sql, type) to a number."""
    sql, t = x
    if t in ("num", "bool"):
        return sql
    if t == "time":
        return f"toFloat64(toDateTime64({sql}, 3))"
    if t == "null":
        return "NULL"
    return f"toFloat64OrNull(toString({sql}))"


def S(x) -> str:
    sql, t = x
    return sql if t in ("str", "x", "null") else f"toString({sql})"


def unify(vals):
    """Make branch values type-compatible (if/case/coalesce)."""
    types = {t for _, t in vals if t != "null"}
    if len(types) <= 1 or types <= {"str", "x"}:
        return [v[0] for v in vals], (types.pop() if len(types) == 1 else "str")
    if types <= {"num", "bool"}:
        return [v[0] for v in vals], "num"
    return [S(v) for v in vals], "str"


def _strftime(a):
    fmt = a[1][0].replace("%M", "\x01").replace("%B", "%M").replace("\x01", "%i")
    src = a[0][0] if a[0][1] == "time" else f"toDateTime(toInt64({N(a[0])}))"
    return f"formatDateTime({src}, {fmt})", "str"


def _branch(fn):
    def f(a):
        vals, t = unify(a)
        return f"{fn}({', '.join(vals)})", t
    return f


def _if(a):
    vals, t = unify(a[1:])
    return f"if({a[0][0]}, {vals[0]}, {vals[1]})", t


def _case(a):
    if len(a) % 2:
        raise SplError("case() needs condition/value pairs")
    vals, t = unify(a[1::2])
    return "multiIf(" + ", ".join(f"{c[0]}, {v}" for c, v in zip(a[0::2], vals)) + ", NULL)", t


FUNCS = {  # name -> (min args, max args, builder)
    "if": (3, 3, _if), "case": (2, 40, _case),
    "coalesce": (1, 20, _branch("coalesce")), "nullif": (2, 2, lambda a: (f"nullIf({a[0][0]}, {a[1][0]})", a[0][1])),
    "isnull": (1, 1, lambda a: (f"isNull({a[0][0]})", "bool")),
    "isnotnull": (1, 1, lambda a: (f"isNotNull({a[0][0]})", "bool")),
    "null": (0, 0, lambda a: ("NULL", "null")),
    "true": (0, 0, lambda a: ("1", "bool")), "false": (0, 0, lambda a: ("0", "bool")),
    "len": (1, 1, lambda a: (f"lengthUTF8({S(a[0])})", "num")),
    "lower": (1, 1, lambda a: (f"lower({S(a[0])})", "str")), "upper": (1, 1, lambda a: (f"upper({S(a[0])})", "str")),
    "trim": (1, 1, lambda a: (f"trimBoth({S(a[0])})", "str")),
    "ltrim": (1, 1, lambda a: (f"trimLeft({S(a[0])})", "str")),
    "rtrim": (1, 1, lambda a: (f"trimRight({S(a[0])})", "str")),
    "substr": (2, 3, lambda a: (f"substringUTF8({S(a[0])}, {', '.join(N(x) for x in a[1:])})", "str")),
    "replace": (3, 3, lambda a: (f"replaceRegexpAll({S(a[0])}, {S(a[1])}, {S(a[2])})", "str")),
    "match": (2, 2, lambda a: (f"match({S(a[0])}, {S(a[1])})", "bool")),
    "like": (2, 2, lambda a: (f"like({S(a[0])}, {S(a[1])})", "bool")),
    "tostring": (1, 1, lambda a: (f"toString({a[0][0]})", "str")),
    "tonumber": (1, 1, lambda a: (N(a[0]), "num")),
    "round": (1, 2, lambda a: (f"round({', '.join(N(x) for x in a)})", "num")),
    "floor": (1, 1, lambda a: (f"floor({N(a[0])})", "num")), "ceil": (1, 1, lambda a: (f"ceil({N(a[0])})", "num")),
    "ceiling": (1, 1, lambda a: (f"ceil({N(a[0])})", "num")),
    "abs": (1, 1, lambda a: (f"abs({N(a[0])})", "num")), "sqrt": (1, 1, lambda a: (f"sqrt({N(a[0])})", "num")),
    "exp": (1, 1, lambda a: (f"exp({N(a[0])})", "num")), "ln": (1, 1, lambda a: (f"log({N(a[0])})", "num")),
    "log": (1, 2, lambda a: (f"log10({N(a[0])})" if len(a) == 1 else f"(log({N(a[0])}) / log({N(a[1])}))", "num")),
    "pow": (2, 2, lambda a: (f"pow({N(a[0])}, {N(a[1])})", "num")),
    "min": (1, 20, lambda a: (f"least({', '.join(N(x) for x in a)})", "num")),
    "max": (1, 20, lambda a: (f"greatest({', '.join(N(x) for x in a)})", "num")),
    "random": (0, 0, lambda a: ("rand()", "num")),
    "now": (0, 0, lambda a: ("toFloat64(now())", "num")), "time": (0, 0, lambda a: ("toFloat64(now64(3))", "num")),
    "strftime": (2, 2, _strftime),
    "md5": (1, 1, lambda a: (f"lower(hex(MD5({S(a[0])})))", "str")),
    "sha1": (1, 1, lambda a: (f"lower(hex(SHA1({S(a[0])})))", "str")),
    "sha256": (1, 1, lambda a: (f"lower(hex(SHA256({S(a[0])})))", "str")),
    "urldecode": (1, 1, lambda a: (f"decodeURLComponent({S(a[0])})", "str")),
    "cidrmatch": (2, 2, lambda a: (f"isIPAddressInRange({S(a[1])}, {S(a[0])})", "bool")),
    "split": (2, 2, lambda a: (f"splitByString({S(a[1])}, {S(a[0])})", "any")),
    "mvindex": (2, 2, lambda a: (f"arrayElement({a[0][0]}, toInt64({N(a[1])}) + 1)", "any")),
    "mvcount": (1, 1, lambda a: (f"length({a[0][0]})", "num")),
    "mvjoin": (2, 2, lambda a: (f"arrayStringConcat({a[0][0]}, {S(a[1])})", "str")),
    "isnum": (1, 1, lambda a: (f"isNotNull({N(a[0])})", "bool")),
}

NUM_AGGS = {"sum": "sum", "avg": "avg", "mean": "avg", "median": "median", "stdev": "stddevSamp",
            "stdevp": "stddevPop", "var": "varSamp", "varp": "varPop"}


# Rollup routing: `<filters> | timechart|stats count/sum/avg(duration_ms) [by ...]` is answered from a
# rollup table for whole minutes/hours plus raw rows for the two partial edge buckets, so the result
# is exact but reads thousands of rows instead of the whole range.
ROLLUPS = {  # kind -> (table, time column, truncation fn, ms to add before truncating, dimensions)
    "m": ("logs_1m", "minute", "toStartOfMinute", 59_999, ("service", "level")),
    "h": ("logs_1h", "hour", "toStartOfHour", 3_599_999, ("service", "level")),
    "d": ("logs_1h_dims", "hour", "toStartOfHour", 3_599_999, ("service", "host", "status")),
}


def rollup_base(kind: str, where: str) -> str:
    table, col, trunc, pad, dims = ROLLUPS[kind]
    lo, hi = f"{trunc}(addMilliseconds($__from, {pad}))", f"{trunc}($__to)"
    d = ", ".join(dims)
    return (f"SELECT toDateTime64({col}, 3, 'UTC') AS _time, {d}, count AS c, duration_sum AS s\nFROM {table}\n"
            f"WHERE {col} >= {lo} AND {col} < {hi}{where}\nUNION ALL\n"
            f"SELECT toDateTime64({trunc}(ts), 3, 'UTC') AS _time, {d}, toUInt64(1) AS c, toUInt64(duration_ms) AS s\nFROM logs\n"
            f"WHERE $__timeFilter(ts) AND (ts < {lo} OR ts >= {hi}){where}")


class Compiler:
    def __init__(self, step: int | None = None):
        self.step = step                      # auto bucket seconds for this time range, if known
        self.base_override = None
        self.base_uses: set[str] = set()      # fields the leading search filters on ("*text*" = free text)
        self.fields = {k: v[1] for k, v in BASE_COLS.items()}
        self.extras: dict[str, str] = {}      # auto-extracted fields: name -> expr on message
        self.base_where: list[str] = []
        self.inbase = False                   # compiling the leading search (refs resolve to table exprs)
        self.raw_scope = True                 # message still reachable -> unknown fields can be extracted
        self.events = True                    # still an event stream (no transforming command yet)
        self.order: list[tuple[str, bool]] = []   # (field, descending)
        self.limited = False
        self.sql = SRC
        self.time_from = self.time_to = None

    # -------------------------------------------------- field resolution
    def ref(self, name: str):
        if name == "_raw":
            name = "message"
        if name not in self.fields:
            if not self.raw_scope or not re.fullmatch(r"[A-Za-z_][\w.]*", name):
                raise SplError(f"unknown field {name!r} (available: {', '.join(self.fields)})")
            # key=value pairs are parsed once at ingest into the `attrs` map; no regex at query time
            self.extras[name] = f"nullIf(attrs[{q(name)}], '')"
            self.fields[name] = "x"
        if self.inbase:
            return (BASE_COLS[name][0] if name in BASE_COLS else self.extras[name]), self.fields[name]
        return ident(name), self.fields[name]

    def wrap(self, select: str = "*", tail: str = ""):
        self.sql = f"SELECT {select}\nFROM ({self.sql}\n){(chr(10) + tail) if tail else ''}"

    def add_col(self, name: str, sql: str, typ: str):
        ident(name)
        if name in self.fields:
            self.wrap(f"* REPLACE ({sql} AS {ident(name)})")
        else:
            self.wrap(f"*, {sql} AS {ident(name)}")
        self.fields[name] = typ

    def order_sql(self, order=None) -> str:
        order = self.order if order is None else order
        return ", ".join(f"{ident(f)} {'DESC' if d else 'ASC'}" for f, d in order if f in self.fields)

    def default_order(self):
        if not self.order and self.events and "_time" in self.fields:
            self.order = [("_time", True)]

    # -------------------------------------------------- expressions (eval / where)
    def compare(self, l, op, r):
        op = "=" if op == "==" else op
        if "null" in (l[1], r[1]):
            return f"({l[0]} {op} {r[0]})", "bool"
        if "num" in (l[1], r[1]) or "bool" in (l[1], r[1]):
            return f"({N(l)} {op} {N(r)})", "bool"
        if {l[1], r[1]} <= {"str", "x"} or l[1] == r[1] == "time":
            return f"({l[0]} {op} {r[0]})", "bool"
        return f"({S(l)} {op} {S(r)})", "bool"

    def expr(self, p: Toks):
        l = self.e_and(p)
        while p.kw("OR"):
            l = (f"({l[0]} OR {self.e_and(p)[0]})", "bool")
        return l

    def e_and(self, p):
        l = self.e_not(p)
        while p.kw("AND"):
            l = (f"({l[0]} AND {self.e_not(p)[0]})", "bool")
        return l

    def e_not(self, p):
        if p.kw("NOT"):
            return f"(NOT {self.e_not(p)[0]})", "bool"
        return self.e_cmp(p)

    def e_cmp(self, p):
        l = self.e_add(p)
        op = p.op("==", "=", "!=", "<=", ">=", "<", ">")
        if op:
            return self.compare(l, op, self.e_add(p))
        if p.kw("LIKE"):
            return f"like({S(l)}, {S(self.e_add(p))})", "bool"
        if p.kw("IN"):
            p.expect_op("(")
            vals = [self.e_add(p)]
            while p.op(","):
                vals.append(self.e_add(p))
            p.expect_op(")")
            return "(" + " OR ".join(self.compare(l, "=", v)[0] for v in vals) + ")", "bool"
        return l

    def e_add(self, p):
        l = self.e_mul(p)
        while True:
            op = p.op("+", "-", ".")
            if not op:
                return l
            r = self.e_mul(p)
            if op == "." or (op == "+" and l[1] == r[1] == "str"):
                l = (f"concat({S(l)}, {S(r)})", "str")
            else:
                l = (f"({N(l)} {op} {N(r)})", "num")

    def e_mul(self, p):
        l = self.e_unary(p)
        while True:
            op = p.op("*", "/", "%")
            if not op:
                return l
            l = (f"({N(l)} {op} {N(self.e_unary(p))})", "num")

    def e_unary(self, p):
        if p.op("-"):
            return f"(-{N(self.e_unary(p))})", "num"
        k, v = p.next()
        if k == "num":
            return v, "num"
        if k == "str":
            return q(v), "str"
        if (k, v) == ("op", "("):
            x = self.expr(p)
            p.expect_op(")")
            return x
        if k == "id":
            if p.op("("):
                args = []
                if not p.op(")"):
                    args.append(self.expr(p))
                    while p.op(","):
                        args.append(self.expr(p))
                    p.expect_op(")")
                fn = FUNCS.get(v.lower())
                if not fn:
                    raise SplError(f"unsupported eval function {v}() (supported: {', '.join(sorted(FUNCS))})")
                if not fn[0] <= len(args) <= fn[1]:
                    raise SplError(f"{v}() takes {fn[0]}{'' if fn[0] == fn[1] else '-' + str(fn[1])} arguments")
                return fn[2](args)
            return self.ref(v)
        raise SplError(f"unexpected {v or 'end of expression'!r} in expression")

    # -------------------------------------------------- search terms
    def text_match(self, term: str) -> str:
        msg = self.ref("message")[0]
        if set(term) <= {"*"}:
            return "1"
        self.base_uses.add("*text*")
        if "*" in term:
            pat = term.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_").replace("*", "%")
            return f"({msg} ILIKE {q('%' + pat + '%')})"
        toks = [t.lower() for t in re.findall(r"[A-Za-z0-9]+", term)]
        if not toks:
            return f"(position({msg}, {q(term)}) > 0)"
        idx = " AND ".join(f"hasToken({msg}, {q(t)})" for t in toks[:8])   # served by the text index
        if re.fullmatch(r"[A-Za-z0-9]+", term):
            if self.inbase:   # Splunk matches _raw, which would carry these fields too
                return f"({idx} OR level = {q(term.upper())} OR service = {q(term.lower())})"
            return f"({idx})"
        return f"({idx} AND positionCaseInsensitive({msg}, {q(term)}) > 0)"

    def field_cmp(self, name: str, op: str, kind: str, val: str) -> str:
        if name.lower() in IGNORED_SEARCH_FIELDS:
            return "1"
        sql, typ = self.ref(name)
        self.base_uses.add(name)
        if name == "level":
            val = val.upper()
        numeric = bool(re.fullmatch(r"-?\d+(\.\d+)?", val)) and kind != "str"
        if op in ("<", ">", "<=", ">="):
            if not numeric:
                return f"({S((sql, typ))} {op} {q(val)})"
            return f"({N((sql, typ))} {op} {val})"
        neg = op == "!="
        if "*" in val and kind != "str" or (kind == "str" and "*" in val):
            if set(val) <= {"*"}:
                return f"({sql} IS {'' if neg else 'NOT '}NULL)" if typ == "x" else ("0" if neg else "1")
            pat = val.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_").replace("*", "%")
            return f"({S((sql, typ))} {'NOT ' if neg else ''}ILIKE {q(pat)})"
        if typ == "num" and numeric:
            return f"({sql} {op} {val})"
        if typ == "time":
            return f"({N((sql, typ))} {op} {val if numeric else q(val)})"
        cond = f"({S((sql, typ))} {op} {q(val)})"
        if typ == "x" and not neg and self.inbase and name not in BASE_COLS:
            cond = f"(attrs[{q(name)}] = {q(val)})"     # plain map lookup: can use the bloom-filter index on values
        return cond

    def s_or(self, p):
        l = self.s_and(p)
        while p.kw("OR"):
            l = f"({l} OR {self.s_and(p)})"
        return l

    def s_and(self, p):
        parts = [self.s_not(p)]
        while not p.done() and p.peek() != ("op", ")") and not (p.peek()[0] == "word" and p.peek()[1].upper() == "OR"):
            p.kw("AND")
            parts.append(self.s_not(p))
        return "(" + " AND ".join(parts) + ")" if len(parts) > 1 else parts[0]

    def s_not(self, p):
        if p.kw("NOT"):
            return f"(NOT {self.s_not(p)})"
        if p.op("("):
            x = self.s_or(p)
            p.expect_op(")")
            return x
        k, v = p.next()
        if k == "str":
            return self.text_match(v)
        if k != "word":
            raise SplError(f"unexpected {v or 'end of search'!r} in search")
        op = p.op("=", "!=", "<=", ">=", "<", ">")
        if op:
            vk, vv = p.next()
            if vk not in ("word", "str"):
                raise SplError(f"expected a value after {v}{op}")
            if v in ("earliest", "latest"):
                setattr(self, "time_from" if v == "earliest" else "time_to", spl_time(vv))
                return "1"
            return self.field_cmp(v, op, vk, vv)
        if p.kw("IN"):
            p.expect_op("(")
            vals = []
            while not p.op(")"):
                vk, vv = p.next()
                if vk not in ("word", "str"):
                    raise SplError("bad IN (...) list")
                vals.append(self.field_cmp(v, "=", vk, vv))
                p.op(",")
            return "(" + " OR ".join(vals or ["0"]) + ")"
        return self.text_match(v)

    def c_search(self, rest: str, first: bool = False):
        p = Toks(lex_search(rest))
        if p.done():
            return
        self.inbase = first
        try:
            cond = self.s_or(p)
            if not p.done():
                raise SplError(f"unexpected {p.peek()[1]!r} in search")
        finally:
            self.inbase = False
        if first:
            self.base_where.append(cond)
        else:
            self.wrap("*", f"WHERE {cond}")

    # -------------------------------------------------- aggregations
    def agg(self, p: Toks):
        """One stats-style aggregation -> (sql, default name, type)."""
        fn = p.name()
        f = fn.lower()
        arg, argname = None, ""
        if p.op("("):
            if not p.op(")"):
                if p.peek() == ("id", "eval") and p.peek(1) == ("op", "("):
                    p.next(), p.next()
                    arg, argname = self.expr(p), "eval"
                    p.expect_op(")")
                else:
                    argname = p.name()
                    arg = self.ref(argname)
                p.expect_op(")")
        name = f"{fn}({argname})" if arg else fn
        if f in ("count", "c"):
            if arg is None:
                return "count()", "count", "num"
            return (f"countIf({arg[0]})" if argname == "eval" else f"count({arg[0]})"), name, "num"
        if arg is None:
            raise SplError(f"{fn} needs a field, e.g. {fn}(duration_ms)")
        a = arg[0]
        if f in ("dc", "distinct_count"):
            return f"uniqExact({a})", name, "num"
        if f == "estdc":
            return f"uniq({a})", name, "num"
        if f in NUM_AGGS:
            return f"{NUM_AGGS[f]}({N(arg)})", name, "num"
        if f in ("min", "max"):
            return (f"{f}({a})", name, "str") if arg[1] == "str" else (f"{f}({N(arg)})", name, "num")
        if f == "range":
            return f"(max({N(arg)}) - min({N(arg)}))", name, "num"
        m = re.fullmatch(r"(?:perc|p|exactperc|upperperc)(\d{1,2}(?:\.\d+)?)", f)
        if m:
            return f"quantile({float(m.group(1)) / 100})({N(arg)})", name, "num"
        has_t = "_time" in self.fields
        if f in ("first", "latest"):
            return (f"argMax({a}, `_time`)" if has_t else f"any({a})"), name, arg[1]
        if f in ("last", "earliest"):
            return (f"argMin({a}, `_time`)" if has_t else f"anyLast({a})"), name, arg[1]
        if f == "values":
            return f"arraySort(groupUniqArray(100)({a}))", name, "any"
        if f == "list":
            return f"groupArray(100)({a})", name, "any"
        if f == "mode":
            return f"topK(1)({a})[1]", name, arg[1]
        raise SplError(f"unsupported stats function {fn}()")

    def agg_list(self, p: Toks):
        aggs = []
        while not p.done() and not (p.peek()[0] == "id" and p.peek()[1].upper() in ("BY", "OVER")):
            sql, name, typ = self.agg(p)
            if p.kw("AS"):
                name = p.name()
            elif "(eval)" in name:
                raise SplError("an eval(...) aggregation needs a name: ... AS my_name")
            aggs.append((sql, name, typ))
            p.op(",")
        if not aggs:
            raise SplError("expected an aggregation, e.g. count, avg(duration_ms), p95(duration_ms)")
        return aggs

    def by_list(self, p: Toks, stop=()):
        """Field list after BY; `span=5m` buckets a time/numeric field. Returns field names."""
        names, span = [], None
        while not p.done() and not (p.peek()[0] == "id" and p.peek()[1].upper() in stop):
            o = p.option("span")
            if o:
                span = o[1]
            else:
                names.append(p.name())
                self.ref(names[-1])
            p.op(",")
        if span:
            target = "_time" if "_time" in names else names[0]
            self.bucket(target, span)
        return names

    def bucket(self, field: str, span: str | None, alias: str | None = None):
        sql, typ = self.ref(field)
        if typ == "time":
            secs = span_seconds(span) if span else "$__interval"
            new, ntyp = f"toStartOfInterval({sql}, INTERVAL {secs} second)", "time"
        else:
            if not span or not re.fullmatch(r"\d+", span):
                raise SplError(f"bin on numeric field {field} needs span=<number>")
            new, ntyp = f"(intDiv(toInt64({N((sql, typ))}), {span}) * {span})", "num"
        self.add_col(alias or field, new, ntyp)

    def group(self, aggs, by):
        nn = [f"{ident(b)} IS NOT NULL" for b in by if self.fields[b] in ("x", "any")]
        cols = [ident(b) for b in by] + [f"{sql} AS {ident(name)}" for sql, name, _ in aggs]
        self.wrap(", ".join(cols), (f"WHERE {' AND '.join(nn)}\n" if nn else "") +
                  (f"GROUP BY {', '.join(ident(b) for b in by)}" if by else ""))
        self.fields = {**{b: self.fields[b] for b in by}, **{name: typ for _, name, typ in aggs}}
        self.raw_scope = self.events = False
        self.order = [(b, False) for b in by]
        self.limited = False

    # -------------------------------------------------- commands
    def c_stats(self, rest):
        p = Toks(lex_expr(rest))
        aggs = self.agg_list(p)
        by = self.by_list(p) if p.kw("BY") else []
        self.group(aggs, by)

    def c_chart(self, rest):
        p = Toks(lex_expr(rest))
        aggs = self.agg_list(p)
        by = []
        if p.kw("OVER"):
            by += self.by_list(p, stop=("BY",))
        if p.kw("BY"):
            by += self.by_list(p)
        self.group(aggs, by)

    def c_timechart(self, rest):
        p = Toks(lex_expr(rest))
        span = None
        while True:
            o = p.option("span", "limit", "bins", "useother", "usenull")
            if not o:
                break
            span = o[1] if o[0] == "span" else span
        aggs = self.agg_list(p)
        by = [p.name()] if p.kw("BY") else []
        for b in by:
            self.ref(b)
        if "_time" not in self.fields:
            raise SplError("timechart needs _time (it was dropped by an earlier command)")
        self.bucket("_time", span)
        self.group(aggs, ["_time"] + by)

    def c_top(self, rest, rare=False):
        p = Toks(lex_expr(rest))
        limit, fields = 10, []
        while not p.done() and not p.kw("BY"):
            o = p.option("limit", "showperc", "showcount", "countfield", "percentfield")
            if o:
                limit = int(o[1]) if o[0] == "limit" and o[1].isdigit() else limit
            elif p.peek()[0] == "num" and not fields:
                limit = int(p.next()[1])
            else:
                fields.append(p.name())
                self.ref(fields[-1])
            p.op(",")
        by = self.by_list(p) if p.i and p.t[p.i - 1][1].upper() == "BY" else []
        if not fields:
            raise SplError("top/rare needs at least one field")
        keys = by + fields
        part = f"PARTITION BY {', '.join(ident(b) for b in by)}" if by else ""
        nn = " AND ".join(f"{ident(k)} IS NOT NULL" for k in keys if self.fields[k] in ("x", "any"))
        self.wrap(
            ", ".join(ident(k) for k in keys) + f", count() AS `count`, round(100 * count() / sum(count()) OVER ({part}), 2) AS `percent`",
            (f"WHERE {nn}\n" if nn else "") + f"GROUP BY {', '.join(ident(k) for k in keys)}\n"
            f"ORDER BY `count` {'ASC' if rare else 'DESC'}\nLIMIT {limit or 10000}" +
            (f" BY {', '.join(ident(b) for b in by)}" if by else ""))
        self.fields = {**{k: self.fields[k] for k in keys}, "count": "num", "percent": "num"}
        self.raw_scope = self.events = False
        self.order = [("count", not rare)]
        self.limited = True

    def c_where(self, rest):
        p = Toks(lex_expr(rest))
        cond = self.expr(p)
        if not p.done():
            raise SplError(f"unexpected {p.peek()[1]!r} in where")
        self.wrap("*", f"WHERE {cond[0]}")

    def c_eval(self, rest):
        p = Toks(lex_expr(rest))
        while True:
            name = p.name()
            p.expect_op("=")
            sql, typ = self.expr(p)
            self.add_col(name, sql, "any" if typ == "null" else "num" if typ == "bool" else typ)
            if not p.op(","):
                break
        if not p.done():
            raise SplError(f"unexpected {p.peek()[1]!r} in eval")

    def c_head(self, rest, tail=False):
        n = int(rest) if rest.strip().isdigit() else 10
        self.default_order()
        order = [(f, not d) for f, d in self.order] if tail else self.order
        if tail and not order:
            raise SplError("tail needs a known order (use sort first)")
        osql = self.order_sql(order)
        self.wrap("*", (f"ORDER BY {osql}\n" if osql else "") + f"LIMIT {n}")
        self.order, self.limited = order, True

    def c_reverse(self, rest):
        self.default_order()
        if not self.order:
            raise SplError("reverse needs a known order (use sort first)")
        self.order = [(f, not d) for f, d in self.order]

    def c_sort(self, rest):
        p = Toks(lex_expr(rest))
        limit, order = 10000, []
        o = p.option("limit")
        if o:
            limit = int(o[1])
        elif p.peek()[0] == "num":
            limit = int(p.next()[1])
        while not p.done():
            desc = False
            sign = p.op("+", "-")
            desc = sign == "-"
            name = p.name()
            if name.lower() in ("num", "str", "auto", "ip") and p.op("("):
                name = p.name()
                p.expect_op(")")
            elif name.lower() in ("desc", "d") and p.done() and order:
                order = [(f, not d) for f, d in order]
                break
            self.ref(name)
            order.append((name, desc))
            p.op(",")
        if not order:
            raise SplError("sort needs a field, e.g. sort -count")
        terms = []
        for f, d in order:
            col = ident(f)
            terms.append(f"{N((col, 'x')) if self.fields[f] == 'x' else col} {'DESC' if d else 'ASC'}")
        self.wrap("*", f"ORDER BY {', '.join(terms)}\nLIMIT {limit or 10000}")
        self.order, self.limited = order, True

    def c_table(self, rest, keep_scope=False):
        p = Toks(lex_expr(rest))
        names = []
        while not p.done():
            n = p.name()
            if n not in names:
                self.ref(n)
                names.append("message" if n == "_raw" else n)
            p.op(",")
        if not names:
            raise SplError("table needs field names")
        self.default_order()
        osql = self.order_sql()
        limit = "" if self.limited else "\nLIMIT 10000"
        self.wrap(", ".join(ident(n) for n in names), (f"ORDER BY {osql}{limit}" if osql else ""))
        self.limited = self.limited or bool(osql)
        self.fields = {n: self.fields[n] for n in names}
        self.order = [(f, d) for f, d in self.order if f in self.fields]
        self.raw_scope = "message" in self.fields
        self.events = self.events and "_time" in self.fields

    def c_fields(self, rest):
        rest = rest.strip()
        if rest.startswith("-"):
            names = [t[1] for t in lex_expr(rest[1:]) if t[0] in ("id", "str")]
            names = ["message" if n == "_raw" else n for n in names if n in self.fields or n == "_raw"]
            if names:
                self.wrap(f"* EXCEPT ({', '.join(ident(n) for n in names)})")
                for n in names:
                    self.fields.pop(n, None)
                self.raw_scope = self.raw_scope and "message" in self.fields
                self.order = [(f, d) for f, d in self.order if f in self.fields]
            return
        self.c_table(rest.lstrip("+"))

    def c_rename(self, rest):
        p = Toks(lex_expr(rest))
        while not p.done():
            old = p.name()
            if not p.kw("AS"):
                raise SplError("rename syntax: rename old AS new")
            new = p.name()
            sql, typ = self.ref(old)
            if new in self.fields:
                raise SplError(f"rename target {new!r} already exists")
            self.wrap(f"* EXCEPT ({sql}), {sql} AS {ident(new)}")
            self.fields = {(new if k == old else k): v for k, v in self.fields.items()}
            self.order = [((new if f == old else f), d) for f, d in self.order]
            p.op(",")

    def c_dedup(self, rest):
        p = Toks(lex_expr(rest))
        n = int(p.next()[1]) if p.peek()[0] == "num" else 1
        names = []
        while not p.done() and not p.kw("SORTBY"):
            if p.option("keepevents", "keepempty", "consecutive"):
                continue
            names.append(p.name())
            self.ref(names[-1])
            p.op(",")
        if not names:
            raise SplError("dedup needs a field")
        self.default_order()
        osql = self.order_sql()
        self.wrap("*", (f"ORDER BY {osql}\n" if osql else "") + f"LIMIT {n} BY {', '.join(ident(x) for x in names)}")

    def c_rex(self, rest):
        p = Toks(lex_expr(rest))
        field = "message"
        while True:
            o = p.option("field", "mode", "max_match")
            if not o:
                break
            if o[0] == "mode":
                raise SplError("rex mode=sed is not supported")
            field = o[1] if o[0] == "field" else field
        k, rx = p.next()
        if k != "str":
            raise SplError('rex syntax: rex [field=f] "regex with (?<name>...) groups"')
        src = S(self.ref(field))
        names, out, i, in_class = [], [], 0, False
        while i < len(rx):                                  # number the capture groups
            c = rx[i]
            if c == "\\":
                out.append(rx[i:i + 2])
                i += 2
                continue
            if c == "[":
                in_class = True
            elif c == "]":
                in_class = False
            elif c == "(" and not in_class:
                m = re.match(r"\(\?P?<([A-Za-z_]\w*)>", rx[i:])
                if m:
                    names.append(m.group(1))
                    out.append("(")
                    i += len(m.group())
                    continue
                if not rx.startswith("(?", i):
                    names.append(None)
            out.append(c)
            i += 1
        if not any(names):
            raise SplError("rex needs at least one named group: (?<name>...)")
        for n, name in enumerate(names, 1):
            if name:
                self.add_col(name, f"nullIf(extractGroups({src}, {q(''.join(out))})[{n}], '')", "x")

    def c_regex(self, rest):
        m = re.fullmatch(r'\s*(?:([\w.]+)\s*(!?=)\s*)?"((?:[^"\\]|\\.)*)"\s*', rest)
        if not m:
            raise SplError('regex syntax: regex [field=]"pattern"')
        cond = f"match({S(self.ref(m.group(1) or 'message'))}, {q(m.group(3))})"
        self.wrap("*", f"WHERE {'NOT ' if m.group(2) == '!=' else ''}{cond}")

    def c_bin(self, rest):
        p = Toks(lex_expr(rest))
        span, field, alias = None, None, None
        while not p.done():
            o = p.option("span", "bins", "minspan")
            if o:
                span = o[1] if o[0] == "span" else span
            elif p.kw("AS"):
                alias = p.name()
            else:
                field = p.name()
        if not field:
            raise SplError("bin syntax: bin [span=5m] <field> [AS new]")
        self.bucket(field, span, alias)

    def c_window(self, rest, stream=False):
        p = Toks(lex_expr(rest))
        window = None
        while True:
            o = p.option("window", "current", "global", "allnum")
            if not o:
                break
            window = int(o[1]) if o[0] == "window" and o[1].isdigit() and int(o[1]) > 0 else window
        aggs = self.agg_list(p)
        by = self.by_list(p) if p.kw("BY") else []
        over = f"PARTITION BY {', '.join(ident(b) for b in by)}" if by else ""
        if stream:
            self.default_order()
            osql = self.order_sql()
            if not osql:
                raise SplError("streamstats needs a known order (use sort first)")
            frame = f"{window - 1} PRECEDING" if window else "UNBOUNDED PRECEDING"
            over += f" ORDER BY {osql} ROWS BETWEEN {frame} AND CURRENT ROW"
        for sql, name, typ in aggs:
            ident(name)
        self.wrap("*, " + ", ".join(f"{sql} OVER ({over}) AS {ident(name)}" for sql, name, _ in aggs))
        self.fields.update({name: typ for _, name, typ in aggs})

    def c_fillnull(self, rest):
        p = Toks(lex_expr(rest))
        value, kind, names = "0", "num", []
        while not p.done():
            if p.peek()[1].lower() == "value" and p.peek(1) == ("op", "="):
                p.next(), p.next()
                kind, value = p.next()
            else:
                names.append(p.name())
            p.op(",")
        names = names or [f for f, t in self.fields.items() if t in ("x", "any")]
        reps = []
        for n in names:
            sql, typ = self.ref(n)
            numeric = typ == "num" and re.fullmatch(r"-?\d+(\.\d+)?", value)
            reps.append(f"ifNull({sql if numeric else S((sql, typ))}, {value if numeric else q(value)}) AS {ident(n)}")
            self.fields[n] = "num" if numeric else "str"
        if reps:
            self.wrap(f"* REPLACE ({', '.join(reps)})")

    def c_patterns(self, rest):
        """Group events by message template (numbers/ids masked) - no hand-written regex needed."""
        p = Toks(lex_expr(rest))
        limit, by = 20, []
        while not p.done():
            o = p.option("limit")
            if o:
                limit = max(1, min(int(o[1]), 500)) if o[1].isdigit() else limit
            elif p.kw("BY"):
                by = self.by_list(p, stop=("LIMIT",))
            else:
                raise SplError("patterns syntax: patterns [by field, ...] [limit=N]")
        if "message" not in self.fields or "_time" not in self.fields:
            raise SplError("patterns needs the raw events (message and _time)")
        if self.raw_scope and self.events and "pattern" not in self.fields:
            self.extras["pattern"] = "pattern"          # template stored at ingest: a plain group-by
            self.fields["pattern"] = "str"
        else:
            self.add_col("pattern", f"replaceRegexpAll(`message`, {q(PATTERN_MASK)}, '\\\\1<*>')", "str")
        keys = by + ["pattern"]
        extra = "".join(f", argMax({ident(f)}, `_time`) AS {ident('sample_' + f)}" for f in ("host", "trace_id")
                        if f in self.fields and f not in by)
        self.wrap(
            ", ".join(ident(k) for k in keys) + ", count() AS `count`, min(`_time`) AS `first_seen`, "
            "max(`_time`) AS `last_seen`, argMax(`message`, `_time`) AS `sample`" + extra,
            f"GROUP BY {', '.join(ident(k) for k in keys)}\nORDER BY `count` DESC, `pattern`\nLIMIT {limit}")
        self.fields = {**{k: self.fields[k] for k in keys}, "count": "num", "first_seen": "time", "last_seen": "time",
                       "sample": "str", **({"sample_host": "str"} if "sample_host" in extra else {}),
                       **({"sample_trace_id": "str"} if "sample_trace_id" in extra else {})}
        self.raw_scope = self.events = False
        self.order, self.limited = [("count", True)], True

    COMMANDS = {
        "search": c_search, "where": c_where, "eval": c_eval, "stats": c_stats, "chart": c_chart,
        "timechart": c_timechart, "top": c_top, "rare": lambda self, r: self.c_top(r, rare=True),
        "head": c_head, "tail": lambda self, r: self.c_head(r, tail=True), "reverse": c_reverse, "sort": c_sort,
        "table": c_table, "fields": c_fields, "rename": c_rename, "dedup": c_dedup, "rex": c_rex,
        "regex": c_regex, "bin": c_bin, "bucket": c_bin, "eventstats": c_window,
        "streamstats": lambda self, r: self.c_window(r, stream=True), "fillnull": c_fillnull,
        "patterns": c_patterns,
    }

    def try_rollup(self, name: str, rest: str) -> bool:
        """Compile `timechart`/`stats` straight off a rollup table when that is exact."""
        dims_a, dims_b = set(ROLLUPS["m"][4]), set(ROLLUPS["d"][4])
        if name not in ("timechart", "stats") or not self.base_uses <= dims_a | dims_b or self.extras:
            return False
        p = Toks(lex_expr(rest))
        span, secs = None, None
        if name == "timechart":
            while True:
                o = p.option("span", "limit", "bins", "useother", "usenull")
                if not o:
                    break
                span = o[1] if o[0] == "span" else span
            try:
                secs = span_seconds(span) if span else self.step
            except SplError:
                return False
            if not secs or secs % 60:
                return False
        aggs = []
        while not p.done() and not (p.peek()[0] == "id" and p.peek()[1].upper() == "BY"):
            fn = p.next()[1]
            f, arg = fn.lower(), None
            if p.op("("):
                if not p.op(")"):
                    arg = p.next()[1]
                    if not p.op(")"):
                        return False
            if f in ("count", "c") and arg is None:
                sql, default = "sum(c)", "count"
            elif f == "sum" and arg == "duration_ms":
                sql, default = "sum(s)", f"{fn}(duration_ms)"
            elif f in ("avg", "mean") and arg == "duration_ms":
                sql, default = "(sum(s) / sum(c))", f"{fn}(duration_ms)"
            else:
                return False
            aggs.append((sql, p.name() if p.kw("AS") else default, "num"))
            p.op(",")
        by = []
        if p.kw("BY"):
            while not p.done():
                b = p.next()[1]
                if b not in dims_a | dims_b or b in by:
                    return False
                by.append(b)
                p.op(",")
        if not aggs or (name == "timechart" and len(by) > 1):
            return False
        # hourly tables only when buckets are whole hours (timechart) or the range is long (stats)
        hourly = secs % 3600 == 0 if name == "timechart" else bool(self.step and self.step >= 3600)
        need = self.base_uses | set(by)
        if need <= dims_a:
            kind = "h" if hourly else "m"
        elif need <= dims_b and hourly:
            kind = "d"
        else:
            return False
        where = "".join(f" AND {w}" for w in self.base_where if w != "1")
        self.base_override = rollup_base(kind, where)
        self.fields = {"_time": "time", "c": "num", "s": "num",
                       **{d: ("num" if d == "status" else "str") for d in ROLLUPS[kind][4]}}
        self.raw_scope = False
        if name == "timechart":
            self.bucket("_time", span)
            by = ["_time"] + by
        self.group(aggs, by)
        return True

    # -------------------------------------------------- driver
    def compile(self, text: str) -> str:
        stages = split_pipes(text)
        first = stages[0]
        if re.match(r"(?i)search\b", first):
            first = first[6:]
        self.c_search(first, first=True)
        for n, st in enumerate(stages[1:]):
            if not st:
                raise SplError("empty pipeline stage (stray '|')")
            name, _, rest = st.partition(" ")
            if n == 0 and self.try_rollup(name.lower(), rest):
                continue
            fn = self.COMMANDS.get(name.lower())
            if not fn:
                raise SplError(f"unsupported SPL command {name!r}. Supported: {', '.join(sorted(self.COMMANDS))}")
            fn(self, rest)
        self.default_order()
        osql = self.order_sql()
        if osql or (self.events and not self.limited):
            cap = "\nLIMIT 1000" if self.events and not self.limited else ""   # raw events only; never truncate aggregates
            self.wrap("*", (f"ORDER BY {osql}" if osql else "") + cap)
        cols = ["ts AS _time, service, level, host, status, duration_ms, trace_id, message"]
        cols += [f"{expr} AS {ident(n)}" for n, expr in self.extras.items()]
        base = (f"SELECT {', '.join(cols)}\nFROM logs\nWHERE $__timeFilter(ts)"
                + "".join(f"\n  AND {w}" for w in self.base_where if w != "1"))
        return self.sql.replace(SRC, self.base_override or base)


def compile_spl(text: str, step: int | None = None) -> dict:
    """step = the auto bucket size (seconds) for the query's time range, when the caller knows it."""
    c = Compiler(step)
    sql = c.compile(text.strip())
    return {"sql": sql, "time_from": c.time_from, "time_to": c.time_to, "rollup": bool(c.base_override)}


def is_spl(text: str) -> bool:
    """SQL starts with SELECT/WITH; everything else is treated as SPL."""
    return not re.match(r"(?is)^\s*(select|with)\b", text)
