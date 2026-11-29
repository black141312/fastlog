"""Alerts on queries, plus the audit log. Both live in the small SQLite file next to the saved views.

An alert is a query (SPL or SQL) re-run on a schedule over a sliding window, and a condition on the
result. If the query returns several rows (e.g. `... | stats count by service`) each row is checked
on its own, so one alert can say "payments is over the threshold" without one alert per service:
the value is the last numeric column of the row and the label is its non-numeric columns.

State changes (ok -> firing, firing -> ok) are recorded in alert_events and, if the alert has a
webhook, POSTed there as JSON. Evaluation runs in a background thread of the server.
"""
from __future__ import annotations

import json
import operator
import re
import threading
import time
import urllib.request
from datetime import datetime, timezone

OPS = {">": operator.gt, ">=": operator.ge, "<": operator.lt, "<=": operator.le, "==": operator.eq, "!=": operator.ne}
_NUM = re.compile(r"^(Nullable\()?(U?Int|Float|Decimal)")


class AlertError(ValueError):
    pass


def _now() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")


class Alerts:
    def __init__(self, eng):
        self.eng = eng
        self.db = eng.meta
        self.lock = eng.meta_lock
        with self.lock:
            self.db.executescript("""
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
            """)
            self.db.commit()

    # ------------------------------------------------------------ alerts
    def create(self, name: str, query: str, op: str = ">", threshold: float = 0, time_from: str = "now-5m",
               interval_s: int = 60, webhook: str = "") -> dict:
        name = (name or "").strip()
        if not re.fullmatch(r"[\w .:()%\-]{1,64}", name):
            raise AlertError("alert name: 1-64 chars of letters, digits, space, . _ - : ( ) %")
        if op not in OPS:
            raise AlertError(f"op must be one of {' '.join(OPS)}")
        if webhook and not re.match(r"https?://", webhook):
            raise AlertError("webhook must be an http(s) URL")
        interval_s = max(5, min(int(interval_s), 86400))
        self._measure(query, time_from)          # must run and produce a number before it is saved
        with self.lock:
            self.db.execute(
                "INSERT INTO alerts (name, query, time_from, op, threshold, interval_s, webhook, created_at) "
                "VALUES (?,?,?,?,?,?,?,?) ON CONFLICT(name) DO UPDATE SET query=excluded.query, time_from=excluded.time_from, "
                "op=excluded.op, threshold=excluded.threshold, interval_s=excluded.interval_s, webhook=excluded.webhook, "
                "state='pending', firing='{}', last_error='', last_checked=0",
                (name, query, str(time_from), op, float(threshold), interval_s, webhook, _now()))
            self.db.commit()
        return self.check(name)

    def list(self) -> list[dict]:
        with self.lock:
            cur = self.db.execute("SELECT name, query, time_from, op, threshold, interval_s, webhook, enabled, state, firing, "
                                  "last_value, last_checked, since, last_error, created_at FROM alerts ORDER BY name")
            cols = [c[0] for c in cur.description]
            rows = [dict(zip(cols, r)) for r in cur]
        for r in rows:
            r["firing"] = json.loads(r["firing"])
            r["last_checked"] = datetime.fromtimestamp(r["last_checked"], timezone.utc).strftime("%Y-%m-%d %H:%M:%S") if r["last_checked"] else None
        return rows

    def get(self, name: str) -> dict:
        a = next((a for a in self.list() if a["name"] == name), None)
        if not a:
            raise AlertError(f"no alert named {name!r}")
        return a

    def delete(self, name: str) -> bool:
        with self.lock:
            n = self.db.execute("DELETE FROM alerts WHERE name = ?", (name,)).rowcount
            self.db.commit()
        return n > 0

    def events(self, limit: int = 100) -> list[dict]:
        with self.lock:
            cur = self.db.execute("SELECT ts, name, kind, value, firing, detail FROM alert_events ORDER BY id DESC LIMIT ?",
                                  (max(1, min(int(limit), 1000)),))
            return [{"ts": r[0], "name": r[1], "kind": r[2], "value": r[3], "firing": json.loads(r[4]), "detail": r[5]} for r in cur]

    def _measure(self, query: str, time_from: str) -> dict[str, float]:
        """Run the query over [time_from, now] -> {label: value} for every row with a numeric value."""
        r = self.eng.query(query, time_from, "now", limit=1000)
        nums = [i for i, c in enumerate(r["columns"]) if _NUM.match(c["type"])]
        if not nums or any(c["name"] == "message" for c in r["columns"]):   # raw log lines are not a measurement
            raise AlertError("the alert query must return a numeric column (e.g. `... | stats count` or `... | stats count by service`)")
        labels = [i for i in range(len(r["columns"])) if i not in nums]
        out = {}
        for row in r["rows"]:
            if row[nums[-1]] is not None:
                out[" · ".join(str(row[i]) for i in labels) or r["columns"][nums[-1]]["name"]] = float(row[nums[-1]])
        return out

    def check(self, name: str) -> dict:
        a = self.get(name)
        error, values = "", {}
        try:
            values = self._measure(a["query"], a["time_from"])
        except Exception as e:      # a broken query must not stop the other alerts
            error = str(e)[:300]
        firing = {k: v for k, v in values.items() if OPS[a["op"]](v, a["threshold"])}
        state = "error" if error else "firing" if firing else "ok"
        worst = (max if a["op"] in (">", ">=", "!=", "==") else min)(values.values(), default=None)
        changed = state != a["state"] and not (a["state"] == "pending" and state == "ok")
        since = _now() if state != a["state"] else a["since"]
        with self.lock:
            self.db.execute("UPDATE alerts SET state=?, firing=?, last_value=?, last_checked=?, since=?, last_error=? WHERE name=?",
                            (state, json.dumps(firing), worst, time.time(), since, error, name))
            if changed:
                kind = {"firing": "firing", "ok": "resolved", "error": "error"}[state]
                self.db.execute("INSERT INTO alert_events (ts, name, kind, value, firing, detail) VALUES (?,?,?,?,?,?)",
                                (_now(), name, kind, worst, json.dumps(firing), error))
            self.db.commit()
        out = self.get(name)
        if changed and a["webhook"]:
            self._notify(a["webhook"], out)
        return out

    def _notify(self, url: str, alert: dict) -> None:
        body = json.dumps({"alert": alert["name"], "state": alert["state"], "firing": alert["firing"], "value": alert["last_value"],
                           "condition": f"{alert['op']} {alert['threshold']:g} over {alert['time_from']}", "query": alert["query"],
                           "at": _now()}).encode()
        try:
            urllib.request.urlopen(urllib.request.Request(url, body, {"content-type": "application/json"}), timeout=5).read()
        except Exception as e:
            with self.lock:
                self.db.execute("UPDATE alerts SET last_error=? WHERE name=?", (f"webhook failed: {str(e)[:200]}", alert["name"]))
                self.db.commit()

    def run_forever(self, tick: float = 1.0) -> None:
        while True:
            try:
                with self.lock:
                    due = [r[0] for r in self.db.execute(
                        "SELECT name FROM alerts WHERE enabled = 1 AND ? - last_checked >= interval_s", (time.time(),))]
                for name in due:
                    self.check(name)
            except Exception as e:
                print("alert loop:", str(e)[:200], flush=True)
            time.sleep(tick)

    def start(self) -> None:
        threading.Thread(target=self.run_forever, daemon=True).start()

    # ------------------------------------------------------------ audit log
    def audit(self, who: str, channel: str, action: str, detail: str = "", rows: int | None = None,
              ms: float | None = None, ok: bool = True) -> None:
        with self.lock:
            self.db.execute("INSERT INTO audit (ts, who, channel, action, detail, rows, ms, ok) VALUES (?,?,?,?,?,?,?,?)",
                            (_now(), who, channel, action, detail[:1000], rows, ms, int(ok)))
            self.db.commit()

    def audit_log(self, limit: int = 200) -> list[dict]:
        with self.lock:
            cur = self.db.execute("SELECT ts, who, channel, action, detail, rows, ms, ok FROM audit ORDER BY id DESC LIMIT ?",
                                  (max(1, min(int(limit), 2000)),))
            return [dict(zip(("ts", "who", "channel", "action", "detail", "rows", "ms", "ok"), r)) for r in cur]
