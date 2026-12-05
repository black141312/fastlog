"""Generate synthetic logs inside ClickHouse: `python seed.py [rows] [days]`.

Data ends at "now" so relative ranges (now-15m ...) work. A fake incident
(payments 5xx + latency spike, ~2h ago for 20 min) makes the charts worth looking at.
"""
import os
import re
import sys
import time

from engine import DEFAULT_VIEWS, Engine


RATE = int(os.environ.get("FASTLOGS_LIVE_RATE", "82"))  # rows/s of the live synthetic stream (82 ~ 50M rows / 7 days)


def gen_select(n: int, lo: int, span_ms: int, salt: int, inc_lo: int = 0, inc_hi: int = 0,
               inc_service: str = "payments", inc_err: int = 450, inc_slow: float = 9) -> str:
    """SELECT producing n synthetic rows (ts, service, level, host, status, duration_ms, trace_id, message)
    with ts uniformly in [lo, lo + span_ms) (epoch millis). Between inc_lo and inc_hi, inc_service gets
    inc_err errors per 1000 rows and inc_slow x latency."""
    if not re.fullmatch(r"[a-z-]+", inc_service):
        raise ValueError("bad service name")
    return f"""
    SELECT
        fromUnixTimestamp64Milli(t_ms, 'UTC') AS ts,
        service,
        multiIf(is_err, 'ERROR', r < 90, 'WARN', r < 260, 'DEBUG', 'INFO') AS level,
        concat(service, '-', toString(h % 6)) AS host,
        multiIf(is_err, [500, 502, 503, 504][1 + h % 4],
                r < 90, [400, 401, 404, 429][1 + h % 4],
                [200, 200, 200, 201, 204][1 + h % 5]) AS status,
        toUInt32(least(60000, exp(3.4 + 0.9 * norm) * if(incident, {float(inc_slow)}, 1) * if(service = 'search', 2.5, 1))) AS duration_ms,
        lower(hex(h)) AS trace_id,
        multiIf(
            is_err, concat(['upstream timeout calling ', 'connection refused to ', 'deadlock detected writing ',
                            'unhandled exception in handler for '][1 + bitShiftRight(h, 12) % 4],
                           ['postgres', 'redis', 'kafka', 'stripe-api', 'inventory-svc'][1 + bitShiftRight(h, 16) % 5],
                           ' after ', toString(1000 + h % 9000), 'ms retry=', toString(h % 4)),
            r < 90, concat(['rate limit exceeded for user ', 'invalid token for user ', 'slow query detected user ',
                            'cache miss storm key user '][1 + bitShiftRight(h, 12) % 4], toString(h % 50000)),
            concat(['GET', 'GET', 'POST', 'PUT', 'DELETE'][1 + bitShiftRight(h, 12) % 5], ' /api/v1/',
                   ['orders', 'users', 'cart', 'checkout', 'search', 'items'][1 + bitShiftRight(h, 16) % 6], '/',
                   toString(h % 100000), ' user=', toString(bitShiftRight(h, 7) % 50000), ' bytes=', toString(h % 20000))
        ) AS message
    FROM (
        SELECT
            cityHash64(number, {salt}) AS h,
            toInt64({lo} + cityHash64(number, {salt}, 1) % {span_ms}) AS t_ms,
            ['api-gateway', 'api-gateway', 'api-gateway', 'auth', 'auth', 'payments', 'orders', 'orders',
             'search', 'search', 'inventory', 'notifications', 'billing'][1 + bitShiftRight(h, 3) % 13] AS service,
            bitShiftRight(h, 24) % 1000 AS r,
            randNormal(0, 1) AS norm,
            service = '{inc_service}' AND t_ms BETWEEN {inc_lo} AND {inc_hi} AS incident,
            r < if(incident, {int(inc_err)}, 18) AS is_err
        FROM numbers_mt({n})
    )
    """


def insert_chunk(eng: Engine, n: int, lo: int, span_ms: int, salt: int, inc_lo: int = 0, inc_hi: int = 0,
                 inc_service: str = "payments", inc_err: int = 450, inc_slow: float = 9) -> None:
    """Insert n synthetic rows; see gen_select for the arguments."""
    eng.raw("INSERT INTO logs" + gen_select(n, lo, span_ms, salt, inc_lo, inc_hi, inc_service, inc_err, inc_slow), "Null")


def seed(eng: Engine, rows: int = 20_000_000, days: int = 7) -> None:
    now_ms = int(time.time() * 1000)
    start_ms = now_ms - days * 86_400_000
    # Incidents: one ~2h ago, and (when there is that much history) one 75 days back, to test old ranges.
    incidents = [(now_ms - 140 * 60_000, now_ms - 120 * 60_000)]
    if days > 76:
        old = now_ms - 75 * 86_400_000 - 5 * 3_600_000
        incidents.append((old, old + 20 * 60_000))
    per_chunk = rows // days
    t0 = time.time()
    for d in range(days):
        lo = start_ms + d * 86_400_000
        inc_lo, inc_hi = next((i for i in incidents if i[0] < lo + 86_400_000 and i[1] > lo), (0, 0))
        insert_chunk(eng, per_chunk, lo, 86_400_000, d, inc_lo, inc_hi)
        if days <= 30 or (d + 1) % 30 == 0 or d + 1 == days:
            print(f"  day {d + 1}/{days}: {per_chunk * (d + 1):,} rows  ({time.time() - t0:.1f}s)", flush=True)
    if not eng.cluster:   # Distributed tables cannot be optimized; shards merge their rollups in the background
        for t in ("logs_1m", "logs_1h", "logs_1h_dims"):
            eng.raw(f"OPTIMIZE TABLE {t} FINAL", "Null")
    for name, sql, chart, frm in DEFAULT_VIEWS:
        eng.save_view(name, sql, chart, frm, "now")
    dt = time.time() - t0
    print(f"seeded {rows:,} rows in {dt:.1f}s ({rows / dt / 1e6:.2f}M rows/s)")
    print(eng.stats())


if __name__ == "__main__":
    n = int(float(sys.argv[1])) if len(sys.argv) > 1 else 20_000_000
    days = int(sys.argv[2]) if len(sys.argv) > 2 else 7
    seed(Engine(), n, days)
