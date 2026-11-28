"""Log search (the Search tab) performance: `FASTLOGS_DATA=... python bench_search.py` (server stopped).

For each search and time range: time to the first 100 lines (what the user sees first), time for the
hit timeline + filter counts (loaded alongside), and paging to older results. Every case runs once
cold in this process, then the median of 3 warm runs is reported.
"""
import json
import statistics
import time

from engine import Engine  # noqa: E402

eng = Engine()
st = eng.stats()["tables"]["logs"]
end = int(json.loads(eng.raw("SELECT toUnixTimestamp64Milli(max(ts)) FROM logs").data())["data"][0][0]) + 1
print(f"logs: {st['rows']:,} rows, {st['disk_bytes'] / 1e9:.1f} GB, {st['parts']} parts\n")
H, D = 3_600_000, 86_400_000
RANGES = [("1 h", H), ("24 h", D), ("7 d", 7 * D), ("30 d", 30 * D), ("1 year", 365 * D)]
SEARCHES = [
    ("(everything)", ""),
    ("common word", "timeout"),
    ("two words", "deadlock kafka"),
    ("exact phrase", '"connection refused to redis"'),
    ("word + filters", "timeout service=payments NOT redis"),
    ("filters only", "level=ERROR service=payments"),
    ("wildcard", "host=payments-* status>=500"),
    ("rare id (token)", "48213"),
    ("search-time field", "user=42"),
    ("no match", "zzznotthere"),
]


def med(fn, n=3):
    fn()
    xs = []
    for _ in range(n):
        t0 = time.perf_counter()
        r = fn()
        xs.append((time.perf_counter() - t0) * 1000)
    return statistics.median(xs), r


worst_lines = worst_agg = 0.0
for rname, span in RANGES:
    f = end - span
    print(f"=== last {rname}")
    print(f"    {'search':20} {'hits':>13} {'first 100 lines':>16} {'timeline+filters':>17} {'next page':>10}")
    for name, q in SEARCHES:
        try:
            lm, r = med(lambda: eng.search(q, f, end, parts=("lines",)))
            am, a = med(lambda: eng.search(q, f, end, parts=("histogram", "facets")))
        except Exception as e:   # e.g. the 5 s query cap
            print(f"    {name:20} FAILED: {str(e)[:70]}")
            continue
        rows = r["lines"]["rows"]
        pm = None
        if r["lines"]["has_more"]:
            cur = {"ts": rows[-1][0], "trace_id": rows[-1][6]}
            pm, _ = med(lambda: eng.search(q, f, end, before=cur, parts=("lines",)))
        worst_lines, worst_agg = max(worst_lines, lm), max(worst_agg, am)
        print(f"    {name:20} {a['total']:13,} {lm:13.0f} ms {am:14.0f} ms {('%7.0f ms' % pm) if pm is not None else '         -'}")
    print()
print(f"slowest: first lines {worst_lines:.0f} ms, timeline+filters {worst_agg:.0f} ms")
