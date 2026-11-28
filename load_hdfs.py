"""Load the real HDFS_v1 log (11M lines, loghub / Zenodo record 8196385) and time queries on it.

    FASTLOGS_DATA=/tmp/fastlogs-hdfs python load_hdfs.py /path/to/HDFS.log

Lines look like `081109 203615 148 INFO dfs.DataNode$PacketResponder: Received block blk_...`.
Timestamps are shifted so the newest line is "now" (the log covers ~38 hours in 2008).
"""
import json
import statistics
import sys
import time

from engine import Engine

path = sys.argv[1]
if "'" in path:
    sys.exit("path must not contain quotes")
eng = Engine()
if not eng.stats()["tables"].get("logs", {}).get("rows"):
    t0 = time.time()
    parsed = "parseDateTimeBestEffort(concat('20', substring(line, 1, 2), '-', substring(line, 3, 2), '-', substring(line, 5, 2), ' ', substring(line, 8, 2), ':', substring(line, 10, 2), ':', substring(line, 12, 2)), 'UTC')"
    mx = json.loads(eng.raw(f"SELECT toUnixTimestamp(max({parsed})) FROM file('{path}', 'LineAsString', 'line String')").data())["data"][0][0]
    shift = int(time.time()) - int(mx)
    eng.raw(f"""
        INSERT INTO logs (ts, service, level, host, message)
        SELECT toDateTime64({parsed} + {shift}, 3, 'UTC') + toIntervalMillisecond(rowNumberInAllBlocks() % 1000),
               'hdfs', splitByChar(' ', line)[4],
               replaceRegexpOne(splitByChar(' ', line)[5], '[$:].*', ''), line
        FROM file('{path}', 'LineAsString', 'line String')""", "Null")
    eng.raw("OPTIMIZE TABLE logs_1m FINAL", "Null")
    print(f"loaded in {time.time() - t0:.1f}s")
st = eng.stats()
logs = st["tables"]["logs"]
print(f"{logs['rows']:,} real HDFS lines, {logs['uncompressed_bytes'] / 1e9:.2f} GB raw -> {logs['disk_bytes'] / 1e9:.2f} GB on disk "
      f"incl. text index ({logs['uncompressed_bytes'] / logs['disk_bytes']:.1f}x); spans {st['min_ts']} .. {st['max_ts']}\n")
end = int(json.loads(eng.raw("SELECT toUnixTimestamp64Milli(max(ts)) FROM logs").data())["data"][0][0]) + 1
H = 3_600_000
CASES = [
    ("| timechart count by level", 40 * H),
    ("| stats count by host | sort -count", 40 * H),
    ("level=WARN | head 100", 40 * H),
    ("exception | stats count by host", 40 * H),
    ('"Got exception while serving" | head 50', 40 * H),
    ("blk_-1608999687919862906", 40 * H),
    ('PacketResponder terminating | timechart span=10m count', 6 * H),
    (r'"Received block" | rex "of size (?<size>\d+) from /(?<ip>[\d.]+)" | stats count, avg(size) AS avg_size by ip | sort -count | head 10', 6 * H),
    (r'| rex "blk_(?<blk>-?\d+)" | stats dc(blk) AS blocks', 1 * H),
    (r'level=WARN | rex "(?<what>Got exception while serving|Redundant addStoredBlock|PendingReplicationMonitor timed out)" | top what', 40 * H),
    ("size>60000000 | stats count", 1 * H),
]
print(f"{'SPL':78} {'range':>6} {'1st ms':>8} {'p50 ms':>8} {'rows':>7} {'scanned':>12}")
for spl, span in CASES:
    ts = []
    for _ in range(6):
        r = eng.query(spl, end - span, end, max_seconds=120)
        ts.append(r["stats"]["total_ms"])
    print(f"{spl[:78]:78} {span // H:>4}h {ts[0]:8.1f} {statistics.median(ts[1:]):8.1f} {len(r['rows']):7d} {r['stats']['rows_read']:12,}")
