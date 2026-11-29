"""Evaluation set for the debugging tools: `FASTLOGS_DATA=<empty dir> python eval_debug.py`.

Builds 54 hours of quiet synthetic logs, plants incidents with known ground truth (which service,
when, how bad, how long) plus quiet control periods, then asks `diagnose` about a 2-hour range
around each one, as Claude would through MCP, and scores the answer:

  detected      the right service is reported as spiking (or, for latency, slow)
  clean         no other service is reported as spiking
  window        overlap between the reported spike window and the true one (intersection / union)
  patterns      error patterns are returned for the service

This measures the detector, not a language model. Its job is to show where the tool is blind.
"""
import statistics
import sys
import time

from engine import Engine
from seed import insert_chunk

eng = Engine()
if eng.stats()["tables"].get("logs", {}).get("rows"):
    sys.exit("FASTLOGS_DATA must point at an empty directory")
RATE, H, MIN = 30, 3_600_000, 60_000            # rows/s across all services
now = int(time.time() * 1000) // MIN * MIN
start = now - 54 * H
for i in range(11):                               # quiet baseline: ~1.8% errors everywhere
    insert_chunk(eng, RATE * 5 * 3600, start + i * 5 * H, 5 * H, 1000 + i)

SERVICES = ["payments", "orders", "auth", "search", "billing", "inventory", "notifications", "api-gateway"]
# (errors per 1000 requests during the incident, latency multiplier, minutes)
SHAPES = [(40, 1, 10), (80, 1, 10), (150, 1, 3), (150, 1, 10), (150, 1, 20), (300, 1, 3), (300, 1, 10), (300, 1, 20),
          (450, 9, 3), (450, 9, 10), (450, 9, 20), (80, 1, 20), (300, 9, 10), (150, 9, 10),
          (18, 9, 10), (18, 9, 20)]            # last two: latency only, error rate unchanged
cases = []
for k, (err, slow, mins) in enumerate(SHAPES):
    svc = SERVICES[k % len(SERVICES)]
    t = start + (2 + 3 * k) * H + (7 * k % 50) * MIN          # one every 3 h, at varying offsets
    # extra traffic for the incident window: same volume again, with the chosen service failing
    insert_chunk(eng, RATE * mins * 60, t, mins * MIN, 5000 + k, t, t + mins * MIN, svc, err, slow)
    cases.append({"service": svc, "from": t, "to": t + mins * MIN, "err": err, "slow": slow, "mins": mins,
                  "kind": "latency only" if err == 18 else "errors"})
for k in range(12):                               # quiet controls: 1-hour ranges in the gaps, clear of every incident
    t = start + (2 + 3 * k) * H + 90 * MIN
    cases.append({"service": None, "from": t, "to": t + 60 * MIN, "err": 0, "slow": 1, "mins": 0, "kind": "quiet"})
eng.raw("OPTIMIZE TABLE logs_1m FINAL", "Null")


def parse(ts: str) -> int:
    return int(time.mktime(time.strptime(ts, "%Y-%m-%d %H:%M:%S")) - time.timezone) * 1000


print(f"{'truth':34} {'observed err%':>13} {'detected':>9} {'clean':>6} {'window':>7} {'patterns':>9} {'ms':>6}")
rows = []
for c in cases:
    lo, hi = (c["from"] - 50 * MIN, c["from"] + 70 * MIN) if c["service"] else (c["from"], c["to"])
    t0 = time.perf_counter()
    d = eng.diagnose(lo, hi)
    ms = (time.perf_counter() - t0) * 1000
    spiking = {s["service"]: s for s in d["services"] if s["status"] in ("spiking", "slow")}
    hit = spiking.get(c["service"])
    others = [s for s in spiking if s != c["service"]]
    iou = None
    if hit:
        a, b = parse(hit.get("spike_from") or hit["slow_from"]), parse(hit.get("spike_to") or hit["slow_to"])
        inter = max(0, min(b, c["to"]) - max(a, c["from"]))
        iou = inter / (max(b, c["to"]) - min(a, c["from"]))
    observed = (18 + c["err"]) / 20 if c["service"] else None      # half the window's traffic is the incident
    truth = f"{c['service']} {c['err']}/1000 x{c['slow']} {c['mins']}m" if c["service"] else "quiet period"
    rows.append({**c, "hit": bool(hit), "clean": not others, "iou": iou, "ms": ms, "patterns": bool(hit and hit.get("top_error_patterns"))})
    print(f"{truth:34} {('%.1f' % observed) if observed else '-':>13} {(hit['status'] if hit else 'NO') if c['service'] else '-':>9} "
          f"{'yes' if not others else 'NO: ' + ','.join(others):>6} {('%.2f' % iou) if iou is not None else '-':>7} "
          f"{('yes' if rows[-1]['patterns'] else 'no') if c['service'] else '-':>9} {ms:6.0f}")

err = [r for r in rows if r["kind"] == "errors"]
strong = [r for r in err if r["err"] >= 150]
weak = [r for r in err if r["err"] < 150]
lat = [r for r in rows if r["kind"] == "latency only"]
quiet = [r for r in rows if r["kind"] == "quiet"]
ious = [r["iou"] for r in rows if r["iou"] is not None]
print(f"""
error incidents, service error rate >= 8% : {sum(r['hit'] for r in strong)}/{len(strong)} detected
error incidents, service error rate 3-5%   : {sum(r['hit'] for r in weak)}/{len(weak)} detected
latency-only incidents (errors unchanged)  : {sum(r['hit'] for r in lat)}/{len(lat)} detected
quiet periods with a false alarm           : {sum(not r['clean'] for r in quiet)}/{len(quiet)}
incident ranges blaming a wrong service    : {sum(not r['clean'] for r in rows if r['service'])}/{len(rows) - len(quiet)}
spike window overlap (when detected)       : median {statistics.median(ious):.2f}, worst {min(ious):.2f}
error patterns returned (error incidents)  : {sum(r['patterns'] for r in err if r['hit'])}/{sum(r['hit'] for r in err)}
diagnose latency                           : median {statistics.median(r['ms'] for r in rows):.0f} ms""")
