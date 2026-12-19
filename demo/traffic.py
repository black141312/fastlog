"""The tracking API's callers: a steady mix of requests, some of them a little unusual. Runs until killed."""
import itertools, sys, time, urllib.error, urllib.request

BASE = sys.argv[1]
PICKUP = b'{"pincode": "560001", "weight_kg": 3}'
MIX = [("/shipments/AWB100001", {}, None), ("/serviceability?pincode=411001", {}, None), ("/pickups", {"Content-Type": "application/json"}, PICKUP),
       ("/shipments/AWB100003", {}, None), ("/serviceability?pincode=400001&cod", {}, None),  # a checkout page asking for cash on delivery
       ("/ratecard", {}, None), ("/pickups", {"Content-Type": "application/json; charset=utf-8"}, PICKUP),
       ("/shipments/AWB999999", {}, None), ("/serviceability?pincode=781001", {}, None),
       ("/ratecard", {"If-Modified-Since": "yesterday"}, None),  # a partner's old integration
       ("/pickups", {"Content-Type": "Application/JSON"}, PICKUP)]  # the old mobile app
for path, headers, body in itertools.cycle(MIX):
    try:
        urllib.request.urlopen(urllib.request.Request(BASE + path, body, headers), timeout=5).read()
    except (urllib.error.URLError, OSError):
        pass
    time.sleep(0.05)
