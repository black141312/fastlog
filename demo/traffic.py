"""The shop's users: a steady mix of requests, some of them a little unusual. Runs until killed."""
import itertools, sys, time, urllib.error, urllib.request

BASE = sys.argv[1]
ORDER = b'{"item": 2, "qty": 3}'
MIX = [("/items/1", {}, None), ("/search?q=tea", {}, None), ("/orders", {"Content-Type": "application/json"}, ORDER), ("/items/3", {}, None),
       ("/search?q=mug&exact", {}, None), ("/readme", {}, None), ("/orders", {"Content-Type": "application/json; charset=utf-8"}, ORDER),
       ("/items/99", {}, None), ("/search?q=co", {}, None), ("/readme", {"If-Modified-Since": "yesterday"}, None),
       ("/orders", {"Content-Type": "Application/JSON"}, ORDER)]  # the last one: the old mobile app
for path, headers, body in itertools.cycle(MIX):
    try:
        urllib.request.urlopen(urllib.request.Request(BASE + path, body, headers), timeout=5).read()
    except (urllib.error.URLError, OSError):
        pass
    time.sleep(0.05)
