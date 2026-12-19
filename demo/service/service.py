"""Shipment tracking API (made-up data) built on the bottle.py in this repository.

    LOG_FILE=/var/log/tracking-api.log PORT=8790 python service.py
"""
import json, logging, os, traceback

import bottle
from bottle import Bottle, HTTPError, request, response, static_file

logging.basicConfig(filename=os.environ.get("LOG_FILE"), level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("tracking")
app = Bottle()
ROOT = os.path.dirname(os.path.abspath(__file__))
PINCODES = {"411001": {"city": "Pune", "cod": True, "days": 2}, "560001": {"city": "Bengaluru", "cod": True, "days": 2},
            "110001": {"city": "Delhi", "cod": True, "days": 3}, "400001": {"city": "Mumbai", "cod": False, "days": 1},
            "781001": {"city": "Guwahati", "cod": False, "days": 5}}
SHIPMENTS = {f"AWB{100000 + i}": {"awb": f"AWB{100000 + i}", "status": s, "to": p} for i, (s, p) in enumerate(
    [("In transit", "411001"), ("Out for delivery", "560001"), ("Delivered", "110001"), ("Pickup scheduled", "400001")], 1)}


@app.hook("before_request")
def started():
    ctype = request.environ.get("CONTENT_TYPE", "")
    log.info("%s %s started%s", request.method, request.path, f" ({ctype})" if ctype else "")


@app.get("/shipments/<awb>")
def track(awb):
    if awb not in SHIPMENTS:
        raise HTTPError(404, "no such shipment")
    s = SHIPMENTS[awb]
    return {**s, "city": PINCODES[s["to"]]["city"]}


@app.get("/serviceability")
def serviceability():
    """?pincode=411001 answers for one pincode; the flag `cod` (no value) asks for cash-on-delivery service only."""
    code, cod_only = request.query.get("pincode", ""), "cod" in request.query
    p = PINCODES.get(code)
    return {"pincode": code, "serviceable": bool(p and (p["cod"] or not cod_only)), "days": p["days"] if p else None}


@app.post("/pickups")
def create_pickup():
    data = request.json
    p = PINCODES[data["pincode"]]
    return {"pickup": f"PU-{data['pincode']}-{len(SHIPMENTS) + 1}", "city": p["city"], "charge": round(40 + 12.5 * data["weight_kg"], 2)}


@app.get("/ratecard")
def ratecard():
    return static_file("ratecard.txt", root=ROOT, mimetype="text/plain")


@app.error(500)
def crashed(err):
    e, where = err.exception, ""
    if e is not None and e.__traceback__:
        f = traceback.extract_tb(e.__traceback__)[-1]
        where = f" ({os.path.basename(f.filename)}:{f.lineno} in {f.name})"
    log.error("%s %s failed: %s: %s%s", request.method, request.path, type(e).__name__, e, where)
    response.content_type = "application/json"
    return json.dumps({"error": "internal error"})


if __name__ == "__main__":
    bottle.run(app, host="127.0.0.1", port=int(os.environ.get("PORT", 8790)), quiet=True)
