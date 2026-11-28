import asyncio, time, json
from mcp.client.client import Client
async def main():
    async with Client("http://127.0.0.1:8765/mcp") as c:
        print("tools:", [t.name for t in (await c.list_tools()).tools])
        async def call(name, **a):
            t=time.perf_counter(); r=await c.call_tool(name, a); dt=(time.perf_counter()-t)*1000
            d=json.loads(r.content[0].text); print(f"\n{name}({a}) -> {dt:.0f} ms, {len(r.content[0].text):,} chars"); return d
        d=await call("diagnose", time_from="now-6h"); print("  ", d["summary"])
        s=next(x for x in d["services"] if x["status"]=="spiking"); p=s["top_error_patterns"][0]
        f=await call("find_errors", service=s["service"], time_from=s["spike_from"], time_to=s["spike_to"], limit=3)
        print("   total", f["total_errors"], [(x["count"], x["change"], x["pattern"]) for x in f["patterns"]])
        x=await call("log_context", at=p["last_seen"], host=p["sample_host"], before_s=20, after_s=5)
        print("  ", x["row_count"], "lines;", [(r[0][11:], r[2], r[7][:45]) for r in x["rows"][-3:]])
        l=await call("log_patterns", search="level=WARN", time_from="now-1h", limit=3); print("  ", [(x["count"], x["pattern"]) for x in l["patterns"]])
        b=await call("log_patterns", search="x | stats count"); print("  ", b)
asyncio.run(main())
