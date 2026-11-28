# fastlogs — POC: sub-second log analytics (Splunk-style) with an MCP front door

Give it a query + a time range → get a graph, save it as a view, and do the same from any
MCP client (Claude Code, etc.). Self-contained; nothing here touches the rest of the repo.

![UI](docs/screenshot.png)

## Splunk search (SPL)

Type Splunk SPL instead of SQL anywhere (UI, saved views, MCP `splunk_search`). `spl.py` translates
it to one ClickHouse query — each pipe stage becomes a nested SELECT — so it runs at the same speed.
Anything not starting with `SELECT`/`WITH` is treated as SPL; the UI shows the generated SQL.

![SPL](docs/screenshot-spl.png)

```
error timeout                                             # bare terms, case-insensitive, text index
level=ERROR "connection refused" host=payments-* NOT service=auth
earliest=-30m@m status>=500 service IN (payments, orders) | head 20
status>=500 | timechart span=1m count by service
| stats count, dc(host), avg(duration_ms) AS avg_ms, p95(duration_ms) by service, level
level=ERROR | rex "(?<dep>postgres|redis|kafka) after (?<ms>\d+)ms" | stats count, avg(ms) by dep | sort -count
bytes>19000 | top limit=5 user by service                 # user=, bytes= auto-extracted from the message
| eval slow=if(duration_ms>500,1,0) | stats sum(slow) AS slow, count AS n by service | eval pct=round(100*slow/n,2) | where pct>1
| stats count by service | eventstats sum(count) AS total | eval share=round(100*count/total,1)
```

**Supported**

- Search: terms, `"phrases"`, `*` wildcards, `field=value`, `!= < > <= >=`, `IN (...)`, `AND / OR / NOT`, parentheses, `earliest=` / `latest=` (relative, `@s/@m/@h/@d` snap, epoch, `MM/DD/YYYY:HH:MM:SS`).
- Fields: `_time, service, level, host, status, duration_ms, trace_id, message` (`_raw`). Any other name is extracted at search time from `key=value` in the message, like Splunk's field discovery.
- Commands: `search where eval stats chart timechart top rare head tail sort reverse table fields rename dedup rex regex bin/bucket eventstats streamstats fillnull`.
- Stats functions: `count, count(eval(...)), dc, estdc, sum, avg, min, max, median, mode, range, stdev, var, perc<N>/p<N>, first, last, earliest, latest, values, list`.
- Eval functions: `if case coalesce nullif isnull isnotnull len lower upper trim substr replace match like tostring tonumber round floor ceil abs sqrt pow exp ln log min max strftime now time random md5 sha1 sha256 urldecode cidrmatch split mvindex mvcount mvjoin`.

**Not supported (this is a core subset, not all of SPL)**

- Subsearches `[...]`, `join`, `append`, `lookup`/`inputlookup`, `transaction`, `spath`, `mvexpand`, `xyseries`/`untable`, `addtotals`, `tstats`, `map`, macros, data models, `rex mode=sed`. They raise a clear error rather than returning wrong results.
- Known differences: `chart`/`timechart ... by` return long format (one row per group) rather than pivoted columns — the UI still draws one line per group; events default to newest 1000; field *values* in `field=value` are case-sensitive (level is upper-cased for you); wildcards in bare terms match substrings; `timechart` always scans raw logs (no automatic rollup yet).

`python test_spl.py` runs 62 checks: 48 SPL queries execute, 8 are compared row-for-row with hand-written SQL, 6 unsupported constructs are rejected.

## Verdict: ClickHouse

| Need | Why ClickHouse fits |
|---|---|
| Time-range queries < 1 s | Columnar MergeTree, data sorted on disk + partitioned by day → a range query reads only the matching slices |
| Dashboards over days/weeks | Materialized views maintain rollups at insert time → graphs read thousands of rows, not billions |
| Splunk-like text search | Native inverted (`text`) index on `message`; `hasToken()` skips non-matching blocks |
| Cheap retention | 10–30× compression typical on real logs; TTL to move old days to S3 |
| MCP / "just give the query" | Plain SQL over HTTP — LLMs already write it well |

Alternatives considered (from general knowledge, **not benchmarked here**):

- **Elasticsearch / OpenSearch** — best free-text relevance, but aggregations are slower and storage is several times larger. Pick only if search ranking matters more than analytics.
- **Loki** — cheapest ingest, but it only indexes labels; analytics over a wide range are brute-force scans. Misses the 1 s goal.
- **DuckDB** — great embedded engine, but single-writer and no cluster story for continuous ingest.
- **Quickwit / VictoriaLogs / OpenObserve** — good log-specific products; weaker for arbitrary SQL analytics and saved views.
- **Druid / Pinot** — comparable speed, much more operational overhead.

ClickHouse is also what most of the newer observability stacks are built on (SigNoz, ClickStack/HyperDX, Cloudflare and Uber's logging platforms).

## Architecture

```
 apps / agents ──► OTel Collector / Vector ──► (Kafka, optional buffer) ──► ClickHouse
                                                                             │
                                               logs      raw, ORDER BY (service, level, ts), PARTITION BY day,
                                                         text index on message
                                               logs_1m   1-minute rollup, kept current by a materialized view
                                                                             │
                                                       fastlogs query layer  (this POC: engine.py)
                                                       • every query must carry $__timeFilter → bounded scan
                                                       • auto bucket size (~300 points) and auto rollup choice
                                                       • read-only, 5 s / 5000-row caps
                                                       • saved views (SQL + range + chart type)
                                                        ┌────────────┴────────────┐
                                                   Web UI (graph)            MCP server (/mcp)
```

The POC runs ClickHouse **embedded** via [chDB](https://github.com/chdb-io/chdb) so there is no
infra to stand up. The schema and SQL are unchanged on a real ClickHouse server; only
`Engine.raw/query` would switch to an HTTP client.

Three things do the work for speed:

1. **Time-bounded by construction** — queries without `$__timeFilter(...)` are rejected, so nothing scans all history by accident (important when an LLM writes the SQL).
2. **Sort key + daily partitions** — a 15-minute window touches one partition and a few granules per service/level.
3. **Rollup table** — any chart whose bucket is ≥ 1 minute is answered from `logs_1m`.

## Measured (this container: 4 vCPU, 15 GB RAM, 50 M rows, 1.63 GB on disk)

`python bench.py`, 15 runs each, warm, end-to-end through the same code path as UI/MCP:

| Query | Range | p50 ms | max ms | Rows scanned |
|---|---|---:|---:|---:|
| count by level (rollup) | 24 h | 8 | 36 | 298 k |
| error rate by service (rollup) | 6 h | 8 | 50 | 257 k |
| p95 latency by service (rollup, t-digest merge) | 7 d | 295 | 302 | 323 k |
| count by service, 10 s buckets (raw) | 15 m | 8 | 10 | 378 k |
| p99, one service (raw) | 30 m | 7 | 7 | 66 k |
| group by host, all rows (raw) | 24 h | 41 | 45 | 7.2 M |
| text search `deadlock kafka` | 1 h | 13 | 16 | 279 k |
| text search, rare token | 7 d | 58 | 73 | 5.1 M |
| latest 100 lines, one service | 15 m | 10 | 10 | 115 k |

SPL queries on the same data (translated on the fly):

| SPL | Range | p50 ms | max ms | Rows scanned |
|---|---|---:|---:|---:|
| `error timeout` | 1 h | 16 | 20 | 721 k |
| `level=ERROR \| stats count by service` | 24 h | 10 | 11 | 680 k |
| `status>=500 \| timechart count by service` | 24 h | 15 | 17 | 7.2 M |
| `\| timechart span=1h count by level` (full scan) | 7 d | 311 | 318 | 50 M |
| `\| stats count, p95(duration_ms) by host` | 24 h | 48 | 66 | 7.2 M |
| `bytes>19000 \| stats ... by service` (extracted field) | 1 h | 46 | 72 | 589 k |
| `user=42 \| head 20` (extracted field) | 7 d | 398 | 424 | 20.5 M |
| `level=ERROR \| rex ... \| stats count, avg(ms) by dep` | 24 h | 69 | 76 | 680 k |

MCP tool calls over HTTP measured 10–50 ms round trip. Ingest (synthetic, generated in-engine,
including the text index and rollup): ~0.58 M rows/s.

Caveats: data is synthetic (low-entropy messages; real logs compress differently — here only 2.9×
because of random IDs), single node, warm cache, no concurrent load test. Cold-cache and
billions-of-rows behaviour need a real ClickHouse server to validate.

## Run

```bash
cd poc/fastlogs
python -m venv .venv && .venv/bin/pip install -r requirements.txt
.venv/bin/python seed.py 2e7 7        # 20M rows over 7 days (~35 s); 5e7 for the numbers above
.venv/bin/python server.py            # UI http://127.0.0.1:8765  ·  MCP http://127.0.0.1:8765/mcp
.venv/bin/python bench.py             # stop the server first (chDB is single-process)
```

The server appends ~80 synthetic rows/s while running so `now-15m` always has data
(`FASTLOGS_LIVE=0` to disable). The seed plants an incident — payments 5xx + latency spike,
about 2 h before seeding — visible in the "5xx error rate" and "p95 latency" views.

### UI

Type SPL or SQL, pick a range (presets or `now-6h`, ISO, epoch), Ctrl/⌘+Enter. Chart type is inferred:
first DateTime column = x, String columns = series, numeric columns = values; no time column →
bar; otherwise table. "Save view" stores SQL + range + chart type; "Copy link" gives a shareable
URL with the query encoded in it.

Macros: `$__timeFilter(col)` (required), `$__bucket(col)`, `$__interval`, `$__from`, `$__to`.

### MCP

```bash
claude mcp add --transport http fastlogs http://127.0.0.1:8765/mcp
```

| Tool | Purpose |
|---|---|
| `timeseries` | metric (count, errors, error_rate_pct, avg/p50/p95/p99 duration) by service/level over a range |
| `search_logs` | newest-first lines, token search + service/level filters |
| `splunk_search` | Splunk SPL query, translated to SQL |
| `query_logs` | arbitrary read-only SQL (time filter enforced) |
| `describe_schema` | tables, columns, macros |
| `save_view` / `list_views` / `run_view` | saved analytical views |

Every result carries `stats` (ms, rows scanned) and a `chart_url` that opens the same query as a
graph in the UI. Results are trimmed (`max_rows`) to keep the model's context small.

## Files

- `engine.py` — schema, macro expansion, guardrails, query builders, saved views (SQLite)
- `spl.py` — SPL → ClickHouse SQL translator; `test_spl.py` — its checks
- `server.py` — web UI + JSON API + MCP tools in one process
- `seed.py` — synthetic data generator
- `bench.py` — latency benchmark
- `web/index.html` — dependency-free UI (SVG charts)

## Not done / next steps for production

- Real ClickHouse (server or Cloud) with a read-only DB user instead of the regex SQL guard used here; auth on the UI and MCP endpoints (currently localhost-only, no auth).
- Ingest via OTel Collector or Vector (`clickhouseexporter`) with batching/async inserts; Kafka if bursts need buffering.
- Dynamic attributes: add a `JSON`/`Map` column for arbitrary fields; more rollups (per host, per status) as query patterns emerge.
- Retention: `TTL ts + INTERVAL 30 DAY`, tiered storage to S3.
- More SPL: `spath`/JSON fields, `transaction`, `join`/subsearches, `lookup`; route simple `timechart`/`stats` to the rollup table; pivoted `chart` output.
- Text search is whole-token (case-insensitive); add an ngram index for fast substring/wildcard search.
- Server-rendered PNG charts so MCP clients can show the graph inline rather than via link.
- Alerts on saved views.
