# fastlogs — POC: sub-second log analytics (Splunk-style) with an MCP front door

Give it a query + a time range → get a graph, save it as a view, and do the same from any
MCP client (Claude Code, etc.). Self-contained; nothing here touches the rest of the repo.

![UI](docs/screenshot.png)

## Debugging through Claude (MCP)

The point: nobody writes patterns or searches by hand. With the MCP server connected, ask Claude
"what's failing?" and it works through four tools, each one query-backed and sub-second:

| Tool | What it answers |
|---|---|
| `diagnose` | Which services are erroring above baseline, when the spike started and ended, the top error patterns in that window, latency then vs normal. Start here. |
| `find_errors` | Every error (level ERROR/FATAL or status ≥ 500) in a range, auto-grouped into message patterns, with counts, first/last seen, a sample line, and change vs the previous period (`new` = not seen before). Narrow by `service` (the equivalent of a Splunk index here) or search terms. |
| `log_patterns` | The same grouping for any lines (`level=WARN retry`, `"connection refused"`, or everything). |
| `log_context` | The lines around a failure on that host/service (± seconds), or every line of one trace id. |

Patterns are built automatically by masking numbers, IPs and ids in each message
(`upstream timeout calling stripe-api after <*>ms retry=<*>`), so new error types show up without
anyone defining them. The same grouping is available in SPL: `level=ERROR | patterns by service`.

Measured on the planted incident (payments, 20 minutes of 5xx + latency), via a real MCP client
(`test_mcp_debug.py`):

```
diagnose(time_from="now-6h")                                   53 ms
  -> payments: error rate peaked at 51.1% (typical minute 1.67%) between 03:40:00 and 04:01:00 UTC,
     avg latency 391.9 ms then vs 44.5 ms baseline; top pattern: upstream timeout calling stripe-api ...
find_errors(service="payments", <spike window>)                52 ms   3440 errors, patterns 14x-27x up
log_context(at="04:00:05.832", host="payments-3", before_s=20) 12 ms   20 surrounding lines
```

`diagnose` found the same incident on the 2 M, 50 M and 300 M row datasets (60–450 ms). A short
spike is detected per minute, so it is caught even when the whole-range average barely moves.
On the real HDFS logs, WARN lines collapse into 4 clear patterns in 150 ms.

Limits: spike detection is a simple threshold (a minute with error rate > 3× and > 5 points above the
typical minute), not a statistical model; pattern grouping is regex masking, so messages that differ
in words (not numbers) stay separate; grouping *all* 11 M lines of a range takes ~2.5 s, so keep
`log_patterns` to filtered searches or short ranges; trace context needs logs that share a trace id.

## Log search

The Search tab is the everyday "look through the logs" screen: type words, `"exact phrases"`,
`field=value`, `NOT …`; get the newest matching lines with the terms highlighted, a timeline of hits
by level (click a bar to zoom into that time), counts by level / service / host (click one to
filter), "Load older" paging, and a click on any line for its fields and the ±30 s around it on the
same host. Links are shareable.

![Search](docs/screenshot-search.png)

Lines appear first and the timeline and filter counts load alongside. Measured on a year of data
(300 M rows, 730 parts; `bench_search.py`, warm, median of 3):

| Search | Range | Hits | First 100 lines | Timeline + filters | Next page |
|---|---|---:|---:|---:|---:|
| everything | 1 year | 300 M | 20 ms | 74 ms | 22 ms |
| `timeout` | 24 h | 3 785 | 37 ms | 16 ms | 47 ms |
| `timeout` | 1 year | 1.35 M | 39 ms | 546 ms | 34 ms |
| `deadlock kafka` | 30 d | 22 270 | 51 ms | 65 ms | 48 ms |
| `"connection refused to redis"` | 1 year | 270 k | 46 ms | **1 252 ms** | 46 ms |
| `timeout service=payments NOT redis` | 1 year | 82 836 | 37 ms | 219 ms | 49 ms |
| `level=ERROR service=payments` | 1 year | 415 k | 21 ms | 167 ms | 8 ms |
| `48213` (rare id) | 1 year | 8 664 | 114 ms | 546 ms | 125 ms |
| `user=42` (search-time field) | 1 year | 5 442 | 130 ms | **2 309 ms** | 149 ms |
| `zzznotthere` (no match) | 1 year | 0 | **1 024 ms** | 162 ms | - |

Across all 50 combinations (10 searches × 1 h, 24 h, 7 d, 30 d, 1 year), first lines take 14–156 ms
except the no-match search over a full year (1.0 s), and for ranges up to 30 days the timeline and
filters take 9–210 ms. How it stays fast:

- **Newest-first window scan** — lines are looked for in the most recent 15 minutes, then 1 h, 6 h,
  1 d, 7 d, 30 d, then the rest, stopping as soon as a page is full. A common term over a year reads
  only the newest slice (hence ~40 ms); only a term that matches nothing has to cover the whole range.
- **Text index** for words and phrases; **rollup tables** for the timeline and counts when the search
  is only filters (service, level, host, status).
- **One scan** computes the timeline and all three filter counts for text searches.

What is over a second: counting every hit across a full year for a phrase (1.3 s) or a field
extracted from the message at search time (2.3 s), and proving a term appears nowhere in a year
(1.0 s). The lines themselves are still on screen in ~50–130 ms in the first two cases.
`ui_test_search.cjs` clicks through the tab in a headless browser (11 checks).

**First-ever searches.** The table above is warm (each search repeated). On a denser dataset (62 M
rows in 7 days, ~9 M rows/day), searching words never used before in the process:

| Range | First-ever: lines | First-ever: timeline + filters | Repeat: lines / timeline + filters |
|---|---:|---:|---:|
| 1 h | 14–28 ms | 9–12 ms | 12 ms / 9–11 ms |
| 24 h | 11 ms | 23–322 ms | 11–14 ms / 22 ms |
| 7 d | 12–13 ms | 273–597 ms | 13–14 ms / 51–53 ms |

So the Search tab stays under a second on first use too. The text index is what makes that true:
with it disabled the same 7-day count took ~1.0–1.1 s instead of 47–230 ms.

What is slow the first time is any query that has to read the message text of millions of rows from
disk — a search-time field on a common value, or an SPL `... | head N` over a long range (SPL event
searches do not use the newest-first window scan; only the Search tab does). On this dataset those
took 1–3 s on first run (one took 21 s) and 50–500 ms when repeated. This is the likely cause of the
"slow first queries" noted further down.

## Fields, alerts, access control and audit

Added after comparing the POC with how LinkedIn, Netflix and Uber run logs on ClickHouse and with what
practitioners say is missing from ClickHouse-based log tools.

**Work moved from query time to ingest time.** Each line's `key=value` pairs are parsed once into an
`attrs` map, the message template (numbers and ids masked) is stored in a `pattern` column, and
`trace_id` gets a Bloom-filter index. SPL, search and the debugging tools use them automatically.
Same 300 M rows, same results, warm median of 3 (the trace lookup uses a fresh id every run):

| Query | Before (regex / scan at query time) | After (stored at ingest) | |
|---|---:|---:|---:|
| `bytes>19990 \| stats count, avg(bytes) by service`, 30 d | 1 628 ms | 336 ms | 4.8× |
| distinct users, 24 h | 88 ms | 20 ms | 4.4× |
| `user=42 \| stats count by service`, 1 year | 2 280 ms | 1 486 ms | 1.5× |
| error patterns by service, 30 d | 205 ms | 47 ms | 4.4× |
| patterns over every line, 7 d (5.75 M lines) | 2 017 ms | 26 ms | 77× |
| patterns over every line, 90 d (74 M lines) | 25 122 ms | 247 ms | 102× |
| all lines of one trace id, 1 year | 2 710 ms | 100 ms | 27× |

What it costs: ingest drops from 0.58 M to 0.25 M rows/s on this machine and the table grows 41 %
(10.5 → 14.8 GB). The one weak result, `user=42` over a year, is an equality on a value that also
appears as a byte count in about half of all data blocks, so the index on map values cannot skip
much; a dedicated column per hot field would. A dataset created before this change is upgraded in
place (old parts compute the new columns on read until they are rewritten).

**Field sidebar and columns (Search tab).** Every field found in the newest 2,000 matching lines —
table columns and message fields alike — with the share of lines that have it and its top values;
`+` / `−` on a value filters for or against it; any field can be shown as a column, removed again,
and the choice is remembered. A "wrap long lines" toggle. `ui_test_fields.cjs`: 11 checks.

![Fields](docs/screenshot-fields.png)

**Alerts.** Any query that returns a number can be an alert: it is re-run every N seconds over a
sliding window and compared with a threshold. A query with several rows (`... | stats count by
service`) is checked per row, so one alert reports which groups crossed the line. State changes go
to a history table and, optionally, to a webhook as JSON. Alerts tab in the UI ("Create alert…" on
the Query tab carries the query over) and MCP tools `list_alerts`, `create_alert`, `alert_history`.

![Alerts](docs/screenshot-alerts.png)

**Access tokens and audit log.** `FASTLOGS_TOKENS="alice:secret1,claude:secret2"` makes every `/api`
and `/mcp` request need `Authorization: Bearer <secret>`; the UI asks for the token once per tab.
Every query, search, question, ingest, alert change and MCP tool call is recorded with who made it,
through which door (UI or MCP), the query text, rows returned and duration. Audit tab in the UI.
With tokens off (the default) everything still works and is logged as "anonymous".

**One token per client (Rust server only).** A token written `name:secret:prefix`, for example
`acme:<secret>:acme-`, is limited to services whose name starts with that prefix. It can only ingest
events and AI spans for such services, and every read it makes is filtered inside ClickHouse
(`additional_table_filters` on all six data tables, rollups included), so search, SPL, patterns,
error diagnosis, context, timeseries, the AI endpoints and the MCP tools return its own rows only.
Closed to such a token: raw SQL (SPL and the built-in endpoints still work), saved views, alerts,
the audit log and table statistics, because those are shared by all clients. The Ask box only
learns the token's own service names. A token without a prefix sees everything, as before.
`python fastlogs-rs/scope_check.py` starts the server with an admin token and two client tokens and
tries to cross the line through every endpoint: 61 checks passed (one run, fresh ClickHouse).
Limits: the client is the service-name prefix, so one client's prefix must not be the start of
another's (`acme-` and `acme-eu-` would overlap); a secret can no longer contain `:`; clients have
no saved views or alerts of their own; the Python server ignores the prefix. The 835-check parity harness
was rerun after this change: 835 checks, 0 failed.

**Ingest endpoint.** `POST /api/ingest` takes a JSON array of events (`message`, and optionally
`ts`, `service`, `level`, `host`, `status`, `duration_ms`, `trace_id`), up to 10,000 per request:

```bash
curl -X POST localhost:8765/api/ingest -H 'content-type: application/json' -d \
  '[{"service":"shop","level":"error","status":500,"message":"checkout failed order=77 reason=card_declined"}]'
```

`python test_ops.py` drives all of this over HTTP against its own server (20 checks): tokens refused
and accepted on both doors, ingested lines searchable by their fields, an alert going ok → firing →
resolved with both webhook calls and per-group reporting, and the audit log attributing UI and MCP
actions to the right identity.

**Evaluation set for `diagnose`** (`eval_debug.py`): 16 planted incidents of varying strength and
length across 8 services, plus 12 quiet periods, each queried over a range the way Claude would.

| | Result |
|---|---|
| Error incidents, service error rate ≥ 8 % | 11 / 11 detected |
| Error incidents, service error rate 3–5 % | 0 / 3 detected |
| Latency-only incidents (errors unchanged) | 2 / 2 detected |
| Quiet periods with a false alarm | 0 / 12 |
| Incident ranges blaming a wrong service | 0 / 16 |
| Reported window vs true window (overlap) | median 1.00, worst 0.60 |
| Error patterns returned | 11 / 11 |
| Time per call | median 24 ms |

The first run of this evaluation found two real faults, both fixed: a single noisy minute could
raise a false alarm or stretch the reported window, and latency-only incidents were invisible
(`diagnose` now reports a `slow` status). The remaining blind spot is deliberate: an error rate
that roughly doubles or triples from a low base stays under the threshold. This scores the
detector on synthetic incidents; it says nothing about how well a model reasons from its output.

## Million events per second

`bench_ingest.py` pushes a target rate at the real `logs` table and reports the rate that actually
landed, whether every row is accounted for, how far writers fell behind, data-part growth, bytes per
event, and query latency under load against the idle baseline.

On this 4-core container, real ClickHouse 26.11 server, full schema, 4 parallel writers, target 1 M/s:

| | Rows generated in-engine | Batches POSTed over HTTP |
|---|---:|---:|
| Achieved | 655 k events/s (65 %) | 504 k events/s (50 %) |
| Rows stored vs sent | 30 M / 30 M | 30 M / 30 M |
| Dashboard chart under load, p50 / max | 245 / 376 ms (idle 39) | 521 / 785 ms (idle 158) |
| Text search under load, p50 / max | 105 / 145 ms (idle 26) | 124 / 192 ms (idle 45) |
| Disk | 39 bytes/event | 38 bytes/event |

So 1 M/s is **not reached on 4 cores**, nothing is lost, and queries stay under a second while it
tries. `python bench_ingest.py --breakdown` shows where the ingest CPU goes (3 M rows each):

| Schema | Rows/s | vs plain |
|---|---:|---:|
| Plain columns only | 3.05 M | 1.00× |
| + full-text index | 1.45 M | 0.47× |
| + fields and pattern parsed per line | 0.51 M | 0.17× |
| + Bloom indexes | 0.60 M | 0.20× |
| + three rollups (the real table) | 0.34 M | 0.11× |

Every feature that makes queries fast is paid for at ingest. Reaching 1 M/s takes roughly 3× this
machine's cores for the full schema (or sharding), or doing the per-line parsing in the collector
instead of in the database. And mind the volume: at 38 bytes per event, 1 M/s is about **135 GB an
hour, 3.2 TB a day** on disk for these short synthetic lines; real lines are several times longer.

To run it on your own machine:

```bash
# 1. a real ClickHouse server (the embedded engine runs one statement at a time)
curl https://clickhouse.com/ | sh && sudo ./clickhouse install        # or your package manager / Docker
python cluster/make_cluster.py ./ch 1                                  # starts one server on :8121 with the fastlogs tables
export FASTLOGS_CLICKHOUSE_URL=http://127.0.0.1:8121
# 2. the test: raise --writers to about your core count
python bench_ingest.py --rate 1000000 --seconds 60 --writers 8
python bench_ingest.py --rate 1000000 --seconds 60 --writers 8 --mode client
python bench_ingest.py --breakdown
```

Keeping the disk under control:

- `--max-gb 100` stops the run as soon as it has added 100 GB; `--min-free-pct` (default 15) stops it
  when the data disk is nearly full, whatever the cap.
- `python cluster/make_cluster.py ./ch destroy` stops the server and deletes everything under `./ch`,
  printing how much it freed. It refuses to delete a directory it did not create.
- On Windows, run all of this inside WSL (ClickHouse has no native Windows build) and keep `./ch` on
  the Linux side, not under `/mnt/c`. WSL stores its files in one virtual disk on C: that grows but
  does not shrink by itself, so after `destroy`, shut WSL down (`wsl --shutdown`) and compact that
  disk to hand the space back to Windows.

## Ask in plain English

Nobody has to learn SPL or SQL to get started: type a question in the "Ask" box (or call the
`ask_logs` MCP tool) and it becomes a query, a time range and a chart. The generated query is
shown and editable, so people pick up the query language as they go.

![Ask](docs/screenshot-ask.png)

```
which services had the most errors yesterday      -> level=ERROR | stats count by service | sort -count
5xx per minute by service                         -> status>=500 | timechart span=1m count by service
p95 latency by service over the last 7 days       -> | stats p95(duration_ms) AS p95_ms by service | sort -p95_ms
what errors are happening in payments             -> service=payments level=ERROR | patterns
find "connection refused" in orders last 30 min   -> service=orders "connection refused" | head 100
log volume by level per day for the last 3 months -> | timechart span=1d count by level        [now-90d]
```

Two translators sit behind it (`nl.py`):

- **Claude** — used when the Anthropic SDK finds credentials (`ANTHROPIC_API_KEY`, or an `ant auth
  login` profile). Handles free-form questions. The answer is schema-constrained, compiled by the
  SPL translator, and sent back once with the compiler's error if it does not compile. Model is
  `claude-opus-5-5` at low effort; set `FASTLOGS_NL_MODEL` to change it. Expect a second or more
  per question for the translation itself — the query it produces is as fast as any other.
- **Built-in rules** — always available, no network, instant. Understands errors/warnings/5xx/4xx,
  service and host names found in the data, time phrases (last N minutes…months, yesterday, today,
  "2 months ago", since a date), counts, latency percentiles, error rate, "by X", "over time / per
  hour", "top N", "patterns", quoted phrases, "slower than N ms". Anything else gets a clear "I
  couldn't work out a query" message rather than a guess.

`python test_nl.py`: 24 questions translate to the expected query and run (5–40 ms), 3 nonsense
inputs are rejected, and 5 checks cover the Claude path with a stub client (request shape, retry on
a non-compiling query, fallback to rules on refusal). **The Claude path has not been run against the
real API** — there were no credentials in the build environment — so its answer quality is untested.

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
- Commands: `search where eval stats chart timechart top rare head tail sort reverse table fields rename dedup rex regex bin/bucket eventstats streamstats fillnull patterns`.
- Stats functions: `count, count(eval(...)), dc, estdc, sum, avg, min, max, median, mode, range, stdev, var, perc<N>/p<N>, first, last, earliest, latest, values, list`.
- Eval functions: `if case coalesce nullif isnull isnotnull len lower upper trim substr replace match like tostring tonumber round floor ceil abs sqrt pow exp ln log min max strftime now time random md5 sha1 sha256 urldecode cidrmatch split mvindex mvcount mvjoin`.

**Not supported (this is a core subset, not all of SPL)**

- Subsearches `[...]`, `join`, `append`, `lookup`/`inputlookup`, `transaction`, `spath`, `mvexpand`, `xyseries`/`untable`, `addtotals`, `tstats`, `map`, macros, data models, `rex mode=sed`. They raise a clear error rather than returning wrong results.
- Known differences: `chart`/`timechart ... by` return long format (one row per group) rather than pivoted columns — the UI still draws one line per group; events default to newest 1000; field *values* in `field=value` are case-sensitive (level is upper-cased for you); wildcards in bare terms match substrings; only `count`/`sum`/`avg(duration_ms)` by service/level are rollup-routed; other aggregations scan raw rows.

`python test_spl.py` runs 73 checks: 50 SPL queries execute, 16 are compared row-for-row with hand-written SQL, 7 unsupported constructs are rejected.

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
  Apps / services / agents
            │  logs
            ▼
  Collector (OTel Collector or Vector)      ← not built; the POC uses a synthetic generator
            │  batched inserts
            ▼
┌──────────────────────── ClickHouse (embedded as chDB in the POC) ─────────────────────────┐
│                                                                                           │
│  logs            raw events, one partition per day, sorted by (service, level, time)      │
│                  + full-text index on the message                                         │
│      │ on every insert, materialized views keep these up to date:                         │
│      ├─► logs_1m        per minute × service, level   (counts, errors, latency p50/95/99) │
│      ├─► logs_1h        per hour   × service, level   (same, for weeks-to-a-year charts)  │
│      └─► logs_1h_dims   per hour   × service, host, status code  (counts, latency sum)    │
│                                                                                           │
└──────────────────────────────────────────┬────────────────────────────────────────────────┘
                                           │ SQL
┌──────────────────────────────────────────┴────────────────────────────────────────────────┐
│  Query layer  (engine.py, spl.py, nl.py)                                                  │
│   • plain English → SPL  (Claude, or built-in rules when no API key)                      │
│   • Splunk SPL → ClickHouse SQL                                                           │
│   • every query must carry a time range → bounded scan                                    │
│   • picks the smallest table that gives an exact answer (raw / 1m / 1h / 1h_dims)         │
│   • read-only, 5 s and 5000-row caps                                                      │
│   • saved views (SQL or SPL + time range + chart type)                                    │
│   • debugging: error patterns, spike detection, context around a failure                  │
│   • alerts on any query, access tokens, audit log of every query and tool call            │
└───────────────┬───────────────────────────────────────────────┬───────────────────────────┘
                │ HTTP JSON                                     │ MCP (HTTP, /mcp)
                ▼                                               ▼
   Web UI  (web/index.html)                        Claude / any MCP client
   Search (fields, columns), Ask, Query,            diagnose · find_errors · log_patterns ·
   Alerts and Audit tabs, saved views, links       log_context · ask_logs · timeseries ·
                                                   search_logs · splunk_search · query_logs ·
                                                   alerts · saved views
```

How a request flows:

1. **Ingest** — a log line lands in `logs`; the three rollup tables update in the same insert.
2. **Query** — the UI or Claude sends a question, SPL or SQL plus a time range to the query layer.
3. **Routing** — the query layer picks a table: short ranges, text search and fields not in a rollup
   read raw `logs`, opening only the days in range; charts by service or level read the 1-minute or
   1-hour rollup; charts by host or status code over long ranges read the hourly dims rollup.
4. **Result** — rows go back to the UI as a graph, or to Claude as compact JSON with a link that
   opens the same graph.

The POC runs all of this as one process (`server.py`) with ClickHouse **embedded** via
[chDB](https://github.com/chdb-io/chdb), so there is no infra to stand up. The schema and SQL are
unchanged on a real ClickHouse server or cluster; only `Engine.raw/query` would switch to an HTTP
client. The collector at the top is the one box that is not built.

Three things do the work for speed:

1. **Time-bounded by construction** — queries without `$__timeFilter(...)` are rejected, so nothing scans all history by accident (important when an LLM writes the SQL).
2. **Sort key + daily partitions** — a 1-hour window touches one day's partition and a few granules per service/level, whether it is today or 3 months ago.
3. **Rollup tables** — charts whose buckets are whole minutes or hours are answered from `logs_1m`, `logs_1h` or `logs_1h_dims` instead of raw rows.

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

## Stress and reality checks

All on the same 4 vCPU / 15 GB container. Scripts are in this folder.

**Scale — 300 M rows, 9.5 GB** (`FASTLOGS_DATA=... python bench.py`): 25 of 26 queries under 1 s.

| Query | Range | 50 M p50 | 300 M p50 |
|---|---|---:|---:|
| count / error-rate charts (rollup) | 6–24 h | 8 ms | 7 ms |
| p95 by service (rollup, t-digest) | 7 d | 286 ms | 557 ms |
| group by host, all rows (raw) | 24 h | 42 ms | 196 ms (43 M rows) |
| text search `deadlock kafka` | 1 h | 11 ms | 19 ms |
| text search, rare token | 7 d | 55 ms | 89 ms |
| SPL `\| timechart span=1h count by level` | 7 d | 311 ms | **22 ms** after rollup routing (1.9 s before) |
| SPL `\| stats p95(duration_ms) by host` | 24 h | 48 ms | 233 ms |
| SPL `user=42 \| head 20` (search-time field) | 7 d | 398 ms | **2.2 s — over target** |

The one miss filters on a field extracted from the message at query time across 123 M candidate
rows. Fix for production: promote hot fields to real (materialized) columns.

**Old data — a 1-hour window 2–3 months back** (`bench_old.py`, 300 M rows over 90 daily
partitions, OS cache dropped before each window, so the first run is cold):

| 1-hour window | Cold first run | Warm |
|---|---:|---:|
| now | 12–72 ms | 9–48 ms |
| 30 days back | 8–42 ms | 7–45 ms |
| 60 days back | 8–72 ms | 6–43 ms |
| 75 days back | 7–45 ms | 6–42 ms |
| 89 days back | 7–40 ms | 6–40 ms |

The same test on a full year (300 M rows over 366 daily partitions, `python bench_old.py 0 90 180 270 364`):

| 1-hour window | Cold first run | Warm |
|---|---:|---:|
| now | 8–52 ms | 7–40 ms |
| 90 days back | 7–40 ms | 6–42 ms |
| 180 days back | 8–73 ms | 7–62 ms |
| 270 days back | 8–42 ms | 7–41 ms |
| 364 days back | 8–39 ms | 7–41 ms |

Ten queries per window: rollup chart, raw aggregation, SPL timechart/stats/rex, text search,
search-time field filter, newest lines, `diagnose`, `find_errors`. Age makes no difference because
a 1-hour range only opens that day's partition. `diagnose` also found an incident planted 75 days
back (42 ms). Use absolute times anywhere: `2026-09-14 03:30:00`, ISO-8601, epoch, or SPL
`earliest="09/14/2026:03:30:00"`. What does get slower with retention is a *long* range over raw
rows (e.g. `p95 by service` over 30 days scans 100 M rows: ~0.5 s here); rollup-eligible charts stay fast (90-day daily chart: 78 ms).
The very first query after the process starts took ~0.9 s on this dataset; later ones 7–13 ms.

**A 10-graph dashboard over 7 days, 90 days and 1 year** (`bench_dashboard.py`, 300 M rows over 365
days; each graph is a different parameter; times are per graph when run alone, warm):

| Graph | Reads | 7 days | 90 days | 1 year |
|---|---|---:|---:|---:|
| log volume by level | rollup | 15 ms | 15 ms | 16 ms |
| error rate % by service | rollup | 5 ms | 8 ms | 11 ms |
| p95 latency by service | rollup | 80 ms | 158 ms | 437 ms |
| p99 latency, all services | rollup | 62 ms | 154 ms | 432 ms |
| avg latency by service | rollup | 18 ms | 17 ms | 20 ms |
| 5xx count by service | rollup | 16 ms | 18 ms | 25 ms |
| requests by status code | rollup | 17 ms | 18 ms | 29 ms |
| errors by host (one service) | rollup | 14 ms | 14 ms | 18 ms |
| p95 latency by host | **raw** | 91 ms | 715 ms | **2 794 ms** |
| "timeout" mentions over time | **raw** + text index | 27 ms | 106 ms | 366 ms |
| **All 10 fired at once (wall clock)** | | **0.35 s** | **1.25 s** | **4.1 s** |

A graph that reads a rollup costs about the same at a year as at a week, because the hourly
tables hold 0.28 M and 2.9 M rows instead of 300 M. A graph on something no rollup covers (here:
a percentile by host) scans every raw row and grows with the range. So the rule for long ranges is
that every parameter you chart must be in a rollup; adding one is a table plus a materialized view.
Queries queue behind each other on this 4-core box, so the dashboard total is roughly the sum of
its graphs; the two percentile-over-rollup graphs and the one raw graph are 3.7 s of the 4.1 s.
Caveats: 300 M rows per year is small (0.8 M/day), so rollups stay tiny here — at real volume
their size depends on the number of distinct service/host/status combinations, not on log volume;
results above 5000 points are cut (the by-host graph hit that cap).

**Rollup routing (added because of the 300 M result).** `<service/level filters> | timechart|stats
count / sum(duration_ms) / avg(duration_ms) [by service|level]` is answered from `logs_1m` for whole
minutes plus raw rows for the two partial edge minutes, so results are exact (checked row-for-row
against raw scans in `test_spl.py`).

**Real logs.**
- `load_hdfs.py`: the full HDFS_v1 dataset (11.2 M real lines, 1.58 GB file) loads in 18.5 s and takes 0.31 GB on disk including the text index (~5×). 11 SPL queries over the full 40 h: 8–68 ms, one `rex` + `stats` over 3 M lines at 236 ms.
- `test_real_logs.py`: 32 000 lines from 16 systems (OpenSSH, Apache, Linux, HDFS, OpenStack, Spark, …). 14 SPL results (token/phrase/wildcard search, `key=value` extraction, `rex`, `regex`, `stats`, `top`) match counts computed independently in Python.

**Concurrency** (`loadtest.py`, mixed dashboard/search/SPL queries, 50 M rows):

| Clients | Queries/s | p50 | p95 | Under heavy ingest (50 k rows/s): p50 / p95 |
|---:|---:|---:|---:|---|
| 1 | 67 | 12 ms | 39 ms | 20 / 54 ms |
| 4 | 69 | 50 ms | 114 ms | 81 / 149 ms |
| 16 | 76 | 212 ms | 259 ms | 336 / 510 ms |
| 64 | 80 | 877 ms | 941 ms | 1347 / 1682 ms — over target |

Throughput is capped at ~80 queries/s by the 4 cores (each query already uses all of them), so
latency grows with queue length. More cores or replicas are what raise this; `FASTLOGS_PARALLEL=1`
(no query lock) made no measurable difference.

**Cold start** (`coldtest.py`, fresh process, OS page cache dropped, 50 M rows): engine opens in
~0.45 s; first run of each query 30–650 ms versus 14–480 ms warm. Caveat: this is a VM disk, so
"dropped cache" may still be served quickly by the host.

**Slow first queries after heavy writes — observed, not fully explained.** Right after a restart
that followed bulk loading or a burst of inserts, the first text search or 7-day scan sometimes took
2–34 s (and hit the 5 s cap), then ran normally. A second attempt to reproduce it on a settled store
did not. Likely causes are lazy loading of the text index for newly written parts and background
merges competing for the 4 cores. The server now warms the index at start-up (first queries after
restart went from 450–2300 ms to 12–156 ms), but this needs watching on a real server.

**DuckDB head-to-head** (`compare_duckdb.py`, same 62 M rows, same sort order, warm, median of 5):

| Query | Range | ClickHouse | DuckDB |
|---|---|---:|---:|
| count by level, 1 h buckets | 7 d | 36 ms (rollup) | 446 ms |
| errors by service | 24 h | 12 ms | 4 ms |
| p95 latency by host | 24 h | 98 ms | 110 ms |
| 5xx per minute by service | 1 h | 12 ms | 6 ms |
| text search, newest 100 | 1 h | 26 ms | 34 ms |
| text search, rare token | 7 d | 114 ms | 187 ms |
| latest 100 lines, one service | 1 h | 16 ms | 5 ms |

DuckDB is as fast or faster on small raw scans; ClickHouse wins where it matters at scale
(incrementally maintained rollups, text index) and is the one built for continuous concurrent ingest.
Disk: DuckDB 1.75 GB, ClickHouse 2.01 GB including the text index.

**1 billion rows** (34.7 GB on disk, seeded in 29 min at 0.58 M rows/s; same year-long shape as the 300 M set):

| | 300 M | 1 B |
|---|---:|---:|
| 1-hour window anywhere in the year, cold | 7–73 ms | 12–96 ms |
| Rollup count / rate graphs over a year | 11–29 ms | 10–32 ms |
| p95 / p99 graphs from the rollup, year | ~0.43 s | ~0.6 s |
| Search: first 100 lines, common word, year | 39 ms | 24 ms |
| Search: count all hits for a word, year | 0.55 s | 1.4–1.6 s |
| Search: count all hits for a phrase, year | 1.25 s | **> 5 s cap (failed)** |
| "timeout" mentions graph (raw + text index), year | 0.37 s | 1.14 s |
| p95 by host (raw scan), year | 2.8 s | **8.6 s** |
| 10-graph dashboard, year | 4.1 s | 11.7 s (8.6 s is the one un-rolled-up graph) |

Rollup-backed and time-bounded queries did not move; anything that scans raw rows grew ~3.1× for
3.3× the data, i.e. linearly.

**Real ClickHouse server and fan-out across shards.** Installed the official ClickHouse 26.11 package
and ran the POC against it over HTTP (`FASTLOGS_CLICKHOUSE_URL`), first as one server, then as a
3-shard cluster on this machine (`cluster/make_cluster.py`: local tables and rollups on every shard,
Distributed tables on top, rows spread with `rand()`). Same 100 M rows in each:

| | Single server | 3-shard cluster |
|---|---:|---:|
| SPL correctness suite | 73 / 73 | 73 / 73 |
| Rows per shard | — | 33.3 M each, rollups built on each shard |
| Ingest | 0.58 M rows/s | 1.19 M rows/s |
| 26 benchmark queries, p50 | 6–160 ms | 11–229 ms |
| Typical query (e.g. errors by service, 24 h) | 10 ms | 19 ms |
| Search, 30 days: first lines / timeline | ≤ 273 ms / ≤ 593 ms | ≤ 432 ms / ≤ 820 ms |
| Load test, 16 clients: queries/s, p95 | 203, 128 ms | 87, 327 ms |
| Load test, 64 clients: queries/s, p95 | 190, 500 ms | 88, 1 228 ms |

- **Fan-out is correct**: every query the POC generates (rollup routing with raw edge buckets, window
  functions, GROUPING SETS, `LIMIT BY`, text search) returns the same results through Distributed tables.
- **The real server handles concurrency far better than the embedded engine**: ~200 queries/s versus
  ~80, and p95 0.5 s at 64 clients versus 0.94 s.
- **On one machine, sharding costs rather than helps**: three servers share the same 4 cores, so each
  query pays a scatter-gather overhead (+5–10 ms on small queries) and throughput halves. The point of
  shards is separate machines; that speed-up is not measured here.
- **A shard going down fails loudly**: queries returned an error naming the unreachable shard in
  17–50 ms rather than partial results, and worked again once it was restarted.
- Not covered: replicas and ClickHouse Keeper (so no failover), shards on separate hosts, and a
  read-only database user (the POC still connects as the default user).

**UI and MCP.** `ui_test`-style click-through in headless Chromium: 10/10 (run with Ctrl+Enter,
presets, custom range, save, copy link and reopen, `?view=`, chart type, error display, delete,
phone width). The official MCP Python SDK client connected, listed the 8 tools and called each.

**Upgrade bug found and fixed:** a dataset loaded before the hourly rollups existed had them empty, so
charts routed to them returned wrong (empty) results; empty rollups are now backfilled from raw logs at start-up.

**Bugs these tests found and fixed:** SPL aggregates were silently capped at 1000 rows; raw event
lists were auto-drawn as a line chart; 3 px horizontal overflow at phone width; full-range
`timechart` scanning raw rows (now rollup-routed).

**Still not tested:** replication and failover (replicas, ClickHouse Keeper); shards on separate
machines; more than 1 billion rows; Elasticsearch / Loki / Splunk itself; real multi-user traffic;
Claude Code as the MCP client; the Claude path of the plain-English box against the real API.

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
| `diagnose`, `find_errors`, `log_patterns`, `log_context` | debugging: see the section above |
| `timeseries` | metric (count, errors, error_rate_pct, avg/p50/p95/p99 duration) by service/level over a range |
| `search_logs` | newest-first lines, token search + service/level filters |
| `list_alerts`, `create_alert`, `alert_history` | alerts on any query |
| `ask_logs` | plain-English question → query + results |
| `splunk_search` | Splunk SPL query, translated to SQL |
| `query_logs` | arbitrary read-only SQL (time filter enforced) |
| `describe_schema` | tables, columns, macros |
| `save_view` / `list_views` / `run_view` | saved analytical views |

Every result carries `stats` (ms, rows scanned) and a `chart_url` that opens the same query as a
graph in the UI. Results are trimmed (`max_rows`) to keep the model's context small.

## Rust port and AI observability (`fastlogs-rs/`)

The Python server layer has been ported to Rust in five stages: a second server that can run next to
the Python one against the same ClickHouse tables (it needs a real server, not the embedded engine).
Stage 1 was the server and engine core; stage 2 the SPL compiler (`src/spl.rs`, a port of `spl.py`);
stage 3 the Search tab backend and the debugging helpers (`src/tools.rs`); stage 4 saved views,
alerts and the audit log (`src/meta.rs`); stage 5 the plain-English translator (`src/nl.rs`, a port
of `nl.py`) and the MCP server (`src/mcp.rs`):

```bash
cd fastlogs-rs && cargo build --release && cd ..
FASTLOGS_CLICKHOUSE_URL=http://127.0.0.1:8121 ./fastlogs-rs/target/release/fastlogs    # UI http://127.0.0.1:8765  MCP http://127.0.0.1:8765/mcp
python fastlogs-rs/check.py     # 835 checks: same answers as the Python engine, plus the AI trace API (how to start it: top of the file)
```

`check.py` sends every SPL query from `test_spl.py` plus 68 more (valid and invalid) to both servers
over three time ranges and requires the generated SQL to match character for character, the same
columns and row count, and the same error text for rejected queries. Search, fields, patterns,
find_errors and diagnose must return the same JSON as `engine.py`, apart from timings and
`rows_scanned` (ClickHouse reads fewer rows the second time a filter is used, whoever asks).

Saved views, alerts, alert history and the audit log live in the same SQLite file the Python server
uses (`data/views.sqlite`; `FASTLOGS_DATA` picks another directory), so either server reads what the
other wrote; `check.py` creates them on one side and reads them on the other, and runs one live alert
that fires and resolves with a webhook. Alerts are evaluated once a second. If several servers share
a data directory, set `FASTLOGS_ALERTS=0` on all but one, or each will fire the same alert. The Rust
server does not create the default saved views in an empty directory; the Python one does.

**Ask.** `/api/ask` turns a question into SPL, a time range and a chart type. Without Claude
credentials it uses the same keyword rules as `nl.py`; `check.py` asks 70 questions (the 24 of
`test_nl.py` with their expected queries, and 46 more) and requires the same answer from both. With
`ANTHROPIC_API_KEY` (or `ANTHROPIC_AUTH_TOKEN`) set it asks Claude first (`FASTLOGS_NL_MODEL`, default
`claude-opus-5-5`; raw HTTP, since there is no official Rust SDK) and falls back to the rules, saying
why, if Claude declines, errors, or twice returns a query that does not compile. That path is checked
only against a stand-in API (request shape, retry, seven failure cases), never against the real one.
Unlike the Python SDK it does not read `ant auth login` profiles or workload identity, and does not
retry an overloaded API before falling back.

**MCP.** `POST /mcp` (streamable HTTP, stateless, JSON answers) serves the 16 tools of `server.py` with
the same arguments, defaults and descriptions, plus `ai_usage`, `ai_search` and `ai_trace`. `check.py`
sends the same 28 tool calls to both servers and compares the answers, checks that both write the same
audit entry, and connects once with the MCP Python SDK's client. Differences from the Python server:
results come as compact JSON text plus `structuredContent`; argument errors are worded differently
and types are checked strictly (a number must be sent as a number); `search_logs` no longer claims to be case-sensitive.
The JSON-RPC layer is written by hand (initialize, ping, tools/list, tools/call): no SSE stream,
sessions, resources or prompts.

```bash
claude mcp add --transport http fastlogs http://127.0.0.1:8765/mcp     # add --header "Authorization: Bearer <token>" if tokens are on
```

| | Rust server |
|---|---|
| Logs | `/api/query` (SQL and SPL, same guard and macros, same rollup routing), `/api/search`, `/api/fields`, `/api/timeseries`, `/api/search_logs`, `/api/context`, `/api/ingest`, `/api/stats`, `/api/schema`, `/api/ask`, access tokens |
| Views, alerts, audit | `/api/views`, `/api/alerts` (create, check now, delete, history, webhook), `/api/audit` with the token name of the caller |
| Debugging | `/api/patterns`, `/api/find_errors`, `/api/diagnose`, and the same as MCP tools |
| AI traces | `/api/ai/ingest`, `/api/ai/trace`, `/api/ai/usage`, `/api/ai/search`, and MCP tools `ai_usage`, `ai_search`, `ai_trace` (prompts and responses cut to 4,000 characters there) |

Still Python only: the embedded engine (no ClickHouse server), live demo ingest and warm-up at start,
the seeding, cluster and benchmark scripts, and upgrading tables created before `attrs`/`pattern` existed.

**AI observability.** One row per step of an AI run in `ai_spans`: an LLM call, a tool call, an agent
step or a retrieval, linked by `trace_id` / `span_id` / `parent_span_id`, with model, tokens, cost,
latency, status, the prompt and the response (both full-text indexed) and free-form `attrs`.
`ai_calls_1m` is a per-minute rollup by service, model and kind, kept up to date on insert.

```bash
curl -X POST localhost:8765/api/ai/ingest -H 'content-type: application/json' -d '[
  {"trace_id":"run-1","span_id":"a","kind":"agent","name":"support-agent","service":"helpdesk","duration_ms":4000},
  {"trace_id":"run-1","span_id":"l1","parent_span_id":"a","kind":"llm","model":"claude-sonnet-5-5","input_tokens":1200,
   "output_tokens":300,"cost_usd":0.0081,"duration_ms":900,"input":[{"role":"user","content":"where is my order?"}],"output":"..."}]'
curl -X POST localhost:8765/api/ai/trace  -H 'content-type: application/json' -d '{"trace_id":"run-1"}'      # spans in order, tree depth, totals
curl -X POST localhost:8765/api/ai/usage  -H 'content-type: application/json' -d '{"group_by":"model","from":"now-24h"}'
curl -X POST localhost:8765/api/ai/search -H 'content-type: application/json' -d '{"q":"order","kind":"llm"}'
```

Limits of this stage: the caller sends `cost_usd` (there is no price table); spans arrive as this
JSON, not OpenTelemetry; prompts and responses are cut at 1 M characters; no UI tab for traces yet;
ingest performance of `ai_spans` (two text indexes on long strings) is not measured.

### Speed: Rust server against Python server

`python fastlogs-rs/speed.py` starts both servers on the same ClickHouse and sends each the same
requests, one server at a time. Requests per second, one run of 4 s per cell, on a 32-core machine
(WSL2) with 2 M seeded rows and a 6-hour query range; the load client ran on the same machine:

| Request | Python, 1 conn. | Rust, 1 conn. | Python, 32 conn. | Rust, 32 conn. |
|---|---:|---:|---:|---:|
| Web page | 933 | 3,795 | 921 | 23,495 |
| Schema text (no database) | 3,716 | 6,073 | 6,495 | 94,588 |
| Saved views (SQLite) | 2,216 | 4,249 | 1,982 | 19,371 |
| Ask (rules) | 1,407 | 3,176 | 1,243 | 8,387 |
| SQL: count by service | 188 | 210 | 580 | 1,759 |
| SQL: 1,000 rows back | 102 | 110 | 287 | 785 |
| SPL: errors by service | 176 | 192 | 600 | 2,368 |
| Search `timeout` | 62 | 65 | 244 | 553 |
| MCP tool call (`timeseries`) | 195 | 241 | 386 | 2,092 |

One request at a time, a database query costs about the same on both (ClickHouse does the work:
median 5.16 ms on Python, 4.67 ms on Rust for the count query). With 32 connections the Rust server
answered 2.3 to 5.4 times as many database queries, and used a half to a fifth of the server CPU per
request (0.50 ms against 2.43 ms for the count query). Rust was ready 37 ms after start with 11 MB
of memory, Python after 799 ms with 310 MB; after the run they held 116 MB and 462 MB. No request
failed on either.

With more Python worker processes (`PY_WORKERS=4,16 python fastlogs-rs/speed.py`, a second run on
the same setup; requests per second at 32 connections):

| Request | Python, 1 worker | 4 workers | 16 workers | Rust |
|---|---:|---:|---:|---:|
| Web page | 897 | 3,035 | 7,377 | 23,623 |
| Schema text (no database) | 6,341 | 21,102 | 51,907 | 119,916 |
| Saved views (SQLite) | 1,910 | 7,713 | 19,862 | 19,784 |
| Ask (rules) | 1,243 | 1,984 | 2,434 | 8,506 |
| SQL: count by service | 548 | 1,132 | 1,350 | 1,778 |
| SQL: 1,000 rows back | 288 | 569 | 643 | 771 |
| SPL: errors by service | 610 | 1,233 | 1,370 | 2,635 |
| Search `timeout` | 254 | 510 | 530 | 544 |
| MCP tool call (`timeseries`) | 389 | 720 | 969 | 2,358 |

Workers close most of the gap on the heavy database queries (16 workers reach 76% to 97% of Rust on
SQL and search) but not on the lighter requests (29% to 52% on Ask, SPL and MCP). Server CPU per
request stays about the same at any worker count (2.1 to 2.5 ms for the count query, against 0.47 ms),
the slowest 1% stays slower (119 ms against 31 ms for the count query with 16 workers), and memory
at idle is about 1.3 GB with 4 workers and 5.0 GB with 16, summed over the processes, against 11 MB.
With one connection the worker count changes nothing. The worker servers run as
`uvicorn server:app --workers N`, which does not start the alert loop, warm-up or live ingest that
`python server.py` starts.

With `uvloop` 0.23.0 and `httptools` 0.9.0 (`pip install uvloop httptools`, then
`PY_UVLOOP=1 PY_WORKERS=16 python fastlogs-rs/speed.py`, a third run; requests per second at 32
connections; "plain" is uvicorn's standard event loop and HTTP parser as in the tables above):

| Request | 1 worker, plain | 1 worker, uvloop | 16 workers, plain | 16 workers, uvloop | Rust |
|---|---:|---:|---:|---:|---:|
| Web page | 920 | 1,144 | 7,851 | 7,986 | 23,475 |
| Schema text (no database) | 6,538 | 10,731 | 43,557 | 66,421 | 117,746 |
| Saved views (SQLite) | 1,870 | 2,459 | 20,208 | 19,147 | 19,627 |
| Ask (rules) | 1,250 | 1,522 | 2,211 | 2,151 | 8,550 |
| SQL: count by service | 582 | 674 | 1,309 | 1,321 | 1,898 |
| SQL: 1,000 rows back | 290 | 336 | 698 | 713 | 833 |
| SPL: errors by service | 564 | 667 | 1,470 | 1,392 | 2,434 |
| Search `timeout` | 256 | 292 | 524 | 530 | 571 |
| MCP tool call (`timeseries`) | 392 | 426 | 1,004 | 930 | 2,455 |

One Python process gains 9% to 24% (64% on the schema request), and its slowest 1% of count
queries drops from 123 ms to 55 ms. With 16 workers only the schema request gains (52%); the rest
is within about 8% either way, which a rerun could move. Memory is unchanged. The two packages are
not in `requirements.txt`; once installed, uvicorn uses them without a code change.

Limits: one short run per cell, so the one-connection database rows are within what a rerun could
move; on larger data ClickHouse time grows and the two move closer; ingest, alerts and Ask through
Claude were not measured.

## Shipping logs to fastlog (`shipper/`)

Services send logs through a shipper: a small program on the same machine as the service that
follows its log files and posts batches to `POST /api/ingest`. `shipper/vector.yaml` is a ready
config for [Vector](https://vector.dev); it works with the Python and the Rust server.

```bash
# on the fastlog side: one secret per sender, and TLS from a reverse proxy in front of the server
FASTLOGS_TOKENS="checkout:<secret>" ./fastlogs-rs/target/release/fastlogs

# on the machine whose logs are collected
export FASTLOGS_URL=https://logs.example.com FASTLOGS_TOKEN=<secret>
export FASTLOGS_SERVICE=checkout FASTLOGS_LOG_FILES='/var/log/checkout/*.log'
vector --dangerously-allow-env-var-interpolation --config shipper/vector.yaml
```

Plain lines become the message, with the level taken from the first DEBUG/INFO/WARN/ERROR/FATAL
word. JSON lines keep their own `message` (or `msg`), `level`, `service`, `status`, `duration_ms`,
`trace_id` and `timestamp` (or `time`, `ts`). Blank lines are dropped. Events wait on the sender's
disk (up to 1 GB) while the server is unreachable.

`python shipper/check.py` starts the Rust server and Vector 0.63.0 and checks the whole path against
a real ClickHouse: 1,004 mixed lines arrive with the fields above; 500 lines written while the
server was stopped and 300 written while Vector was stopped each arrive exactly once; 200,000 lines
written at once arrived in 3.8 s (about 52,000 events/s, one run, everything on one machine).

Limits: one sender and one file in the test; multi-line messages such as stack traces arrive as one
event per line; the server rejects a whole batch for one invalid event, which the config avoids for
the cases it knows (empty message, out-of-range numbers, unreadable timestamps); senders are
separated only when each gets a token with its own service prefix (see access tokens above), and
then `FASTLOGS_SERVICE` must start with that prefix; log rotation, Docker and Kubernetes
sources and other shippers (Fluent Bit, OpenTelemetry) were not tried.

## Self-maintaining services (`maintain/`)

Since all of a service's logs are in fastlog, a small loop can turn errors into fixes.
`maintain/maintainer.py` (standard library only) asks `/api/find_errors` every minute for error
kinds, grouped by pattern. For each kind it has not handled before it writes an incident file (the
pattern, the counts, the log lines around the last occurrence, and the task) and runs a coding agent
on it inside a checkout of the service's code. The task tells the agent to fix the cause on a new
branch `fix/incident-<id>`, add a test, commit and stop. With `MAINTAIN_PR=1` the loop then pushes
that branch to `origin` and opens a pull request with `gh pr create`; a person reviews and merges
it. The agent itself never pushes, so it needs no access to the remote.

```bash
FASTLOGS_URL=https://logs.example.com FASTLOGS_TOKEN=<token> \
MAINTAIN_SERVICE=checkout MAINTAIN_REPO=/srv/checkout-code \
MAINTAIN_AGENT=/srv/run-agent.sh python maintain/maintainer.py
```

`MAINTAIN_AGENT` is any command; it gets the incident file path as its last argument and runs with
the repo as its working directory. Without it the loop only writes incident files. For Claude Code
the command would be a two-line script such as `claude -p "$(cat "$1")"` with permission to edit,
run tests and run `git`. That script is not in the repo; `maintain/check.py` tests only the loop
around it. `MAINTAIN_GIT` and `MAINTAIN_GH` name the git and GitHub CLI commands if they are not
`git` and `gh`.

As a service for several clients: `MAINTAIN_CLIENTS=clients.json` names a file with a list of clients,
each `{"name", "service", "repo", "webhook", "pr", "token"}`. One process then serves them all, each with its
own folder of incidents and its own hourly limit. `token` is the client's own fastlog token: give each
client a token limited to its service prefix (see access tokens above) and the server itself keeps
other clients' logs out of that client's incidents, whatever `service` says. Alerts: when an incident opens and when it has an
outcome, the loop posts JSON to the client's `webhook` (or `MAINTAIN_WEBHOOK`): a `text` line plus
`event`, `client`, `incident`, `service`, `pattern`, `count`, `status`, `pr` and `solution`. The
solution is the end of the agent's answer, which the task asks to close with a summary for the
operators: the cause and what was changed, or, when the cause is not in the code (a database, a disk,
another service), what they should do. The full answer is kept as `incident-<id>.result.md`.

Guard rails: each error kind is handled once (recorded in `state.json` before the agent starts, so a
crash does not pay for it twice); kinds seen fewer than `MAINTAIN_MIN_COUNT` times (5) are ignored;
at most `MAINTAIN_MAX_PER_HOUR` incidents (3) are handed out per hour; an agent run is stopped after
30 minutes; log text reaches the agent only inside a file, never on a command line.

`python maintain/check.py` runs the loop against the Rust server with a fake agent. Result (one run,
fresh ClickHouse): 20 errors of one kind made one incident and one agent run, 3 of another kind were
ignored; the same errors did not start the agent again; a failing agent was recorded and not
retried; the hourly limit held back a third incident; an unreachable server made the loop exit with
an error. Pull request step, against a local git remote and a fake `gh`: the agent's branch arrived
on the remote, `gh` was asked once for a pull request from it and the URL was recorded; log text in
the pull request body sits in a code block, where `@names` notify nobody; the checkout was back on
its starting branch; an agent that made no branch led to no push; a failing `gh` was recorded.
Clients and alerts, with a local webhook receiver: two clients each got their own incident in their
own folder and the agent ran in their own repo; the webhook got `opened` then `outcome` for its own
client only, the second carrying the agent's summary; a dead webhook did not stop the loop. Clients with their
own tokens: a client with no `service` filter got incidents for its own errors only, and a client
that named another client's service got nothing. 26 checks in all.

**Self-serve sign-up.** Start the Rust server with `FASTLOGS_SIGNUP_CODE=<code>` (and a full-access
token in `FASTLOGS_TOKENS` for the maintainer). `/signup` is then a page where a client who knows
the code enters a name and, if they want fixes and alerts, a GitHub repository and a webhook. They
get a token limited to services named `<name>-...`, shown once, with the three commands to paste: a
test log line, the Vector shipper, and `claude mcp add` for the MCP server. Clients are kept in the
server's SQLite file and survive a restart. `MAINTAIN_CLIENTS=server` makes the maintainer serve
those clients: it reads the list every round (`GET /api/clients`), reads each client's logs with
its own token narrowed to that client by the `X-Fastlogs-Scope` header, clones the client's repo
into `MAINTAIN_DIR/<name>/repo` and opens pull requests there. A client without a repo gets alerts
only; the agent never runs outside a client's own clone.

Two more things become incidents. A kind of 4xx answer (404, 401, ...) seen at least
`MAINTAIN_4XX_MIN` times (20) in the window, and new or at least tripled against the window before.
And a service that logged at least 20 lines in 10 minutes and then nothing for 10
(`MAINTAIN_SILENCE`): an alert only, at most one per service per hour, since there is nothing in
the logs for an agent to fix from. A webhook at `hooks.slack.com` gets the message as Slack's
`text`; any other address gets the full JSON.

**Several repositories.** A client may give up to 20 repositories at sign-up (one address per
line) and replace the list later with `POST /api/repos {"repo": "address address"}` and its own
token. Each is cloned to `MAINTAIN_DIR/<name>/repo-<owner>-<repo>`. Which one an error is fixed in
goes by name: an error in service `<name>-<repo>...` is fixed in that repo (the longest match wins,
letter case ignored), so `acme-checkout-worker` goes to the repository `checkout`. A client with
one repo needs no naming: every service goes there. With several, a service that matches none gets
alerts only. There is no stored service-to-repo table yet.

**Tokens.** The server keeps only the SHA-256 of each token, in memory and in its SQLite file, so
reading that file gives nobody access. A client swaps its token with `POST /api/rotate` (sent with
the token itself; the old one stops at once). A full-access token removes a client with
`DELETE /api/clients/<name>`; the client's logs stay.

**Repo access through a GitHub App.** With `MAINTAIN_GH_APP_ID` and `MAINTAIN_GH_APP_KEY` set, the
maintainer acts as that app: for each signed-up client's repo it asks GitHub whether the app is
installed there, and if so gets a one-hour token limited to that one repository, used to clone,
pull, push and open the pull request. git gets the token through the environment of that one
command, so it is never on a command line or in the clone's config. A client that names a repo
where the app is not installed gets alerts only, which is also the ownership check: only someone
who controls a repository can install an app on it. The app needs read and write on Contents and
Pull requests. Without these two settings the machine's own git and `gh` login is used, as before.

**Merging.** A client that ticks "merge automatically" at sign-up gets `gh pr merge --auto` on each
pull request: GitHub merges it once the repository's required checks pass, and the client's own
pipeline deploys it as it does any merge. If the repository does not allow auto-merge, the pull
request stays open for a person. The default is off.

**Alerts.** A webhook written `https://events.pagerduty.com/v2/enqueue?routing_key=<key>` opens a
PagerDuty alert (Events API v2, one per incident, the outcome added to it). A signed-up client's
webhook is only called if its host resolves to public addresses, and redirects are not followed, so
it cannot be pointed at the maintainer's own machine or network. The agent process no longer gets
the maintainer's fastlog token or the app key's path in its environment.

`python maintain/app_check.py` covers the GitHub App, alert formats and webhook rule against a
stand-in GitHub API on 127.0.0.1 (18 checks passed): both API calls carry a claim signed with the
app's key that names the app and expires within ten minutes; the token is asked for one repository
and reused; a repo without the app, or a missing key file, gives no token; the token reaches git
only through the environment; Slack, PagerDuty and plain bodies; local and private addresses are
refused for signed-up clients and still allowed for the operator's own webhook.

**Hosting.** `deploy/` has what one Linux machine needs: two systemd units (server, maintainer),
an example `/etc/fastlog.env`, and a Caddyfile that puts HTTPS in front (Caddy gets the
certificate). ClickHouse is installed from its own packages. The units pass
`systemd-analyze verify`; none of this has been run on a real server.

`python maintain/signup_check.py` covers sign-up with a fake git, gh and agent (one run, fresh
ClickHouse, 45 checks passed): a client with two repos had each error fixed in the repo its
service name points to, and an error in a service matching neither only reported; a client
replaces its repo list; the server's file holds hashes, not tokens; a rotated token works
and the old one does not, also after a restart; a removed client's token stops working; a client
that chose auto-merge has GitHub asked to merge when checks pass; the clone is pulled before the
agent runs; and as before: refused sign-ups (wrong code, bad name, a repo that is not a GitHub
address or looks like a command option, a webhook that is not https, a taken name) create nothing;
a new token writes and reads only its own services and still works after a server restart; a
client token cannot list clients or widen itself with the scope header; the maintainer cloned the
repo of the client that gave one, ran the agent there and opened a pull request, and only reported
for the client without a repo; a burst of 404s and a service gone quiet each became an incident;
no client's incidents held another's errors.

One trial with a real agent (Claude Code 2.1.84, headless, allowed to edit files and run `git` and
`python`): a 9-line demo service raised `KeyError: 'currency'` on every fourth order; from the
incident file alone the agent found the cause, fixed it on `fix/incident-<id>`, added a test that
fails on the old code and committed. The demo repo had no remote, so no pull request was opened.

A live trial on a real code base: a small shop API on a checkout of the Bottle web framework
(3,800-line `bottle.py`, no git history), steady traffic of 20 requests per second, its log file
shipped by Vector with `shipper/vector.yaml`. Two breakages were planted in `bottle.py`, one per
round, and deployed without running tests: query parameters without `=` crashed, then unreadable
`If-Modified-Since` headers crashed. Each made about one request in eight fail. The loop
(`MAINTAIN_EVERY=5`) had a committed fix 119 s and 112 s after the bad deploy. Both fixes were
correct one-line changes; the full test suite passed (374 tests); after a restart on the fix the
service logged 496 requests and 0 errors in 25 s (measured in round 2 only). In round 1 the agent
added a test; in round 2 it added none because an existing test already covered the bug.

A third round used a harder breakage: `request.json` stopped recognising a JSON content type
written in other letter case, so one client in eleven crashed inside the service's own handler
(`service.py`), not in the framework, and the repo's 374 tests still passed with the bug in. The
service log showed each request's content type. The agent fixed the cause in `bottle.py`, not the
symptom in the handler, and added a test; committed 138 s after the bad deploy; afterwards 502
requests and 0 errors in 25 s, and the affected client's order returned 200.

Limits: one run per breakage; all three were crashes that log an error, and the third relied on the
content type being in the log. Wrong results or slowness without an error line are not noticed.
The pull request step was run once for real: with the third breakage in a private GitHub repo, the
loop pushed the agent's branch and opened a pull request 99 s after the service started. In that
run the agent named the same cause as before but only made the handler answer 400 instead of
crashing, so the errors would stop while the affected client stays broken. Same bug, same logs,
different fix than in round three: the review of the pull request is what catches this. After
the task text was tightened (fix the fault where it is; do not turn a crash into an error response),
one more run on the same bug fixed the cause again. One run each, so this shows the fix varies, not
that the wording cures it. The restart on the fix was done by hand; changes an agent leaves
uncommitted stay in the checkout.

Not a hosted service yet: nothing here has run on a public server, against a real GitHub App, a
real Slack workspace or PagerDuty (the app flow was checked against a stand-in API, the alert
bodies by their shape, `gh pr merge --auto` with a fake `gh`); sign-up is guarded by one shared
code, with no accounts and no email check; agent runs share one machine and one user, so a
container per run is still needed before clients who do not trust each other are served; a
webhook's host is looked up once for the check and again for the request; infra problems get a
written recommendation, nothing is restarted or scaled; deploying a merged fix is the client's own
pipeline; a service that has always been quiet, or dies before its first 20 lines, raises no
silence alert; the agent has not been run on a real infra incident. Log lines are written
by whoever can make the service log something, and the agent that reads them can change code: the
incident file marks them as evidence and the pull request review is the control, but the agent
should run with as little access as it needs. An error kind that comes back after its fix is not
reopened. Latency and outage problems that log no errors are not noticed. One loop serves one
repository.

### Costs per team

One installation (its own ClickHouse and server) serves one company; no two companies share a database. Inside it,
each team is a client with its own token and service prefix. The **Costs** tab of the site, and `GET /api/costs?month=2026-12`,
show what a month cost:

- **Logs**: lines and bytes of log text per team and per day, counted from the stored logs, times `FASTLOGS_PRICE_GB`.
- **AI fixes**: every run of the coding agent with its tokens, outcome and cost, also a run that found no fix or whose
  fix was declined. The maintainer reads the cost from the agent's output (Claude Code with `--output-format json`
  prints `total_cost_usd`) and reports it to the server. It is charged at cost, plus `FASTLOGS_AI_MARKUP` percent.
- **Monthly fee**: `FASTLOGS_PRICE_MONTH`, a line for the company, not for a team.

A team's token sees its own row only. A full-access token sees every team, the fee, and what the month cost us
(`FASTLOGS_HOSTING_COST` plus the AI runs) with the margin. With `FASTLOGS_AI_CAP` set, a team whose AI charge for the
month has reached it gets its new errors reported but not fixed until the next month; if the maintainer cannot ask the
server, it leaves the error for the next round instead of spending.

Checked by `maintain/check.py` (an agent that reports a cost, the Costs data, the cap, a team's own view) and unit tests in
`costs.rs` and `meta.rs`. Not done: invoices, payment, currencies other than US dollars, a per-team cap (the cap is
one figure for every team), and one view across several installations. Log bytes are added up by reading the month's
messages, which will need a rollup on a large installation. An agent run that is stopped by the timeout is counted
with a cost of 0, because it never got to report one.

## Files

- `maintain/maintainer.py` — loop that turns new error kinds into incident files and agent runs; `maintain/check.py` — its end-to-end check; `maintain/signup_check.py` — sign-up to pull request, end to end; `maintain/app_check.py` — GitHub App tokens, alert formats, webhook rule
- `deploy/` — systemd units, example settings and Caddyfile for one Linux machine with HTTPS
- `web/signup.html` — the sign-up page
- `shipper/vector.yaml` — Vector config that ships log files to `/api/ingest`; `shipper/check.py` — its end-to-end check
- `engine.py` — schema, macro expansion, guardrails, query builders, saved views (SQLite)
- `alerts.py` — alerts and the audit log; `test_ops.py` — tokens, audit, ingest and alerts end to end
- `eval_debug.py` — evaluation set for the debugging tools
- `nl.py` — plain-English → query (Claude or built-in rules); `test_nl.py`
- `spl.py` — SPL → ClickHouse SQL translator; `test_spl.py` — its checks
- `server.py` — web UI + JSON API + MCP tools in one process
- `seed.py` — synthetic data generator
- `cluster/make_cluster.py` — local real-ClickHouse server or shard cluster for fan-out tests
- `bench_ingest.py` — ingest load test (target events/s, query latency under load, cost per schema feature)
- `bench.py` — latency benchmark; `bench_search.py` — log search; `bench_dashboard.py` — 10 graphs over long ranges; `bench_old.py` — old 1-hour windows; `loadtest.py` — concurrency; `coldtest.py` — cold start; `compare_duckdb.py`
- `test_real_logs.py`, `load_hdfs.py` — real-log checks (datasets from loghub, not included)
- `web/index.html` — dependency-free UI (SVG charts)

## Not done / next steps for production

- A read-only database user instead of the regex SQL guard; the access tokens here are shared secrets with no roles, expiry or per-user permissions, and are not a substitute for real authentication (OIDC/SSO) or TLS.
- Ingest via OTel Collector or Vector with batching, and Kafka if bursts need buffering; `/api/ingest` is a convenience, not a pipeline.
- A dedicated column per hot message field (the `attrs` map helps 4–5×, but an equality on a common value still scans); nested JSON logs.
- Replication and failover (replicas, ClickHouse Keeper); shards on separate machines.
- Retention: `TTL ts + INTERVAL 30 DAY`, tiered storage to S3.
- More SPL: `spath`/JSON fields, `transaction`, `join`/subsearches, `lookup`; pivoted `chart` output; importing Splunk dashboards, saved searches and alerts.
- Alerting is minimal: no silencing, grouping, escalation or "for N minutes" hold-off; the webhook URL is not restricted, so only expose alert creation to trusted users.
- Detection of weak incidents (error rate rising from ~2 % to 3–5 %), and an evaluation of how well a model uses the debugging tools, not only of the tools themselves.
- Text search is whole-token (case-insensitive); add an ngram index for fast substring/wildcard search.
- Multi-panel dashboards in the UI; server-rendered charts so MCP clients can show a graph inline.
- A note on the benchmark numbers: "warm" medians repeat the same query, and ClickHouse remembers which data blocks matched a filter, so a repeated query can be much faster than a new one (a trace lookup measured 8 ms repeated against 100 ms with a fresh id). The first-run figures quoted alongside are the ones to plan with.
