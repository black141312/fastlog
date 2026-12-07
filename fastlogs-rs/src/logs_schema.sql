CREATE TABLE IF NOT EXISTS logs (
        ts          DateTime64(3, 'UTC') CODEC(Delta(8), ZSTD(1)),
        service     LowCardinality(String),
        level       LowCardinality(String),
        host        LowCardinality(String),
        status      UInt16,
        duration_ms UInt32 CODEC(T64, ZSTD(1)),
        trace_id    String CODEC(ZSTD(1)),
        message     String CODEC(ZSTD(3)),
        -- Work done once at ingest instead of on every query:
        -- key=value pairs from the message become a typed lookup column ...
        attrs       Map(LowCardinality(String), String) MATERIALIZED mapFromArrays(
                        extractAllGroupsHorizontal(message, '(?:^|[\\s,;&?])([A-Za-z_][\\w.]*)="?([^\\s",;&]+)')[1],
                        extractAllGroupsHorizontal(message, '(?:^|[\\s,;&?])([A-Za-z_][\\w.]*)="?([^\\s",;&]+)')[2]),
        -- ... and the message template (numbers / ids masked) is stored for pattern grouping.
        pattern     LowCardinality(String) MATERIALIZED replaceRegexpAll(message, '(^|[_=:\\s(\\[,/])-?\\d+(?:[.:]\\d+)*|\\b[0-9a-fA-F]{12,}\\b|\\d+(?:[.:]\\d+)*', '\\1<*>'),
        INDEX idx_message message TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(message)),
        INDEX idx_attr_values mapValues(attrs) TYPE bloom_filter(0.01) GRANULARITY 1,
        INDEX idx_trace trace_id TYPE bloom_filter(0.01) GRANULARITY 1
    )
    ENGINE = MergeTree
    PARTITION BY toDate(ts)
    ORDER BY (service, level, ts)
-- ;;
CREATE TABLE IF NOT EXISTS logs_1m (
        minute       DateTime('UTC'),
        service      LowCardinality(String),
        level        LowCardinality(String),
        count        SimpleAggregateFunction(sum, UInt64),
        errors_5xx   SimpleAggregateFunction(sum, UInt64),
        duration_sum SimpleAggregateFunction(sum, UInt64),
        duration_q   AggregateFunction(quantilesTDigest(0.5, 0.95, 0.99), UInt32)
    )
    ENGINE = AggregatingMergeTree
    PARTITION BY toYYYYMM(minute)
    ORDER BY (service, level, minute)
-- ;;
CREATE MATERIALIZED VIEW IF NOT EXISTS logs_1m_mv TO logs_1m AS
    SELECT
        toStartOfMinute(ts) AS minute, service, level,
        count() AS count,
        countIf(status >= 500) AS errors_5xx,
        sum(duration_ms) AS duration_sum,
        quantilesTDigestState(0.5, 0.95, 0.99)(duration_ms) AS duration_q
    FROM logs GROUP BY minute, service, level
-- ;;
CREATE TABLE IF NOT EXISTS logs_1h (
        hour         DateTime('UTC'),
        service      LowCardinality(String),
        level        LowCardinality(String),
        count        SimpleAggregateFunction(sum, UInt64),
        errors_5xx   SimpleAggregateFunction(sum, UInt64),
        duration_sum SimpleAggregateFunction(sum, UInt64),
        duration_q   AggregateFunction(quantilesTDigest(0.5, 0.95, 0.99), UInt32)
    )
    ENGINE = AggregatingMergeTree
    PARTITION BY toYYYYMM(hour)
    ORDER BY (service, level, hour)
-- ;;
CREATE MATERIALIZED VIEW IF NOT EXISTS logs_1h_mv TO logs_1h AS
    SELECT
        toStartOfHour(ts) AS hour, service, level,
        count() AS count,
        countIf(status >= 500) AS errors_5xx,
        sum(duration_ms) AS duration_sum,
        quantilesTDigestState(0.5, 0.95, 0.99)(duration_ms) AS duration_q
    FROM logs GROUP BY hour, service, level
-- ;;
CREATE TABLE IF NOT EXISTS logs_1h_dims (
        hour         DateTime('UTC'),
        service      LowCardinality(String),
        host         LowCardinality(String),
        status       UInt16,
        count        SimpleAggregateFunction(sum, UInt64),
        duration_sum SimpleAggregateFunction(sum, UInt64)
    )
    ENGINE = AggregatingMergeTree
    PARTITION BY toYYYYMM(hour)
    ORDER BY (service, host, status, hour)
-- ;;
CREATE MATERIALIZED VIEW IF NOT EXISTS logs_1h_dims_mv TO logs_1h_dims AS
    SELECT toStartOfHour(ts) AS hour, service, host, status, count() AS count, sum(duration_ms) AS duration_sum
    FROM logs GROUP BY hour, service, host, status
