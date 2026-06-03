-- ===================================================================
-- FOREX STREAM PROCESSING WITH FLINK SQL (Confluent Cloud)
-- Real-time transformations, enrichment, and aggregations
-- ===================================================================

-- Execute ONE statement at a time in Confluent Cloud Flink SQL Workspace
-- 1. Copy-paste CREATE TABLE → Run 
-- 2. Copy-paste INSERT INTO → Run
-- 3. Repeat for each query
-- DO NOT paste CREATE TABLE + INSERT INTO together!
-- 
-- ===================================================================

-- ===================================================================
-- 1. CREATE TABLE FROM RAW KAFKA TOPIC
-- ===================================================================

-- Create table mapping to raw forex rates topic
-- Confluent Cloud Flink SQL infers topic from table name when using json-registry
CREATE TABLE forex_rates_raw_flink (
    `base` STRING,
    `date` STRING,
    `rates` MAP<STRING, DOUBLE>,
    `producer_timestamp` STRING,
    `source` STRING,
    `event_time` TIMESTAMP_LTZ(3) METADATA FROM 'timestamp',
    WATERMARK FOR `event_time` AS `event_time` - INTERVAL '5' SECONDS
) WITH (
    'value.format' = 'json-registry'
);


-- ===================================================================
-- 2. FLATTEN EXCHANGE RATES (Unnest rates map into rows)
-- ===================================================================

-- Flink doesn't support EXPLODE directly, we need to use CROSS JOIN UNNEST
CREATE TABLE forex_rates_flattened_flink (
    `base_currency` STRING,
    `target_currency` STRING,
    `exchange_rate` DOUBLE,
    `rate_date` STRING,
    `producer_timestamp` STRING,
    `source` STRING,
    `event_time` TIMESTAMP_LTZ(3),
    WATERMARK FOR `event_time` AS `event_time` - INTERVAL '5' SECONDS
) WITH (
    'value.format' = 'json-registry'
);

-- Insert statement to flatten the rates map
-- Using flat schema (direct field access, no response. prefix)
INSERT INTO forex_rates_flattened_flink
SELECT 
    `base` AS base_currency,
    rate_entry.rate_key AS target_currency,
    rate_entry.rate_value AS exchange_rate,
    `date` AS rate_date,
    producer_timestamp,
    source,
    event_time
FROM forex_rates_raw_flink
CROSS JOIN UNNEST(rates) AS rate_entry (rate_key, rate_value);


-- ===================================================================
-- 3. ENRICH WITH CURRENCY PAIR CODE
-- ===================================================================

CREATE TABLE forex_rates_enriched_flink (
    `base_currency` STRING,
    `target_currency` STRING,
    `currency_pair` STRING,
    `exchange_rate` DOUBLE,
    `rate_date` STRING,
    `producer_timestamp` STRING,
    `source` STRING,
    `event_time` TIMESTAMP_LTZ(3),
    `event_timestamp_formatted` STRING,
    WATERMARK FOR `event_time` AS `event_time` - INTERVAL '5' SECONDS
) WITH (
    'value.format' = 'json-registry'
);

INSERT INTO forex_rates_enriched_flink
SELECT 
    base_currency,
    target_currency,
    CONCAT(base_currency, '/', target_currency) AS currency_pair,
    exchange_rate,
    rate_date,
    producer_timestamp,
    source,
    event_time,
    DATE_FORMAT(event_time, 'yyyy-MM-dd HH:mm:ss') AS event_timestamp_formatted
FROM forex_rates_flattened_flink;


-- ===================================================================
-- 4. REAL-TIME AGGREGATIONS
-- ===================================================================

-- 1-minute tumbling window aggregation
-- NOTE: rate_volatility set to 0.0 instead of STDDEV_SAMP to avoid NaN/Infinity
-- issues with JSON Schema Registry (NaN produced when only 1 record in window)
CREATE TABLE forex_rates_1min_agg_flink (
    `currency_pair` STRING,
    `window_start` TIMESTAMP_LTZ(3),
    `window_end` TIMESTAMP_LTZ(3),
    `message_count` BIGINT,
    `avg_rate` DOUBLE,
    `min_rate` DOUBLE,
    `max_rate` DOUBLE,
    `rate_volatility` DOUBLE,
    `latest_rate` DOUBLE
) WITH (
    'value.format' = 'json-registry'
);

INSERT INTO forex_rates_1min_agg_flink
SELECT 
    currency_pair,
    window_start,
    window_end,
    COUNT(*) AS message_count,
    AVG(exchange_rate) AS avg_rate,
    MIN(exchange_rate) AS min_rate,
    MAX(exchange_rate) AS max_rate,
    0.0 AS rate_volatility,
    LAST_VALUE(exchange_rate) AS latest_rate
FROM TABLE(
    TUMBLE(TABLE forex_rates_enriched_flink, DESCRIPTOR(event_time), INTERVAL '1' MINUTES)
)
GROUP BY currency_pair, window_start, window_end;


-- ===================================================================
-- 5. LATEST RATE PER CURRENCY PAIR (Deduplication)
-- ===================================================================

-- Maintains latest rate per currency pair
-- WHERE clause filters out records with NULL currency_pair (e.g., from schema mismatches)
-- NOTE: No PRIMARY KEY in Flink - ClickHouse ReplacingMergeTree handles deduplication

CREATE TABLE forex_rates_latest_flink (
    `currency_pair` STRING,
    `base_currency` STRING,
    `target_currency` STRING,
    `latest_rate` DOUBLE,
    `rate_date` STRING,
    `rate_timestamp` TIMESTAMP_LTZ(3),
    `source` STRING
) WITH (
    'value.format' = 'json-registry'
);

INSERT INTO forex_rates_latest_flink
SELECT 
    currency_pair,
    base_currency,
    target_currency,
    exchange_rate AS latest_rate,
    rate_date,
    event_time AS rate_timestamp,
    source
FROM forex_rates_enriched_flink
WHERE currency_pair IS NOT NULL;


-- ===================================================================
-- NAMING CONVENTION & ARCHITECTURE
-- ===================================================================
-- Python Producer → Kafka Topic → Flink Table → Kafka Topic → ClickPipe → ClickHouse Table → Preset
-- 
-- NAMING PATTERN (with json-registry format):
-- - Kafka Topics: Same as Flink table names (e.g., forex_rates_raw_flink)
-- - Flink Tables: *_flink (e.g., forex_rates_raw_flink)
-- - ClickHouse Tables: *_clickhouse (e.g., forex_rates_enriched_clickhouse)
-- 
-- EXAMPLE FLOW:
-- 1. Producer writes to: forex_rates_raw_flink (Kafka topic = Flink table name)
-- 2. Flink reads via table: forex_rates_raw_flink
-- 3. Flink writes to: forex_rates_enriched_flink (topic auto-created)
-- 4. ClickPipe consumes from: forex_rates_enriched_flink (Kafka topic)
-- 5. ClickPipe writes to ClickHouse: forex_rates_enriched_clickhouse
-- 6. Preset visualizes from: forex_rates_enriched_clickhouse
-- ===================================================================

-- ===================================================================
-- DEPLOYMENT SUMMARY
-- ===================================================================
-- Total queries: 5 Flink tables + 4 INSERT statements
-- Total Kafka topics AUTO-CREATED by Flink (same name as tables): 5
--   1. forex_rates_raw_flink (input - producer writes here)
--   2. forex_rates_flattened_flink
--   3. forex_rates_enriched_flink - Primary for ClickPipe
--   4. forex_rates_1min_agg_flink - For time-series analysis
--   5. forex_rates_latest_flink - For latest rate dashboards
--
-- NOTE: With 'json-registry' format, Flink infers topic name = table name
-- 
-- RECOMMENDED CLICKPIPES TO CREATE (3 total):
-- Priority 1: forex_rates_enriched_flink → forex_rates_enriched_clickhouse
-- Priority 2: forex_rates_latest_flink → forex_rates_latest_clickhouse
-- Priority 3: forex_rates_1min_agg_flink → forex_rates_1min_agg_clickhouse
-- 
-- Execution order: Deploy queries 1-5 sequentially in Flink SQL Workspace


