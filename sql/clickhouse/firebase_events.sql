-- Firebase Analytics / GA4 events landed in ClickHouse.
--
-- Source: BigQuery dataset analytics_<property_id>, tables
--   events_intraday_YYYYMMDD  (only if GA4 streaming export is enabled)
--   events_YYYYMMDD           (daily export, may still be updated for 2 days)
--
-- Dedupe model: at-least-once insert + ReplacingMergeTree(_version).
--   intraday rows are re-inserted on every sync run (the same row appears again
--   with a newer _ingested_at), daily rows always beat intraday because _version
--   carries the source rank in its high bits.

CREATE DATABASE IF NOT EXISTS fb;

CREATE TABLE IF NOT EXISTS fb.events
(
    event_date             Date,
    event_timestamp        DateTime64(6, 'UTC'),
    event_name             LowCardinality(String),
    event_value_usd        Nullable(Float64),
    user_id                String,
    user_pseudo_id         String,
    ga_session_id          Nullable(Int64),
    ga_session_number      Nullable(Int64),
    platform               LowCardinality(String),
    stream_id              String,
    country                LowCardinality(String),
    city                   LowCardinality(String),
    os                     LowCardinality(String),
    device_category        LowCardinality(String),
    traffic_source_name    String,
    traffic_source_medium  String,
    traffic_source_source  String,
    params_json            String,
    items_qty              UInt32,
    items_revenue_usd      Float64,

    -- provenance
    _source                LowCardinality(String),   -- 'intraday' | 'daily'
    _ingested_at           DateTime,
    _batch                 String,                    -- sync run id, for audit

    -- identity + conflict resolution
    _key                   UInt64 MATERIALIZED cityHash64(
                               event_name, user_pseudo_id,
                               toString(event_timestamp),
                               toString(ga_session_id)),
    _version               UInt64 MATERIALIZED
                               ((if(_source = 'daily', 2, 1) * 4000000000)
                                + toUInt64(toUnixTimestamp(_ingested_at)))
)
ENGINE = ReplacingMergeTree(_version)
PARTITION BY toYYYYMM(event_date)
ORDER BY (_key, event_date);

-- Queries that must not see duplicates use FINAL, or aggregate with argMax.
--   SELECT ... FROM fb.events FINAL WHERE event_date = today()
-- Cheap alternative for dashboards (no FINAL):
--   SELECT _key, argMax(event_name, _version) AS event_name, ...
--   FROM fb.events GROUP BY _key
