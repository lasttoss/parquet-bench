# Firebase Analytics -> ClickHouse

Firebase does not publish events anywhere except BigQuery, and by default only once a
day. Everything below works with what Google documents; the streaming option changes
the picture from "next day" to "a few minutes", which is the only reason this pipeline
is worth building.

## What Google actually promises

From the Firebase BigQuery export docs:

> "Firebase sets up daily syncs of your data to BigQuery."
> "The timing and duration of the sync job can change, so we don't recommend scheduling
> downstream operations or jobs based on a specific timing of the export."
> "The initial propagation of data for export may take up to 48 hours."

From the GA4 BigQuery export docs, comparing the three export types:

| export | freshness | caveat |
|---|---|---|
| Daily (default) | previous day, "typically mid-afternoon in your property's timezone, but can be delayed until later in the day or the next day" | no SLA |
| Streaming (`events_intraday_YYYYMMDD`) | "within a few minutes" | "best-effort service: operates without a completeness SLO and may contain data gaps"; new-user attribution excluded; $0.05/GB; table is deleted when `events_YYYYMMDD` is complete |
| Fresh Daily (360 only) | "typically within 60 minutes" | requires Analytics 360 |

Two consequences that shape the design:

1. **Daily tables keep changing.** "Analytics will update daily tables for up to 2
   calendar days, plus today beyond the date of the table" for late events from
   Measurement Protocol and the Firebase SDKs. A one-shot import of "yesterday" is not
   final.
2. **Streaming rows are split per export operation.** The intraday table "can include
   records of a session when that session spans multiple export operations", so the same
   logical event can appear more than once.

So: no exactly-once anywhere. The pipeline is at-least-once with dedupe in ClickHouse.

## Enabling it

1. GA4 -> Admin -> BigQuery Links. For a Firebase-linked property there is only one
   link possible ("If a Google Analytics property and a Firebase project are integrated,
   they cannot be linked to separate BigQuery projects"), so the toggle has to be turned
   on for that existing link, or the link has to be recreated with streaming enabled.
2. Turn on **Streaming export**. Intraday tables appear from that moment; there is no
   backfill of past intraday data.
3. Note that the initial Firebase propagation to BigQuery can take up to 48 hours, so
   the daily table may simply not exist yet on a fresh project.

I have not verified the GA4 UI toggle on a Firebase-integrated property — the docs do
not say yin or yang, and the check has to be done in the console.

## Schema and dedupe

`sql/clickhouse/firebase_events.sql` creates `fb.events` as
`ReplacingMergeTree(_version)` partitioned by month, ordered by the identity key.

- `_key` (materialized) = `cityHash64(event_name, user_pseudo_id, event_timestamp,
  ga_session_id)`. Weakness: two identical events with the same name, same user and same
  microsecond timestamp in the same session collapse into one. If that matters, add
  `batch_ordering_id` / `batch_page_id` to the key — they exist when the export includes
  them.
- `_version` (materialized) = `source_rank * 4e9 + unix_seconds(_ingested_at)` with
  `intraday=1`, `daily=2`. The rank dominates as long as unix seconds stay below 4e9
  (year 2096), so a daily row always beats an intraday row regardless of arrival order.

Queries that must not see duplicates use `FINAL`, or aggregate:

```sql
SELECT _key, argMax(event_name, _version) AS event_name,
       argMax(event_value_usd, _version)  AS event_value_usd
FROM fb.events
WHERE event_date = today()
GROUP BY _key;
```

`FINAL` reads everything in the selected range and merges on the fly — fine for a day,
expensive for a month.

## Run book

Intraday, every 30-60 minutes (re-reads the whole day, intentionally):

```
BQ_TOKEN=$(gcloud auth print-access-token) CH_PASSWORD=... \
python3 scripts/firebase_sync.py --project P --dataset analytics_123 --mode intraday \
        --max-bytes-billed 5000000000
```

Daily reconcile, after the daily table exists, and again on D+1 and D+2 for late events:

```
... python3 scripts/firebase_sync.py --project P --dataset analytics_123 \
        --date 2026-11-13 --mode daily
```

`--mode auto` picks daily when `events_YYYYMMDD` exists, otherwise intraday.

## Cost

Money leaves the account in three places:

- **Query bytes.** Each intraday run scans today's table. Only the columns in
  `SELECT_LIST` are read; `SELECT *` on the GA4 nested schema is many times more
  expensive. `--max-bytes-billed` hard-fails a run instead of silently overspending.
- **Streaming export**, billed by Google at $0.05/GB of exported data (~600,000 events
  per GB by their own ratio).
- **ClickHouse storage** for the duplicate rows that exist between merges.

Worked example, clearly labelled as arithmetic and not measurement: 50M events/day is
~83 GB by Google's 600k-events-per-GB ratio, so streaming costs ~$4.2/day; an hourly
intraday read of that day is ~24 scans of the selected columns.

## What this does not prove

- Nothing here has been run against a real BigQuery dataset. The ClickHouse DDL is
  applied and the insert path is exercised by `--self-test` (canned rows through the real
  conversion and HTTP insert), but the BigQuery REST calls are unverified.
- The freshness numbers are Google's wording, not measurements from this pipeline.
- `EXPORT DATA` to Parquet was deliberately not used: rows still in the BigQuery streaming
  buffer are not available for table copy "typically for a few minutes", "in rare cases"
  up to 90 minutes, and ingestion-time partitioned tables park them in
  `__UNPARTITIONED__` with a NULL `_PARTITIONTIME` and no SLA for promotion. A query
  path sees those rows immediately; a file-export path does not.
