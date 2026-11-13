#!/usr/bin/env python3
"""Firebase Analytics / GA4 BigQuery export -> ClickHouse.

No Python dependencies: BigQuery is called over REST with curl, ClickHouse over its
HTTP interface with curl. Auth token comes from the environment (see --help).

What it does
  intraday mode   read events_intraday_YYYYMMDD (needs GA4 "Streaming export"),
                  re-read the whole day on every run, insert everything again.
                  Rows that show up late therefore arrive on a later run.
  daily mode      read events_YYYYMMDD (complete-ish) and insert with _source='daily',
                  which always outranks intraday in ReplacingMergeTree(_version).
  auto mode       daily if the daily table exists for that date, else intraday.

Duplicate handling is ClickHouse' job (see sql/clickhouse/firebase_events.sql):
every row carries _source, _ingested_at and a materialized _key/_version.

Environment
  BQ_TOKEN     OAuth access token.  gcloud auth print-access-token
  CH_URL       default http://localhost:8123
  CH_USER      default default
  CH_PASSWORD  default empty

Example
  BQ_TOKEN=$(gcloud auth print-access-token) \
  CH_URL=http://10.0.0.5:8123 CH_PASSWORD=secret \
  python3 scripts/firebase_sync.py --project my-proj --dataset analytics_123456789 \
      --date 2026-11-13 --mode auto --max-bytes-billed 5000000000
"""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
import uuid

BQ_QUERY = "https://bigquery.googleapis.com/bigquery/v2/projects/{project}/queries"
BQ_RESULTS = (
    "https://bigquery.googleapis.com/bigquery/v2/projects/{project}"
    "/queries/{job}?pageToken={page}&maxResults={n}"
)

# Columns we keep. Everything else in the GA4 schema costs bytes and is not queried.
SELECT_LIST = """
  event_date,
  TIMESTAMP_MICROS(event_timestamp)                       AS event_timestamp,
  event_name,
  event_value_in_usd,
  user_id,
  user_pseudo_id,
  (SELECT SAFE_CAST(value.int_value AS INT64) FROM UNNEST(event_params)
     WHERE key = 'ga_session_id'     LIMIT 1)             AS ga_session_id,
  (SELECT SAFE_CAST(value.int_value AS INT64) FROM UNNEST(event_params)
     WHERE key = 'ga_session_number' LIMIT 1)             AS ga_session_number,
  platform,
  CAST(stream_id AS STRING)                               AS stream_id,
  geo.country                                             AS country,
  geo.city                                                AS city,
  device.operating_system                                 AS os,
  device.category                                         AS device_category,
  traffic_source.name                                     AS traffic_source_name,
  traffic_source.medium                                   AS traffic_source_medium,
  traffic_source.source                                   AS traffic_source_source,
  TO_JSON_STRING(ARRAY(SELECT AS STRUCT key,
                         COALESCE(value.string_value,
                                  CAST(value.int_value AS STRING),
                                  CAST(value.float_value AS STRING),
                                  CAST(value.double_value AS STRING)) AS value
                       FROM UNNEST(event_params)))        AS params_json,
  (SELECT SUM(SAFE_CAST(item.quantity AS INT64)) FROM UNNEST(items) AS item)  AS items_qty,
  (SELECT SUM(SAFE_CAST(item.price AS FLOAT64) * SAFE_CAST(item.quantity AS INT64))
     FROM UNNEST(items) AS item)                          AS items_revenue_usd
"""

CH_COLUMNS = [
    "event_date", "event_timestamp", "event_name", "event_value_usd", "user_id",
    "user_pseudo_id", "ga_session_id", "ga_session_number", "platform", "stream_id",
    "country", "city", "os", "device_category", "traffic_source_name",
    "traffic_source_medium", "traffic_source_source", "params_json", "items_qty",
    "items_revenue_usd", "_source", "_ingested_at", "_batch",
]


def log(msg: str) -> None:
    print(f"[firebase_sync] {msg}", flush=True)


def build_sql(project: str, dataset: str, table: str) -> str:
    return (
        f"SELECT {SELECT_LIST}\n"
        f"FROM `{project}.{dataset}.{table}`\n"
        f"WHERE event_date = @event_date"
    )


def run_bq(query: str, params: dict[str, str], token: str, project: str,
           max_bytes: int, page_size: int = 20000) -> tuple[list[dict], int, float]:
    """Run a query, return (rows, total_bytes_processed, seconds)."""
    body = {
        "query": query,
        "useLegacySql": False,
        "parameterMode": "NAMED",
        "queryParameters": [
            {
                "name": name,
                "parameterType": {"type": "STRING"},
                "parameterValue": {"value": value},
            }
            for name, value in params.items()
        ],
        "maxResults": page_size,
        "timeoutMs": 60000,
    }
    if max_bytes:
        body["maximumBytesBilled"] = str(max_bytes)

    started = time.time()
    out = subprocess.run(
        ["curl", "-sS", "--max-time", "600", "-X", "POST", "-H",
         f"Authorization: Bearer {token}", "-H", "Content-Type: application/json",
         "--data-binary", "@-", BQ_QUERY.format(project=project)],
        input=json.dumps(body), capture_output=True, text=True,
    )
    if out.returncode != 0:
        raise SystemExit(f"curl failed: {out.stderr.strip()[:400]}")
    resp = json.loads(out.stdout)
    if "error" in resp:
        err = resp["error"]
        raise SystemExit(f"bigquery error {err.get('code')}: {err.get('message', '')[:400]!r}")

    job = resp.get("jobReference", {}).get("jobId")
    total_bytes = int(resp.get("totalBytesProcessed", 0) or 0)
    rows: list[dict] = []
    schema = resp.get("schema", {}).get("fields", [])

    def collect(payload: dict) -> None:
        for r in payload.get("rows", []):
            rows.append(dict(zip([f["name"] for f in schema],
                                 [c.get("v") for c in r["f"]])))

    collect(resp)
    page = resp.get("pageToken")
    while page:
        got = subprocess.run(
            ["curl", "-sS", "--max-time", "300", "-H", f"Authorization: Bearer {token}",
             BQ_RESULTS.format(project=project, job=job, page=page, n=page_size)],
            capture_output=True, text=True,
        )
        if got.returncode != 0:
            raise SystemExit(f"curl failed on page: {got.stderr.strip()[:400]}")
        payload = json.loads(got.stdout)
        if "error" in payload:
            raise SystemExit(f"bigquery page error: {payload['error'].get('message')!r}")
        collect(payload)
        page = payload.get("pageToken")
    return rows, total_bytes, time.time() - started


def to_ts(value: str | None, *, micros: bool) -> str | None:
    """BigQuery REST returns TIMESTAMP as '2026-11-13 03:10:00.123456 UTC'."""
    if value in (None, ""):
        return None
    s = value.replace(" UTC", "").replace("T", " ")
    if micros and "." not in s:
        s += ".000000"
    return s


def to_row(raw: dict, *, source: str, ingested_at: str, batch: str) -> dict:
    def num(key: str, default=None):
        v = raw.get(key)
        if v in (None, ""):
            return default
        return int(v) if key in ("items_qty", "ga_session_id", "ga_session_number") else float(v)

    return {
        "event_date": raw.get("event_date"),
        "event_timestamp": to_ts(raw.get("event_timestamp"), micros=True),
        "event_name": raw.get("event_name") or "",
        "event_value_usd": num(raw.get("event_value_usd")
                                 if raw.get("event_value_usd") is not None
                                 else "event_value_in_usd"),

        "user_id": raw.get("user_id") or "",
        "user_pseudo_id": raw.get("user_pseudo_id") or "",
        "ga_session_id": num("ga_session_id"),
        "ga_session_number": num("ga_session_number"),
        "platform": raw.get("platform") or "",
        "stream_id": raw.get("stream_id") or "",
        "country": raw.get("country") or "",
        "city": raw.get("city") or "",
        "os": raw.get("os") or "",
        "device_category": raw.get("device_category") or "",
        "traffic_source_name": raw.get("traffic_source_name") or "",
        "traffic_source_medium": raw.get("traffic_source_medium") or "",
        "traffic_source_source": raw.get("traffic_source_source") or "",
        "params_json": raw.get("params_json") or "[]",
        "items_qty": num("items_qty", 0) or 0,
        "items_revenue_usd": num("items_revenue_usd", 0.0) or 0.0,
        "_source": source,
        "_ingested_at": ingested_at,
        "_batch": batch,
    }


def insert_ch(rows: list[dict], table: str) -> int:
    if not rows:
        return 0
    url = os.environ.get("CH_URL", "http://localhost:8123").rstrip("/")
    params = f"?user={os.environ.get('CH_USER', 'default')}"
    if os.environ.get("CH_PASSWORD"):
        params += f"&password={os.environ['CH_PASSWORD']}"
    params += "&query=" + f"INSERT INTO {table} FORMAT JSONEachRow".replace(" ", "+")
    payload = "\n".join(json.dumps(r, ensure_ascii=False) for r in rows)
    out = subprocess.run(
        ["curl", "-sS", "--max-time", "600", "--data-binary", "@-", url + params],
        input=payload, capture_output=True, text=True,
    )
    if out.returncode != 0 or out.stdout.strip():
        raise SystemExit(f"clickhouse insert failed: {out.stdout.strip()[:400] or out.stderr[:400]}")
    return len(rows)


def ch_exists(table: str, probe_query: str) -> bool:
    url = os.environ.get("CH_URL", "http://localhost:8123").rstrip("/")
    q = f"?user={os.environ.get('CH_USER', 'default')}&query=" + probe_query.replace(" ", "+")
    out = subprocess.run(["curl", "-sS", "--max-time", "20", "--data-binary", "", url + q],
                         capture_output=True, text=True)
    return out.returncode == 0 and "Exception" not in out.stdout


SELF_TEST_ROWS = [
    {
        "event_date": "2026-11-13",
        "event_timestamp": "2026-11-13 03:10:00.123456 UTC",
        "event_name": "level_end",
        "event_value_in_usd": None,
        "user_id": "",
        "user_pseudo_id": "u-selftest2",
        "ga_session_id": "111",
        "ga_session_number": "1",
        "platform": "ANDROID",
        "stream_id": "1",
        "country": "Vietnam",
        "city": "Hanoi",
        "os": "Android",
        "device_category": "mobile",
        "traffic_source_name": None,
        "traffic_source_medium": None,
        "traffic_source_source": None,
        "params_json": '[{"key":"level","value":"4"}]',
        "items_qty": None,
        "items_revenue_usd": None,
    },
    {
        "event_date": "2026-11-13",
        "event_timestamp": "2026-11-13 03:10:00.123456 UTC",
        "event_name": "level_end",
        "event_value_in_usd": "1.99",
        "user_id": "",
        "user_pseudo_id": "u-selftest2",
        "ga_session_id": "111",
        "ga_session_number": "1",
        "platform": "ANDROID",
        "stream_id": "1",
        "country": "Vietnam",
        "city": "Hanoi",
        "os": "Android",
        "device_category": "mobile",
        "traffic_source_name": "buy_iap",
        "traffic_source_medium": "cpc",
        "traffic_source_source": "google",
        "params_json": '[{"key":"level","value":"4"}]',
        "items_qty": "1",
        "items_revenue_usd": "1.99",
    },
]


def self_test(table: str) -> int:
    """Push two rows with the same _key through the real conversion + insert path."""
    batch = "selftest-" + uuid.uuid4().hex[:8]
    rows = [to_row(r, source="intraday", ingested_at="2026-11-13 04:00:00", batch=batch)
            for r in SELF_TEST_ROWS[:1]]
    rows += [to_row(r, source="daily", ingested_at="2026-11-14 09:00:00", batch=batch)
             for r in SELF_TEST_ROWS[1:]]
    n = insert_ch(rows, table)
    log(f"self-test inserted {n} rows, batch={batch}")
    log("now check: SELECT _source, event_value_usd FROM fb.events FINAL "
        "WHERE user_pseudo_id='u-selftest2'  (expect one row, _source=daily, 1.99)")
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--project")
    ap.add_argument("--dataset", help="analytics_<property_id>")
    ap.add_argument("--date", help="YYYY-MM-DD in the property timezone; default today UTC")
    ap.add_argument("--mode", choices=["intraday", "daily", "auto"], default="auto")
    ap.add_argument("--source-tz-offset", type=int, default=7,
                    help="property timezone offset used to decide 'today' (default +7)")
    ap.add_argument("--max-bytes-billed", type=int, default=5_000_000_000)
    ap.add_argument("--table", default="fb.events")
    ap.add_argument("--dry-run", action="store_true", help="print SQL and stop")
    ap.add_argument("--print-rows", type=int, default=0)
    ap.add_argument("--skip-ch", action="store_true", help="query only, do not insert")
    ap.add_argument("--self-test", action="store_true",
                    help="skip BigQuery, push canned rows into ClickHouse")
    args = ap.parse_args()

    if args.self_test:
        return self_test(args.table)

    if not args.project or not args.dataset:
        ap.error("--project and --dataset are required unless --self-test")

    date = args.date
    if not date:
        now = time.gmtime(time.time() + args.source_tz_offset * 3600)
        date = time.strftime("%Y-%m-%d", now)

    table_suffix = date.replace("-", "")
    daily_table = f"events_{table_suffix}"
    intraday_table = f"events_intraday_{table_suffix}"

    if args.mode == "auto":
        mode = "daily" if daily_table_exists(args.project, args.dataset, daily_table,
                                             os.environ.get("BQ_TOKEN", "")) else "intraday"
    else:
        mode = args.mode
    table = daily_table if mode == "daily" else intraday_table

    sql = build_sql(args.project, args.dataset, table)
    if args.dry_run:
        log(f"mode={mode} table={table}")
        print(sql)
        return 0

    token = os.environ.get("BQ_TOKEN", "")
    if not token:
        raise SystemExit("BQ_TOKEN is empty; run: gcloud auth print-access-token")

    ingested_at = time.strftime("%Y-%m-%d %H:%M:%S", time.gmtime())
    batch = uuid.uuid4().hex[:12]
    rows, total_bytes, secs = run_bq(sql, {"event_date": date}, token, args.project,
                                     args.max_bytes_billed)
    if args.print_rows:
        for r in rows[: args.print_rows]:
            print(json.dumps(r, ensure_ascii=False))
    log(f"mode={mode} table={table} rows={len(rows)} "
        f"bytes_processed={total_bytes:,} ({total_bytes / 1e9:.3f} GB) {secs:.1f}s")

    converted = [to_row(r, source=mode, ingested_at=ingested_at, batch=batch) for r in rows]
    if args.skip_ch:
        log("--skip-ch: not inserting")
        return 0
    inserted = insert_ch(converted, args.table)
    log(f"inserted={inserted} batch={batch} source={mode}")
    if mode == "intraday":
        log("intraday is best-effort: re-run later, and run --mode daily for this date "
            "once events_%s exists (about 2 days of late updates)." % table_suffix)
    return 0


def daily_table_exists(project: str, dataset: str, table: str, token: str) -> bool:
    if not token:
        return False
    sql = (f"SELECT 1 FROM `{project}.{dataset}.INFORMATION_SCHEMA.TABLES` "
           f"WHERE table_name = '{table}' LIMIT 1")
    try:
        rows, _, _ = run_bq(sql, {}, token, project, 0, page_size=10)
    except SystemExit as exc:
        log(f"auto-mode probe failed ({exc}); falling back to intraday")
        return False
    return bool(rows)


if __name__ == "__main__":
    sys.exit(main())
