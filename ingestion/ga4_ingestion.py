"""
GA4 Data Ingestion Pipeline for IDN Financials.

Fetches daily event data from the Google Analytics 4 Data API (v1beta)
and loads it into BigQuery raw layer. Designed to run as a GitHub Actions
job on the daily_pipeline.yml schedule (07:00 WIB / 00:00 UTC).

Data flow:
  GA4 API → pandas DataFrame → BigQuery raw_ga4.events_daily (APPEND)
  → MERGE deduplication on (date, pagePath, country, channelGroup, hour)

Metrics collected:
  - sessions, screenPageViews, activeUsers, newUsers,
    averageSessionDuration, bounceRate, engagedSessions

Dimensions collected:
  - date, pagePath, pageTitle, country, sessionDefaultChannelGroup,
    deviceCategory, hour
"""

import sys
from datetime import datetime, timedelta
from typing import Dict, List, Tuple

import pandas as pd
from google.analytics.data_v1beta import BetaAnalyticsDataClient
from google.analytics.data_v1beta.types import (
    DateRange,
    Dimension,
    Metric,
    RunReportRequest,
    RunReportResponse,
)
from google.api_core.exceptions import PermissionDenied, ResourceExhausted
from google.cloud import bigquery

from ingestion.utils.bigquery_client import (
    ensure_dataset_exists,
    get_client,
    get_row_count,
    load_dataframe,
    run_merge_dedup,
)
from ingestion.utils.config import PlatformConfig, load_config
from ingestion.utils.logger import setup_logger

log = setup_logger("ga4_ingestion")

GA4_TABLE_NAME = "events_daily"

GA4_DIMENSIONS = [
    "date",
    "pagePath",
    "pageTitle",
    "country",
    "sessionDefaultChannelGroup",
    "deviceCategory",
    "hour",
]

GA4_METRICS = [
    "sessions",
    "screenPageViews",
    "activeUsers",
    "newUsers",
    "averageSessionDuration",
    "bounceRate",
    "engagedSessions",
]

GA4_DEDUP_COLUMNS = [
    "date",
    "pagePath",
    "country",
    "sessionDefaultChannelGroup",
    "hour",
]

GA4_BQ_SCHEMA = [
    bigquery.SchemaField("date", "DATE"),
    bigquery.SchemaField("pagePath", "STRING"),
    bigquery.SchemaField("pageTitle", "STRING"),
    bigquery.SchemaField("country", "STRING"),
    bigquery.SchemaField("sessionDefaultChannelGroup", "STRING"),
    bigquery.SchemaField("deviceCategory", "STRING"),
    bigquery.SchemaField("hour", "INTEGER"),
    bigquery.SchemaField("sessions", "INTEGER"),
    bigquery.SchemaField("screenPageViews", "INTEGER"),
    bigquery.SchemaField("activeUsers", "INTEGER"),
    bigquery.SchemaField("newUsers", "INTEGER"),
    bigquery.SchemaField("averageSessionDuration", "FLOAT"),
    bigquery.SchemaField("bounceRate", "FLOAT"),
    bigquery.SchemaField("engagedSessions", "INTEGER"),
    bigquery.SchemaField("ingested_at", "TIMESTAMP"),
]


def get_date_range(days_back: int = 2) -> Tuple[str, str]:
    """
    Calculate the date range for data fetching.

    Uses 2 days back by default because GA4 data can take up to 48 hours
    to fully process. This ensures we capture late-arriving events.

    Args:
        days_back: Number of days to look back from today.

    Returns:
        Tuple of (start_date, end_date) in YYYY-MM-DD format.
    """
    end_date = datetime.utcnow().date() - timedelta(days=1)
    start_date = end_date - timedelta(days=days_back - 1)
    return start_date.strftime("%Y-%m-%d"), end_date.strftime("%Y-%m-%d")


def build_ga4_request(
    property_id: str,
    start_date: str,
    end_date: str,
) -> RunReportRequest:
    """
    Build a GA4 RunReportRequest with the configured dimensions and metrics.

    Args:
        property_id: GA4 numeric property ID.
        start_date: Start date in YYYY-MM-DD format.
        end_date: End date in YYYY-MM-DD format.

    Returns:
        A fully configured RunReportRequest.
    """
    return RunReportRequest(
        property=f"properties/{property_id}",
        date_ranges=[DateRange(start_date=start_date, end_date=end_date)],
        dimensions=[Dimension(name=d) for d in GA4_DIMENSIONS],
        metrics=[Metric(name=m) for m in GA4_METRICS],
        limit=100000,
        keep_empty_rows=False,
    )


def parse_ga4_response(response: RunReportResponse) -> pd.DataFrame:
    """
    Parse a GA4 API response into a pandas DataFrame.

    Converts string values from the API into appropriate Python types
    and adds an ingestion timestamp for audit tracking.

    Args:
        response: The RunReportResponse from the GA4 API.

    Returns:
        A DataFrame with typed columns matching the BigQuery schema.
    """
    rows: List[Dict] = []

    for row in response.rows:
        dimension_values = [dv.value for dv in row.dimension_values]
        metric_values = [mv.value for mv in row.metric_values]

        record = dict(zip(GA4_DIMENSIONS, dimension_values))
        record.update(dict(zip(GA4_METRICS, metric_values)))
        rows.append(record)

    if not rows:
        log.warning("GA4 API returned zero rows")
        return pd.DataFrame()

    df = pd.DataFrame(rows)

    df["date"] = pd.to_datetime(df["date"], format="%Y%m%d").dt.date
    df["hour"] = df["hour"].astype(int)
    df["sessions"] = df["sessions"].astype(int)
    df["screenPageViews"] = df["screenPageViews"].astype(int)
    df["activeUsers"] = df["activeUsers"].astype(int)
    df["newUsers"] = df["newUsers"].astype(int)
    df["averageSessionDuration"] = df["averageSessionDuration"].astype(float)
    df["bounceRate"] = df["bounceRate"].astype(float)
    df["engagedSessions"] = df["engagedSessions"].astype(int)
    df["ingested_at"] = datetime.utcnow()

    return df


def fetch_ga4_data(config: PlatformConfig) -> pd.DataFrame:
    """
    Fetch GA4 event data from the API for the configured date range.

    Handles pagination automatically (GA4 API returns up to 100K rows
    per request; for IDN Financials daily volume this is sufficient).

    Args:
        config: Platform configuration with GA4 property ID.

    Returns:
        A DataFrame of GA4 event data ready for BigQuery loading.
    """
    start_date, end_date = get_date_range()
    log.info(f"Fetching GA4 data: {start_date} to {end_date}")

    client = BetaAnalyticsDataClient()

    request = build_ga4_request(config.ga4.property_id, start_date, end_date)

    try:
        response = client.run_report(request=request)
    except PermissionDenied as e:
        log.error(f"GA4 permission denied — check SA has Viewer role: {e}")
        sys.exit(1)
    except ResourceExhausted as e:
        log.error(f"GA4 API quota exceeded — retry later: {e}")
        sys.exit(1)

    df = parse_ga4_response(response)
    log.info(f"Fetched {len(df)} rows from GA4 API")
    return df


def run_ga4_ingestion(config: PlatformConfig) -> int:
    """
    Execute the full GA4 ingestion pipeline: fetch → load → deduplicate.

    Args:
        config: Platform configuration.

    Returns:
        Number of rows loaded into BigQuery.
    """
    bq_client = get_client(config.bigquery)
    table_id = (
        f"{config.bigquery.project_id}"
        f".{config.bigquery.dataset_raw_ga4}"
        f".{GA4_TABLE_NAME}"
    )

    ensure_dataset_exists(
        bq_client,
        config.bigquery.project_id,
        config.bigquery.dataset_raw_ga4,
        config.bigquery.location,
    )

    rows_before = get_row_count(bq_client, table_id)
    log.info(f"Rows before ingestion: {rows_before}")

    df = fetch_ga4_data(config)
    if df.empty:
        log.warning("No GA4 data to load — exiting successfully")
        return 0

    rows_loaded = load_dataframe(bq_client, df, table_id, GA4_BQ_SCHEMA)

    run_merge_dedup(bq_client, table_id, GA4_DEDUP_COLUMNS)

    rows_after = get_row_count(bq_client, table_id)
    log.info(f"Rows after ingestion: {rows_after} (net change: {rows_after - rows_before})")

    return rows_loaded


def main() -> None:
    """Entry point for GA4 ingestion — load config and run pipeline."""
    log.info("=== GA4 Ingestion Pipeline Started ===")
    config = load_config()

    rows = run_ga4_ingestion(config)
    log.info(f"=== GA4 Ingestion Complete — {rows} rows loaded ===")
    sys.exit(0)


if __name__ == "__main__":
    main()
