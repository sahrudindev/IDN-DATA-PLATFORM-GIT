"""
Google Search Console (GSC) Data Ingestion Pipeline for IDN Financials.

Fetches daily search performance data from the GSC API and loads it into
BigQuery raw layer. Designed to run as part of the daily_pipeline.yml
GitHub Actions workflow alongside GA4 ingestion.

Data flow:
  GSC API → pandas DataFrame → BigQuery raw_gsc.search_performance (APPEND)
  → MERGE deduplication on (date, query, page, country, device)

Metrics collected:
  - clicks, impressions, ctr, position

Dimensions collected:
  - date, query, page, country, device

Note: GSC data has a 2-3 day processing delay, so we fetch 3 days back
to capture late-arriving data.
"""

import sys
from datetime import datetime, timedelta
from typing import Dict, List, Tuple

import pandas as pd
from google.api_core.exceptions import PermissionDenied
from google.cloud import bigquery
from google.oauth2 import service_account
from googleapiclient.discovery import build
from googleapiclient.errors import HttpError

from ingestion.utils.bigquery_client import (
    ensure_dataset_exists,
    get_client,
    get_row_count,
    load_dataframe,
    run_merge_dedup,
)
from ingestion.utils.config import PlatformConfig, load_config
from ingestion.utils.logger import setup_logger

log = setup_logger("gsc_ingestion")

GSC_TABLE_NAME = "search_performance"

GSC_DIMENSIONS = ["date", "query", "page", "country", "device"]

GSC_DEDUP_COLUMNS = ["date", "query", "page", "country", "device"]

GSC_BQ_SCHEMA = [
    bigquery.SchemaField("date", "DATE"),
    bigquery.SchemaField("query", "STRING"),
    bigquery.SchemaField("page", "STRING"),
    bigquery.SchemaField("country", "STRING"),
    bigquery.SchemaField("device", "STRING"),
    bigquery.SchemaField("clicks", "INTEGER"),
    bigquery.SchemaField("impressions", "INTEGER"),
    bigquery.SchemaField("ctr", "FLOAT"),
    bigquery.SchemaField("position", "FLOAT"),
    bigquery.SchemaField("ingested_at", "TIMESTAMP"),
]

GSC_API_ROW_LIMIT = 25000


def get_date_range(days_back: int = 3) -> Tuple[str, str]:
    """
    Calculate the date range for GSC data fetching.

    Uses 3 days back because GSC data has a longer processing delay
    than GA4 (typically 2-3 days).

    Args:
        days_back: Number of days to look back from today.

    Returns:
        Tuple of (start_date, end_date) in YYYY-MM-DD format.
    """
    end_date = datetime.utcnow().date() - timedelta(days=2)
    start_date = end_date - timedelta(days=days_back - 1)
    return start_date.strftime("%Y-%m-%d"), end_date.strftime("%Y-%m-%d")


def build_gsc_service():
    """
    Build an authenticated GSC API service client.

    Uses Application Default Credentials (ADC), which works both locally
    (via gcloud auth) and on GitHub Actions (via google-github-actions/auth).

    Returns:
        An authenticated GSC API service resource.
    """
    from google.auth import default

    credentials, _ = default(
        scopes=["https://www.googleapis.com/auth/webmasters.readonly"]
    )
    service = build("searchconsole", "v1", credentials=credentials)
    log.info("GSC API service client created")
    return service


def fetch_gsc_page(
    service,
    site_url: str,
    start_date: str,
    end_date: str,
    start_row: int,
) -> List[Dict]:
    """
    Fetch a single page of GSC search performance data.

    The GSC API returns a maximum of 25,000 rows per request.
    This function handles one page; the caller loops for pagination.

    Args:
        service: Authenticated GSC API service resource.
        site_url: The GSC site URL (e.g., https://idnfinancials.com/).
        start_date: Start date in YYYY-MM-DD format.
        end_date: End date in YYYY-MM-DD format.
        start_row: Row offset for pagination.

    Returns:
        A list of row dictionaries from the API response.
    """
    request_body = {
        "startDate": start_date,
        "endDate": end_date,
        "dimensions": GSC_DIMENSIONS,
        "rowLimit": GSC_API_ROW_LIMIT,
        "startRow": start_row,
        "dataState": "final",
    }

    response = (
        service.searchanalytics()
        .query(siteUrl=site_url, body=request_body)
        .execute()
    )

    return response.get("rows", [])


def fetch_gsc_data(config: PlatformConfig) -> pd.DataFrame:
    """
    Fetch all GSC search performance data with automatic pagination.

    Loops through pages of 25,000 rows until the API returns fewer
    rows than the limit, indicating all data has been fetched.

    Args:
        config: Platform configuration with GSC site URL.

    Returns:
        A DataFrame of GSC search performance data.
    """
    start_date, end_date = get_date_range()
    log.info(f"Fetching GSC data: {start_date} to {end_date}")

    try:
        service = build_gsc_service()
    except PermissionDenied as e:
        log.error(f"GSC permission denied — check SA access in GSC: {e}")
        sys.exit(1)

    all_rows: List[Dict] = []
    start_row = 0

    while True:
        try:
            page_rows = fetch_gsc_page(
                service, config.gsc.site_url,
                start_date, end_date, start_row,
            )
        except HttpError as e:
            log.error(f"GSC API error at row {start_row}: {e}")
            sys.exit(1)

        if not page_rows:
            break

        all_rows.extend(page_rows)
        log.debug(f"Fetched {len(page_rows)} rows (total: {len(all_rows)})")

        if len(page_rows) < GSC_API_ROW_LIMIT:
            break

        start_row += GSC_API_ROW_LIMIT

    if not all_rows:
        log.warning("GSC API returned zero rows")
        return pd.DataFrame()

    return parse_gsc_rows(all_rows)


def parse_gsc_rows(rows: List[Dict]) -> pd.DataFrame:
    """
    Parse raw GSC API rows into a typed pandas DataFrame.

    GSC API returns dimensions as a 'keys' list and metrics as
    top-level fields. This function unpacks both into proper columns.

    Args:
        rows: List of row dictionaries from the GSC API.

    Returns:
        A DataFrame with typed columns matching the BigQuery schema.
    """
    records: List[Dict] = []

    for row in rows:
        keys = row["keys"]
        record = {
            "date": keys[0],
            "query": keys[1],
            "page": keys[2],
            "country": keys[3],
            "device": keys[4],
            "clicks": int(row["clicks"]),
            "impressions": int(row["impressions"]),
            "ctr": float(row["ctr"]),
            "position": float(row["position"]),
        }
        records.append(record)

    df = pd.DataFrame(records)
    df["date"] = pd.to_datetime(df["date"]).dt.date
    df["ingested_at"] = datetime.utcnow()

    log.info(f"Parsed {len(df)} GSC rows")
    return df


def run_gsc_ingestion(config: PlatformConfig) -> int:
    """
    Execute the full GSC ingestion pipeline: fetch → load → deduplicate.

    Args:
        config: Platform configuration.

    Returns:
        Number of rows loaded into BigQuery.
    """
    bq_client = get_client(config.bigquery)
    table_id = (
        f"{config.bigquery.project_id}"
        f".{config.bigquery.dataset_raw_gsc}"
        f".{GSC_TABLE_NAME}"
    )

    ensure_dataset_exists(
        bq_client,
        config.bigquery.project_id,
        config.bigquery.dataset_raw_gsc,
        config.bigquery.location,
    )

    rows_before = get_row_count(bq_client, table_id)
    log.info(f"Rows before ingestion: {rows_before}")

    df = fetch_gsc_data(config)
    if df.empty:
        log.warning("No GSC data to load — exiting successfully")
        return 0

    rows_loaded = load_dataframe(bq_client, df, table_id, GSC_BQ_SCHEMA)

    run_merge_dedup(bq_client, table_id, GSC_DEDUP_COLUMNS)

    rows_after = get_row_count(bq_client, table_id)
    log.info(f"Rows after ingestion: {rows_after} (net change: {rows_after - rows_before})")

    return rows_loaded


def main() -> None:
    """Entry point for GSC ingestion — load config and run pipeline."""
    log.info("=== GSC Ingestion Pipeline Started ===")
    config = load_config()

    rows = run_gsc_ingestion(config)
    log.info(f"=== GSC Ingestion Complete — {rows} rows loaded ===")
    sys.exit(0)


if __name__ == "__main__":
    main()
