"""
BigQuery client wrapper for the IDN Financials Data Platform.

Provides a reusable client with two core operations:
  1. load_dataframe — appends a pandas DataFrame to a BigQuery table
  2. run_merge_dedup — runs a MERGE statement to deduplicate raw data

Write strategy: WRITE_APPEND + MERGE deduplication.
We append first (fast, atomic), then deduplicate via MERGE (idempotent).
This is safer than WRITE_TRUNCATE because a failed partial write
doesn't destroy existing data.
"""

import sys
from typing import List

import pandas as pd
from google.api_core.exceptions import BadRequest, Forbidden, NotFound
from google.cloud import bigquery

from ingestion.utils.config import BigQueryConfig
from ingestion.utils.logger import setup_logger

log = setup_logger("bigquery_client")


def get_client(config: BigQueryConfig) -> bigquery.Client:
    """
    Create a BigQuery client scoped to the configured project and location.

    Authentication is handled automatically:
      - GitHub Actions: via google-github-actions/auth@v2 (ADC)
      - Local: via GOOGLE_APPLICATION_CREDENTIALS or gcloud ADC

    Args:
        config: BigQuery configuration with project_id and location.

    Returns:
        An authenticated BigQuery client instance.
    """
    client = bigquery.Client(
        project=config.project_id,
        location=config.location,
    )
    log.info(f"BigQuery client created — project: {config.project_id}")
    return client


def ensure_dataset_exists(
    client: bigquery.Client,
    project_id: str,
    dataset_id: str,
    location: str,
) -> None:
    """
    Create a BigQuery dataset if it does not already exist.

    Args:
        client: Authenticated BigQuery client.
        project_id: GCP project ID.
        dataset_id: Dataset name to create.
        location: BigQuery region (e.g., asia-southeast2).
    """
    dataset_ref = f"{project_id}.{dataset_id}"
    dataset = bigquery.Dataset(dataset_ref)
    dataset.location = location

    try:
        client.get_dataset(dataset_ref)
        log.debug(f"Dataset already exists: {dataset_ref}")
    except NotFound:
        client.create_dataset(dataset, exists_ok=True)
        log.info(f"Created dataset: {dataset_ref}")


def load_dataframe(
    client: bigquery.Client,
    df: pd.DataFrame,
    table_id: str,
    schema: List[bigquery.SchemaField],
) -> int:
    """
    Append a pandas DataFrame to a BigQuery table.

    Creates the table with the specified schema if it doesn't exist.
    Uses WRITE_APPEND to add rows without destroying existing data.

    Args:
        client: Authenticated BigQuery client.
        df: DataFrame containing the rows to load.
        table_id: Fully qualified table ID (project.dataset.table).
        schema: List of BigQuery SchemaField definitions.

    Returns:
        Number of rows successfully loaded.
    """
    if df.empty:
        log.warning(f"Empty DataFrame — skipping load to {table_id}")
        return 0

    job_config = bigquery.LoadJobConfig(
        schema=schema,
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
        create_disposition=bigquery.CreateDisposition.CREATE_IF_NEEDED,
    )

    try:
        load_job = client.load_table_from_dataframe(
            df, table_id, job_config=job_config
        )
        load_job.result()
        row_count = len(df)
        log.info(f"Loaded {row_count} rows to {table_id}")
        return row_count

    except BadRequest as e:
        log.error(f"Schema mismatch loading to {table_id}: {e}")
        sys.exit(1)
    except Forbidden as e:
        log.error(f"Permission denied for {table_id}: {e}")
        sys.exit(1)


def run_merge_dedup(
    client: bigquery.Client,
    table_id: str,
    dedup_columns: List[str],
    order_column: str = "date",
) -> None:
    """
    Deduplicate a BigQuery table using a MERGE statement.

    Strategy: assign row numbers partitioned by dedup_columns, ordered
    by order_column descending. Keep only the latest row per partition.
    This is idempotent — running it multiple times produces the same result.

    Args:
        client: Authenticated BigQuery client.
        table_id: Fully qualified table ID (project.dataset.table).
        dedup_columns: Columns that define a unique row.
        order_column: Column to determine which duplicate to keep (latest wins).
    """
    partition_cols = ", ".join(dedup_columns)

    merge_sql = f"""
    MERGE `{table_id}` AS target
    USING (
        SELECT *,
            ROW_NUMBER() OVER (
                PARTITION BY {partition_cols}
                ORDER BY {order_column} DESC
            ) AS _row_num
        FROM `{table_id}`
    ) AS deduped
    ON FALSE
    WHEN NOT MATCHED BY SOURCE THEN DELETE
    WHEN NOT MATCHED BY TARGET THEN
        INSERT ROW
    """

    log.info(f"Running deduplication on {table_id}")
    log.debug(f"Dedup columns: {partition_cols}")

    try:
        query_job = client.query(merge_sql)
        query_job.result()
        log.info(f"Deduplication complete on {table_id}")

    except BadRequest as e:
        log.error(f"Dedup query failed on {table_id}: {e}")
        sys.exit(1)
    except NotFound as e:
        log.error(f"Table not found for dedup: {table_id}: {e}")
        sys.exit(1)


def get_row_count(client: bigquery.Client, table_id: str) -> int:
    """
    Get the current row count of a BigQuery table.

    Useful for logging before/after counts around ingestion runs.

    Args:
        client: Authenticated BigQuery client.
        table_id: Fully qualified table ID (project.dataset.table).

    Returns:
        Number of rows in the table, or 0 if the table doesn't exist.
    """
    try:
        table = client.get_table(table_id)
        return table.num_rows
    except NotFound:
        log.debug(f"Table not found: {table_id} — returning 0 rows")
        return 0
