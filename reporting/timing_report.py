"""
Pipeline Timing Report for IDN Financials Data Platform.

Tracks execution duration of each pipeline step and sends a summary
to Telegram after the daily pipeline completes. This helps monitor
pipeline health and catch performance regressions early.

Runs as part of the weekly_report.yml workflow to report on
pipeline execution times over the past week.

Report includes:
  - Average, min, max execution time per step
  - Total pipeline duration trend
  - Warnings for steps exceeding expected thresholds
"""

import sys
from datetime import datetime, timedelta
from typing import Dict, List, Tuple

import requests
from google.api_core.exceptions import BadRequest, NotFound
from google.cloud import bigquery

from ingestion.utils.bigquery_client import get_client
from ingestion.utils.config import PlatformConfig, load_config
from ingestion.utils.logger import setup_logger

log = setup_logger("timing_report")

EXPECTED_DURATIONS = {
    "ga4_ingestion": 120,
    "gsc_ingestion": 180,
    "dbt_transform": 300,
    "anomaly_check": 60,
}


def create_timing_table_if_needed(
    client: bigquery.Client,
    project_id: str,
) -> str:
    """
    Ensure the pipeline_timing table exists in the marts dataset.

    Creates the table on first run. This table is populated by
    each pipeline step logging its own duration.

    Args:
        client: Authenticated BigQuery client.
        project_id: GCP project ID.

    Returns:
        Fully qualified table ID.
    """
    table_id = f"{project_id}.marts.pipeline_timing"

    schema = [
        bigquery.SchemaField("run_date", "DATE"),
        bigquery.SchemaField("step_name", "STRING"),
        bigquery.SchemaField("duration_seconds", "FLOAT"),
        bigquery.SchemaField("rows_processed", "INTEGER"),
        bigquery.SchemaField("status", "STRING"),
        bigquery.SchemaField("recorded_at", "TIMESTAMP"),
    ]

    try:
        client.get_table(table_id)
        log.debug(f"Timing table exists: {table_id}")
    except NotFound:
        table = bigquery.Table(table_id, schema=schema)
        client.create_table(table)
        log.info(f"Created timing table: {table_id}")

    return table_id


def record_step_timing(
    client: bigquery.Client,
    table_id: str,
    step_name: str,
    duration_seconds: float,
    rows_processed: int,
    status: str,
) -> None:
    """
    Record a single pipeline step's timing to BigQuery.

    Called by each pipeline step at completion to log its performance.

    Args:
        client: Authenticated BigQuery client.
        table_id: Fully qualified timing table ID.
        step_name: Name of the pipeline step.
        duration_seconds: Execution time in seconds.
        rows_processed: Number of rows processed (0 if not applicable).
        status: "success" or "failed".
    """
    rows = [{
        "run_date": datetime.utcnow().date().isoformat(),
        "step_name": step_name,
        "duration_seconds": round(duration_seconds, 2),
        "rows_processed": rows_processed,
        "status": status,
        "recorded_at": datetime.utcnow().isoformat(),
    }]

    try:
        errors = client.insert_rows_json(table_id, rows)
        if errors:
            log.error(f"Failed to record timing: {errors}")
        else:
            log.info(f"Recorded timing: {step_name} = {duration_seconds:.1f}s")
    except (NotFound, BadRequest) as e:
        log.error(f"Failed to insert timing record: {e}")


def fetch_weekly_timings(
    client: bigquery.Client,
    project_id: str,
) -> List[Dict]:
    """
    Fetch pipeline timing data for the past 7 days.

    Args:
        client: Authenticated BigQuery client.
        project_id: GCP project ID.

    Returns:
        List of timing summary dictionaries per step.
    """
    query = f"""
    SELECT
        step_name,
        COUNT(*) as run_count,
        AVG(duration_seconds) as avg_duration,
        MIN(duration_seconds) as min_duration,
        MAX(duration_seconds) as max_duration,
        COUNTIF(status = 'success') as success_count,
        COUNTIF(status = 'failed') as fail_count
    FROM `{project_id}.marts.pipeline_timing`
    WHERE run_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)
    GROUP BY step_name
    ORDER BY avg_duration DESC
    """

    try:
        return [dict(row) for row in client.query(query).result()]
    except (NotFound, BadRequest) as e:
        log.error(f"Failed to fetch timing data: {e}")
        return []


def format_timing_report(timings: List[Dict]) -> str:
    """
    Format timing data into a Telegram-friendly message.

    Highlights steps exceeding their expected duration thresholds.

    Args:
        timings: List of timing summary dictionaries.

    Returns:
        HTML-formatted message string.
    """
    today = datetime.utcnow().strftime("%Y-%m-%d")

    lines = [
        f"⏱️ <b>Pipeline Timing Report</b>",
        f"📅 Week ending {today}",
        "",
    ]

    total_avg = 0.0

    for t in timings:
        step = t["step_name"]
        avg = t["avg_duration"]
        minimum = t["min_duration"]
        maximum = t["max_duration"]
        runs = t["run_count"]
        fails = t["fail_count"]
        total_avg += avg

        threshold = EXPECTED_DURATIONS.get(step, 300)
        status_icon = "⚠️" if avg > threshold else "✅"

        lines.append(f"{status_icon} <b>{step}</b>")
        lines.append(f"   Avg: {avg:.0f}s | Min: {minimum:.0f}s | Max: {maximum:.0f}s")
        lines.append(f"   Runs: {runs} | Fails: {fails}")

        if avg > threshold:
            lines.append(f"   ⚠️ Exceeds {threshold}s threshold!")

        lines.append("")

    lines.append(f"📊 Total avg pipeline: {total_avg:.0f}s ({total_avg/60:.1f}min)")

    slow_steps = [
        t for t in timings
        if t["avg_duration"] > EXPECTED_DURATIONS.get(t["step_name"], 300)
    ]
    if slow_steps:
        lines.append("")
        lines.append("🔴 Action needed: slow steps detected above")
    else:
        lines.append("🟢 All steps within expected thresholds")

    return "\n".join(lines)


def send_telegram_message(
    bot_token: str,
    chat_id: str,
    message: str,
) -> None:
    """
    Send a message via Telegram Bot API.

    Args:
        bot_token: Telegram bot token.
        chat_id: Target chat ID.
        message: HTML-formatted message.
    """
    url = f"https://api.telegram.org/bot{bot_token}/sendMessage"
    payload = {
        "chat_id": chat_id,
        "text": message,
        "parse_mode": "HTML",
        "disable_web_page_preview": True,
    }

    try:
        response = requests.post(url, json=payload, timeout=30)
        response.raise_for_status()
        log.info("Timing report sent to Telegram")
    except requests.ConnectionError as e:
        log.error(f"Telegram connection failed: {e}")
    except requests.HTTPError as e:
        log.error(f"Telegram API error: {e}")


def main() -> None:
    """Entry point: fetch timing data and send report."""
    log.info("=== Timing Report Generation Started ===")
    config = load_config()

    bq_client = get_client(config.bigquery)

    create_timing_table_if_needed(bq_client, config.bigquery.project_id)

    timings = fetch_weekly_timings(bq_client, config.bigquery.project_id)

    if not timings:
        log.warning("No timing data found — pipeline may not have run yet")
        sys.exit(0)

    message = format_timing_report(timings)
    send_telegram_message(
        config.telegram.bot_token,
        config.telegram.chat_id,
        message,
    )

    log.info("=== Timing Report Complete ===")
    sys.exit(0)


if __name__ == "__main__":
    main()
