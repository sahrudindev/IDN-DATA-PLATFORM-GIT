"""
Anomaly Detection for IDN Financials Data Platform.

Checks mart tables for statistical anomalies using z-score analysis.
When a metric deviates more than 2.0 standard deviations from its
rolling 14-day average, sends a Telegram alert.

Monitored metrics:
  - Total daily page views (from fct_article_performance)
  - Total daily search clicks (from fct_article_performance)
  - Total daily sessions (from fct_article_performance)

Runs as the 'report' job in daily_pipeline.yml after dbt completes.
"""

import sys
from dataclasses import dataclass
from datetime import datetime
from typing import List

import requests
from google.api_core.exceptions import BadRequest, NotFound
from google.cloud import bigquery
from scipy import stats

from ingestion.utils.bigquery_client import get_client
from ingestion.utils.config import PlatformConfig, load_config
from ingestion.utils.logger import setup_logger

log = setup_logger("anomaly_checker")

ZSCORE_THRESHOLD = 2.0
LOOKBACK_DAYS = 14


@dataclass
class AnomalyResult:
    """Represents a detected anomaly in a metric."""

    metric_name: str
    current_value: float
    avg_value: float
    std_value: float
    z_score: float
    pct_change: float
    direction: str  # "spike" or "drop"


def fetch_daily_metrics(
    client: bigquery.Client,
    project_id: str,
) -> List[dict]:
    """
    Fetch the last 15 days of daily aggregated metrics from BigQuery.

    Queries fct_article_performance mart for page_views, search_clicks,
    and sessions aggregated by day.

    Args:
        client: Authenticated BigQuery client.
        project_id: GCP project ID.

    Returns:
        List of row dictionaries with date and metric values.
    """
    query = f"""
    SELECT
        report_date,
        SUM(page_views) as total_page_views,
        SUM(search_clicks) as total_search_clicks,
        SUM(sessions) as total_sessions
    FROM `{project_id}.marts.fct_article_performance`
    WHERE report_date >= DATE_SUB(CURRENT_DATE(), INTERVAL {LOOKBACK_DAYS + 1} DAY)
    GROUP BY report_date
    ORDER BY report_date ASC
    """

    try:
        result = client.query(query).result()
        rows = [dict(row) for row in result]
        log.info(f"Fetched {len(rows)} days of metrics for anomaly detection")
        return rows
    except NotFound as e:
        log.error(f"Mart table not found — has dbt run completed? {e}")
        sys.exit(1)
    except BadRequest as e:
        log.error(f"Query error fetching metrics: {e}")
        sys.exit(1)


def detect_anomalies(rows: List[dict]) -> List[AnomalyResult]:
    """
    Detect anomalies in daily metrics using z-score analysis.

    Compares the most recent day's values against the rolling average
    of the previous 14 days. Flags metrics where |z-score| > 2.0.

    Args:
        rows: List of daily metric rows sorted by date ascending.

    Returns:
        List of AnomalyResult objects for metrics exceeding the threshold.
    """
    if len(rows) < 3:
        log.warning("Not enough data for anomaly detection (need ≥3 days)")
        return []

    historical = rows[:-1]
    current = rows[-1]

    anomalies: List[AnomalyResult] = []
    metrics_to_check = [
        ("total_page_views", "Page Views"),
        ("total_search_clicks", "Search Clicks"),
        ("total_sessions", "Sessions"),
    ]

    for field_name, display_name in metrics_to_check:
        historical_values = [r[field_name] for r in historical if r[field_name] is not None]

        if len(historical_values) < 3:
            continue

        current_value = current.get(field_name, 0)
        avg_value = sum(historical_values) / len(historical_values)
        std_value = float(stats.tstd(historical_values))

        if std_value == 0:
            continue

        z_score = (current_value - avg_value) / std_value
        pct_change = ((current_value - avg_value) / avg_value) * 100

        if abs(z_score) > ZSCORE_THRESHOLD:
            direction = "spike" if z_score > 0 else "drop"
            anomaly = AnomalyResult(
                metric_name=display_name,
                current_value=current_value,
                avg_value=round(avg_value, 1),
                std_value=round(std_value, 1),
                z_score=round(z_score, 2),
                pct_change=round(pct_change, 1),
                direction=direction,
            )
            anomalies.append(anomaly)
            log.warning(
                f"Anomaly detected: {display_name} "
                f"z={z_score:.2f} ({pct_change:+.1f}%)"
            )

    return anomalies


def format_anomaly_message(anomalies: List[AnomalyResult]) -> str:
    """
    Format anomaly results into a Telegram-friendly message.

    Uses emoji indicators for spikes (📈) and drops (📉).

    Args:
        anomalies: List of detected anomalies.

    Returns:
        Formatted message string ready for Telegram.
    """
    today = datetime.utcnow().strftime("%Y-%m-%d")

    lines = [
        f"🚨 <b>Anomaly Alert — {today}</b>",
        f"Threshold: z-score > {ZSCORE_THRESHOLD}",
        "",
    ]

    for a in anomalies:
        emoji = "📈" if a.direction == "spike" else "📉"
        lines.extend([
            f"{emoji} <b>{a.metric_name}</b> ({a.direction})",
            f"   Current: {a.current_value:,.0f}",
            f"   14d avg: {a.avg_value:,.0f}",
            f"   Change:  {a.pct_change:+.1f}%",
            f"   Z-score: {a.z_score:+.2f}",
            "",
        ])

    lines.append("Review in Looker Studio ↗️")
    return "\n".join(lines)


def send_telegram_alert(
    bot_token: str,
    chat_id: str,
    message: str,
) -> None:
    """
    Send a message via Telegram Bot API.

    Args:
        bot_token: Telegram bot token from @BotFather.
        chat_id: Target chat/channel ID.
        message: HTML-formatted message to send.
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
        log.info("Telegram anomaly alert sent successfully")
    except requests.ConnectionError as e:
        log.error(f"Telegram connection failed: {e}")
    except requests.HTTPError as e:
        log.error(f"Telegram API error: {e}")


def main() -> None:
    """Entry point: fetch metrics, detect anomalies, alert if found."""
    log.info("=== Anomaly Detection Started ===")
    config = load_config()

    bq_client = get_client(config.bigquery)
    rows = fetch_daily_metrics(bq_client, config.bigquery.project_id)

    anomalies = detect_anomalies(rows)

    if anomalies:
        message = format_anomaly_message(anomalies)
        send_telegram_alert(
            config.telegram.bot_token,
            config.telegram.chat_id,
            message,
        )
        log.info(f"Detected {len(anomalies)} anomalies — alert sent")
    else:
        log.info("No anomalies detected — all metrics within normal range")

    log.info("=== Anomaly Detection Complete ===")
    sys.exit(0)


if __name__ == "__main__":
    main()
