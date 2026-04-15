"""
Weekly Performance Report for IDN Financials Data Platform.

Generates a comprehensive weekly summary and sends it to Telegram
every Monday at 08:00 WIB. Triggered by weekly_report.yml workflow.

Report includes:
  - Week-over-week comparison of key metrics
  - Top 10 performing articles
  - Category breakdown with traffic share
  - Peak traffic hours analysis
  - GSC search performance highlights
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

log = setup_logger("weekly_report")


def get_week_range() -> Tuple[str, str, str, str]:
    """
    Calculate current and previous week date ranges.

    Current week: last 7 complete days (Mon–Sun).
    Previous week: 7 days before that (for WoW comparison).

    Returns:
        Tuple of (curr_start, curr_end, prev_start, prev_end) in YYYY-MM-DD.
    """
    today = datetime.utcnow().date()
    curr_end = today - timedelta(days=1)
    curr_start = curr_end - timedelta(days=6)
    prev_end = curr_start - timedelta(days=1)
    prev_start = prev_end - timedelta(days=6)

    return (
        curr_start.strftime("%Y-%m-%d"),
        curr_end.strftime("%Y-%m-%d"),
        prev_start.strftime("%Y-%m-%d"),
        prev_end.strftime("%Y-%m-%d"),
    )


def fetch_weekly_summary(
    client: bigquery.Client,
    project_id: str,
    start_date: str,
    end_date: str,
) -> Dict:
    """
    Fetch aggregated weekly metrics from fct_article_performance.

    Args:
        client: Authenticated BigQuery client.
        project_id: GCP project ID.
        start_date: Week start date.
        end_date: Week end date.

    Returns:
        Dictionary with aggregated metric values.
    """
    query = f"""
    SELECT
        SUM(page_views) as total_views,
        SUM(sessions) as total_sessions,
        SUM(active_users) as total_active_users,
        SUM(search_clicks) as total_clicks,
        SUM(search_impressions) as total_impressions,
        AVG(engagement_rate) as avg_engagement_rate,
        COUNT(DISTINCT article_slug) as article_count
    FROM `{project_id}.marts.fct_article_performance`
    WHERE report_date BETWEEN '{start_date}' AND '{end_date}'
    """

    try:
        result = list(client.query(query).result())
        return dict(result[0]) if result else {}
    except (NotFound, BadRequest) as e:
        log.error(f"Failed to fetch weekly summary: {e}")
        return {}


def fetch_top_articles(
    client: bigquery.Client,
    project_id: str,
    start_date: str,
    end_date: str,
    limit: int = 10,
) -> List[Dict]:
    """
    Fetch top performing articles by page views for the week.

    Args:
        client: Authenticated BigQuery client.
        project_id: GCP project ID.
        start_date: Week start date.
        end_date: Week end date.
        limit: Number of top articles to return.

    Returns:
        List of article dictionaries.
    """
    query = f"""
    SELECT
        article_slug,
        category,
        SUM(page_views) as views,
        SUM(search_clicks) as clicks,
        AVG(engagement_rate) as engagement
    FROM `{project_id}.marts.fct_article_performance`
    WHERE report_date BETWEEN '{start_date}' AND '{end_date}'
    GROUP BY article_slug, category
    ORDER BY views DESC
    LIMIT {limit}
    """

    try:
        return [dict(row) for row in client.query(query).result()]
    except (NotFound, BadRequest) as e:
        log.error(f"Failed to fetch top articles: {e}")
        return []


def fetch_category_breakdown(
    client: bigquery.Client,
    project_id: str,
    start_date: str,
    end_date: str,
) -> List[Dict]:
    """
    Fetch category-level traffic breakdown for the week.

    Args:
        client: Authenticated BigQuery client.
        project_id: GCP project ID.
        start_date: Week start date.
        end_date: Week end date.

    Returns:
        List of category dictionaries sorted by views descending.
    """
    query = f"""
    SELECT
        category,
        SUM(total_page_views) as views,
        SUM(total_search_clicks) as clicks,
        SUM(article_count) as articles,
        AVG(views_per_article) as efficiency
    FROM `{project_id}.marts.agg_category_traffic`
    WHERE report_date BETWEEN '{start_date}' AND '{end_date}'
    GROUP BY category
    ORDER BY views DESC
    LIMIT 10
    """

    try:
        return [dict(row) for row in client.query(query).result()]
    except (NotFound, BadRequest) as e:
        log.error(f"Failed to fetch category breakdown: {e}")
        return []


def fetch_peak_hours(
    client: bigquery.Client,
    project_id: str,
    start_date: str,
    end_date: str,
) -> List[Dict]:
    """
    Fetch the top 5 peak traffic hours for the week.

    Args:
        client: Authenticated BigQuery client.
        project_id: GCP project ID.
        start_date: Week start date.
        end_date: Week end date.

    Returns:
        List of hourly traffic dictionaries.
    """
    query = f"""
    SELECT
        hour,
        SUM(page_views) as views,
        SUM(sessions) as sessions,
        AVG(pct_of_daily_traffic) as avg_traffic_share
    FROM `{project_id}.marts.agg_hourly_traffic`
    WHERE event_date BETWEEN '{start_date}' AND '{end_date}'
    GROUP BY hour
    ORDER BY views DESC
    LIMIT 5
    """

    try:
        return [dict(row) for row in client.query(query).result()]
    except (NotFound, BadRequest) as e:
        log.error(f"Failed to fetch peak hours: {e}")
        return []


def calc_wow_change(current: float, previous: float) -> str:
    """
    Calculate week-over-week percentage change with emoji indicator.

    Args:
        current: Current week's value.
        previous: Previous week's value.

    Returns:
        Formatted string like "📈 +15.3%" or "📉 -8.2%".
    """
    if previous == 0:
        return "🆕 new"
    change = ((current - previous) / previous) * 100
    emoji = "📈" if change >= 0 else "📉"
    return f"{emoji} {change:+.1f}%"


def format_weekly_report(
    curr_summary: Dict,
    prev_summary: Dict,
    top_articles: List[Dict],
    categories: List[Dict],
    peak_hours: List[Dict],
    week_range: Tuple[str, str],
) -> str:
    """
    Format the weekly report into a Telegram-friendly HTML message.

    Args:
        curr_summary: Current week aggregated metrics.
        prev_summary: Previous week aggregated metrics.
        top_articles: Top 10 articles by views.
        categories: Category breakdown.
        peak_hours: Top 5 peak hours.
        week_range: Tuple of (start_date, end_date) for display.

    Returns:
        HTML-formatted message string.
    """
    cv = curr_summary
    pv = prev_summary

    lines = [
        f"📊 <b>Weekly Report — IDN Financials</b>",
        f"📅 {week_range[0]} → {week_range[1]}",
        "",
        "<b>📈 Key Metrics (WoW)</b>",
        f"👀 Views: {cv.get('total_views', 0):,.0f} "
        f"{calc_wow_change(cv.get('total_views', 0), pv.get('total_views', 0))}",
        f"👥 Users: {cv.get('total_active_users', 0):,.0f} "
        f"{calc_wow_change(cv.get('total_active_users', 0), pv.get('total_active_users', 0))}",
        f"🔍 Clicks: {cv.get('total_clicks', 0):,.0f} "
        f"{calc_wow_change(cv.get('total_clicks', 0), pv.get('total_clicks', 0))}",
        f"📰 Articles: {cv.get('article_count', 0):,.0f}",
        "",
    ]

    if top_articles:
        lines.append("<b>🏆 Top 10 Articles</b>")
        for i, art in enumerate(top_articles, 1):
            slug = art.get("article_slug", "unknown")[:40]
            views = art.get("views", 0)
            lines.append(f"{i}. {slug} ({views:,.0f} views)")
        lines.append("")

    if categories:
        lines.append("<b>📂 Category Breakdown</b>")
        for cat in categories:
            name = cat.get("category", "unknown")
            views = cat.get("views", 0)
            eff = cat.get("efficiency", 0)
            lines.append(f"• {name}: {views:,.0f} views ({eff:.0f}/article)")
        lines.append("")

    if peak_hours:
        lines.append("<b>⏰ Peak Hours (WIB)</b>")
        for ph in peak_hours:
            hour_utc = ph.get("hour", 0)
            hour_wib = (hour_utc + 7) % 24
            views = ph.get("views", 0)
            share = ph.get("avg_traffic_share", 0) * 100
            lines.append(f"• {hour_wib:02d}:00 — {views:,.0f} views ({share:.1f}%)")
        lines.append("")

    lines.append("🔗 Full dashboard in Looker Studio")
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
        log.info("Weekly report sent to Telegram")
    except requests.ConnectionError as e:
        log.error(f"Telegram connection failed: {e}")
        sys.exit(1)
    except requests.HTTPError as e:
        log.error(f"Telegram API error: {e}")
        sys.exit(1)


def main() -> None:
    """Entry point: gather weekly data and send Telegram report."""
    log.info("=== Weekly Report Generation Started ===")
    config = load_config()

    bq_client = get_client(config.bigquery)
    curr_start, curr_end, prev_start, prev_end = get_week_range()

    log.info(f"Current week: {curr_start} to {curr_end}")
    log.info(f"Previous week: {prev_start} to {prev_end}")

    curr_summary = fetch_weekly_summary(
        bq_client, config.bigquery.project_id, curr_start, curr_end
    )
    prev_summary = fetch_weekly_summary(
        bq_client, config.bigquery.project_id, prev_start, prev_end
    )
    top_articles = fetch_top_articles(
        bq_client, config.bigquery.project_id, curr_start, curr_end
    )
    categories = fetch_category_breakdown(
        bq_client, config.bigquery.project_id, curr_start, curr_end
    )
    peak_hours = fetch_peak_hours(
        bq_client, config.bigquery.project_id, curr_start, curr_end
    )

    message = format_weekly_report(
        curr_summary, prev_summary,
        top_articles, categories, peak_hours,
        (curr_start, curr_end),
    )

    send_telegram_message(
        config.telegram.bot_token,
        config.telegram.chat_id,
        message,
    )

    log.info("=== Weekly Report Complete ===")
    sys.exit(0)


if __name__ == "__main__":
    main()
