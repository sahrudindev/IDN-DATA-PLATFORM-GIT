/*
    Mart: Aggregated Category Traffic.

    Aggregates article performance by content category per day.
    Shows which news categories drive the most traffic and search visibility.

    Grain: one row per report_date per category.
    Materialized as: TABLE.

    Consumers:
      - Looker Studio (Category Performance dashboard)
      - weekly_report.py (category breakdown section)
      - anomaly_checker.py (category-level anomaly detection)
*/

with daily_category as (
    select
        report_date,
        category,
        count(distinct article_slug) as article_count,

        -- On-site metrics
        sum(page_views)       as total_page_views,
        sum(sessions)         as total_sessions,
        sum(active_users)     as total_active_users,
        avg(engagement_rate)  as avg_engagement_rate,

        -- Search metrics
        sum(search_clicks)       as total_search_clicks,
        sum(search_impressions)  as total_search_impressions,
        avg(search_ctr)          as avg_search_ctr,
        avg(search_position)     as avg_search_position

    from {{ ref('fct_article_performance') }}
    group by report_date, category
)

select
    report_date,
    category,
    article_count,
    total_page_views,
    total_sessions,
    total_active_users,
    avg_engagement_rate,
    total_search_clicks,
    total_search_impressions,
    avg_search_ctr,
    avg_search_position,

    -- Views per article (content efficiency metric)
    round(
        safe_divide(total_page_views, article_count), 1
    ) as views_per_article,

    -- Category share of total daily traffic
    round(
        safe_divide(
            total_page_views,
            sum(total_page_views) over (partition by report_date)
        ), 4
    ) as pct_of_daily_traffic

from daily_category
