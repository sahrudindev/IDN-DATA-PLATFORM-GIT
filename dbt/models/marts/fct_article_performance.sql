/*
    Mart: Fact Article Performance.

    The primary fact table combining GA4 engagement + GSC search performance
    at the article level per day. Enriched with the resolved primary category.

    Grain: one row per article_slug per report_date.
    Materialized as: TABLE (for Looker Studio dashboard performance).

    Consumers:
      - Looker Studio (Article Performance dashboard)
      - anomaly_checker.py (daily z-score anomaly detection)
      - weekly_report.py (weekly summary metrics)
*/

with article_perf as (
    select * from {{ ref('int_articles__performance') }}
),

categories as (
    select * from {{ ref('int_articles__categories') }}
)

select
    p.report_date,
    p.article_slug,
    coalesce(c.primary_category, p.content_category, 'uncategorized') as category,

    -- On-site engagement (GA4)
    p.page_views,
    p.sessions,
    p.active_users,
    p.new_users,
    p.engaged_sessions,
    p.avg_session_duration,
    p.avg_bounce_rate,

    -- Engagement rate: engaged_sessions / sessions (safer than bounce rate)
    case
        when p.sessions > 0
        then round(safe_divide(p.engaged_sessions, p.sessions), 4)
        else 0
    end as engagement_rate,

    -- Search performance (GSC)
    p.search_clicks,
    p.search_impressions,
    p.search_ctr,
    p.search_position,

    -- Click-through efficiency: clicks / page_views
    case
        when p.page_views > 0
        then round(safe_divide(p.search_clicks, p.page_views), 4)
        else 0
    end as search_to_view_ratio

from article_perf p
left join categories c
    on p.article_slug = c.article_slug
