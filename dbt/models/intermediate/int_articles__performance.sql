/*
    Intermediate model: Article Performance.

    Joins GA4 traffic data with GSC search data at the article level.
    This creates a unified view of how each article performs across
    both organic search (GSC) and on-site engagement (GA4).

    Grain: one row per article_slug per date.

    Why intermediate: This join logic is reused by multiple mart models
    (fct_article_performance, agg_category_traffic). Centralizing it
    here follows DRY principles and prevents join logic duplication.
*/

with ga4_daily as (
    select
        event_date,
        article_slug,
        content_category,
        sum(page_views)        as total_page_views,
        sum(sessions)          as total_sessions,
        sum(active_users)      as total_active_users,
        sum(new_users)         as total_new_users,
        sum(engaged_sessions)  as total_engaged_sessions,
        avg(avg_session_duration) as avg_session_duration,
        avg(bounce_rate)       as avg_bounce_rate
    from {{ ref('stg_ga4__events') }}
    where article_slug is not null
    group by event_date, article_slug, content_category
),

gsc_daily as (
    select
        search_date,
        article_slug,
        sum(clicks)       as total_clicks,
        sum(impressions)  as total_impressions,
        avg(ctr)          as avg_ctr,
        avg(avg_position) as avg_position
    from {{ ref('stg_gsc__search') }}
    where article_slug is not null
    group by search_date, article_slug
),

joined as (
    select
        coalesce(g.event_date, s.search_date) as report_date,
        coalesce(g.article_slug, s.article_slug) as article_slug,
        g.content_category,

        -- GA4 metrics
        coalesce(g.total_page_views, 0)       as page_views,
        coalesce(g.total_sessions, 0)          as sessions,
        coalesce(g.total_active_users, 0)      as active_users,
        coalesce(g.total_new_users, 0)         as new_users,
        coalesce(g.total_engaged_sessions, 0)  as engaged_sessions,
        g.avg_session_duration,
        g.avg_bounce_rate,

        -- GSC metrics
        coalesce(s.total_clicks, 0)       as search_clicks,
        coalesce(s.total_impressions, 0)  as search_impressions,
        s.avg_ctr                          as search_ctr,
        s.avg_position                     as search_position

    from ga4_daily g
    full outer join gsc_daily s
        on g.article_slug = s.article_slug
        and g.event_date = s.search_date
)

select * from joined
