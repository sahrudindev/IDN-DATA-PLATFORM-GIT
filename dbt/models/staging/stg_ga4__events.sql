/*
    Staging model for GA4 events data.

    Source: raw_ga4.events_daily (ingested by ga4_ingestion.py)
    Purpose: Clean, rename, and standardize raw GA4 event data.

    Transformations:
      - Cast date types explicitly
      - Rename columns to snake_case convention
      - Filter out null/empty page paths
      - Add extracted article slug for downstream joins
*/

with source as (
    select
        date,
        pagePath       as page_path,
        pageTitle      as page_title,
        country,
        sessionDefaultChannelGroup as channel_group,
        deviceCategory as device_category,
        hour,
        sessions,
        screenPageViews as page_views,
        activeUsers    as active_users,
        newUsers       as new_users,
        averageSessionDuration as avg_session_duration,
        bounceRate     as bounce_rate,
        engagedSessions as engaged_sessions,
        ingested_at
    from {{ source('raw_ga4', 'events_daily') }}
    where pagePath is not null
      and pagePath != '(not set)'
      and pagePath != ''
),

cleaned as (
    select
        cast(date as date) as event_date,
        page_path,
        page_title,
        -- Extract article slug: /news/category/article-slug → article-slug
        case
            when regexp_contains(page_path, r'^/[^/]+/[^/]+/[^/]+')
            then regexp_extract(page_path, r'^/[^/]+/[^/]+/([^/?#]+)')
            else null
        end as article_slug,
        -- Extract category from URL path: /news/category/... → category
        case
            when regexp_contains(page_path, r'^/[^/]+/[^/]+/')
            then regexp_extract(page_path, r'^/[^/]+/([^/]+)')
            else 'other'
        end as content_category,
        country,
        channel_group,
        device_category,
        hour,
        sessions,
        page_views,
        active_users,
        new_users,
        avg_session_duration,
        bounce_rate,
        engaged_sessions,
        ingested_at
    from source
)

select * from cleaned
