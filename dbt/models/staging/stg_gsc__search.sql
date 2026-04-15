/*
    Staging model for Google Search Console data.

    Source: raw_gsc.search_performance (ingested by gsc_ingestion.py)
    Purpose: Clean, rename, and standardize raw GSC search data.

    Transformations:
      - Cast date types explicitly
      - Rename to snake_case convention
      - Extract article slug from page URL for downstream joins
      - Round CTR and position to sensible precision
*/

with source as (
    select
        date,
        query          as search_query,
        page           as page_url,
        country,
        device,
        clicks,
        impressions,
        ctr,
        position,
        ingested_at
    from {{ source('raw_gsc', 'search_performance') }}
    where query is not null
      and page is not null
),

cleaned as (
    select
        cast(date as date) as search_date,
        search_query,
        page_url,
        -- Extract article slug from full URL for joining with GA4 data
        case
            when regexp_contains(page_url, r'/[^/]+/[^/]+/[^/]+')
            then regexp_extract(page_url, r'/[^/]+/[^/]+/([^/?#]+)$')
            else null
        end as article_slug,
        country,
        device,
        clicks,
        impressions,
        round(ctr, 4) as ctr,
        round(position, 1) as avg_position,
        ingested_at
    from source
)

select * from cleaned
