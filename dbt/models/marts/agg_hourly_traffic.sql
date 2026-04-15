/*
    Mart: Aggregated Hourly Traffic.

    Aggregates GA4 traffic by hour-of-day and channel group.
    Used to identify peak traffic hours for IDN Financials,
    which helps optimize article publishing schedules.

    Grain: one row per event_date per hour per channel_group.
    Materialized as: TABLE.

    Consumers:
      - Looker Studio (Hourly Traffic Heatmap)
      - weekly_report.py (peak hours analysis)
*/

with hourly_data as (
    select
        event_date,
        hour,
        channel_group,
        sum(page_views)       as page_views,
        sum(sessions)         as sessions,
        sum(active_users)     as active_users,
        sum(engaged_sessions) as engaged_sessions,
        avg(avg_session_duration) as avg_session_duration
    from {{ ref('stg_ga4__events') }}
    group by event_date, hour, channel_group
)

select
    event_date,
    hour,
    channel_group,
    page_views,
    sessions,
    active_users,
    engaged_sessions,
    avg_session_duration,

    -- Percentage of daily traffic in this hour
    round(
        safe_divide(
            page_views,
            sum(page_views) over (partition by event_date)
        ), 4
    ) as pct_of_daily_traffic

from hourly_data
