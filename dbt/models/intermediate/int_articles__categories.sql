/*
    Intermediate model: Article Categories.

    Resolves the many-to-one relationship between articles and categories.
    An article's category is determined by the most frequently observed
    content_category value from GA4 data (mode-based resolution).

    Grain: one row per article_slug.

    This model exists because an article can appear with different
    category paths due to URL variations. We pick the dominant one.
*/

with category_counts as (
    select
        article_slug,
        content_category,
        count(*) as occurrence_count
    from {{ ref('stg_ga4__events') }}
    where article_slug is not null
      and content_category is not null
      and content_category != 'other'
    group by article_slug, content_category
),

ranked as (
    select
        article_slug,
        content_category,
        occurrence_count,
        row_number() over (
            partition by article_slug
            order by occurrence_count desc
        ) as category_rank
    from category_counts
)

select
    article_slug,
    content_category as primary_category,
    occurrence_count as category_confidence
from ranked
where category_rank = 1
