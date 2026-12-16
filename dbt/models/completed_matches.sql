{{ config(materialized='table', engine='MergeTree()', order_by=['match_id']) }}
-- Freeze the canonical snapshot for this dbt build; exports compare revision keys
-- against this tested table before publishing PostgreSQL rows.
-- Apply retractions AFTER choosing latest revision; otherwise deleted matches revive.
select * except(revision_rank)
from (
    select *, row_number() over (partition by match_id order by revision desc) as revision_rank
    from {{ ref('stg_completed_revisions') }}
)
where revision_rank = 1 and is_deleted = 0
