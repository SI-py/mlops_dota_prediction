{{ config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key=['day', 'patch_bucket', 'hero_id'],
    engine='MergeTree()',
    order_by=['day', 'patch_bucket', 'hero_id'],
    partition_by='toYYYYMM(day)'
) }}
-- Deliberate full recomputation of this SMALL daily aggregate on each run.
-- Historical key domain emits zero rows when correction/retraction removes the
-- final game from a day/patch/hero group. delete+insert therefore replaces BOTH
-- old and new groups, even when a correction moves match date or patch.
-- Never add counts to previous counts; source cardinality is one row per match.
with historical_keys as (
    select distinct toDate(toDateTime(start_time, 'UTC')) as day,
        ifNull(patch_id, '__unknown__') as patch_bucket,
        arrayJoin(arrayConcat(radiant_heroes, dire_heroes)) as hero_id
    from {{ ref('stg_completed_revisions') }}
), counts as (
    select day, patch_bucket, hero_id, count() as games, sum(won) as wins
    from (
        select toDate(toDateTime(start_time, 'UTC')) as day,
            ifNull(patch_id, '__unknown__') as patch_bucket,
            tupleElement(pick, 1) as hero_id, tupleElement(pick, 2) as won
        from {{ ref('completed_matches') }}
        array join arrayConcat(
            arrayMap(h -> (h, toUInt64(radiant_win)), radiant_heroes),
            arrayMap(h -> (h, toUInt64(1 - radiant_win)), dire_heroes)
        ) as pick
    )
    group by day, patch_bucket, hero_id
)
select k.day, k.patch_bucket, k.hero_id,
    toUInt64(ifNull(c.games, 0)) as games, toUInt64(ifNull(c.wins, 0)) as wins
from historical_keys k
left join counts c using(day, patch_bucket, hero_id)
