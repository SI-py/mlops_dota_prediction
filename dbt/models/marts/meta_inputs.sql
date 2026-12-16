{{ config(materialized='view') }}
-- Statistical recipe lives only in dotapulse.features.build_meta_snapshot.
-- This once-per-match relation is the independently testable analytical input.
select * from {{ ref('completed_matches') }}
where game_mode = 22 and lobby_type = 7
