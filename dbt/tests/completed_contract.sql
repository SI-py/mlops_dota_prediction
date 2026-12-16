select match_id
from {{ ref('completed_matches') }}
where length(radiant_heroes) != 5 or length(dire_heroes) != 5
   or length(arrayDistinct(arrayConcat(radiant_heroes, dire_heroes))) != 10
   or arrayExists(h -> h = 0, arrayConcat(radiant_heroes, dire_heroes))
   or game_mode != 22 or lobby_type != 7
   or radiant_win not in (0, 1)
   or start_time <= 0 or estimated_end_at <= start_time
   or toDateTime64(estimated_end_at, 6, 'UTC') >= outcome_available_at
   or first_observed_at > outcome_available_at
   or outcome_available_at > now64(6)
