select day, patch_bucket, hero_id
from {{ ref('hero_daily') }}
group by day, patch_bucket, hero_id
having count() != 1 or max(wins) > max(games)
