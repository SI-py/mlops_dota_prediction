select match_id, revision
from {{ ref('stg_completed_revisions') }}
group by match_id, revision
having count() != 1
