-- FINAL collapses replayed deliveries by immutable (match_id, revision),
-- preserving all distinct historical revisions until explicit retention.
select * from {{ source('batch', 'completed_match_revisions') }} final
