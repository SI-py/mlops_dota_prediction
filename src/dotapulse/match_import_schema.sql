-- Only the public match projection is persisted. An upstream 404 expires so
-- recently finished games become discoverable once OpenDota publishes them.
CREATE TABLE IF NOT EXISTS opendota_match_imports (
    match_id text PRIMARY KEY,
    fetched_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    view jsonb,
    source_sha256 text,
    CHECK ((view IS NULL AND source_sha256 IS NULL) OR
           (view IS NOT NULL AND source_sha256 IS NOT NULL
            AND view->>'match_id' = match_id))
);

CREATE OR REPLACE VIEW opendota_cached_matches AS
SELECT cached.match_id,
       CASE WHEN cached.view->>'radiant_win' IS NULL AND outcome.radiant_win IS NOT NULL
            THEN cached.view || jsonb_build_object('radiant_win', outcome.radiant_win)
            ELSE cached.view END AS view,
       COALESCE((view->'prediction'->>'reason'='invalid_roster'
                 OR view->>'game_mode' IS NULL OR view->>'lobby_type' IS NULL
                 OR (NOT view ? 'radiant_win' AND outcome.radiant_win IS NULL))
                AND fetched_at <= now() - interval '15 minutes', false) AS refresh_due
FROM opendota_match_imports cached
LEFT JOIN match_outcomes outcome ON outcome.source_match_id=cached.match_id
WHERE view IS NOT NULL OR fetched_at > now() - interval '2 minutes';
