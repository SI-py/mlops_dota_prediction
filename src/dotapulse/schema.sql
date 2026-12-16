CREATE TABLE IF NOT EXISTS schema_versions(version integer PRIMARY KEY);
INSERT INTO schema_versions VALUES(1) ON CONFLICT DO NOTHING;
CREATE TABLE IF NOT EXISTS models(
  release_id text PRIMARY KEY, bundle jsonb NOT NULL, created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS raw_receipts(
  id text PRIMARY KEY, source_mode text NOT NULL, raw_body text NOT NULL, raw_sha text NOT NULL,
  received_at timestamptz NOT NULL, status text NOT NULL DEFAULT 'UNNORMALIZED', error text
);
CREATE TABLE IF NOT EXISTS catalog(
  identity text PRIMARY KEY, snapshot jsonb NOT NULL, source_updated_at timestamptz NOT NULL,
  semantic_hash text NOT NULL, game_time_s integer NOT NULL, received_at timestamptz NOT NULL,
  last_seen_at timestamptz NOT NULL, eligibility_reason text
);
CREATE TABLE IF NOT EXISTS analysis_sessions(
  analysis_session_id text PRIMARY KEY, identity text UNIQUE NOT NULL, source_mode text NOT NULL,
  source_match_id text NOT NULL, source_lobby_id text NOT NULL,
  status text NOT NULL DEFAULT 'OBSERVING', model_release_id text NOT NULL REFERENCES models,
  meta_snapshot_id text, snapshot jsonb NOT NULL, source_updated_at timestamptz NOT NULL,
  received_at timestamptz NOT NULL, created_at timestamptz NOT NULL DEFAULT now(),
  next_seq integer NOT NULL DEFAULT 1, next_seq_to_dispose integer NOT NULL DEFAULT 1,
  forecast_closed_at timestamptz, outcome_checked_at timestamptz, next_outcome_check timestamptz,
  outcome_attempts integer NOT NULL DEFAULT 0, outcome_status text NOT NULL DEFAULT 'PENDING'
);
CREATE TABLE IF NOT EXISTS source_observations(
  input_event_id text PRIMARY KEY, analysis_session_id text NOT NULL REFERENCES analysis_sessions,
  session_seq integer NOT NULL, payload_hash text NOT NULL, payload jsonb NOT NULL,
  UNIQUE(analysis_session_id,session_seq)
);
-- Historical rows deliberately remain NULL. Their verified decision time can
-- establish an admission upper bound; it is not an invented admission time.
ALTER TABLE source_observations ADD COLUMN IF NOT EXISTS admitted_at timestamptz;
CREATE TABLE IF NOT EXISTS outbox(
  id bigserial PRIMARY KEY, event_id text UNIQUE NOT NULL, topic text NOT NULL, event_key text NOT NULL,
  payload jsonb NOT NULL, created_at timestamptz NOT NULL DEFAULT now(), sent_at timestamptz
);
CREATE INDEX IF NOT EXISTS outbox_pending ON outbox(id) WHERE sent_at IS NULL;
CREATE TABLE IF NOT EXISTS consumer_checkpoints(
  topic text NOT NULL, partition_id integer NOT NULL, next_offset bigint NOT NULL,
  PRIMARY KEY(topic,partition_id)
);
CREATE TABLE IF NOT EXISTS consumer_inbox(
  input_event_id text PRIMARY KEY, analysis_session_id text NOT NULL, session_seq integer NOT NULL,
  payload_hash text NOT NULL, disposition text NOT NULL, created_at timestamptz DEFAULT now(),
  UNIQUE(analysis_session_id,session_seq)
);
CREATE TABLE IF NOT EXISTS decisions(
  prediction_revision_id text PRIMARY KEY, analysis_session_id text NOT NULL REFERENCES analysis_sessions,
  session_seq integer NOT NULL, game_time_s integer NOT NULL, decision jsonb NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now(), UNIQUE(analysis_session_id,session_seq)
);
CREATE TABLE IF NOT EXISTS quarantine(
  id bigserial PRIMARY KEY, receipt_id text, reason text NOT NULL, payload jsonb NOT NULL,
  created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS match_outcomes(
  source_match_id text PRIMARY KEY, radiant_win boolean NOT NULL, available_at timestamptz DEFAULT now(),
  source_hash text NOT NULL
);
CREATE TABLE IF NOT EXISTS heartbeats(
  role text PRIMARY KEY, updated_at timestamptz NOT NULL DEFAULT now(), status text NOT NULL, detail jsonb NOT NULL
);
CREATE TABLE IF NOT EXISTS api_budget(
  id bigserial PRIMARY KEY, requested_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS budget_time ON api_budget(requested_at);
CREATE TABLE IF NOT EXISTS source_limits(
  id integer PRIMARY KEY CHECK(id=1), blocked_until timestamptz
);
INSERT INTO source_limits(id) VALUES(1) ON CONFLICT DO NOTHING;
ALTER TABLE source_limits ADD COLUMN IF NOT EXISTS steam_blocked_until timestamptz;
ALTER TABLE source_limits ADD COLUMN IF NOT EXISTS valve_league_blocked_until timestamptz;
ALTER TABLE source_limits ADD COLUMN IF NOT EXISTS valve_ranked_blocked_until timestamptz;
CREATE TABLE IF NOT EXISTS demo_jobs(
  id text PRIMARY KEY, idempotency_key text UNIQUE NOT NULL, state text NOT NULL DEFAULT 'RUNNING',
  next_frame integer NOT NULL DEFAULT 0, due_at timestamptz NOT NULL DEFAULT now(),
  analysis_session_id text, created_at timestamptz NOT NULL DEFAULT now()
);
DO $$ BEGIN
  IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='pulse_scorer') THEN
    CREATE ROLE pulse_scorer LOGIN PASSWORD 'scorer_local';
  END IF;
END $$;
GRANT CONNECT ON DATABASE pulse TO pulse_scorer;
GRANT USAGE ON SCHEMA public TO pulse_scorer;
GRANT SELECT ON schema_versions,models,source_observations TO pulse_scorer;
GRANT SELECT,INSERT,UPDATE ON analysis_sessions,consumer_checkpoints,consumer_inbox,decisions,outbox,quarantine,heartbeats TO pulse_scorer;
GRANT USAGE,SELECT ON ALL SEQUENCES IN SCHEMA public TO pulse_scorer;

ALTER TABLE catalog ADD COLUMN IF NOT EXISTS present boolean NOT NULL DEFAULT true;
ALTER TABLE raw_receipts ADD COLUMN IF NOT EXISTS source_provider text NOT NULL DEFAULT 'opendota';
ALTER TABLE raw_receipts ADD COLUMN IF NOT EXISTS complete boolean NOT NULL DEFAULT true;
ALTER TABLE raw_receipts ADD COLUMN IF NOT EXISTS ranked_ends jsonb;
CREATE INDEX IF NOT EXISTS raw_receipts_live_provider_latest
    ON raw_receipts(source_provider,received_at DESC,id DESC)
    WHERE source_mode='LIVE_POLL' AND status='NORMALIZED';
ALTER TABLE catalog ADD COLUMN IF NOT EXISTS present_providers text[];
UPDATE catalog SET present_providers=CASE WHEN present THEN ARRAY['opendota'] ELSE '{}'::text[] END
    WHERE present_providers IS NULL;
ALTER TABLE catalog ALTER COLUMN present_providers SET DEFAULT ARRAY['opendota'];
ALTER TABLE catalog ALTER COLUMN present_providers SET NOT NULL;
ALTER TABLE catalog ADD COLUMN IF NOT EXISTS steam_source_at timestamptz;
ALTER TABLE catalog ADD COLUMN IF NOT EXISTS opendota_source_at timestamptz;
ALTER TABLE catalog ADD COLUMN IF NOT EXISTS valve_league_source_at timestamptz;
ALTER TABLE catalog ADD COLUMN IF NOT EXISTS valve_ranked_source_at timestamptz;
-- Use only the historical snapshot's actual upstream source and time for migration.
UPDATE catalog SET
    steam_source_at=CASE WHEN snapshot->>'source_provider'='steam' THEN source_updated_at END,
    opendota_source_at=CASE WHEN COALESCE(snapshot->>'source_provider','opendota')='opendota' THEN source_updated_at END
WHERE present AND steam_source_at IS NULL AND opendota_source_at IS NULL AND valve_league_source_at IS NULL AND valve_ranked_source_at IS NULL
  AND COALESCE(snapshot->>'source_provider','opendota') IN ('opendota','steam')
  AND COALESCE(snapshot->>'source_provider','opendota')=ANY(present_providers);
-- Upgrade the existing provider constraint and recompute the derived column
-- from original source timestamps once, in the same initialization transaction.
DO $$ BEGIN
    INSERT INTO schema_versions VALUES(3) ON CONFLICT DO NOTHING;
    IF NOT EXISTS (SELECT FROM schema_versions WHERE version=4) THEN
        ALTER TABLE raw_receipts DROP CONSTRAINT IF EXISTS raw_receipts_source_provider_check;
        ALTER TABLE raw_receipts ADD CONSTRAINT raw_receipts_source_provider_check
            CHECK(source_provider IN ('opendota','steam','valve_league','valve_ranked'));
        ALTER TABLE catalog DROP COLUMN IF EXISTS live_freshness_at;
    END IF;
END $$;
ALTER TABLE catalog ADD COLUMN IF NOT EXISTS live_freshness_at timestamptz
    GENERATED ALWAYS AS (
        CASE WHEN GREATEST(steam_source_at,opendota_source_at,valve_league_source_at,valve_ranked_source_at) IS NOT NULL
             THEN LEAST(source_updated_at,GREATEST(steam_source_at,opendota_source_at,valve_league_source_at,valve_ranked_source_at))
             WHEN COALESCE(snapshot->>'source_provider','opendota')=ANY(present_providers)
             THEN source_updated_at END
    ) STORED;
CREATE INDEX IF NOT EXISTS catalog_present_match ON catalog ((snapshot->>'source_match_id')) WHERE present;

CREATE TABLE IF NOT EXISTS known_completed_matches(
  source_match_id text PRIMARY KEY, available_at timestamptz NOT NULL
);
CREATE TABLE IF NOT EXISTS match_outcome_revisions(
  id bigserial PRIMARY KEY, source_match_id text NOT NULL, radiant_win boolean NOT NULL,
  source_hash text NOT NULL, available_at timestamptz NOT NULL,
  UNIQUE(source_match_id,source_hash)
);
CREATE TABLE IF NOT EXISTS meta_snapshots(
  snapshot_id text PRIMARY KEY, patch_id text, cutoff timestamptz NOT NULL,
  published_at timestamptz NOT NULL, payload jsonb NOT NULL,
  publication_key text UNIQUE NOT NULL
);
CREATE TABLE IF NOT EXISTS model_default(
  id integer PRIMARY KEY CHECK(id=1), release_id text NOT NULL REFERENCES models,
  revision bigint NOT NULL DEFAULT 1, activated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS model_publications(
  release_id text PRIMARY KEY REFERENCES models, report jsonb NOT NULL,
  mlflow_run_id text, registered_at timestamptz NOT NULL DEFAULT now()
);
GRANT SELECT ON meta_snapshots TO pulse_scorer;
ALTER TABLE analysis_sessions ADD COLUMN IF NOT EXISTS binding_created_at timestamptz;
ALTER TABLE analysis_sessions ADD COLUMN IF NOT EXISTS patch_id text;
ALTER TABLE analysis_sessions ADD COLUMN IF NOT EXISTS binding_policy text;

-- A source game can have immutable analysis runs for successive model activations.
-- Legacy identity remains unique; source_identity preserves the catalog key.
ALTER TABLE analysis_sessions ADD COLUMN IF NOT EXISTS source_identity text;
ALTER TABLE analysis_sessions ADD COLUMN IF NOT EXISTS analysis_channel text;
ALTER TABLE analysis_sessions ADD COLUMN IF NOT EXISTS activation_revision bigint;
UPDATE analysis_sessions SET source_identity=identity WHERE source_identity IS NULL;
CREATE INDEX IF NOT EXISTS analysis_sessions_source_identity
    ON analysis_sessions((COALESCE(source_identity,identity)));
CREATE UNIQUE INDEX IF NOT EXISTS analysis_sessions_live_state_revision
    ON analysis_sessions(source_identity,analysis_channel,activation_revision)
    WHERE analysis_channel='live_state';
CREATE TABLE IF NOT EXISTS live_analysis_channels(
    source_identity text NOT NULL,
    channel text NOT NULL CHECK(channel='live_state'),
    analysis_session_id text NOT NULL UNIQUE REFERENCES analysis_sessions(analysis_session_id),
    activation_revision bigint NOT NULL CHECK(activation_revision>0),
    mapped_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY(source_identity,channel)
);
GRANT SELECT ON live_analysis_channels TO pulse_scorer;

-- One live tracking slot per match across providers, including pending current requests.
CREATE TABLE IF NOT EXISTS live_tracking(
    source_match_id text PRIMARY KEY,
    source_updated_at timestamptz NOT NULL,
    allocated_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS analysis_sessions_live_match ON analysis_sessions(source_match_id)
    WHERE source_mode='LIVE_POLL';

-- Recent top listings provide a verified server identity for ranked detail reads.
CREATE TABLE IF NOT EXISTS ranked_realtime_seeds(
    source_match_id text PRIMARY KEY, source_lobby_id text NOT NULL,
    server_steam_id text NOT NULL, players jsonb NOT NULL,
    source_updated_at timestamptz NOT NULL, game_time_s integer NOT NULL,
    receipt_id text NOT NULL REFERENCES raw_receipts(id), conflicted boolean NOT NULL DEFAULT false
);
CREATE INDEX IF NOT EXISTS ranked_seed_recent ON ranked_realtime_seeds(source_updated_at DESC);
ALTER TABLE ranked_realtime_seeds ADD COLUMN IF NOT EXISTS direct_ended_at timestamptz;
ALTER TABLE ranked_realtime_seeds ADD COLUMN IF NOT EXISTS last_detail_attempt_at timestamptz;
