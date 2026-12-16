CREATE TABLE IF NOT EXISTS on_demand_jobs(
  job_id uuid PRIMARY KEY,
  source_identity text NOT NULL,
  source_match_id text NOT NULL,
  source_observation_id text NOT NULL,
  input_hash text NOT NULL,
  model_release_id text NOT NULL REFERENCES models(release_id),
  model_checksum text NOT NULL,
  purpose text NOT NULL CHECK(purpose IN ('ARCHIVED_SNAPSHOT_ESTIMATE','CURRENT')),
  activation_revision bigint,
  identity_revision bigint GENERATED ALWAYS AS (COALESCE(activation_revision,0)) STORED,
  snapshot jsonb NOT NULL,
  provenance jsonb NOT NULL,
  status text NOT NULL DEFAULT 'QUEUED' CHECK(status IN
    ('QUEUED','RUNNING','WAITING_LIVE','SUCCEEDED','UNAVAILABLE','FAILED')),
  analysis_session_id text REFERENCES analysis_sessions(analysis_session_id),
  result jsonb,
  reason text,
  attempts integer NOT NULL DEFAULT 0,
  lease_token uuid,
  lease_until timestamptz,
  next_check_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  completed_at timestamptz,
  CHECK((purpose='CURRENT' AND activation_revision>0) OR
        (purpose='ARCHIVED_SNAPSHOT_ESTIMATE' AND activation_revision IS NULL)),
  UNIQUE(source_identity,source_observation_id,model_release_id,purpose,identity_revision)
);
CREATE INDEX IF NOT EXISTS on_demand_jobs_pending ON on_demand_jobs(next_check_at,created_at)
  WHERE status IN ('QUEUED','RUNNING','WAITING_LIVE');
CREATE OR REPLACE FUNCTION preserve_on_demand_input() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
 IF ROW(NEW.job_id,NEW.source_identity,NEW.source_match_id,NEW.source_observation_id,
        NEW.input_hash,NEW.model_release_id,NEW.model_checksum,NEW.purpose,
        NEW.activation_revision,NEW.snapshot,NEW.provenance,NEW.created_at)
    IS DISTINCT FROM
    ROW(OLD.job_id,OLD.source_identity,OLD.source_match_id,OLD.source_observation_id,
        OLD.input_hash,OLD.model_release_id,OLD.model_checksum,OLD.purpose,
        OLD.activation_revision,OLD.snapshot,OLD.provenance,OLD.created_at) THEN
   RAISE EXCEPTION 'on-demand inputs and model pins are immutable';
 END IF;
 IF OLD.status IN ('SUCCEEDED','UNAVAILABLE','FAILED') AND NEW IS DISTINCT FROM OLD THEN
   RAISE EXCEPTION 'on-demand terminal results are immutable';
 END IF;
 RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS on_demand_input_immutable ON on_demand_jobs;
CREATE TRIGGER on_demand_input_immutable BEFORE UPDATE ON on_demand_jobs
 FOR EACH ROW EXECUTE FUNCTION preserve_on_demand_input();
