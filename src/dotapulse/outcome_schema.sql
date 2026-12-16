-- No scorer grants: raw completion bodies and labels are offline only.
CREATE TABLE IF NOT EXISTS outcome_raw_receipts (
    receipt_id uuid PRIMARY KEY,
    source_match_id text NOT NULL CHECK (source_match_id ~ '^[1-9][0-9]*$'),
    source text NOT NULL,
    observed_at timestamptz NOT NULL,
    captured_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    raw_sha256 text NOT NULL CHECK (raw_sha256 ~ '^[0-9a-f]{64}$'),
    raw_body bytea NOT NULL
);
CREATE INDEX IF NOT EXISTS outcome_receipt_match ON outcome_raw_receipts(source_match_id, observed_at);
CREATE TABLE IF NOT EXISTS outcome_evidence_revisions (
    evidence_id uuid PRIMARY KEY,
    receipt_id uuid NOT NULL UNIQUE REFERENCES outcome_raw_receipts(receipt_id),
    source_match_id text NOT NULL CHECK (source_match_id ~ '^[1-9][0-9]*$'),
    source_hash text NOT NULL CHECK (source_hash ~ '^[0-9a-f]{64}$'),
    radiant_win boolean NOT NULL,
    duration integer NOT NULL CHECK (duration > 0),
    start_time bigint CHECK (start_time > 0),
    game_mode integer CHECK (game_mode >= 0),
    lobby_type integer CHECK (lobby_type >= 0),
    roster jsonb CHECK (roster IS NULL OR (jsonb_typeof(roster)='array' AND jsonb_array_length(roster)=10)),
    available_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS outcome_evidence_match ON outcome_evidence_revisions(source_match_id, available_at);
CREATE OR REPLACE FUNCTION reject_outcome_evidence_mutation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'outcome evidence is append-only';
END;
$$;
DROP TRIGGER IF EXISTS outcome_raw_immutable ON outcome_raw_receipts;
CREATE TRIGGER outcome_raw_immutable BEFORE UPDATE OR DELETE ON outcome_raw_receipts
    FOR EACH ROW EXECUTE FUNCTION reject_outcome_evidence_mutation();
DROP TRIGGER IF EXISTS outcome_evidence_immutable ON outcome_evidence_revisions;
CREATE TRIGGER outcome_evidence_immutable BEFORE UPDATE OR DELETE ON outcome_evidence_revisions
    FOR EACH ROW EXECUTE FUNCTION reject_outcome_evidence_mutation();
