-- Separate batch-only truth. No grants to the inference role.
CREATE TABLE IF NOT EXISTS batch_receipts (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source text NOT NULL DEFAULT 'OpenDota /publicMatches',
    cursor_key text,
    requested_cursor bigint,
    raw_body text NOT NULL,
    raw_sha256 text NOT NULL,
    received_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    normalized_at timestamptz,
    error text
);
CREATE UNIQUE INDEX IF NOT EXISTS batch_receipt_provenance
    ON batch_receipts(source,raw_sha256,received_at);
CREATE TABLE IF NOT EXISTS batch_revisions (
    revision bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    match_id text NOT NULL,
    source_hash text NOT NULL,
    receipt_id bigint NOT NULL REFERENCES batch_receipts(id),
    first_observed_at timestamptz NOT NULL,
    outcome_available_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    is_deleted boolean NOT NULL DEFAULT false,
    payload jsonb NOT NULL,
    projected_at timestamptz
);
CREATE INDEX IF NOT EXISTS batch_revision_match ON batch_revisions(match_id,revision DESC);
CREATE INDEX IF NOT EXISTS batch_revision_pending ON batch_revisions(revision) WHERE projected_at IS NULL;
CREATE TABLE IF NOT EXISTS batch_cursors (
    cursor_key text PRIMARY KEY,
    less_than_match_id bigint,
    receipt_id bigint REFERENCES batch_receipts(id),
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS batch_attempts (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    scheduled boolean NOT NULL,
    attempted_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    error text,
    receipt_id bigint REFERENCES batch_receipts(id)
);
CREATE TABLE IF NOT EXISTS batch_rejections (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    receipt_id bigint NOT NULL REFERENCES batch_receipts(id),
    match_id text,
    reason text NOT NULL
);
CREATE OR REPLACE VIEW batch_canonical AS
    SELECT * FROM (SELECT DISTINCT ON (match_id) * FROM batch_revisions
        ORDER BY match_id,revision DESC) latest WHERE NOT is_deleted;
