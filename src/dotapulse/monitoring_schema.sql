-- Only the operational API owner accesses alert receipts; no scorer grants.
CREATE TABLE IF NOT EXISTS alert_receipts (
    id bigserial PRIMARY KEY,
    fingerprint text NOT NULL CHECK (fingerprint ~ '^[0-9a-f]{8,64}$'),
    state text NOT NULL CHECK (state IN ('firing','resolved')),
    received_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    starts_at timestamptz,
    alert_name text NOT NULL DEFAULT 'OTHER'
);
-- Existing receipts have no reconstructible episode; preserve them unchanged.
ALTER TABLE alert_receipts ADD COLUMN IF NOT EXISTS starts_at timestamptz;
ALTER TABLE alert_receipts ADD COLUMN IF NOT EXISTS alert_name text NOT NULL DEFAULT 'OTHER';
ALTER TABLE alert_receipts DROP CONSTRAINT IF EXISTS alert_receipts_fingerprint_state_key;
CREATE UNIQUE INDEX IF NOT EXISTS alert_receipts_episode_unique ON alert_receipts(fingerprint,state,starts_at);
CREATE OR REPLACE FUNCTION reject_alert_receipt_mutation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'alert receipts are append-only';
END;
$$;
DROP TRIGGER IF EXISTS alert_receipts_immutable ON alert_receipts;
CREATE TRIGGER alert_receipts_immutable BEFORE UPDATE OR DELETE ON alert_receipts
    FOR EACH ROW EXECUTE FUNCTION reject_alert_receipt_mutation();
