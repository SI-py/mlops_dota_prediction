CREATE TABLE IF NOT EXISTS model_activation_events (
    id bigserial PRIMARY KEY,
    operation text NOT NULL CHECK (operation IN ('EXPERIMENTAL_ACTIVATION','EXPERIMENTAL_ROLLBACK')),
    previous_release_id text NOT NULL REFERENCES models(release_id),
    release_id text NOT NULL REFERENCES models(release_id),
    occurred_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    evidence jsonb NOT NULL
);
CREATE OR REPLACE FUNCTION reject_activation_event_mutation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'model activation events are append-only';
END;
$$;
DROP TRIGGER IF EXISTS model_activation_events_immutable ON model_activation_events;
CREATE TRIGGER model_activation_events_immutable BEFORE UPDATE OR DELETE ON model_activation_events
    FOR EACH ROW EXECUTE FUNCTION reject_activation_event_mutation();
