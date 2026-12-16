"""Current-state policy validation is strict and scoped to one database snapshot."""

from unittest.mock import patch

import pytest
from psycopg.types.json import Jsonb
from test_live_analysis_runs import activate, state_model
from test_storage import db, frame, ingest  # noqa: F401

from dotapulse.model import ModelBundle

pytestmark = pytest.mark.integration


def test_legacy_history_needs_no_state_policy_validation_and_cannot_be_current(db):  # noqa: F811
    storage, fallback = db
    event = ingest(db, [frame("legacy-policy-read")])[0]["payload"]
    storage.process_record("legacy-history", 0, 0, event)
    sid = event["analysis_session_id"]
    expected = storage.session(sid)["current_decision"]
    with patch.object(
        ModelBundle, "from_dict", side_effect=AssertionError("no legacy state policy")
    ):
        listed = storage.sessions("LIVE_POLL")
        direct = storage.session(sid)
        history = storage.decisions(sid)
        catalog = storage.catalog()
    assert listed[0]["current_decision"] == direct["current_decision"] == expected
    assert history["current_decision"] == expected
    assert direct["model_release_id"] == fallback.release_id
    assert direct["forecast_availability"]["reason"] == "state_model_not_bound"
    assert listed[0]["forecast_availability"]["available_current_forecast"] is False
    assert catalog[0]["current_decision"] is None


def test_state_policy_validated_once_per_list_and_again_on_each_new_request(db):  # noqa: F811
    storage, _ = db
    model = state_model()
    activate(storage, model)
    ingest(db, [frame("state-policy-" + str(n)) for n in range(3)])
    for fetch in (lambda: storage.sessions("LIVE_POLL"), storage.catalog):
        with patch.object(ModelBundle, "from_dict", wraps=ModelBundle.from_dict) as validate:
            rows = fetch()
            assert len(rows) == 3
            assert validate.call_count == 1
            assert all(row["model_release_id"] == model.release_id for row in rows)
            assert all(row["forecast_availability"]["status"] == "pending" for row in rows)
        with patch.object(ModelBundle, "from_dict", wraps=ModelBundle.from_dict) as validate:
            fetch()
            assert validate.call_count == 1  # Nothing survives the previous request.
    sid = rows[0]["analysis_session_id"]
    with storage.connect() as c:
        c.execute(
            "UPDATE models SET bundle=jsonb_set(bundle,'{checksum}',%s) WHERE release_id=%s",
            (Jsonb("f" * 64), model.release_id),
        )
    for fetch in (
        lambda: storage.sessions("LIVE_POLL"),
        storage.catalog,
        lambda: storage.session(sid),
    ):
        with pytest.raises(ValueError, match="checksum mismatch"):
            fetch()
