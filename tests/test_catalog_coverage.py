import json
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from fastapi.testclient import TestClient
from test_api import FakeStorage
from test_storage import frame

from dotapulse.api import create_app
from dotapulse.config import Settings
from dotapulse.contracts import live_receipt_coverage
from dotapulse.webapp import create_app as create_webapp

NOW = datetime(2026, 12, 1, tzinfo=UTC)


def row(age=10, mode=22, lobby=7, clock=100):
    value = frame()
    value.update(
        last_update_time=(NOW - timedelta(seconds=age)).timestamp(),
        game_mode=mode,
        lobby_type=lobby,
        game_time=clock,
    )
    return value


def test_coverage_uses_source_time_and_does_not_expand_ranked_domain():
    rows = [
        row(),
        row(age=181),
        row(mode=1, lobby=0),
        row(mode=22, lobby=0),
        row(mode=19, lobby=12),
        row(age=-1),
        row(clock=2401),
        row(),
    ]
    rows[-1]["players"] = []
    rows.append("invalid")
    result = live_receipt_coverage(json.dumps(rows), NOW, now=NOW)
    assert result["total_rows"] == 9
    assert result["all_pick_rows"] == 7
    assert result["ranked_rows"] == 5
    assert result["fresh_rows"] == 6
    assert result["fresh_all_pick_rows"] == 5
    assert result["fresh_ranked_eligible_rows"] == 1
    assert result["future_source_rows"] == 1
    assert result["invalid_rows"] == 1
    assert result["receipt_age_s"] == 0
    later = live_receipt_coverage(json.dumps(rows), NOW, now=NOW + timedelta(seconds=200))
    assert later["fresh_rows"] == 0  # future-at-receipt row never turns trustworthy
    assert later["fresh_ranked_eligible_rows"] == 0


def test_coverage_boundaries_missing_scores_and_empty_poll():
    rows = [row(age=180), row(age=0), row()]
    rows[-1]["radiant_score"] = None
    result = live_receipt_coverage(json.dumps(rows), NOW, now=NOW)
    assert result["fresh_rows"] == 3
    assert result["fresh_ranked_eligible_rows"] == 2
    empty = live_receipt_coverage("[]", NOW, now=NOW)
    assert empty["status"] == "available" and empty["total_rows"] == 0
    assert empty["newest_source_updated_at"] is None
    for body in ("{}", "null", "[NaN]", "["):
        if body == "[NaN]":
            assert live_receipt_coverage(body, NOW, now=NOW)["invalid_rows"] == 1
        else:
            with pytest.raises(ValueError):
                live_receipt_coverage(body, NOW, now=NOW)


def test_api_dispatches_cohort_and_keeps_coverage_independent_of_page():
    class Storage(FakeStorage):
        def catalog(self, cohort="all", scope="all"):
            self.requests.append(cohort)
            return super().catalog(cohort)

        def catalog_coverage(self):
            return {"status": "available", "total_rows": 305, "all_pick_rows": 5}

    store = Storage()
    with TestClient(create_app(store)) as client:
        response = client.get("/v1/live/catalog?cohort=all_pick&limit=1")
        assert response.status_code == 200
        assert store.requests == ["all_pick"]
        assert len(response.json()["items"]) == 1
        assert response.json()["coverage"]["total_rows"] == 305
        assert client.get("/v1/live/catalog?cohort=ranked").status_code == 422


def test_same_origin_proxy_forwards_only_allowlisted_cohort():
    seen = []

    def respond(request):
        seen.append(request)
        return httpx.Response(200, json={"items": [], "coverage": {"status": "unavailable"}})

    app = create_webapp(Settings(api_url="http://api:8000"), transport=httpx.MockTransport(respond))
    with TestClient(app) as client:
        response = client.get("/api/v1/live/catalog?cohort=all_pick&limit=200")
        assert response.status_code == 200
        assert seen[0].url.params["cohort"] == "all_pick"
        assert client.get("/api/v1/live/catalog?cohort=other").status_code == 422
        assert client.get("/api/v1/live/catalog?cohort=all&cohort=all_pick").status_code == 422
