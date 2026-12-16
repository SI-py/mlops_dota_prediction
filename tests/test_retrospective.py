"""Post-hoc inference keeps source evidence, training exclusion and live isolation."""

import copy
from datetime import timedelta

import httpx
import pytest
from fastapi.testclient import TestClient
from test_live_state import payload

from dotapulse.api import create_app
from dotapulse.config import Settings
from dotapulse.contracts import canonical_hash, normalize_live, parse_time
from dotapulse.model import ModelBundle
from dotapulse.retrospective import build_retrospective, protected_start
from dotapulse.webapp import create_app as create_webapp

SID = "7866b35a-f76b-4af8-b6e0-0d46a4b528ff"
BEFORE = parse_time("2026-12-09T12:00:00+00:00")
CUTOFF = parse_time("2026-12-10T00:00:00+00:00")
CALENDAR = {"calendar_hash": "a" * 64, "patches": [{"patch_id": "61", "start_time": 1}]}


def fixtures(mid="999999", *, providers=(None, None)):
    body = payload()
    model = ModelBundle.from_dict({**body, "checksum": canonical_hash(body)})
    session = {
        "analysis_session_id": SID,
        "source_match_id": mid,
        "source_lobby_id": "123456",
        "source_mode": "LIVE_POLL",
        "model_release_id": "original-prior",
        "forecast_closed_at": BEFORE,
    }
    rows = []
    for seq, score in enumerate((1, 8), 1):
        received = BEFORE + timedelta(minutes=seq)
        raw = {
            "match_id": mid,
            "lobby_id": 123456,
            "last_update_time": int(received.timestamp()) - 10,
            "game_time": seq * 60,
            "game_mode": 22,
            "lobby_type": 7,
            "radiant_score": score,
            "dire_score": 2,
            "players": [
                {"hero_id": i + 1, "team": i // 5, "team_slot": i % 5 + 1} for i in range(10)
            ],
        }
        if providers[seq - 1] == "valve_ranked":
            raw["league_id"] = 0
        if providers[seq - 1] == "valve_league":
            raw["league_id"] = 17678
        obs = {
            **normalize_live(raw, received, source_provider=providers[seq - 1]),
            "source_mode": "LIVE_POLL",
            "patch_id": None,
        }
        event = {
            "input_event_id": f"input-{seq}",
            "analysis_session_id": SID,
            "session_seq": seq,
            "source_mode": "LIVE_POLL",
            "model_release_id": "original-prior",
            "raw_receipt_id": f"receipt-{seq}",
            "observation": obs,
        }
        rows.append(
            {
                "payload": event,
                "payload_hash": canonical_hash(event),
                "input_event_id": event["input_event_id"],
                "session_seq": seq,
                "receipt_id": event["raw_receipt_id"],
                "receipt_mode": "LIVE_POLL",
                "receipt_provider": providers[seq - 1] or "opendota",
                "receipt_received_at": received,
                "raw_sha": canonical_hash([raw]),
            }
        )
    return session, rows, model


def test_actual_protocol_cutoff_and_posthoc_series_do_not_mutate_source_or_model():
    assert protected_start() == CUTOFF
    session, rows, model = fixtures()
    before = copy.deepcopy((session, rows, model.to_dict()))
    result = build_retrospective(session, rows, model, CALENDAR, CUTOFF)
    assert result["available_count"] == 2
    assert result["items"][1]["probability_radiant"] > result["items"][0]["probability_radiant"]
    assert result["current_forecast"] is result["quality_claim_permitted"] is False
    assert result["forecast_origin"] == "POST_HOC_ARCHIVED_INPUT"
    assert result["original_binding"]["model_release_id"] == "original-prior"
    assert result["retrospective_model"]["release_id"] == model.release_id
    assert result["items"][0]["training_membership"] == "NOT_IN_KNOWN_OUTCOME_HASHES"
    assert (
        result["items"][0]["source_updated_at"]
        == rows[0]["payload"]["observation"]["source_updated_at"]
    )
    assert before == (session, rows, model.to_dict())


@pytest.mark.parametrize("field", ["source_updated_at", "received_at"])
def test_protected_source_or_receipt_never_gets_posthoc_probability(field):
    session, rows, model = fixtures()
    for row in rows:
        obs = row["payload"]["observation"]
        obs[field] = CUTOFF.isoformat()
        if field == "source_updated_at":
            obs["received_at"] = CUTOFF.isoformat()
        row["receipt_received_at"] = parse_time(obs["received_at"])
        row["payload_hash"] = canonical_hash(row["payload"])
    result = build_retrospective(session, rows, model, CALENDAR, CUTOFF)
    assert result["available_count"] == 0
    assert result["exclusion_counts"] == {"protected_window": 2}


def test_training_membership_is_explicit_and_never_relaxed_for_completed_games():
    session, rows, model = fixtures(mid="1")
    result = build_retrospective(session, rows, model, CALENDAR, CUTOFF)
    assert result["exclusion_counts"] == {"known_training_outcome": 2}
    assert result["items"][0]["training_membership"] == "EXCLUDED_KNOWN_OUTCOME"
    assert all(item["probability_radiant"] is None for item in result["items"])


@pytest.mark.parametrize("mode", [None, "", "SYNTHETIC_DEMO"])
def test_legacy_absent_observation_mode_requires_envelope_and_receipt_not_falsey_values(mode):
    session, rows, model = fixtures()
    del rows[0]["payload"]["observation"]["source_mode"]
    rows[0]["payload_hash"] = canonical_hash(rows[0]["payload"])
    rows[1]["payload"]["observation"]["source_mode"] = mode
    rows[1]["payload_hash"] = canonical_hash(rows[1]["payload"])
    result = build_retrospective(session, rows, model, CALENDAR, CUTOFF)
    assert result["available_count"] == 1
    assert result["items"][0]["provenance_mode"] == "ENVELOPE_AND_RECEIPT"
    assert result["items"][1]["reason"] == "archived_provenance_mismatch"


@pytest.mark.parametrize(
    "change",
    [
        lambda r: r.update(payload_hash="f" * 64),
        lambda r: r.update(receipt_mode="SYNTHETIC_DEMO"),
        lambda r: r.update(receipt_id=None),
        lambda r: r["payload"].update(model_release_id="different-pin"),
        lambda r: r["payload"]["observation"].update(semantic_hash="f" * 64),
        lambda r: r.update(payload=[]),
        lambda r: r["payload"].update(observation=[]),
        lambda r: r["payload"]["observation"].update(data=[]),
    ],
)
def test_corrupt_or_unverifiable_archived_rows_are_gaps_not_probabilities(change):
    session, rows, model = fixtures()
    change(rows[0])
    result = build_retrospective(session, rows, model, CALENDAR, CUTOFF)
    assert result["available_count"] == result["unavailable_count"] == 1
    assert result["items"][0]["prediction_status"] == "UNAVAILABLE"
    assert result["items"][0]["probability_radiant"] is None
    assert result["items"][1]["prediction_status"] == "AVAILABLE"


@pytest.mark.parametrize("mode,closed", [("SYNTHETIC_DEMO", True), ("LIVE_POLL", False)])
def test_only_closed_real_sessions_can_use_the_archive_route(mode, closed):
    session, rows, model = fixtures()
    session.update(source_mode=mode, forecast_closed_at=BEFORE if closed else None)
    result = build_retrospective(session, rows, model, CALENDAR, CUTOFF)
    assert result["reason"] == "completed_real_session_required"
    assert result["items"] == []


def test_bounded_series_reports_exact_total_and_selects_latest_window():
    session, rows, model = fixtures()
    expanded = []
    for seq in range(1, 1003):
        row = copy.deepcopy(rows[0])
        row["session_seq"] = row["payload"]["session_seq"] = seq
        row["payload_hash"] = canonical_hash(row["payload"])
        expanded.append(row)
    result = build_retrospective(
        session, expanded, model, CALENDAR, CUTOFF, total_observations=1500
    )
    assert result["total_observations"] == 1500
    assert result["truncated"] is True
    assert result["omitted_earlier_observations"] == 500
    assert len(result["items"]) == 1000
    assert result["items"][0]["session_seq"] == 3
    assert result["latest_available"]["session_seq"] == 1002


def test_api_is_read_only_no_store_and_proxy_does_not_accept_scope_overrides(monkeypatch):
    session, rows, model = fixtures()
    response = build_retrospective(session, rows, model, CALENDAR, CUTOFF)
    monkeypatch.setattr(
        "dotapulse.retrospective.session_retrospective",
        lambda storage, sid: response if sid == SID else None,
    )
    with TestClient(create_app(object())) as client:
        endpoint = f"/v1/analysis-sessions/{SID}/retrospective"
        assert client.get(endpoint).json()["current_forecast"] is False
        assert client.get(endpoint).headers["cache-control"] == "no-store"
        assert client.post(endpoint).status_code == 405
        assert client.get("/v1/analysis-sessions/missing/retrospective").status_code == 404
    calls = []

    def handler(request):
        calls.append(request)
        return httpx.Response(200, json=response)

    app = create_webapp(Settings(api_url="http://api:8000"), transport=httpx.MockTransport(handler))
    with TestClient(app) as client:
        endpoint = f"/api/v1/analysis-sessions/{SID}/retrospective"
        assert client.get(endpoint).status_code == 200
        assert calls[-1].url.path == endpoint.removeprefix("/api")
        assert client.get(endpoint + "?include_training=true").status_code == 422
        assert client.get(endpoint.replace(SID, "bad-id")).status_code == 422
        assert len(calls) == 1


@pytest.mark.parametrize("lobby,ood", [(7, False), (1, True)])
def test_verified_archived_probability_preserves_transfer_domain_metadata(lobby, ood):
    from dotapulse.live_state_transfer import prepare

    session, rows, model = fixtures()
    model = ModelBundle.from_dict(prepare(model.to_dict()))
    for row in rows:
        obs = row["payload"]["observation"]
        obs["data"]["lobby_type"] = lobby
        obs["semantic_hash"] = canonical_hash(
            {"game_time_s": obs["game_time_s"], "data": obs["data"]}
        )
        row["payload_hash"] = canonical_hash(row["payload"])
    result = build_retrospective(session, rows, model, CALENDAR, CUTOFF)
    assert result["available_count"] == 2
    for item in result["items"]:
        assert item["out_of_training_cohort"] is ood
        assert item["training_cohort"] == {"game_mode": 22, "lobby_type": 7}
        assert item["supported_serving_domain"] == model.payload["supported_serving_domain"]
    assert result["latest_available"] == result["items"][-1]


@pytest.mark.parametrize("provider,adapter", [
    ("steam", "steam_realtime_v1"), ("valve_league", "valve_league_realtime_v1"),
    ("valve_ranked", "valve_ranked_realtime_v1"),
])
def test_mixed_source_archive_preserves_per_item_adapter_and_rejects_mismatches(provider, adapter):
    session, rows, model = fixtures(providers=(None, provider))
    second = rows[1]
    obs = second["payload"]["observation"]
    result = build_retrospective(session, rows, model, CALENDAR, CUTOFF)
    assert [(r["source_provider"], r["source_adapter"]) for r in result["items"]] == [
        ("opendota", "opendota_live_v1"),
        (provider, adapter),
    ]
    obs["source_adapter"] = "opendota_live_v1"
    second["payload_hash"] = canonical_hash(second["payload"])
    result = build_retrospective(session, rows, model, CALENDAR, CUTOFF)
    assert result["items"][1]["reason"] == "archived_provenance_mismatch"
