import copy
import hashlib
import json
from datetime import UTC, datetime, timedelta

import pytest

from dotapulse.contracts import canonical_hash, live_eligibility, normalize_live
from dotapulse.features import build_meta_snapshot
from dotapulse.live_mart import build_live_mart

BASE = datetime(2026, 12, 1, tzinfo=UTC)


def at(seconds):
    return (BASE + timedelta(seconds=seconds)).isoformat()


def fixture(
    clock=60,
    source=60,
    session_id="session",
    score=2,
    *,
    provider=None,
    lobby_type=7,
    league_id=None,
):
    raw = {
        "match_id": 123,
        "lobby_id": 456,
        "last_update_time": at(source),
        "game_time": clock,
        "game_mode": 22,
        "lobby_type": lobby_type,
        "radiant_score": score,
        "dire_score": 1,
        "players": [{"hero_id": i + 1, "team": i // 5, "team_slot": i % 5 + 1} for i in range(10)],
    }
    received = at(source + 5)
    if league_id is not None:
        raw["league_id"] = league_id
    obs = normalize_live(raw, datetime.fromisoformat(received), source_provider=provider)
    if lobby_type == 1:
        obs["eligibility_reason"] = live_eligibility(obs, cohort_supported=True)
    obs.update(source_mode="LIVE_POLL", patch_id=None, binding_created_at=at(0))
    event = {
        "schema_version": 1,
        "analysis_session_id": session_id,
        "session_seq": 1,
        "source_mode": "LIVE_POLL",
        "model_release_id": "prior",
        "meta_snapshot_id": None,
        "raw_receipt_id": "receipt",
        "observation": obs,
        "input_event_id": canonical_hash([session_id, obs["source_observation_id"]]),
    }
    body = json.dumps([raw])
    row = {
        "payload": event,
        "payload_hash": canonical_hash(event),
        "admitted_at": at(source + 6),
        "receipt": {
            "id": "receipt",
            "source_mode": "LIVE_POLL",
            "raw_body": body,
            "raw_sha": hashlib.sha256(body.encode()).hexdigest(),
            "received_at": received,
            **({"source_provider": provider} if provider else {}),
        },
        "session": {
            "analysis_session_id": session_id,
            "source_mode": "LIVE_POLL",
            "source_match_id": "123",
            "source_lobby_id": "456",
            "model_release_id": "prior",
            "meta_snapshot_id": None,
            "patch_id": None,
            "binding_created_at": at(0),
            "binding_policy": "prior",
        },
    }
    return {
        "as_of": at(4000),
        "observations": [row],
        "outcomes": [
            {
                "source_match_id": "123",
                "radiant_win": True,
                "source_hash": "outcome",
                "available_at": at(3600),
                "first_available_at": at(3500),
            }
        ],
        "evidence": [
            {
                "source_match_id": "123",
                "evidence_id": "e1",
                "radiant_win": True,
                "source_hash": "detail",
                "duration": 3000,
                "start_time": at(0),
                "game_mode": 22,
                "lobby_type": lobby_type,
                "roster": raw["players"],
                "available_at": at(3600),
                "observed_at": at(3590),
            }
        ],
        "meta_snapshots": [],
        "reserved_window": {"start": at(-100), "end": at(100)},
    }


def rehash(data):
    row = data["observations"][0]
    row["payload_hash"] = canonical_hash(row["payload"])


def historical(data):
    row = data["observations"][0]
    event, obs = row["payload"], row["payload"]["observation"]
    decision = {
        key: event[key]
        for key in (
            "analysis_session_id",
            "session_seq",
            "source_mode",
            "model_release_id",
            "meta_snapshot_id",
        )
    }
    decision.update({key: obs[key] for key in ("game_time_s", "source_updated_at", "received_at")})
    decision.update(
        prediction_revision_id=canonical_hash([event["input_event_id"], "prior"]),
        inferred_at=at(70),
        prediction_status="AVAILABLE",
        observed_state={
            k: obs["data"].get(k) for k in ("radiant_score", "dire_score", "radiant_lead_raw")
        },
    )
    row["admitted_at"] = None
    row["trace"] = {
        "outbox_created_at": at(66),
        "decision": decision,
        "inbox": {"disposition": "AVAILABLE", "payload_hash": row["payload_hash"]},
    }
    return data


def test_minimal_and_no_leakage():
    result = build_live_mart(fixture())
    row = result["rows"][0]
    assert row["features"] == {
        "radiant_heroes": [1, 2, 3, 4, 5],
        "dire_heroes": [6, 7, 8, 9, 10],
        "game_time_s": 60,
        "radiant_score": 2,
        "dire_score": 1,
        "score_diff": 1,
        "score_total": 3,
        "patch_id": None,
        "meta_snapshot_id": None,
    }
    assert row["sample_weight"] == 1
    assert row["reserved_stage3_window"] == "reserved"
    assert not result["report"]["training_ready"]
    assert "raw_body" not in json.dumps(result)


def test_empty_is_not_ready():
    result = build_live_mart({"as_of": at(0)})
    assert result["rows"] == []
    assert result["report"]["status"] == "accumulation_only"
    assert result["report"]["earliest_coverage"]["min_first_clock_s"] is None


@pytest.mark.parametrize(
    "mutation,reason",
    [
        (lambda x: x["observations"][0].update(payload_hash="wrong"), "payload_hash_mismatch"),
        (lambda x: x["observations"][0]["receipt"].update(raw_sha="wrong"), "raw_hash_mismatch"),
        (lambda x: x["observations"][0]["session"].update(source_mode="DEMO"), "not_live_poll"),
        (
            lambda x: x["observations"][0]["session"].update(model_release_id="other"),
            "session_binding_mismatch",
        ),
        (lambda x: x["observations"][0].update(admitted_at=at(3500)), "admission_after_outcome"),
        (lambda x: x["evidence"][0].update(duration=60), "terminal_clock"),
        (lambda x: x["evidence"][0].update(duration=True), "invalid_duration"),
        (lambda x: x["evidence"][0].update(radiant_win=False), "evidence_winner_mismatch"),
        (lambda x: x["evidence"][0]["roster"][0].update(hero_id=99), "evidence_roster_mismatch"),
        (lambda x: x.update(as_of=at(3000)), "missing_outcome"),
        (
            lambda x: x["observations"][0].update(admitted_at=None),
            "unverified_historical_admission",
        ),
    ],
)
def test_rejections(mutation, reason):
    data = fixture()
    mutation(data)
    result = build_live_mart(data)
    assert not result["rows"]
    assert result["report"]["rejection_reasons"] == {reason: 1}


def test_payload_cannot_forge_raw_scores():
    data = fixture()
    data["observations"][0]["payload"]["observation"]["data"]["radiant_score"] = 999
    rehash(data)
    assert build_live_mart(data)["report"]["rejection_reasons"] == {"raw_normalization_mismatch": 1}


def test_historical_upper_bound_is_not_admitted_at():
    result = build_live_mart(historical(fixture()))
    provenance = result["rows"][0]["provenance"]
    assert provenance["admitted_at"] is None
    assert provenance["admission_upper_bound"] == at(70)


@pytest.mark.parametrize(
    "key,value",
    [
        ("prediction_revision_id", "forged"),
        ("session_seq", 2),
        ("meta_snapshot_id", "other"),
        ("received_at", at(10)),
    ],
)
def test_historical_decision_must_match(key, value):
    data = historical(fixture())
    data["observations"][0]["trace"]["decision"][key] = value
    assert not build_live_mart(data)["rows"]


def test_cross_session_dedup_weights_gaps_and_determinism():
    data = fixture()
    data["observations"] += fixture(session_id="second")["observations"]
    data["observations"] += fixture(clock=700, source=700)["observations"]
    result = build_live_mart(data)
    assert len(result["rows"]) == 2
    assert sum(r["sample_weight"] for r in result["rows"]) == 1
    assert result["report"]["gaps"]["max_game_clock_gap_s"] == 640
    assert result["report"]["rejection_reasons"] == {"duplicate_source_observation": 1}
    data["observations"].reverse()
    assert build_live_mart(data) == result


def test_same_clock_conflict_rejects_both():
    data = fixture()
    data["observations"] += fixture(source=70, score=3)["observations"]
    result = build_live_mart(data)
    assert not result["rows"]
    assert result["report"]["rejection_reasons"] == {"same_clock_conflict": 2}


def test_clock_regression():
    data = fixture(clock=500)
    data["observations"] += fixture(clock=400, source=70)["observations"]
    result = build_live_mart(data)
    assert len(result["rows"]) == 1
    assert result["report"]["rejection_reasons"] == {"clock_regression": 1}


def test_earliest_outcome_not_latest_correction_controls_admission():
    data = fixture()
    data["outcomes"][0]["first_available_at"] = at(64)
    assert build_live_mart(data)["report"]["rejection_reasons"] == {"receipt_after_outcome": 1}


def test_latest_evidence_by_availability_not_observed():
    data = fixture()
    e = copy.deepcopy(data["evidence"][0])
    e.update(evidence_id="e2", available_at=at(3700), observed_at=at(3580), duration=30)
    data["evidence"].append(e)
    assert build_live_mart(data)["report"]["rejection_reasons"] == {"terminal_clock": 1}


def pin_meta(data, **options):
    meta = build_meta_snapshot([], BASE.timestamp() - 100, None, published_at=at(-50), **options)
    data["meta_snapshots"] = [meta]
    row = data["observations"][0]
    row["payload"]["meta_snapshot_id"] = row["session"]["meta_snapshot_id"] = meta["snapshot_id"]
    row["payload"]["observation"]["quality"]["calendar_hash"] = meta["calendar_hash"]
    rehash(data)
    return data


def test_exact_actual_meta_pin():
    data = pin_meta(fixture())
    row = build_live_mart(data)["rows"][0]
    assert row["features"]["meta_snapshot_id"] == data["meta_snapshots"][0]["snapshot_id"]
    assert row["provenance"]["meta_availability"] == "actual_pinned"


def test_reconstructed_meta_is_rejected():
    result = build_live_mart(pin_meta(fixture(), availability_mode="reconstructed"))
    assert result["report"]["rejection_reasons"] == {"reconstructed_meta": 1}


def test_missing_meta_is_not_replaced():
    data = pin_meta(fixture())
    data["meta_snapshots"] = []
    assert build_live_mart(data)["report"]["rejection_reasons"] == {"missing_pinned_meta": 1}


def test_unknown_start_is_conservatively_unknown():
    data = fixture()
    data["evidence"][0]["start_time"] = None
    assert build_live_mart(data)["rows"][0]["reserved_stage3_window"] == "unknown"


def test_future_final_fields_and_pii_never_change_features():
    data = fixture()
    original = build_live_mart(data)["rows"][0]["features"]
    data["evidence"][0].update(duration=9999, kills=123, account_id="PERSONAL")
    assert build_live_mart(data)["rows"][0]["features"] == original
    assert "PERSONAL" not in json.dumps(build_live_mart(data))


def test_fresh_receipt_but_late_admission_rejected():
    data = fixture()
    data["observations"][0]["admitted_at"] = at(241)
    assert build_live_mart(data)["report"]["rejection_reasons"] == {"stale_at_admission": 1}


def test_historical_late_upper_bound_conservatively_rejected():
    data = historical(fixture())
    data["observations"][0]["trace"]["decision"]["inferred_at"] = at(241)
    assert build_live_mart(data)["report"]["rejection_reasons"] == {"stale_at_admission": 1}


def test_future_evidence_not_selected():
    data = fixture()
    e = copy.deepcopy(data["evidence"][0])
    e.update(evidence_id="future", available_at=at(5000), duration=30)
    data["evidence"].append(e)
    assert len(build_live_mart(data)["rows"]) == 1


def test_zero_score_valid_and_boolean_score_invalid():
    assert len(build_live_mart(fixture(score=0))["rows"]) == 1
    data = fixture()
    data["observations"][0]["payload"]["observation"]["data"]["radiant_score"] = True
    rehash(data)
    assert not build_live_mart(data)["rows"]


def test_historical_unavailable_decision_rejected():
    data = historical(fixture())
    data["observations"][0]["trace"]["decision"]["prediction_status"] = "UNAVAILABLE"
    assert build_live_mart(data)["report"]["rejection_reasons"] == {
        "unverified_historical_admission": 1
    }


def test_new_admission_rejected_consumer_not_included():
    data = fixture()
    data["observations"][0]["trace"] = {"inbox": {"disposition": "REJECTED_INVALID"}}
    assert build_live_mart(data)["report"]["rejection_reasons"] == {
        "rejected_consumer_observation": 1
    }


def test_meta_checksum_tamper_fails_closed():
    data = pin_meta(fixture())
    data["meta_snapshots"][0]["aggregate"]["matches"] = 1
    assert not build_live_mart(data)["rows"]


def test_meta_publication_after_binding_rejected():
    data = pin_meta(fixture())
    meta = data["meta_snapshots"][0]
    meta["published_at"] = at(1)
    reseal_meta(data)
    assert build_live_mart(data)["report"]["rejection_reasons"] == {"meta_after_binding": 1}


def reseal_meta(data):
    meta = data["meta_snapshots"][0]
    meta["snapshot_id"] = canonical_hash(
        {k: v for k, v in meta.items() if k not in ("snapshot_id", "checksum")}
    )
    meta["checksum"] = canonical_hash({k: v for k, v in meta.items() if k != "checksum"})
    row = data["observations"][0]
    row["payload"]["meta_snapshot_id"] = row["session"]["meta_snapshot_id"] = meta["snapshot_id"]
    rehash(data)


def test_self_member_meta_rejected():
    data = pin_meta(fixture())
    meta = data["meta_snapshots"][0]
    meta["aggregate"] = {"matches": 1, "radiant_wins": 1}
    meta["member_match_id_hashes"] = [canonical_hash("123")]
    meta["heroes"] = {str(h): {"games": 1, "wins": int(h <= 5)} for h in range(1, 11)}
    reseal_meta(data)
    assert build_live_mart(data)["report"]["rejection_reasons"] == {"meta_self_member": 1}


def test_later_corrected_outcome_requires_evidence_agreement():
    data = fixture()
    correction = {
        **data["outcomes"][0],
        "radiant_win": False,
        "source_hash": "correction",
        "available_at": at(3900),
    }
    data["outcomes"].append(correction)
    assert build_live_mart(data)["report"]["rejection_reasons"] == {"evidence_winner_mismatch": 1}
    data["as_of"] = at(3800)
    assert build_live_mart(data)["rows"][0]["label"] == {"radiant_win": True}


def test_demo_classified_before_missing_labels():
    data = fixture()
    data["observations"][0]["payload"]["source_mode"] = "DEMO"
    data["observations"][0]["receipt"] = None
    data["outcomes"] = []
    assert build_live_mart(data)["report"]["rejection_reasons"] == {"not_live_poll": 1}


def test_malformed_receipt_fails_closed():
    data = fixture()
    data["observations"][0]["receipt"] = None
    assert build_live_mart(data)["report"]["rejection_reasons"] == {"malformed_input": 1}


def test_duplicate_state_different_source_observation_removed():
    data = fixture()
    data["observations"] += fixture(source=70)["observations"]
    result = build_live_mart(data)
    assert len(result["rows"]) == 1
    assert result["report"]["rejection_reasons"] == {"duplicate_state": 1}


def test_mixed_session_mart_rejects_relabelled_opendota_observation_and_wrong_adapter():
    data = fixture()
    legacy = data["observations"][0]
    explicit = fixture(source=75, clock=75)["observations"][0]
    obs = explicit["payload"]["observation"]
    obs.update(source_provider="opendota", source_adapter="opendota_live_v1")
    explicit["receipt"]["source_provider"] = "opendota"
    explicit["payload_hash"] = canonical_hash(explicit["payload"])
    steam = copy.deepcopy(explicit)
    steam["receipt"]["source_provider"] = "steam"
    steam["payload"]["observation"].update(
        source_provider="steam", source_adapter="steam_realtime_v1"
    )
    steam["payload_hash"] = canonical_hash(steam["payload"])
    wrong = copy.deepcopy(explicit)
    wrong["payload"]["observation"]["source_adapter"] = "steam_realtime_v1"
    wrong["payload_hash"] = canonical_hash(wrong["payload"])
    data["observations"] = [legacy, explicit, steam, wrong]
    result = build_live_mart(data)
    assert result["report"]["rejection_reasons"] == {
        "unsupported_source_adapter": 1,
        "raw_normalization_mismatch": 1,
    }
    assert [r["features"]["game_time_s"] for r in result["rows"]] == [60, 75]
    for row in result["rows"]:
        assert row["provenance"]["source_provider"] == "opendota"
        assert row["provenance"]["source_adapter"] == "opendota_live_v1"


@pytest.mark.parametrize(
    "provider,adapter,lobby_type,league_id,cohort",
    [
        ("steam", "steam_realtime_v1", 7, 0, "ranked"),
        ("valve_ranked", "valve_ranked_realtime_v1", 7, 0, "ranked"),
        ("valve_league", "valve_league_realtime_v1", 1, 4567, "league"),
    ],
)
def test_provider_specific_receipt_replay_and_cohort(
    provider, adapter, lobby_type, league_id, cohort
):
    data = fixture(provider=provider, lobby_type=lobby_type, league_id=league_id)
    result = build_live_mart(data)
    assert result["contract"]["adapter_versions"][provider] == adapter
    assert result["report"]["by_cohort"][cohort] == {"matches": 1, "observations": 1}
    assert result["report"]["by_provider"] == {provider: 1}
    (row,) = result["rows"]
    assert row["cohort"] == cohort
    assert row["provenance"]["source_provider"] == provider
    assert row["provenance"]["source_adapter"] == adapter
    assert row["provenance"]["lobby_type"] == lobby_type
    assert row["provenance"]["game_mode"] == 22
    assert row["provenance"]["match_start_time"] == at(0)
    assert row["provenance"]["duration_s"] == 3000
    assert set(row["features"]) == set(result["contract"]["features"])
    data["observations"][0]["receipt"]["source_provider"] = "opendota"
    assert build_live_mart(data)["report"]["rejection_reasons"] == {"unsupported_source_adapter": 1}


def test_ranked_and_league_cannot_cross_by_altering_lobby_or_league_id():
    league = fixture(provider="valve_league", lobby_type=1, league_id=100)
    league["evidence"][0]["lobby_type"] = 7
    assert build_live_mart(league)["report"]["rejection_reasons"] == {"evidence_cohort_mismatch": 1}
    for data in (
        fixture(provider="valve_league", lobby_type=7, league_id=100),
        fixture(provider="steam", lobby_type=7, league_id=100),
        fixture(provider="steam", lobby_type=1, league_id=0),
    ):
        assert build_live_mart(data)["report"]["rejection_reasons"] == {"unsupported_cohort": 1}
    ranked = fixture(provider="valve_ranked", league_id=0)
    ranked["observations"][0]["payload"]["observation"]["league_id"] = 100
    rehash(ranked)
    assert build_live_mart(ranked)["report"]["rejection_reasons"] == {
        "raw_normalization_mismatch": 1
    }


def test_cross_provider_dedup_and_match_weight():
    data = fixture(provider="steam", league_id=0)
    data["observations"] += fixture(source=65, provider="valve_ranked", league_id=0)["observations"]
    data["observations"] += fixture(source=75, clock=75, provider="valve_ranked", league_id=0)[
        "observations"
    ]
    result = build_live_mart(data)
    assert result["report"]["rejection_reasons"] == {"duplicate_state": 1}
    assert result["report"]["by_provider"] == {"steam": 1, "valve_ranked": 1}
    assert result["report"]["by_cohort"]["ranked"] == {"observations": 2, "matches": 1}
    assert [r["sample_weight"] for r in result["rows"]] == [0.5, 0.5]


def test_reimport_cannot_admit_an_observation_after_original_result_acquisition():
    data = fixture()
    old = {
        **data["evidence"][0],
        "observed_at": at(66),
        "available_at": at(3400),
        "evidence_id": "old",
    }
    data["evidence"].append(old)
    assert build_live_mart(data)["report"]["rejection_reasons"] == {"admission_after_outcome": 1}
