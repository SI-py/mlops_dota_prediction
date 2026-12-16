import hashlib
import json
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from threading import Event

import httpx
import pytest

from dotapulse import explorer_collection
from dotapulse.batch import (
    COMPLETED_SOURCES,
    adapt_completed_card,
    completed_cards,
    normalize_completed,
)
from dotapulse.explorer_collection import (
    audit_response,
    collect,
    collect_completed_day,
    make_plan,
    sampling_sql,
)

SOURCE = COMPLETED_SOURCES["explorer"]


def card(**changes):
    return {
        "match_id": 900009,
        "start_time": 1795046400,
        "duration": 2000,
        "radiant_win": True,
        "game_mode": 22,
        "lobby_type": 7,
        "avg_rank_tier": 51,
        "radiant_team": [1, 2, 3, 4, 5],
        "dire_team": [6, 7, 8, 9, 10],
        **changes,
    }


def response(cards):
    return json.dumps({"rows": cards, "err": None, "fields": [{"name": "match_id"}]})


def test_explorer_bigints_preserve_exact_ids_and_public_contract():
    raw = card(match_id="9007199254740993", start_time="1795046400", duration="2000")
    decoded = completed_cards(response([raw]), SOURCE)
    converted = adapt_completed_card(decoded[0], SOURCE)
    assert normalize_completed(converted)["match_id"] == "9007199254740993"
    assert decoded[0] == raw
    with pytest.raises(ValueError, match="invalid_match_id"):
        normalize_completed(adapt_completed_card(raw, COMPLETED_SOURCES["publicMatches"]))
    for value in ("1e10", "+123", "001", "12.0", "１２"):
        with pytest.raises(ValueError, match="invalid_explorer_match_id"):
            adapt_completed_card(card(match_id=value), SOURCE)


@pytest.mark.parametrize("value", [{"err": "timeout", "rows": []}, {"rows": {}}, []])
def test_explorer_error_or_nonlist_cannot_be_imported(value):
    with pytest.raises(ValueError):
        completed_cards(json.dumps(value), SOURCE)


def test_plan_is_fixed_bounded_and_selection_does_not_use_outcome():
    plan = make_plan("2026-11-19", "2026-12-09")
    assert len(plan["days"]) == 20
    assert plan == make_plan("2026-11-19", "2026-12-09")
    sql = sampling_sql(plan, plan["days"][0])
    assert "mod(match_id,100)=9" in sql
    assert "PARTITION BY floor(start_time/3600)" in sql
    assert "quota_row<=80" in sql and "LIMIT 1921" in sql
    assert "radiant_win" not in sql.split("FROM public_matches WHERE", 1)[1].split(") SELECT", 1)[0]
    with pytest.raises(ValueError):
        make_plan("2026-11-19", "2026-12-21")
    with pytest.raises(ValueError):
        make_plan("2026-11-19", "2026-11-20", seed="1; DROP TABLE matches")


def test_response_checks_day_modulo_quota_and_logs_each_rejection():
    plan = make_plan("2026-11-19", "2026-11-20", hourly_quota=1)
    cards = [
        card(),
        card(),
        card(match_id=900109),
        card(match_id=900010),
        card(start_time=1795046400 - 1),
        card(radiant_team=[1]),
    ]
    result = audit_response(
        response(cards), plan, plan["days"][0], datetime(2026, 12, 9, tzinfo=UTC)
    )
    assert result["accepted_rows"] == 1
    assert result["by_hour_utc"] == {"0": 1}
    assert {r["reason"] for r in result["rejections"]} == {
        "duplicate_match_id",
        "hour_quota_exceeded",
        "outside_requested_modulo",
        "outside_requested_day",
        "invalid_roster",
    }


def test_collection_saves_raw_before_parse_and_bounds_retries(tmp_path):
    plan = make_plan("2026-11-19", "2026-11-20")
    calls = []
    raw = response([card()])

    def fetch(_storage, path):
        calls.append(path)
        manifest = json.loads((tmp_path / "manifest.json").read_text())
        assert manifest[-1]["state"] == "started"
        return "{broken" if len(calls) == 1 else raw

    result = collect(tmp_path, plan, 3, storage=object(), fetch_fn=fetch, sleep_fn=lambda _: None)
    assert len(calls) == 2 and result["successful_days"] == 1
    manifest = json.loads((tmp_path / "manifest.json").read_text())
    assert manifest[0]["error"]
    for entry in manifest:
        content = (tmp_path / entry["raw_file"]).read_bytes()
        assert hashlib.sha256(content).hexdigest() == entry["sha256"]
        assert entry["source"] == SOURCE
    assert json.loads((tmp_path / manifest[1]["rejection_file"]).read_text()) == []
    # Completed days do not produce another request on resume.
    collect(tmp_path, plan, 3, storage=object(), fetch_fn=fetch, sleep_fn=lambda _: None)
    assert len(calls) == 2
    changed = make_plan("2026-11-19", "2026-11-20", seed=1)
    with pytest.raises(ValueError, match="resume plan changed"):
        collect(tmp_path, changed, 3, storage=object(), fetch_fn=fetch, sleep_fn=lambda _: None)


def test_budget_denial_stops_without_an_unbounded_retry_loop(tmp_path):
    plan = make_plan("2026-11-19", "2026-11-21")

    def blocked(*_):
        raise RuntimeError("SOURCE_BUDGET_EXHAUSTED")

    result = collect(tmp_path, plan, 6, storage=object(), fetch_fn=blocked, sleep_fn=lambda _: None)
    assert result["attempts"] == 1
    assert result["stop_reason"] == "shared_budget_or_source_block"


def test_failed_sampling_audit_never_marks_receipt_importable(tmp_path):
    plan = make_plan("2026-11-19", "2026-11-20")
    raw = response([card(), card(match_id=900010)])
    summary = collect(
        tmp_path, plan, 1, storage=object(), fetch_fn=lambda *_: raw, sleep_fn=lambda _: None
    )
    manifest = json.loads((tmp_path / "manifest.json").read_text())
    assert summary["successful_days"] == 0
    assert manifest[0]["success"] is False
    assert manifest[0]["rejected_rows"] == 1
    assert (
        json.loads((tmp_path / manifest[0]["rejection_file"]).read_text())[0]["reason"]
        == "outside_requested_modulo"
    )


def test_completed_day_entrypoint_freezes_one_day_and_rejects_unfinished_day(tmp_path):
    calls = []

    def fetch(*_):
        calls.append(True)
        return response([card()])

    options = {
        "storage": object(),
        "fetch_fn": fetch,
        "sleep_fn": lambda _: None,
        "now": datetime(2026, 11, 20, 6, tzinfo=UTC),
    }
    result = collect_completed_day(tmp_path, "2026-11-19", **options)
    assert result["successful_days"] == 1
    assert len(json.loads((tmp_path / "plan.json").read_text())["days"]) == 1
    assert collect_completed_day(tmp_path, "2026-11-19", **options) == result
    assert len(calls) == 1
    with pytest.raises(ValueError, match="completed UTC day"):
        collect_completed_day(tmp_path / "unfinished", "2026-11-20", **options)
    assert not (tmp_path / "unfinished").exists()


def test_daily_retry_recovers_exhausted_legacy_manifest_and_reuses_success(tmp_path):
    day = "2026-11-19"
    plan = make_plan(day, "2026-11-20")
    (tmp_path / "plan.json").write_text(json.dumps(plan))
    legacy = [
        {
            "attempt": n,
            "day": day,
            "state": "failed",
            "error": "ConnectError: [Errno -3] Temporary failure in name resolution",
            "request_started_at": "2026-11-20T12:15:00+00:00",
        }
        for n in range(1, 4)
    ]
    (tmp_path / "manifest.json").write_text(json.dumps(legacy))
    calls = []

    def fetch(*_):
        calls.append(True)
        if len(calls) <= 3:
            raise httpx.ReadTimeout("upstream timeout")
        return response([card()])

    options = {"storage": object(), "fetch_fn": fetch, "sleep_fn": lambda _: None}
    first = collect_completed_day(tmp_path, day, **options)
    assert first["attempts"] == 6 and first["successful_days"] == 0
    recovered = collect_completed_day(tmp_path, day, **options)
    assert recovered["attempts"] == 7 and recovered["accepted_rows"] == 1
    assert collect_completed_day(tmp_path, day, **options) == recovered
    manifest = json.loads((tmp_path / "manifest.json").read_text())
    assert manifest[:3] == legacy
    assert [entry["attempt"] for entry in manifest] == list(range(1, 8))
    assert len(calls) == 4


def test_daily_partial_rejection_stays_unimportable_on_retry(tmp_path):
    def fetch(*_):
        return response([card(), card(match_id=900010)])

    options = {"storage": object(), "fetch_fn": fetch, "sleep_fn": lambda _: None}
    first = collect_completed_day(tmp_path, "2026-11-19", **options)
    assert first["stop_reason"] == "permanent_source_failure"
    assert first["attempts"] == 1 and first["accepted_rows"] == 0
    assert collect_completed_day(tmp_path, "2026-11-19", **options) == first
    (entry,) = json.loads((tmp_path / "manifest.json").read_text())
    assert entry["accepted_rows"] == entry["rejected_rows"] == 1
    assert entry["success"] is False


def test_daily_retry_still_checks_shared_budget_before_http(tmp_path):
    class BlockedStorage:
        def reserve_request(self, cost):
            assert cost == 10
            return False

    options = {"storage": BlockedStorage(), "sleep_fn": lambda _: None}
    for total in (1, 2):
        result = collect_completed_day(tmp_path, "2026-11-19", **options)
        assert result["stop_reason"] == "shared_budget_or_source_block"
        assert result["attempts"] == total


@pytest.mark.parametrize("error", ["timeout", {"code": "57014"}, {"message": "statement timeout"}])
def test_daily_retry_after_http_200_query_timeout(tmp_path, error):
    results = iter([json.dumps({"rows": [], "err": error}), response([card()])])
    options = {
        "storage": object(),
        "fetch_fn": lambda *_: next(results),
        "sleep_fn": lambda _: None,
    }
    first = collect_completed_day(tmp_path, "2026-11-19", max_requests=1, **options)
    assert first["successful_days"] == 0
    recovered = collect_completed_day(tmp_path, "2026-11-19", **options)
    assert recovered["attempts"] == 2 and recovered["accepted_rows"] == 1
    failed, success = json.loads((tmp_path / "manifest.json").read_text())
    assert failed["retryable"] and failed["status"] == 200 and not failed.get("success")
    assert success["success"]


@pytest.mark.parametrize(
    "error", ['column "timeout" does not exist', {"code": "42601", "message": "timeout"}, {}]
)
def test_daily_unknown_and_sql_errors_remain_terminal(tmp_path, error):
    results = iter([json.dumps({"err": error, "rows": []})])
    options = {
        "storage": object(),
        "fetch_fn": lambda *_: next(results),
        "sleep_fn": lambda _: None,
    }
    first = collect_completed_day(tmp_path, "2026-11-19", **options)
    assert first["stop_reason"] == "permanent_source_failure" and first["successful_days"] == 0
    assert collect_completed_day(tmp_path, "2026-11-19", **options) == first


@pytest.mark.parametrize("damaged", [False, True])
def test_legacy_http_200_timeout_requires_verified_raw_receipt(tmp_path, damaged):
    options = {"storage": object(), "sleep_fn": lambda _: None}
    raw = json.dumps({"rows": [], "err": {"code": "57014"}})
    collect_completed_day(
        tmp_path, "2026-11-19", max_requests=1, fetch_fn=lambda *_: raw, **options
    )
    manifest_path = tmp_path / "manifest.json"
    [entry] = json.loads(manifest_path.read_text())
    entry.update(error="ValueError: invalid_explorer_response", retryable=False)
    manifest_path.write_text(json.dumps([entry]))
    if damaged:
        (tmp_path / entry["raw_file"]).write_text(raw + " ")
    summary = collect_completed_day(
        tmp_path, "2026-11-19", fetch_fn=lambda *_: response([card()]), **options
    )
    assert summary["successful_days"] == (0 if damaged else 1)
    assert summary["attempts"] == (1 if damaged else 2)


def test_cli_and_daily_collector_serialize_same_directory(tmp_path, monkeypatch):
    first_fetch, second_lock, release = Event(), Event(), Event()
    real_flock = explorer_collection.fcntl.flock
    locks, calls = [], []

    def flock(handle, operation):
        locks.append(True)
        if len(locks) == 2:
            second_lock.set()
        return real_flock(handle, operation)

    def fetch(*_):
        calls.append(True)
        first_fetch.set()
        assert release.wait(5)
        return response([card()])

    monkeypatch.setattr(explorer_collection.fcntl, "flock", flock)
    options = {"storage": object(), "fetch_fn": fetch, "sleep_fn": lambda _: None}
    plan = make_plan("2026-11-19", "2026-11-20")
    with ThreadPoolExecutor(max_workers=2) as pool:
        cli = pool.submit(collect, tmp_path, plan, 3, **options)
        try:
            assert first_fetch.wait(5)
            daily = pool.submit(collect_completed_day, tmp_path, "2026-11-19", **options)
            assert second_lock.wait(5)
        finally:
            release.set()
        assert cli.result() == daily.result()
    assert len(calls) == 1
    [entry] = json.loads((tmp_path / "manifest.json").read_text())
    assert entry["success"] and entry["attempt"] == 1
