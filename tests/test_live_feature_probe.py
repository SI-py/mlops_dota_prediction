"""Bounded acquisition preserves raw bytes and cannot turn retries into new work."""

import hashlib
import json
from copy import deepcopy

import pytest

from dotapulse.audit import atomic_json
from dotapulse.contracts import canonical_hash
from dotapulse.live_feature_probe import collect, read_receipt


def plan(ids=("123", "456")):
    value = {
        "requests": [{"match_id": mid, "group": "test"} for mid in ids],
        "max_total_attempts": 48,
        "max_attempts_per_id": 2,
        "interval_seconds": 6,
    }
    value["checksum"] = canonical_hash(value)
    return value


def test_get_only_completed_resume_verifies_raw_and_does_not_fetch_again(tmp_path):
    calls = []

    def fetch(storage, endpoint):
        assert storage is None
        calls.append(endpoint)
        return json.dumps({"match_id": int(endpoint.rsplit("/", 1)[1]), "version": None})

    first = collect(tmp_path, plan(), None, fetch, lambda _: None)
    assert first["successful_details"] == 2
    assert calls == ["/matches/123", "/matches/456"]
    manifest = json.loads((tmp_path / "detail_manifest.json").read_text())
    assert all(e["method"] == "GET" and e["rate_cost"] == 1 for e in manifest)
    assert read_receipt(tmp_path, manifest[0])["version"] is None
    assert collect(tmp_path, plan(), None, fetch, lambda _: None) == first
    assert len(calls) == 2


def test_malformed_return_preserves_raw_before_parsing_and_stops_at_two_attempts(tmp_path):
    calls = []

    def broken(_storage, endpoint):
        calls.append(endpoint)
        return "{broken json"

    summary = collect(tmp_path, plan(("123",)), None, broken, lambda _: None)
    manifest = json.loads((tmp_path / "detail_manifest.json").read_text())
    assert summary["attempts"] == 2 and summary["successful_details"] == 0
    for entry in manifest:
        content = (tmp_path / entry["raw_file"]).read_bytes()
        assert content == b"{broken json"
        assert hashlib.sha256(content).hexdigest() == entry["sha256"]
    collect(tmp_path, plan(("123",)), None, broken, lambda _: None)
    assert len(calls) == 2


def test_shared_budget_stop_preserves_attempt_without_fabricated_receipt(tmp_path):
    def blocked(_storage, _endpoint):
        raise RuntimeError("SOURCE_BUDGET_EXHAUSTED")

    summary = collect(tmp_path, plan(), None, blocked, lambda _: None)
    entry = json.loads((tmp_path / "detail_manifest.json").read_text())[0]
    assert summary["stopped_for_budget"] and summary["attempts"] == 1
    assert not entry["success"] and "raw_file" not in entry


def test_wrong_returned_match_id_is_not_a_success(tmp_path):
    result = collect(
        tmp_path,
        plan(("123",)),
        None,
        lambda *_: '{"match_id":456,"version":22}',
        lambda _: None,
    )
    assert result["attempts"] == 2 and result["successful_details"] == 0
    entries = json.loads((tmp_path / "detail_manifest.json").read_text())
    assert all("identity mismatch" in e["error"] and e["sha256"] for e in entries)


def test_precommitted_incomplete_attempts_count_toward_resume_limit(tmp_path):
    atomic_json(
        tmp_path / "detail_manifest.json",
        [
            {"match_id": "123", "success": False, "attempt": i, "error": "attempt_incomplete"}
            for i in (1, 2)
        ],
    )

    def forbidden(*args):
        raise AssertionError("must not refetch exhausted ID after crash")

    result = collect(tmp_path, plan(("123",)), None, forbidden)
    assert result["attempts"] == 2 and result["successful_details"] == 0


@pytest.mark.parametrize("mid", ["123?force_parse=1", "../request/123", "0", "-1", True])
def test_invalid_match_identity_rejected_before_fetch(tmp_path, mid):
    def forbidden(*args):
        raise AssertionError("must not perform network IO")

    with pytest.raises(ValueError, match="bounded GET-only"):
        collect(tmp_path, plan((mid,)), None, forbidden)


def test_different_plan_or_digest_and_tampered_receipt_fail_closed(tmp_path):
    original = plan(("123",))
    atomic_json(tmp_path / "probe_plan.json", original)
    changed = deepcopy(original)
    changed["requests"][0]["match_id"] = "456"
    with pytest.raises(ValueError, match="checksum"):
        collect(tmp_path, changed, None)
    changed["checksum"] = canonical_hash({k: v for k, v in changed.items() if k != "checksum"})
    with pytest.raises(ValueError, match="plan changed"):
        collect(tmp_path, changed, None)
    entry = {"raw_file": "raw.json", "sha256": hashlib.sha256(b"original").hexdigest()}
    (tmp_path / "raw.json").write_text("changed")
    with pytest.raises(ValueError, match="checksum"):
        read_receipt(tmp_path, entry)
    with pytest.raises(ValueError, match="escapes"):
        read_receipt(tmp_path, {**entry, "raw_file": "../other.json"})
