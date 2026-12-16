"""Receipt filtering avoids irrelevant work without relaxing exact provenance."""

import copy
import hashlib
import json
from unittest.mock import patch

import pytest
from test_contracts import NOW, raw_snapshot

from dotapulse.contracts import normalize_live
from dotapulse.on_demand import _input_hash, _proofs


class Receipts:
    def __init__(self, rows):
        self.rows = rows

    def execute(self, *_):
        return self

    def fetchall(self):
        return self.rows


def receipt(rows):
    body = json.dumps(rows)
    return {
        "id": "original-receipt",
        "received_at": NOW,
        "raw_body": body,
        "raw_sha": hashlib.sha256(body.encode()).hexdigest(),
    }


def test_receipt_prefilter_normalizes_only_requested_source_identity():
    target = raw_snapshot()
    snapshot = normalize_live(target, NOW)
    others = [
        {**target, "match_id": str(8000000000 + n), "lobby_id": str(1000 + n)} for n in range(99)
    ]
    source = receipt([*others, target])
    with patch("dotapulse.on_demand.normalize_live", wraps=normalize_live) as normalize:
        proofs = _proofs(Receipts([source]), [{"snapshot": snapshot}])
    assert normalize.call_count == 1
    assert proofs == {
        (_input_hash(snapshot), snapshot["received_at"]): {
            "receipt_id": "original-receipt",
            "source_provider": "opendota",
            "raw_sha256": source["raw_sha"],
            "received_at": snapshot["received_at"],
        }
    }


@pytest.mark.parametrize("bad", ["checksum", "float_id", "bad_roster_type", "different_state"])
def test_prefilter_still_requires_exact_normalization_and_hash(bad):
    target = raw_snapshot()
    snapshot = normalize_live(target, NOW)
    altered = copy.deepcopy(target)
    if bad == "float_id":
        altered["match_id"] = float(altered["match_id"])
    if bad == "bad_roster_type":
        altered["players"][0]["hero_id"] = "1"
    if bad == "different_state":
        altered["radiant_score"] += 1
    source = receipt([altered])
    if bad == "checksum":
        source["raw_sha"] = "f" * 64
    proofs = _proofs(Receipts([source]), [{"snapshot": snapshot}])
    assert (_input_hash(snapshot), snapshot["received_at"]) not in proofs


def test_prefilter_preserves_adapter_decimal_id_canonicalization():
    target = raw_snapshot()
    snapshot = normalize_live(target, NOW)
    target["match_id"] = "000" + str(target["match_id"])
    target["lobby_id"] = "000" + str(target["lobby_id"])
    proofs = _proofs(Receipts([receipt([target])]), [{"snapshot": snapshot}])
    assert (_input_hash(snapshot), snapshot["received_at"]) in proofs


def test_identical_steam_and_opendota_rows_require_their_own_receipt():
    raw = raw_snapshot()
    steam = normalize_live(raw, NOW, source_provider="steam")
    od = normalize_live(raw, NOW, source_provider="opendota")
    legacy = normalize_live(raw, NOW)
    assert od["source_observation_id"] == legacy["source_observation_id"]
    assert steam["source_observation_id"] != od["source_observation_id"]
    assert steam["semantic_hash"] == od["semantic_hash"]
    source = receipt([raw])
    assert not _proofs(Receipts([source]), [{"snapshot": steam}])
    source["source_provider"] = "steam"
    assert not _proofs(Receipts([source]), [{"snapshot": od}])
    proofs = _proofs(Receipts([source]), [{"snapshot": steam}])
    assert (_input_hash(steam), steam["received_at"]) in proofs
