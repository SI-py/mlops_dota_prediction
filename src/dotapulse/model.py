"""Safe offline loading of the explicitly limited, no-meta cohort-prior fallback."""

from __future__ import annotations

import json
import math
from copy import deepcopy
from pathlib import Path

from .contracts import canonical_hash
from .features import (
    CONTRACT,
    META_RECIPE,
    feature_order,
    feature_vector,
    timestamp,
    validate_meta_snapshot,
)
from .features_v2 import (
    CONTRACT_V2,
    causal_prior_offset,
    feature_order_v2,
    feature_vector_v2,
)

MODEL_KIND = "cohort_prior_no_meta_v1"
MAX_MODEL_BUNDLE_BYTES = 16_000_000


class ModelBundle:
    def __init__(self, payload: dict):
        self.payload = payload
        self.release_id = payload["release_id"]
        self.meta_snapshot_id = None
        self.model_kind = payload["model_kind"]

    @classmethod
    def from_path(cls, path: str | Path) -> ModelBundle:
        path = Path(path)
        if path.stat().st_size > MAX_MODEL_BUNDLE_BYTES:
            raise ValueError("model bundle exceeds maximum size")
        payload = json.loads(
            path.read_text(), parse_constant=lambda x: (_ for _ in ()).throw(ValueError(x))
        )
        return cls.from_dict(payload)

    @classmethod
    def from_dict(cls, payload: dict) -> ModelBundle:
        payload = deepcopy(payload)
        checksum = payload.pop("checksum", None)
        if checksum != canonical_hash(payload):
            raise ValueError("model bundle checksum mismatch")
        if payload.get("schema_version") == 4 and payload.get("model_kind") == "live_score_logistic_v1":
            from .live_state import validate_payload

            validate_payload(payload)
            return cls(payload)
        if type(payload.get("schema_version")) is int and (
            payload.get("schema_version"),
            payload.get("model_kind"),
        ) in ((2, CONTRACT), (3, CONTRACT_V2)):
            return cls._from_draft(payload)
        if payload.get("schema_version") != 1 or payload.get("model_kind") != MODEL_KIND:
            raise ValueError("unsupported model contract")
        if payload.get("meta_snapshot_id") is not None or not isinstance(
            payload.get("release_id"), str
        ):
            raise ValueError("invalid model identity")
        if payload.get("minimum_serving_support") != 100:
            raise ValueError("unsupported minimum support policy")
        if payload.get("feature_order") != ["cohort_intercept"]:
            raise ValueError("unsupported feature order")
        domain = payload.get("domain", {})
        if domain.get("game_mode") != 22 or domain.get("lobby_type") != 7:
            raise ValueError("unsupported cohort")
        heroes = domain.get("known_hero_ids")
        if (
            not isinstance(heroes, list)
            or not heroes
            or any(type(h) is not int or h <= 0 for h in heroes)
        ):
            raise ValueError("invalid hero vocabulary")
        counts = payload.get("aggregate", {})
        n, wins = counts.get("matches"), counts.get("radiant_wins")
        if type(n) is not int or type(wins) is not int or n < 1 or not 0 <= wins <= n:
            raise ValueError("invalid empirical support")
        training_ids = payload.get("training_match_id_hashes", [])
        if not isinstance(training_ids, list) or any(
            not isinstance(value, str) or len(value) != 64 for value in training_ids
        ):
            raise ValueError("invalid training identity manifest")
        if n >= payload["minimum_serving_support"] and len(set(training_ids)) != n:
            raise ValueError("serving requires training identity exclusion manifest")
        gate = payload.get("serving_gate", {})
        if n >= payload["minimum_serving_support"] and gate.get("status") not in (
            "PASSED",
            "BLOCKED",
            "NOT_EVALUATED",
        ):
            raise ValueError("serving requires an explicit evaluation gate")
        if counts.get("alpha") != 1 or counts.get("beta") != 1:
            raise ValueError("unsupported smoothing")
        expected = (wins + 1) / (n + 2)
        if payload.get("probability_radiant") != expected:
            raise ValueError("probability inconsistent with counts")
        return cls(payload)

    def to_dict(self) -> dict:
        payload = deepcopy(self.payload)
        payload["checksum"] = canonical_hash(payload)
        return payload

    def predict(self, observation: dict, meta_snapshot: dict | None = None) -> dict:
        if self.model_kind == "live_score_logistic_v1":
            from .live_state import predict

            return predict(self.payload, observation)
        if self.model_kind in (CONTRACT, CONTRACT_V2):
            return self._predict_draft(observation, meta_snapshot)
        data = observation.get("data", {})
        reason = observation.get("eligibility_reason")
        players = data.get("players", [])
        if not observation.get("source_match_id"):
            reason = reason or "missing_positive_match_id"
        if data.get("game_mode") != 22 or data.get("lobby_type") != 7:
            reason = reason or "unsupported_cohort"
        if (
            len(players) != 10
            or len({p.get("hero_id") for p in players}) != 10
            or any(sum(p.get("team") == side for p in players) != 5 for side in (0, 1))
        ):
            reason = reason or "invalid_roster"
        if any(p.get("hero_id") not in self.payload["domain"]["known_hero_ids"] for p in players):
            reason = reason or "unknown_hero"
        if observation.get("game_time_s", -1) < 0:
            reason = reason or "pregame"
        if canonical_hash(str(observation.get("source_match_id"))) in self.payload.get(
            "training_match_id_hashes", []
        ):
            reason = reason or "known_training_outcome"
        if canonical_hash(str(observation.get("source_match_id"))) in self.payload.get(
            "known_outcome_match_id_hashes", []
        ):
            reason = reason or "known_completed_outcome"
        if self.payload["aggregate"]["matches"] < self.payload["minimum_serving_support"]:
            reason = reason or "insufficient_cohort_support"
        if self.payload.get("serving_gate", {}).get("status") in ("BLOCKED", "NOT_EVALUATED"):
            reason = (
                reason
                or self.payload["serving_gate"].get("reason")
                or "temporal_holdout_unavailable"
            )
        return {
            "probability_radiant": None if reason else self.payload["probability_radiant"],
            "prediction_status": "UNAVAILABLE" if reason else "AVAILABLE",
            "reason": reason or "no_meta_cohort_prior_not_game_state_forecast",
            "model_kind": self.model_kind,
            "support_matches": self.payload["aggregate"]["matches"],
            "minimum_serving_support": self.payload["minimum_serving_support"],
            "features": {} if reason else {"cohort_intercept": 1.0},
        }

    @classmethod
    def _from_draft(cls, payload: dict) -> ModelBundle:
        is_v2 = payload["model_kind"] == CONTRACT_V2
        contract = CONTRACT_V2 if is_v2 else CONTRACT
        order = feature_order_v2 if is_v2 else feature_order
        domain = payload.get("domain", {})
        heroes = domain.get("known_hero_ids")
        if (
            domain.get("game_mode") != 22
            or domain.get("lobby_type") != 7
            or not isinstance(heroes, list)
            or not heroes
            or len(heroes) > 1024
            or any(type(h) is not int or h <= 0 for h in heroes)
            or heroes != sorted(set(heroes))
        ):
            raise ValueError("invalid draft domain")
        if payload.get("feature_order") != order(heroes):
            raise ValueError("invalid draft feature order")
        if payload.get("feature_contract") != contract or payload.get("meta_recipe") != META_RECIPE:
            raise ValueError("unsupported draft feature contract")
        identity = {k: v for k, v in payload.items() if k != "release_id"}
        if payload.get("release_id") != "draft-meta-" + canonical_hash(identity):
            raise ValueError("draft release identity mismatch")
        if payload.get("meta_snapshot_id") is not None:
            raise ValueError("meta belongs to binding, not model")
        if payload.get("supported_clock_s") != [0, 2400]:
            raise ValueError("unsupported clock coverage")
        dimension = len(order(heroes))

        def finite(value):
            return type(value) in (float, int) and math.isfinite(value)

        for vector in (
            payload.get("coefficients"),
            payload.get("scaler", {}).get("mean"),
            payload.get("scaler", {}).get("scale"),
        ):
            if (
                not isinstance(vector, list)
                or len(vector) != dimension
                or not all(map(finite, vector))
            ):
                raise ValueError("invalid draft coefficient or scaler dimensions")
        if any(value <= 0 for value in payload["scaler"]["scale"]) or not finite(
            payload.get("intercept")
        ):
            raise ValueError("invalid draft scale or intercept")
        if is_v2 and (
            payload["scaler"]["mean"] != [0.0] * dimension
            or payload["scaler"]["scale"] != [1.0] * dimension
            or type(payload.get("use_prior_offset")) is not bool
        ):
            raise ValueError("v2 requires identity scaler and boolean prior offset")
        calibration = payload.get("calibration", {})
        if (
            calibration.get("kind") not in ("identity", "platt")
            or not finite(calibration.get("slope"))
            or not finite(calibration.get("intercept"))
        ):
            raise ValueError("invalid calibration")
        if is_v2 and calibration["slope"] < 0:
            raise ValueError("negative v2 calibration slope")
        n, wins = (
            payload.get("aggregate", {}).get("matches"),
            payload.get("aggregate", {}).get("radiant_wins"),
        )
        if type(n) is not int or type(wins) is not int or not 0 <= wins <= n or n < 2:
            raise ValueError("invalid draft support")
        manifest_fields = ["training_match_id_hashes", "known_outcome_match_id_hashes"]
        if is_v2:
            manifest_fields.append("calibration_match_id_hashes")
        for field in manifest_fields:
            values = payload.get(field)
            if (
                not isinstance(values, list)
                or len(values) != len(set(values))
                or any(
                    not isinstance(v, str)
                    or len(v) != 64
                    or any(c not in "0123456789abcdef" for c in v)
                    for v in values
                )
            ):
                raise ValueError("invalid draft identity manifest")
        if len(payload["training_match_id_hashes"]) != n:
            raise ValueError("invalid training identity count")
        if not set(payload["training_match_id_hashes"]).issubset(
            payload["known_outcome_match_id_hashes"]
        ):
            raise ValueError("incomplete known-outcome exclusions")
        if is_v2 and (
            not set(payload["calibration_match_id_hashes"]).issubset(
                payload["known_outcome_match_id_hashes"]
            )
            or set(payload["calibration_match_id_hashes"])
            & set(payload["training_match_id_hashes"])
        ):
            raise ValueError("invalid calibration outcome exclusions")
        if payload.get("minimum_serving_support") != 100 or payload.get("serving_gate", {}).get(
            "status"
        ) not in ("PASSED", "BLOCKED", "NOT_EVALUATED", "EXPERIMENTAL"):
            raise ValueError("invalid draft serving gate")
        if payload["serving_gate"]["status"] == "EXPERIMENTAL":
            gate, pilot = payload["serving_gate"], payload.get("experimental_release", {})
            if (
                not is_v2
                or gate.get("promotion_eligible") is not False
                or gate.get("quality_claim_permitted") is not False
                or gate.get("reason") != "experimental_draft_pending_prospective_evaluation"
                or pilot.get("schema_version") != 1
                or pilot.get("forecast_scope") != "draft_only"
                or not isinstance(pilot.get("patch_id"), str)
                or not pilot.get("previous_release_id")
                or not str(pilot.get("candidate_release_id", "")).startswith("draft-meta-")
                or any(
                    not isinstance(pilot.get(key), str)
                    or len(pilot[key]) != 64
                    or any(c not in "0123456789abcdef" for c in pilot[key])
                    for key in ("review_checksum", "holdout_protocol_checksum")
                )
                or payload["use_prior_offset"]
                or any(
                    coefficient != 0
                    for name, coefficient in zip(order(heroes), payload["coefficients"], strict=True)
                    if not name.endswith("_signed")
                )
            ):
                raise ValueError("invalid experimental draft release")
        return cls(payload)

    def _predict_draft(self, observation: dict, meta_snapshot: dict | None) -> dict:
        data = observation.get("data", {})
        players = data.get("players", [])
        reason = observation.get("eligibility_reason")
        mid = observation.get("source_match_id")
        if not str(mid).isdigit() or int(mid) <= 0:
            reason = reason or "missing_positive_match_id"
        if data.get("game_mode") != 22 or data.get("lobby_type") != 7:
            reason = reason or "unsupported_cohort"
        if (
            len(players) != 10
            or len({p.get("hero_id") for p in players}) != 10
            or any(sum(p.get("team") == side for p in players) != 5 for side in (0, 1))
        ):
            reason = reason or "invalid_roster"
        if any(p.get("hero_id") not in self.payload["domain"]["known_hero_ids"] for p in players):
            reason = reason or "unknown_hero"
        clock = observation.get("game_time_s")
        if type(clock) not in (int, float) or not math.isfinite(clock) or not 0 <= clock <= 2400:
            reason = reason or "unsupported_clock_phase"
        # Offline metrics call the pure shared transform, not this live known-outcome guard.
        if canonical_hash(str(mid)) in self.payload["training_match_id_hashes"]:
            reason = reason or "known_training_outcome"
        if canonical_hash(str(mid)) in self.payload["known_outcome_match_id_hashes"]:
            reason = reason or "known_completed_outcome"
        if self.payload["aggregate"]["matches"] < self.payload["minimum_serving_support"]:
            reason = reason or "insufficient_cohort_support"
        experimental = self.payload["serving_gate"]["status"] == "EXPERIMENTAL"
        if self.payload["serving_gate"]["status"] not in ("PASSED", "EXPERIMENTAL"):
            reason = reason or self.payload["serving_gate"].get("reason") or "model_not_promoted"
        if experimental and observation.get("patch_id") != self.payload["experimental_release"][
            "patch_id"
        ]:
            reason = reason or "unsupported_model_patch"
        if meta_snapshot is None:
            reason = reason or "meta_unavailable"
        else:
            try:
                validate_meta_snapshot(meta_snapshot)
                if canonical_hash(str(mid)) in meta_snapshot["member_match_id_hashes"]:
                    reason = reason or "target_in_meta"
                if (
                    observation.get("patch_id") is None
                    or observation.get("patch_id") != meta_snapshot["patch_id"]
                ):
                    reason = reason or "unknown_or_incompatible_patch"
                calendar_hash = observation.get("quality", {}).get("calendar_hash")
                if (
                    calendar_hash != self.payload["calendar_hash"]
                    or meta_snapshot["calendar_hash"] != calendar_hash
                ):
                    reason = reason or "calendar_contract_mismatch"
                if meta_snapshot["availability_mode"] != "actual":
                    reason = reason or "reconstructed_meta_not_live"
                binding = timestamp(observation.get("binding_created_at"))
                if (
                    timestamp(meta_snapshot["published_at"]) > binding
                    or timestamp(meta_snapshot["cutoff"]) > binding
                ):
                    reason = reason or "meta_published_after_binding"
            except (ValueError, KeyError, TypeError):
                reason = reason or "invalid_meta_snapshot"
        vector = []
        if not reason:
            try:
                transform = feature_vector_v2 if self.model_kind == CONTRACT_V2 else feature_vector
                vector = transform(
                    observation, meta_snapshot, self.payload["domain"]["known_hero_ids"]
                )
            except (ValueError, KeyError, TypeError):
                reason = "invalid_features"
        probability = None
        if not reason:
            scale = self.payload["scaler"]
            score = self.payload["intercept"] + sum(
                c * ((v - m) / s)
                for c, v, m, s in zip(
                    self.payload["coefficients"], vector, scale["mean"], scale["scale"], strict=True
                )
            )
            if self.model_kind == CONTRACT_V2 and self.payload["use_prior_offset"]:
                score += causal_prior_offset(meta_snapshot)
            cal = self.payload["calibration"]
            score = max(-40, min(40, score * cal["slope"] + cal["intercept"]))
            probability = 1 / (1 + math.exp(-score))
        return {
            "probability_radiant": probability,
            "prediction_status": "UNAVAILABLE" if reason else "AVAILABLE",
            "reason": reason
            or (
                "draft_meta_estimate_not_live_economy"
                if self.model_kind == CONTRACT_V2
                else "draft_meta_clock_estimate_not_live_economy"
            ),
            "model_kind": self.model_kind,
            "model_validation_status": self.payload["serving_gate"]["status"],
            "forecast_scope": (
                self.payload.get("experimental_release", {}).get("forecast_scope")
                or "draft_meta_clock"
            ),
            "quality_claim_permitted": self.payload["serving_gate"].get(
                "quality_claim_permitted", False
            ),
            "support_matches": self.payload["aggregate"]["matches"],
            "minimum_serving_support": self.payload["minimum_serving_support"],
            "features": dict(zip(self.payload["feature_order"], vector, strict=True))
            if vector
            else {},
            "meta_snapshot_id": meta_snapshot.get("snapshot_id") if meta_snapshot else None,
        }


def bundle_v2_from_research(payload: dict, report: dict, calendar: dict | list) -> dict:
    """Convert a verified research linear export into a blocked serving bundle.

    This is serialization and validation only: it never changes registry aliases,
    activates a release, or infers holdout success from development metrics.
    Repeating the conversion on identical inputs yields identical release IDs.
    """
    payload = deepcopy(payload)
    checksum = payload.pop("checksum", None)
    if checksum != canonical_hash(payload):
        raise ValueError("research checksum mismatch")
    if (
        payload.get("schema_version") != 1
        or payload.get("feature_contract") != CONTRACT_V2
        or payload.get("status") != "RESEARCH_ONLY_BLOCKED"
        or payload.get("quality_claim_permitted") is not False
        or report.get("status") != "DEVELOPMENT_ONLY_NOT_PROMOTED"
        or report.get("quality_claim_permitted") is not False
        or report.get("holdout_scored") is not False
    ):
        raise ValueError("unsupported research export status")
    for key in ("dataset_hash", "protocol_hash"):
        value = payload.get(key)
        if (
            not isinstance(value, str)
            or len(value) != 64
            or any(c not in "0123456789abcdef" for c in value)
            or report.get(key) != value
        ):
            raise ValueError("research report identity mismatch")
    if payload.get("selected_name") != report.get("exported_linear_candidate"):
        raise ValueError("research candidate selection mismatch")
    if not calendar:
        raise ValueError("patch calendar required")
    calendar_hash = (
        calendar.get("calendar_hash", canonical_hash(calendar))
        if isinstance(calendar, dict)
        else canonical_hash(calendar)
    )
    if (
        not isinstance(calendar_hash, str)
        or len(calendar_hash) != 64
        or any(c not in "0123456789abcdef" for c in calendar_hash)
    ):
        raise ValueError("invalid calendar hash")
    vocabulary = payload["vocabulary"]
    order = feature_order_v2(vocabulary)
    if payload.get("feature_order") != order:
        raise ValueError("research feature order mismatch")
    source_calibration = payload["calibration"]
    source_kind = source_calibration.get("kind", "identity")
    if source_kind not in ("identity", "identity_regularized_platt"):
        raise ValueError("unsupported research calibration")
    calibration = deepcopy(source_calibration)
    calibration["kind"] = "platt" if source_kind == "identity_regularized_platt" else "identity"
    if source_kind == "identity_regularized_platt":
        calibration["regularization_target"] = {"slope": 1.0, "intercept": 0.0}
    contract = {
        "id": CONTRACT_V2,
        "feature_order": order,
        "dtype": "float64",
        "roster": "natural_scale_signed_and_presence_indicators",
        "meta_signal": "mean_team_smoothed_hero_logit_difference",
        "prior_offset": "logit((pinned_meta.radiant_wins+1)/(pinned_meta.matches+2))",
        "clock": "min(floor(game_time_s/60),120)/60",
        "supported_clock_s": [0, 2400],
        "meta_policy_id": META_RECIPE["policy_id"],
    }
    gate = {
        "status": "BLOCKED",
        "reason": "prospective_holdout_pending",
        "promotion_eligible": False,
        "quality_claim_permitted": False,
        "reasons": ["prospective_holdout_pending"],
    }
    bundle = {
        "schema_version": 3,
        "model_kind": CONTRACT_V2,
        "feature_contract": CONTRACT_V2,
        "created_at": report.get("created_at"),
        "feature_order": order,
        "feature_contract_hash": canonical_hash(contract),
        "feature_contract_definition": contract,
        "meta_snapshot_id": None,
        "meta_recipe": deepcopy(META_RECIPE),
        "calendar_hash": calendar_hash,
        "domain": {"game_mode": 22, "lobby_type": 7, "known_hero_ids": vocabulary},
        "aggregate": deepcopy(payload["aggregate"]),
        "minimum_serving_support": 100,
        "serving_gate": gate,
        "supported_clock_s": [0, 2400],
        "training_match_id_hashes": payload["training_match_id_hashes"],
        "calibration_match_id_hashes": payload.get("calibration_match_id_hashes", []),
        "known_outcome_match_id_hashes": payload["known_outcome_match_id_hashes"],
        "coefficients": payload["coefficients"],
        "intercept": payload["intercept"],
        "use_prior_offset": payload["use_prior_offset"],
        "scaler": {"mean": [0.0] * len(order), "scale": [1.0] * len(order)},
        "calibration": calibration,
        "dataset_hash": payload["dataset_hash"],
        "protocol_hash": payload["protocol_hash"],
        "split_hash": payload["protocol_hash"],
        "selected_name": payload["selected_name"],
        "research_payload_checksum": checksum,
        "research_report_hash": canonical_hash(report),
        "fit_fold": payload.get("fit_fold"),
        "limitations": [
            "prospective holdout pending; development metrics are not independent quality evidence",
            "reconstructed historical availability; actual first-seen not backdated",
            "sampled draft/meta estimate without economy or fight state",
            "clock sampling conditional on match survival",
        ],
    }
    bundle["release_id"] = "draft-meta-" + canonical_hash(bundle)
    bundle["checksum"] = canonical_hash(bundle)
    return ModelBundle.from_dict(bundle).to_dict()
