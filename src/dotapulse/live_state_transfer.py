"""Explicit fixed-weight transfer to 22/1; no training, labels or quality promotion."""

import argparse
import json
from copy import deepcopy
from pathlib import Path

from psycopg.types.json import Jsonb

from .config import Settings
from .contracts import canonical_hash, parse_time, utcnow
from .live_state import TRANSFER_DOMAIN, TRANSFER_POLICY, transfer_parent
from .live_state_release import check_signed, signed, track, validate_publication
from .model import ModelBundle
from .storage import Storage


def prepare(parent):
    model = ModelBundle.from_dict(parent)
    if model.model_kind != "live_score_logistic_v1" or "domain_transfer" in parent:
        raise ValueError("transfer requires an original verified state model")
    body = deepcopy(model.payload)
    body.pop("release_id")
    body["supported_serving_domain"] = deepcopy(TRANSFER_DOMAIN)
    body["domain_transfer"] = {
        "policy_id": TRANSFER_POLICY,
        "source_release_id": parent["release_id"],
        "source_bundle_checksum": parent["checksum"],
    }
    body["release_id"] = "live-state-" + canonical_hash(body)
    result = signed(body)
    ModelBundle.from_dict(result)
    if transfer_parent(result) != parent:
        raise ValueError("transfer changed immutable model contents")
    return result


def validate_transfer_publication(model, publication):
    ModelBundle.from_dict(model)
    check_signed(publication)
    declared = publication.get("declared_at")
    if not isinstance(declared, str) or parse_time(declared) > utcnow():
        raise ValueError("transfer protocol must be declared before activation")
    parent = transfer_parent(model)
    if (
        publication.get("policy") != TRANSFER_POLICY
        or publication.get("release_id") != model["release_id"]
        or publication.get("model_checksum") != model["checksum"]
        or publication.get("parent_model") != parent
        or publication.get("fit_performed") is not False
        or publication.get("holdout_evaluated") is not False
        or publication.get("quality_claim_permitted") is not False
        or publication.get("serving_gate") != model["serving_gate"]
        or publication.get("supported_serving_domain") != TRANSFER_DOMAIN
        or not publication.get("declared_at")
    ):
        raise ValueError("invalid transfer publication")
    validate_publication(parent, publication["parent_publication"])


def register(storage, source_release, directory, tracking_uri=None):
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    with storage.connect() as c:
        c.execute("SELECT pg_advisory_xact_lock(81024)")
        row = c.execute(
            "SELECT m.bundle,p.report FROM models m JOIN model_publications p USING(release_id) "
            "WHERE m.release_id=%s", (source_release,),
        ).fetchone()
        if not row:
            raise ValueError("parent must have a verified immutable publication")
        validate_publication(row["bundle"], row["report"])
        model = prepare(row["bundle"])
        existing = c.execute(
            "SELECT m.bundle,p.report FROM models m JOIN model_publications p USING(release_id) "
            "WHERE m.release_id=%s", (model["release_id"],),
        ).fetchone()
        if existing:
            validate_transfer_publication(existing["bundle"], existing["report"])
            if existing["bundle"] != model:
                raise ValueError("immutable transfer conflict")
            return {"release_id": model["release_id"], "already_registered": True}
        report = {
            "schema_version": 1,
            "policy": TRANSFER_POLICY,
            "declared_at": utcnow().isoformat(),
            "release_id": model["release_id"],
            "model_checksum": model["checksum"],
            "parent_model": row["bundle"],
            "parent_publication": row["report"],
            "supported_serving_domain": TRANSFER_DOMAIN,
            "serving_gate": model["serving_gate"],
            "independent_matches": model["aggregate"]["matches"],
            "fit_performed": False,
            "holdout_evaluated": False,
            "quality_claim_permitted": False,
            "limitation": "22/1 is outside the 22/7 training cohort; no calibration or accuracy claim",
        }
        (directory / "model.json").write_text(json.dumps(model, indent=2))
        (directory / "protocol.json").write_text(json.dumps(signed(report), indent=2))
        tracking = track(directory, model, report, tracking_uri, TRANSFER_POLICY) if tracking_uri else None
        publication = signed({**report, "tracking": tracking})
        validate_transfer_publication(model, publication)
        c.execute("INSERT INTO models(release_id,bundle) VALUES(%s,%s)", (model["release_id"], Jsonb(model)))
        c.execute(
            "INSERT INTO model_publications(release_id,report,mlflow_run_id) VALUES(%s,%s,%s)",
            (model["release_id"], Jsonb(publication), tracking["run_id"] if tracking else None),
        )
        (directory / "report.json").write_text(json.dumps(publication, indent=2))
    return {"release_id": model["release_id"], "already_registered": False, "tracking": tracking}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source-release", required=True)
    parser.add_argument("--directory", required=True)
    parser.add_argument("--tracking-uri")
    args = parser.parse_args()
    print(json.dumps(register(Storage(Settings.from_env().database_url), args.source_release, args.directory, args.tracking_uri)))


if __name__ == "__main__":
    main()
