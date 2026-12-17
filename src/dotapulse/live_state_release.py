"""Explicit registration and atomic activation of the independently verified state pilot."""

import argparse
import json
from pathlib import Path

from psycopg.types.json import Jsonb

from .config import Settings
from .contracts import canonical_hash
from .live_state import GATE, MODEL_KIND, TRANSFER_POLICY
from .live_state_training import verify_prepared
from .model import ModelBundle
from .storage import Storage

POLICY = "verified_live_state_experiment_v1"
PACKAGED_SCORE_POLICY = "reviewed_packaged_score_v3"
SCORE_MODEL_SHA = "e85c55568fda85ef7afb2f926957f4308933e0d07353220ef161ea617c29df15"
SCORE_REPORT_SHA = "608cc4106650f2de071ba9296057f0188c41f898d70b99c2b0d57c99cf3a2061"


def signed(body):
    return {**body, "checksum": canonical_hash(body)}


def check_signed(value):
    if value.get("checksum") != canonical_hash({k: v for k, v in value.items() if k != "checksum"}):
        raise ValueError("publication checksum mismatch")


def validate_publication(model, publication):
    if publication.get("policy") == PACKAGED_SCORE_POLICY:
        if (model, publication) != packaged_score():
            raise ValueError("packaged score publication mismatch")
        return
    if model.get("domain_transfer"):
        from .live_state_transfer import validate_transfer_publication

        validate_transfer_publication(model, publication)
        return
    ModelBundle.from_dict(model)
    check_signed(publication)
    report = publication["training_report"]
    check_signed(report)
    if (
        model["model_kind"] != MODEL_KIND
        or model["serving_gate"] != GATE
        or publication.get("policy") != POLICY
        or publication.get("release_id") != model["release_id"]
        or publication.get("model_checksum") != model["checksum"]
        or publication.get("serving_gate") != GATE
        or report["release_id"] != model["release_id"]
        or report["training_provenance_hash"] != model["training_provenance_hash"]
        or report["serving_gate"] != GATE
        or report.get("holdout_evaluated") is not False
        or report.get("quality_claim_permitted") is not False
        or report.get("out_of_sample_evaluation_performed") is not False
    ):
        raise ValueError("unverified live-state publication")


def track(directory, model, report, uri, policy=POLICY):
    """Optional local MLflow lineage; never fits or evaluates a model."""
    from mlflow import MlflowClient
    from mlflow.exceptions import MlflowException

    client = MlflowClient(tracking_uri=uri)
    name = "DotaPulseLiveState"
    experiment = client.get_experiment_by_name(name)
    experiment_id = experiment.experiment_id if experiment else client.create_experiment(name)
    runs = client.search_runs(
        [experiment_id], filter_string=f"tags.release_id = '{model['release_id']}'", max_results=10
    )
    run = next((r for r in runs if r.info.status == "FINISHED"), None)
    if run is None:
        run = client.create_run(
            experiment_id,
            tags={"release_id": model["release_id"], "policy": policy, "quality_claim": "none"},
        )
        for key, value in {
            "model_kind": MODEL_KIND,
            "independent_matches": report["independent_matches"],
            "quality_claim_permitted": False,
            "training_provenance_hash": model["training_provenance_hash"],
        }.items():
            client.log_param(run.info.run_id, key, value)
        for path in sorted(Path(directory).glob("*.json")):
            if path.name in (
                "model.json",
                "report.json",
                "protocol.json",
                "provenance.json",
                "READY.json",
            ):
                client.log_artifact(run.info.run_id, str(path), artifact_path="prepared")
        client.set_terminated(run.info.run_id)
    try:
        client.get_registered_model(name)
    except MlflowException as exc:
        if exc.error_code != "RESOURCE_DOES_NOT_EXIST":
            raise
        client.create_registered_model(name)
    versions = client.search_model_versions(f"name = '{name}'")
    version = next((v for v in versions if v.run_id == run.info.run_id), None)
    if version is None:
        version = client.create_model_version(
            name,
            f"runs:/{run.info.run_id}/prepared",
            run_id=run.info.run_id,
            tags={"release_id": model["release_id"], "validation": "EXPERIMENTAL"},
        )
    return {
        "experiment": name,
        "run_id": run.info.run_id,
        "registered_model": name,
        "version": str(version.version),
        "tracking_uri": uri,
    }


def register(storage, directory, tracking_uri=None):
    # Expensive exact-fit verification is confined to preview/registration.
    model, report = verify_prepared(directory)
    ready = json.loads((Path(directory) / "READY.json").read_text())
    body = {
        "schema_version": 1,
        "policy": POLICY,
        "release_id": model["release_id"],
        "model_checksum": model["checksum"],
        "serving_gate": GATE,
        "training_report": report,
        "prepared_files": ready["files"],
        "ready_checksum": ready["checksum"],
    }
    with storage.connect() as c:
        # Serializes registrations, not inference/admission. Network lineage is optional.
        c.execute("SELECT pg_advisory_xact_lock(81024)")
        old = c.execute(
            "SELECT m.bundle,p.report FROM models m JOIN model_publications p USING(release_id) "
            "WHERE m.release_id=%s",
            (model["release_id"],),
        ).fetchone()
        if old:
            validate_publication(old["bundle"], old["report"])
            if (
                old["bundle"] != model
                or {k: v for k, v in old["report"].items() if k not in ("checksum", "tracking")}
                != body
            ):
                raise ValueError("immutable state publication conflict")
            if (
                tracking_uri
                and (old["report"].get("tracking") or {}).get("tracking_uri") != tracking_uri
            ):
                raise ValueError(
                    "existing immutable registration has different tracking configuration"
                )
            return {
                "release_id": model["release_id"],
                "already_registered": True,
                "tracking": old["report"].get("tracking"),
            }
        tracking = track(directory, model, report, tracking_uri) if tracking_uri else None
        publication = signed({**body, "tracking": tracking})
        validate_publication(model, publication)
        c.execute(
            "INSERT INTO models(release_id,bundle) VALUES(%s,%s) ON CONFLICT DO NOTHING",
            (model["release_id"], Jsonb(model)),
        )
        if (
            c.execute(
                "SELECT bundle FROM models WHERE release_id=%s", (model["release_id"],)
            ).fetchone()["bundle"]
            != model
        ):
            raise ValueError("immutable state model conflict")
        c.execute(
            "INSERT INTO model_publications(release_id,report,mlflow_run_id) VALUES(%s,%s,%s)",
            (model["release_id"], Jsonb(publication), tracking["run_id"] if tracking else None),
        )
    return {"release_id": model["release_id"], "already_registered": False, "tracking": tracking}


# Pins the reviewed public release, including its parent, weights and training evidence.
PACKAGED_REPORT_CHECKSUM = "57056c7f16cac6a19eb6764cb084997769bdaf6cf5d79c778ade54e350b40d51"


def packaged_score():
    """Only the pinned v3 review is portable. No private mart or local tracking IDs required."""
    from .score_release import _manual_review
    from .score_training import ARTIFACTS, promotion_eligible

    model = json.loads((ARTIFACTS / "score_v3.json").read_text())
    report = json.loads((ARTIFACTS / "score_evaluation.json").read_text())
    ModelBundle.from_dict(model)
    check_signed(report)
    if (
        model["checksum"] != SCORE_MODEL_SHA
        or report["checksum"] != SCORE_REPORT_SHA
        or report["release_id"] != model["release_id"]
        or report["training_provenance_hash"] != model["training_provenance_hash"]
        or report["serving_gate"] != model["serving_gate"]
        or report["promotion_eligible"] is not promotion_eligible(report)
    ):
        raise ValueError("packaged score differs from reviewed publication")
    review = _manual_review(
        report, SCORE_REPORT_SHA,
        "Experimental v3 improved on v2 but did not beat constant 50/50 on log loss.",
    )
    return model, signed({
        "policy": PACKAGED_SCORE_POLICY,
        "release_id": model["release_id"],
        "model_checksum": model["checksum"],
        "serving_gate": model["serving_gate"],
        "manual_review": review,
        "training_report": report,
        "counts": {k: report[k] for k in ("train_matches", "train_rows", "test_matches", "test_rows")},
    })


def install_packaged_release(c, bootstrap_id):
    """Install the reviewed history and activate v3 in the same transaction as the starter."""
    directory = Path(__file__).resolve().parents[2] / "artifacts"
    model = json.loads((directory / "stage14_transfer_model.json").read_text())
    report = json.loads((directory / "stage14_transfer_report.json").read_text())
    validate_publication(model, report)
    if report["checksum"] != PACKAGED_REPORT_CHECKSUM:
        raise ValueError("packaged release differs from reviewed publication")
    score, score_report = packaged_score()
    previous = bootstrap_id
    for bundle, publication in (
        (report["parent_model"], report["parent_publication"]),
        (model, report),
        (score, score_report),
    ):
        release = bundle["release_id"]
        c.execute(
            "INSERT INTO models(release_id,bundle) VALUES(%s,%s)", (release, Jsonb(bundle))
        )
        # The public report retains upstream tracking provenance. A fresh local
        # MLflow registry has no corresponding run.
        c.execute(
            "INSERT INTO model_publications(release_id,report,registered_at) "
            "VALUES(%s,%s,clock_timestamp())",
            (release, Jsonb(publication)),
        )
        activate_registered(c, release, previous)
        previous = release


def activate(storage, candidate_id, expected_champion):
    with storage.connect() as c:
        return activate_registered(c, candidate_id, expected_champion)


def activate_registered(c, candidate_id, expected_champion):
    if not expected_champion:
        raise ValueError("expected champion is required")
    c.execute("SELECT pg_advisory_xact_lock(81001)")
    pointer = c.execute("SELECT * FROM model_default WHERE id=1 FOR UPDATE").fetchone()
    row = c.execute(
        "SELECT m.bundle,p.report FROM models m JOIN model_publications p USING(release_id) "
        "WHERE m.release_id=%s",
        (candidate_id,),
    ).fetchone()
    if not row:
        raise ValueError("state candidate must be verified and registered first")
    validate_publication(row["bundle"], row["report"])
    transfer = row["bundle"].get("domain_transfer")
    # v3 is a refit, not a transfer of v2's coefficients. Its internal
    # 22/7 -> 22/1 lineage is checked separately by ModelBundle.from_dict.
    packaged = row["report"]["policy"] == PACKAGED_SCORE_POLICY
    if packaged:
        if expected_champion != row["report"]["training_report"]["champion_release_id"]:
            raise ValueError("packaged score requires its compared predecessor")
    elif transfer:
        parent = c.execute(
            "SELECT m.bundle,p.report FROM models m JOIN model_publications p USING(release_id) "
            "WHERE m.release_id=%s", (transfer["source_release_id"],),
        ).fetchone()
        if (
            expected_champion != transfer["source_release_id"]
            or not parent
            or parent["bundle"] != row["report"]["parent_model"]
            or parent["report"] != row["report"]["parent_publication"]
        ):
            raise ValueError("transfer must preserve its registered active parent")
    if pointer["release_id"] == candidate_id:
        event = c.execute(
            "SELECT previous_release_id,evidence FROM model_activation_events "
            "WHERE operation='EXPERIMENTAL_ACTIVATION' AND release_id=%s ORDER BY id DESC LIMIT 1",
            (candidate_id,),
        ).fetchone()
        if (
            not event
            or event["previous_release_id"] != expected_champion
            or event["evidence"].get("policy") != row["report"]["policy"]
        ):
            raise ValueError("activation retry does not match recorded predecessor")
        return {"release_id": candidate_id, "already_active": True}
    if pointer["release_id"] != expected_champion:
        raise ValueError("champion compare-and-swap conflict")
    previous = c.execute(
        "SELECT bundle FROM models WHERE release_id=%s", (expected_champion,)
    ).fetchone()
    if not previous or ModelBundle.from_dict(previous["bundle"]).payload["serving_gate"][
        "status"
    ] not in ("PASSED", "EXPERIMENTAL"):
        raise ValueError("previous champion is not an admitted release")
    evidence = {
        "policy": row["report"]["policy"],
        "previous_release_id": expected_champion,
        "publication_checksum": row["report"]["checksum"],
        "quality_claim_permitted": False,
        "existing_sessions": "remain_pinned",
    }
    if packaged:
        evidence["manual_review"] = row["report"]["manual_review"]
    c.execute(
        "UPDATE model_default SET release_id=%s,revision=revision+1,activated_at=clock_timestamp() WHERE id=1",
        (candidate_id,),
    )
    event_id = c.execute(
        "INSERT INTO model_activation_events(operation,previous_release_id,release_id,evidence) "
        "VALUES('EXPERIMENTAL_ACTIVATION',%s,%s,%s) RETURNING id",
        (expected_champion, candidate_id, Jsonb(evidence)),
    ).fetchone()["id"]
    return {
        "release_id": candidate_id,
        "previous": expected_champion,
        "event_id": event_id,
        "already_active": False,
        "status": "EXPERIMENTAL",
        "existing_sessions": "remain_pinned",
    }


def rollback(storage, expected_active):
    if not expected_active:
        raise ValueError("expected active release is required")
    with storage.connect() as c:
        c.execute("SELECT pg_advisory_xact_lock(81001)")
        pointer = c.execute("SELECT * FROM model_default WHERE id=1 FOR UPDATE").fetchone()
        event = c.execute(
            "SELECT * FROM model_activation_events WHERE operation='EXPERIMENTAL_ACTIVATION' "
            "AND release_id=%s ORDER BY id DESC LIMIT 1",
            (expected_active,),
        ).fetchone()
        if not event or event["evidence"].get("policy") not in (POLICY, TRANSFER_POLICY, PACKAGED_SCORE_POLICY):
            raise ValueError("no recorded state activation to roll back")
        previous = event["previous_release_id"]
        if pointer["release_id"] == previous:
            last = c.execute(
                "SELECT * FROM model_activation_events ORDER BY id DESC LIMIT 1"
            ).fetchone()
            if (
                last
                and last["operation"] == "EXPERIMENTAL_ROLLBACK"
                and last["previous_release_id"] == expected_active
                and last["release_id"] == previous
                and last["evidence"].get("activation_event_id") == event["id"]
            ):
                return {"release_id": previous, "already_rolled_back": True}
        if pointer["release_id"] != expected_active:
            raise ValueError("champion compare-and-swap conflict")
        row = c.execute("SELECT bundle FROM models WHERE release_id=%s", (previous,)).fetchone()
        if not row or ModelBundle.from_dict(row["bundle"]).payload["serving_gate"][
            "status"
        ] not in ("PASSED", "EXPERIMENTAL"):
            raise ValueError("recorded previous release is unavailable or not admitted")
        c.execute(
            "UPDATE model_default SET release_id=%s,revision=revision+1,activated_at=clock_timestamp() WHERE id=1",
            (previous,),
        )
        c.execute(
            "INSERT INTO model_activation_events(operation,previous_release_id,release_id,evidence) "
            "VALUES('EXPERIMENTAL_ROLLBACK',%s,%s,%s)",
            (
                expected_active,
                previous,
                Jsonb(
                    {
                        "policy": event["evidence"]["policy"],
                        "activation_event_id": event["id"],
                        "existing_sessions": "remain_pinned",
                    }
                ),
            ),
        )
    return {
        "release_id": previous,
        "previous": expected_active,
        "already_rolled_back": False,
        "existing_sessions": "remain_pinned",
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["preview", "register", "activate", "rollback"])
    parser.add_argument("--directory", type=Path)
    parser.add_argument("--candidate")
    parser.add_argument("--expected-champion")
    parser.add_argument("--tracking-uri")
    args = parser.parse_args()
    if args.command in ("preview", "register") and not args.directory:
        parser.error("--directory is required")
    if args.command in ("activate", "rollback") and not args.expected_champion:
        parser.error("--expected-champion is required")
    if args.command == "activate" and not args.candidate:
        parser.error("--candidate is required")
    storage = Storage(Settings.from_env().database_url)
    if args.command == "preview":
        model, report = verify_prepared(args.directory)
        result = {
            "release_id": model["release_id"],
            "report": report,
            "activation_performed": False,
        }
    elif args.command == "register":
        result = register(storage, args.directory, args.tracking_uri)
    elif args.command == "activate":
        result = activate(storage, args.candidate, args.expected_champion)
    else:
        result = rollback(storage, args.expected_champion)
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
