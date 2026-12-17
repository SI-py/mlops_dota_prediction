"""Publish a verified score experiment. Only a separate, gated command may serve it."""

import argparse
import json
from pathlib import Path
from tempfile import TemporaryDirectory

from psycopg.types.json import Jsonb

from .config import Settings
from .live_state_release import check_signed, signed
from .model import ModelBundle
from .storage import Storage

NAME = "DotaPulseLiveState"
ALIAS = "active-experimental"
POLICY = "verified_score_holdout_v2"


def _review(directory):
    from .score_training import promotion_eligible, verify_prepared

    model, report = verify_prepared(Path(directory))
    ModelBundle.from_dict(model)
    check_signed(report)
    if (
        model["training_recipe"]["recipe_id"] != "match_balanced_symmetric_clock_l2_v2"
        or model["release_id"] != report["release_id"]
        or model["training_provenance_hash"] != report["training_provenance_hash"]
        or model["aggregate"]["matches"] != report["train_matches"]
        or model["serving_gate"]["status"] != "EXPERIMENTAL"
        or report["promotion_eligible"] is not promotion_eligible(report)
    ):
        raise ValueError("unverified score publication")
    return model, report


def _client(uri):
    from mlflow import MlflowClient

    return MlflowClient(tracking_uri=uri, registry_uri=uri)


def _verify_registry(client, tracking, model, report=None):
    """Check registry version, source, run identity and actual downloadable JSON."""
    version = client.get_model_version(NAME, tracking["version"])
    run = tracking["run_id"]
    if (
        tracking["registered_model"] != NAME
        or version.status != "READY"
        or version.run_id != run
        or version.tags.get("release_id") != model["release_id"]
        or version.source != f"runs:/{run}/prepared"
        or client.get_run(run).info.status != "FINISHED"
    ):
        raise ValueError("registry version does not match publication")
    files = {"model.json": model}
    if report is not None:
        files["report.json"] = report
    with TemporaryDirectory() as tmp:
        for name, expected in files.items():
            path = client.download_artifacts(run, f"prepared/{name}", tmp)
            if json.loads(Path(path).read_text()) != expected:
                raise ValueError("registry artifact differs from verified release")


def _track(uri, model, report):
    from mlflow.exceptions import MlflowException

    from .score_training import protocol

    client = _client(uri)
    exp = client.get_experiment_by_name(NAME)
    experiment_id = exp.experiment_id if exp else client.create_experiment(NAME)
    release = model["release_id"]
    tags = {"release_id": release, "policy": POLICY, "report_checksum": report["checksum"]}
    runs = client.search_runs(
        [experiment_id], filter_string=f"tags.report_checksum = '{report['checksum']}'"
    )
    run = next((r.info.run_id for r in runs if r.info.status == "FINISHED"), None)
    if not run:
        run = client.create_run(
            experiment_id, tags=tags, run_name=f"score-v2-{release[-10:]}"
        ).info.run_id
        try:
            parameters = {
                "model_kind": model["model_kind"],
                "recipe_id": model["training_recipe"]["recipe_id"],
                "independent_matches": report["train_matches"],
                **{
                    k: report[k]
                    for k in (
                        "train_rows",
                        "test_rows",
                        "test_matches",
                        "champion_release_id",
                        "promotion_eligible",
                    )
                },
            }
            for k, v in parameters.items():
                client.log_param(run, k, v)
            for name, metrics in report["metrics"].items():
                for metric in ("logloss", "brier", "accuracy"):
                    client.log_metric(run, f"{name}_{metric}", metrics[metric])
            # Only the verified objects go to MLflow. Never glob private training files.
            client.log_dict(run, model, "prepared/model.json")
            client.log_dict(run, report, "prepared/report.json")
            client.log_dict(run, protocol(), "prepared/protocol.json")
        except Exception:
            client.set_terminated(run, status="FAILED")
            raise
        client.set_terminated(run)
    try:
        client.get_registered_model(NAME)
    except MlflowException as exc:
        if exc.error_code != "RESOURCE_DOES_NOT_EXIST":
            raise
        client.create_registered_model(NAME)
    versions = client.search_model_versions(f"name = '{NAME}'")
    version = next((v for v in versions if v.run_id == run), None)
    if not version:
        version = client.create_model_version(
            NAME,
            f"runs:/{run}/prepared",
            run_id=run,
            tags={
                **tags,
                "validation": "EXPERIMENTAL",
                "eligible": str(report["promotion_eligible"]),
            },
        )
    tracking = {
        "registered_model": NAME,
        "experiment": NAME,
        "version": str(version.version),
        "run_id": run,
        "tracking_uri": uri,
    }
    _verify_registry(client, tracking, model, report)
    return tracking


def _publication(model, report, tracking):
    return signed(
        {
            "policy": POLICY,
            "release_id": model["release_id"],
            "model_checksum": model["checksum"],
            "serving_gate": model["serving_gate"],
            "counts": {
                k: report[k] for k in ("train_matches", "test_matches", "train_rows", "test_rows")
            },
            "training_report": report,
            "tracking": tracking,
        }
    )


def _registered(c, release):
    return c.execute(
        "SELECT m.bundle,p.report,p.mlflow_run_id FROM models m "
        "JOIN model_publications p USING(release_id) WHERE m.release_id=%s FOR SHARE",
        (release,),
    ).fetchone()


def _match(row, model, report, uri):
    if not row:
        raise ValueError("register candidate before activation")
    tracking = row["report"]["tracking"]
    if (
        row["bundle"] != model
        or row["report"] != _publication(model, report, tracking)
        or row["mlflow_run_id"] != tracking["run_id"]
        or tracking["tracking_uri"] != uri
    ):
        raise ValueError("immutable score registration conflict")
    return tracking


def register(storage, directory, tracking_uri):
    model, report = _review(directory)
    release = model["release_id"]
    with storage.connect() as c:
        c.execute("SELECT pg_advisory_xact_lock(81024)")
        old = _registered(c, release)
        if old:
            tracking = _match(old, model, report, tracking_uri)
            _verify_registry(_client(tracking_uri), tracking, model, report)
        else:
            tracking = _track(tracking_uri, model, report)
            c.execute(
                "INSERT INTO models(release_id,bundle) VALUES(%s,%s)", (release, Jsonb(model))
            )
            c.execute(
                "INSERT INTO model_publications(release_id,report,mlflow_run_id) VALUES(%s,%s,%s)",
                (release, Jsonb(_publication(model, report, tracking)), tracking["run_id"]),
            )
    return {
        "release_id": release,
        "tracking": tracking,
        "already_registered": bool(old),
        "promotion_eligible": report["promotion_eligible"],
        "activation_performed": False,
    }


def _switch(storage, client, source, target, tracking, publication, *, rollback=False, review=None):
    """Commit serving first. The same command safely repairs an interrupted alias sync."""
    operation = "EXPERIMENTAL_ROLLBACK" if rollback else "EXPERIMENTAL_ACTIVATION"
    with storage.connect() as c:
        c.execute("SELECT pg_advisory_xact_lock(81001)")
        current = c.execute(
            "SELECT release_id FROM model_default WHERE id=1 FOR UPDATE"
        ).fetchone()["release_id"]
        row = _registered(c, target)
        if (
            not row
            or row["report"] != publication
            or row["mlflow_run_id"] != tracking["run_id"]
            or row["bundle"]["checksum"] != publication["model_checksum"]
            or ModelBundle.from_dict(row["bundle"]).release_id != target
        ):
            raise ValueError("publication changed during registry verification")
        event = c.execute(
            "SELECT * FROM model_activation_events ORDER BY id DESC LIMIT 1"
        ).fetchone()
        if current == target:
            if (
                not event
                or event["operation"] != operation
                or event["previous_release_id"] != source
                or event["release_id"] != target
                or event["evidence"]["policy"] != POLICY
                or event["evidence"].get("manual_review") != review
            ):
                raise ValueError("unexpected activation predecessor")
        else:
            if current != source:
                raise ValueError("champion compare-and-swap conflict")
            evidence = {
                "policy": POLICY,
                "publication_checksum": publication["checksum"],
                "existing_sessions": "remain_pinned",
                "tracking": tracking,
            }
            if review:
                evidence["manual_review"] = review
            if rollback:
                if (
                    not event
                    or event["operation"] != "EXPERIMENTAL_ACTIVATION"
                    or event["release_id"] != source
                    or event["previous_release_id"] != target
                    or event["evidence"]["policy"] != POLICY
                ):
                    raise ValueError("no matching activation to roll back")
                evidence["activation_event_id"] = event["id"]
            c.execute(
                "UPDATE model_default SET release_id=%s,revision=revision+1,"
                "activated_at=clock_timestamp() WHERE id=1",
                (target,),
            )
            c.execute(
                "INSERT INTO model_activation_events(operation,previous_release_id,release_id,evidence) "
                "VALUES(%s,%s,%s,%s)",
                (operation, source, target, Jsonb(evidence)),
            )
    # PostgreSQL is authoritative. Avoid holding the admission lock during network calls.
    with storage.connect() as c:
        if (
            c.execute("SELECT release_id FROM model_default WHERE id=1 FOR SHARE").fetchone()[
                "release_id"
            ]
            != target
        ):
            raise ValueError("champion changed before alias synchronization")
        try:
            client.set_registered_model_alias(NAME, ALIAS, tracking["version"])
            version = client.get_model_version_by_alias(NAME, ALIAS)
            if str(version.version) != tracking["version"] or version.run_id != tracking["run_id"]:
                raise ValueError("unexpected registry alias target")
        except Exception as exc:
            raise RuntimeError(
                "serving pointer committed; retry this command to synchronize MLflow"
            ) from exc
    return {
        "release_id": target,
        "previous": source,
        "already_active": current == target,
        "alias": ALIAS,
        "tracking": tracking,
        "existing_sessions": "remain_pinned",
    }


def _manual_review(report, checksum, reason):
    """Pin explicit experimental approval to one reproduced report. Keep the gate unchanged."""
    from .score_training import protocol

    plan = protocol()
    metrics = report["metrics"]
    new, old = metrics["candidate"], metrics["champion"]
    if (
        checksum != report["checksum"]
        or not reason
        or not reason.strip()
        or len(reason) > 500
        or report["promotion_eligible"]
        or report["train_matches"] < plan["min_train_matches"]
        or report["test_matches"] < plan["min_test_matches"]
        or min(report["test_radiant_wins"], report["test_matches"] - report["test_radiant_wins"])
        < plan["min_test_per_class"]
        or not (
            new["logloss"] < old["logloss"]
            and new["brier"] < old["brier"]
            and new["accuracy"] > old["accuracy"]
        )
    ):
        raise ValueError("invalid experimental review or no improvement over champion")
    return {
        "report_checksum": checksum,
        "reason": reason.strip(),
        "promotion_eligible": False,
        "logloss_not_beaten": [
            k for k in plan["comparators"] if new["logloss"] >= metrics[k]["logloss"]
        ],
    }


def activate(
    storage,
    directory,
    candidate,
    expected_champion,
    tracking_uri,
    *,
    reviewed_checksum=None,
    reason=None,
):
    model, report = _review(directory)
    review = None
    if reviewed_checksum is not None or reason is not None:
        review = _manual_review(report, reviewed_checksum, reason)
    elif not report["promotion_eligible"]:
        raise ValueError("candidate failed holdout promotion criteria")
    if (
        candidate != model["release_id"]
        or expected_champion != report["champion_release_id"]
        or expected_champion == candidate
    ):
        raise ValueError("candidate or compared champion mismatch")
    with storage.connect() as c:
        row = _registered(c, candidate)
        tracking = _match(row, model, report, tracking_uri)
    client = _client(tracking_uri)
    _verify_registry(client, tracking, model, report)
    result = _switch(
        storage, client, expected_champion, candidate, tracking, row["report"], review=review
    )
    if review:
        client.set_model_version_tag(
            NAME, tracking["version"], "activation_method", "manual_experimental"
        )
        client.set_model_version_tag(NAME, tracking["version"], "review_reason", review["reason"])
        result["manual_review"] = review
    return result


def rollback(storage, expected_champion, tracking_uri):
    with storage.connect() as c:
        event = c.execute(
            "SELECT * FROM model_activation_events WHERE operation='EXPERIMENTAL_ACTIVATION' "
            "AND release_id=%s ORDER BY id DESC LIMIT 1",
            (expected_champion,),
        ).fetchone()
        if not event or event["evidence"]["policy"] != POLICY:
            raise ValueError("no recorded score activation")
        target = event["previous_release_id"]
        row = _registered(c, target)
    if not row or ModelBundle.from_dict(row["bundle"]).release_id != target:
        raise ValueError("missing rollback target")
    publication = row["report"]
    check_signed(publication)
    tracking = publication["tracking"]
    if tracking["tracking_uri"] != tracking_uri or row["mlflow_run_id"] != tracking["run_id"]:
        raise ValueError("rollback registry mismatch")
    client = _client(tracking_uri)
    _verify_registry(client, tracking, row["bundle"])
    return _switch(storage, client, expected_champion, target, tracking, publication, rollback=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=["register", "activate", "rollback"])
    parser.add_argument("--directory", type=Path)
    parser.add_argument("--candidate")
    parser.add_argument("--expected-champion")
    parser.add_argument(
        "--reviewed-checksum", help="Explicit experimental review of this exact report"
    )
    parser.add_argument(
        "--reason", help="Public rationale stored in the activation event and registry"
    )
    parser.add_argument("--tracking-uri", required=True)
    args = parser.parse_args()
    if args.command != "activate" and (args.reviewed_checksum or args.reason):
        parser.error("review arguments apply only to activate")
    if args.command != "rollback" and not args.directory:
        parser.error("--directory is required")
    if args.command != "register" and not args.expected_champion:
        parser.error("--expected-champion is required")
    if args.command == "activate" and not args.candidate:
        parser.error("--candidate is required")
    storage = Storage(Settings.from_env().database_url)
    if args.command == "register":
        result = register(storage, args.directory, args.tracking_uri)
    elif args.command == "activate":
        result = activate(
            storage,
            args.directory,
            args.candidate,
            args.expected_champion,
            args.tracking_uri,
            reviewed_checksum=args.reviewed_checksum,
            reason=args.reason,
        )
    else:
        result = rollback(storage, args.expected_champion, args.tracking_uri)
    print(json.dumps(result))


if __name__ == "__main__":
    main()
