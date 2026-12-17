"""Mirror the fresh-install score history into an empty local MLflow registry."""

import json
from pathlib import Path
from tempfile import TemporaryDirectory

from .config import Settings
from .live_state_release import PACKAGED_SCORE_POLICY, packaged_score, track, validate_publication
from .score_release import ALIAS, NAME, _client, _track, _verify_registry
from .storage import Storage


def seed(storage, uri="http://mlflow:5000"):
    score, publication = packaged_score()
    release = score["release_id"]
    with storage.connect() as c:
        c.execute("SELECT pg_advisory_xact_lock(81024)")
        active = c.execute(
            "SELECT d.release_id,p.report,p.mlflow_run_id FROM model_default d "
            "JOIN model_publications p USING(release_id) WHERE d.id=1"
        ).fetchone()
        if (
            not active
            or active["release_id"] != release
            or active["report"].get("policy") != PACKAGED_SCORE_POLICY
            or active["mlflow_run_id"]
        ):
            return "existing installation or already imported"
        if active["report"] != publication:
            raise ValueError("unexpected packaged publication")
        report = publication["training_report"]
        previous = c.execute(
            "SELECT m.bundle,p.report FROM models m JOIN model_publications p USING(release_id) "
            "WHERE release_id=%s",
            (report["champion_release_id"],),
        ).fetchone()
        v2, transfer = previous["bundle"], previous["report"]
        validate_publication(v2, transfer)
        history = [
            (transfer["parent_model"], transfer["parent_publication"]["training_report"]),
            (v2, transfer),
            (score, report),
        ]
        client = _client(uri)
        # Resume only a prefix of our own three releases. No renumbering or
        # overwriting unrelated versions in a reused registry.
        existing = client.search_model_versions(f"name = '{NAME}'")
        for version in existing:
            number = int(version.version)
            if not (
                1 <= number <= 3
                and version.tags.get("release_id") == history[number - 1][0]["release_id"]
            ):
                raise ValueError("unexpected local score registry history")
        for number, (model, evidence) in enumerate(history, start=1):
            if number == 3:
                tracking = _track(uri, model, evidence)
            else:
                with TemporaryDirectory() as tmp:
                    for name, value in (("model", model), ("report", evidence)):
                        Path(tmp, name + ".json").write_text(json.dumps(value))
                    tracking = track(tmp, model, evidence, uri, policy="packaged_import")
                _verify_registry(client, tracking, model, evidence)
            if int(tracking["version"]) != number:
                raise ValueError("unexpected imported version")
            client.set_tag(tracking["run_id"], "origin", "packaged_import")
            client.set_model_version_tag(NAME, str(number), "origin", "packaged_import")
            c.execute(
                "UPDATE model_publications SET mlflow_run_id=%s "
                "WHERE release_id=%s AND mlflow_run_id IS NULL",
                (tracking["run_id"], model["release_id"]),
            )
        client.set_model_version_tag(NAME, "3", "activation_method", "manual_experimental")
        client.set_model_version_tag(
            NAME, "3", "review_reason", publication["manual_review"]["reason"]
        )
        if (
            c.execute("SELECT release_id FROM model_default WHERE id=1 FOR SHARE").fetchone()[
                "release_id"
            ]
            != release
        ):
            raise ValueError("active release changed during registry import")
        aliases = client.get_registered_model(NAME).aliases
        if ALIAS in aliases and str(aliases[ALIAS]) != "3":
            raise ValueError("refusing to overwrite an existing alias")
        client.set_registered_model_alias(NAME, ALIAS, "3")
        if client.get_model_version_by_alias(NAME, ALIAS).run_id != tracking["run_id"]:
            raise ValueError("local registry verification failed")
        return "imported verified DotaPulseLiveState v3"


if __name__ == "__main__":
    print(seed(Storage(Settings.from_env().database_url)))
