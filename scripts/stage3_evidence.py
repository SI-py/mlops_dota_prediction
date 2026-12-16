"""Export aggregate stage-3 evidence without publishing individual match rows."""

import argparse
import hashlib
import json
from collections import Counter
from pathlib import Path

from dotapulse.audit import atomic_json
from dotapulse.contracts import canonical_hash
from dotapulse.data_profile import profile_matches


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--job", type=Path, required=True)
    parser.add_argument("--dataset", type=Path, required=True)
    parser.add_argument("--collection", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    read = lambda path: json.loads(path.read_text())
    inputs = read(args.job / "input.json")
    output = args.job / "output"
    report = read(output / "research_report.json")
    publication = read(output / "publication_report.json")
    ready = read(output / "READY.json")
    if ready["input_checksum"] != inputs["checksum"]:
        raise ValueError("job input/output mismatch")
    for name, digest in ready["files"].items():
        if hashlib.sha256((output / name).read_bytes()).hexdigest() != digest:
            raise ValueError("job artifact checksum mismatch")
    data_bytes = args.dataset.read_bytes()
    if hashlib.sha256(data_bytes).hexdigest() != inputs["dataset"]["content_sha256"]:
        raise ValueError("dataset content checksum mismatch")
    rows = json.loads(data_bytes)
    receipts = read(args.collection / "manifest.json")
    selected, hours = set(), Counter()
    for receipt in receipts:
        if not receipt.get("success"):
            continue
        content = (args.collection / receipt["raw_file"]).read_bytes()
        if hashlib.sha256(content).hexdigest() != receipt["sha256"]:
            raise ValueError("collection receipt checksum mismatch")
        for row in json.loads(content)["rows"]:
            selected.add(str(row["match_id"]))
            hours[int(row["start_time"]) // 3600] += 1
    sampled = [r for r in rows if r["match_id"] in selected]
    if len(sampled) != len(selected):
        raise ValueError("collected matches missing from pinned dataset")
    result = {
        "status": "DEVELOPMENT_EVIDENCE_ONLY",
        "quality_claim_permitted": False,
        "holdout_scored": False,
        "dataset": {
            k: v
            for k, v in inputs["dataset"].items()
            if k not in ("matches_path", "source_receipts")
        },
        "collection": read(args.collection / "collection_summary.json"),
        "sampled_matches": profile_matches(sampled),
        "combined_corpus": profile_matches(rows),
        "hour_quota": {
            "occupied_hours": len(hours),
            "minimum": min(hours.values()),
            "maximum": max(hours.values()),
            "short_hours": sum(n < 80 for n in hours.values()),
        },
        "job_key": inputs["job_key"],
        "job_identity": inputs["job_identity"],
        "release_id": publication["release_id"],
        "tracking": publication["tracking"],
        "serving_gate": publication["serving_gate"],
        "research": {
            k: v for k, v in report.items() if k not in ("frozen_baselines", "job_identity")
        },
        "frozen_baselines_hash": canonical_hash(report["frozen_baselines"]),
        "ready_hash": canonical_hash(ready),
        "raw_local_only": True,
    }
    atomic_json(args.output, result)
    print(
        json.dumps(
            {
                "output": str(args.output),
                "sampled": len(sampled),
                "dataset_rows": len(rows),
                "selected": report["development_winner"],
            }
        )
    )


if __name__ == "__main__":
    main()
