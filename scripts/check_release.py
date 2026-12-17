"""Audit and optionally build a reproducible, allowlisted standalone release ZIP.

Uses only Python's standard library. Never reads .local, credentials, or raw data.
This is a candidate hygiene check, not a proof of absence of every possible secret.
"""

import argparse
import hashlib
import json
import re
import stat
import sys
import zipfile
from pathlib import Path

ROOT_FILES = {
    "README.md",
    "Dockerfile",
    "Dockerfile.pipeline",
    "Dockerfile.airflow",
    "docker-compose.yml",
    ".dockerignore",
    ".gitignore",
    "pyproject.toml",
    "requirements.lock",
    "requirements-pipeline.lock",
    "uv.lock",
}
ARTIFACTS = {
    "bootstrap_model.json",
    "patch_calendar.json",
    "stage14_transfer_model.json",
    "stage14_transfer_report.json",
    "stage3_prospective_candidate.json",
    "stage3_prospective_holdout.json",
    "stage3_research_protocol.json",
    "stage9_state_model.json",
    "score_v3.json",
    "score_protocol.json",
    "score_evaluation.json",
}
TREES = {
    "src": {".py", ".sql"},
    "src/dotapulse/web": {".html", ".css", ".js", ".json", ".svg", ".png", ".md"},
    "src/dotapulse/web/assets/fonts": {".woff2", ".txt"},
    "src/dotapulse/web/assets/swagger-ui": {"", ".txt"},
    "tests": {".py", ".cjs"},
    "scripts": {".py", ".sh"},
    "airflow": {".py", ".sh", ".md"},
    "dbt": {".py", ".sql", ".yml", ".yaml"},
    "monitoring": {".yml", ".yaml", ".json", ".md"},
    ".github/workflows": {".yml", ".yaml"},
}
SKIP = {
    ".git",
    ".local",
    ".venv",
    "venv",
    "__pycache__",
    ".pytest_cache",
    ".ruff_cache",
    "target",
    "logs",
    "dbt_packages",
    "raw",
    "private",
    "datasets",
    "dist",
    "node_modules",
}
LOCAL_PASSWORDS = {
    "pulse_local",
    "scorer_local",
    "airflow_local",
    "mlflow_local",
    "clickhouse_local",
    "grafana_local",
    "local-dotapulse-airflow-only",
}
MAX_FILE = 5 * 1024 * 1024
SWAGGER_BUNDLE = "src/dotapulse/web/assets/swagger-ui/swagger-ui-bundle.js"
SWAGGER_BUNDLE_SHA256 = "b164c5a22535e40dae08c00271674a67e437ec195098c55fcedf8ffac7ac3c88"
SECRET_PATTERNS = [
    re.compile(r"-----BEGIN (?:RSA |EC |OPENSSH )?PRIVATE KEY-----"),
    re.compile(r"\b(?:ghp_|github_pat_|gho_|ghs_)[A-Za-z0-9_]{20,}"),
    re.compile(r"\bAKIA[A-Z0-9]{16}\b"),
    re.compile(r"\bsk-[A-Za-z0-9_-]{32,}"),
]
URL_PASSWORD = re.compile(r"[a-z][a-z0-9+.-]*://[^\s/:@]+:([^\s/@]+)@", re.IGNORECASE)

# Literal quoted assignments and bare YAML values; expressions/env lookups are not secrets.
CREDENTIAL_ASSIGNMENT = re.compile(
    r"\b[A-Z_]*(?:PASSWORD|API_KEY|ACCESS_TOKEN|SECRET_KEY)[\"']?\s*[:=](?!-)\s*"
    r"(?:[\"']([^\"'\n]*)[\"']|([A-Za-z0-9_-]+)(?=\s*[,}\n]|$))",
    re.IGNORECASE,
)


def candidates(root):
    """Walk only public trees; symlinks are refused rather than followed."""
    for name in sorted(ROOT_FILES):
        path = root / name
        if not path.exists():
            raise ValueError(f"missing required file: {name}")
        yield path
    if (root / "artifacts").is_symlink():
        raise ValueError("symlink artifact directory refused")
    for name in sorted(ARTIFACTS):
        path = root / "artifacts" / name
        if not path.is_file():
            raise ValueError(f"missing model or protocol: {name}")
        yield path
    for name, extensions in TREES.items():
        directory = root / name
        if directory.is_symlink():
            raise ValueError(f"symlink directory refused: {name}")
        if not directory.exists():
            continue
        pending = [directory]
        while pending:
            for path in sorted(pending.pop().iterdir()):
                if path.name in SKIP or path.name.startswith(".env"):
                    continue
                if path.is_symlink():
                    raise ValueError(f"symlink refused: {path.relative_to(root)}")
                if path.is_dir():
                    pending.append(path)
                elif (
                    path.suffix in extensions
                    or path.relative_to(root).as_posix() == "monitoring/rules/tests.test"
                ):
                    yield path


def audit(root):
    files = {}
    for path in candidates(root):
        relative = path.relative_to(root).as_posix()
        if path.is_symlink() or not path.is_file():
            raise ValueError(f"not a regular public file: {relative}")
        if any(part in SKIP or part.startswith(".env") for part in path.relative_to(root).parts):
            raise ValueError(f"forbidden path: {relative}")
        if path.stat().st_size > MAX_FILE:
            raise ValueError(f"file exceeds 5 MiB limit: {relative}")
        data = path.read_bytes()
        # Upstream includes example password fields. Trust only the exact npm release bytes.
        if relative == SWAGGER_BUNDLE:
            if hashlib.sha256(data).hexdigest() != SWAGGER_BUNDLE_SHA256:
                raise ValueError(f"unexpected Swagger UI bundle: {relative}")
            files[relative] = data
            continue
        if path.suffix == ".woff2" and (
            data[:4] != b"wOF2" or int.from_bytes(data[8:12], "big") != len(data)
        ):
            raise ValueError(f"invalid WOFF2 font: {relative}")
        if path.suffix not in {".png", ".woff2"}:
            content = data.decode("utf-8")
            if any(pattern.search(content) for pattern in SECRET_PATTERNS):
                raise ValueError(f"possible credential in {relative}; value not printed")
            for match in CREDENTIAL_ASSIGNMENT.finditer(content):
                value = match[1] if match[1] is not None else match[2]
                if value and value not in LOCAL_PASSWORDS and not value.startswith(("{{", "${")):
                    raise ValueError(
                        f"unapproved literal credential in {relative}; value not printed"
                    )
            for match in URL_PASSWORD.finditer(content):
                if match[1] not in LOCAL_PASSWORDS:
                    raise ValueError(f"unapproved URL credential in {relative}; value not printed")
        if path.suffix == ".json":
            json.loads(data)
        files[relative] = data
    return dict(sorted(files.items()))


def package(files, output):
    manifest = {
        "format": "dotapulse-source-candidate-v1",
        "files": {
            name: {"sha256": hashlib.sha256(data).hexdigest(), "bytes": len(data)}
            for name, data in files.items()
        },
    }
    entries = dict(files)
    entries["RELEASE_MANIFEST.json"] = (
        json.dumps(manifest, indent=2, sort_keys=True) + "\n"
    ).encode()
    output.parent.mkdir(parents=True, exist_ok=True)
    # Exclusive creation prevents accidentally overwriting a previous evidence artifact.
    with output.open("xb") as stream, zipfile.ZipFile(stream, "w", zipfile.ZIP_DEFLATED) as archive:
        for name, data in sorted(entries.items()):
            info = zipfile.ZipInfo(name, date_time=(2020, 1, 1, 0, 0, 0))
            info.create_system = 3
            info.external_attr = (stat.S_IFREG | 0o644) << 16
            info.compress_type = zipfile.ZIP_DEFLATED
            archive.writestr(info, data)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--output", type=Path, help="new ZIP path; never overwrites existing files")
    args = parser.parse_args()
    try:
        files = audit(args.root.resolve())
        if args.output:
            if args.output.suffix.lower() != ".zip":
                raise ValueError("output must end in .zip")
            package(files, args.output)
        print(
            json.dumps(
                {
                    "status": "ok",
                    "files": len(files),
                    "bytes": sum(map(len, files.values())),
                    "output": str(args.output) if args.output else None,
                }
            )
        )
    except (ValueError, OSError, UnicodeError) as exc:
        print(f"release audit failed: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
