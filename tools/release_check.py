from __future__ import annotations

import argparse
import hashlib
import json
import re
import tarfile
import zipfile
from pathlib import Path
from typing import Any

FORBIDDEN_BYTES = (
    b"TOP-SECRET",
    b"resume-token-forbidden",
    b"voiceweave-local-secret",
    b"555-123-4567",
    b"a@b.example",
)
SECRET_PATTERNS = (
    re.compile(rb'"resume_token"\s*:\s*"[A-Za-z0-9_-]{16,}"'),
    re.compile(rb"VOICEWEAVE_SERVER_SECRET\s*=\s*[^\s]+"),
)
EXCLUDED_PACKAGE_PARTS = {"runs", ".venv", ".package-venv", "__pycache__", ".uv-cache"}


def digest(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def package_names(path: Path) -> list[str]:
    if path.suffix == ".whl":
        with zipfile.ZipFile(path) as archive:
            return archive.namelist()
    with tarfile.open(path, "r:gz") as archive:
        return archive.getnames()


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--demo", type=Path, required=True)
    parser.add_argument("--bench", type=Path, required=True)
    parser.add_argument("--dist", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()

    scan_roots = (args.demo, args.bench)
    scan_files = [path for root in scan_roots for path in root.rglob("*") if path.is_file()]
    wheel = next(args.dist.glob("*.whl"))
    scan_files.append(wheel)
    findings: list[dict[str, Any]] = []
    for path in scan_files:
        data = path.read_bytes()
        forbidden_values = (b"voiceweave-local-secret",) if path == wheel else FORBIDDEN_BYTES
        for value in forbidden_values:
            if value in data:
                findings.append({"file": str(path), "rule": value.decode("ascii")})
        for pattern in SECRET_PATTERNS:
            if pattern.search(data):
                findings.append({"file": str(path), "rule": pattern.pattern.decode("ascii")})

    archives = sorted((*args.dist.glob("*.whl"), *args.dist.glob("*.tar.gz")))
    package_findings: list[dict[str, str]] = []
    package_records = []
    for archive in archives:
        names = package_names(archive)
        for name in names:
            parts = set(Path(name).parts)
            forbidden = sorted(parts & EXCLUDED_PACKAGE_PARTS)
            if forbidden:
                package_findings.append(
                    {"archive": archive.name, "member": name, "rule": forbidden[0]}
                )
        if archive.suffix == ".whl" and any("/tests/" in f"/{name}/" for name in names):
            package_findings.append(
                {"archive": archive.name, "member": "tests", "rule": "tests_in_wheel"}
            )
        package_records.append(
            {
                "file": archive.name,
                "sha256": digest(archive),
                "bytes": archive.stat().st_size,
                "members": len(names),
            }
        )

    result = {
        "schema_version": 1,
        "ok": not findings and not package_findings,
        "privacy": {
            "files_scanned": len(scan_files),
            "bytes_scanned": sum(path.stat().st_size for path in scan_files),
            "findings": findings,
        },
        "package": {"archives": package_records, "findings": package_findings},
    }
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0 if result["ok"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
