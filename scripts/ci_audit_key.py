"""Fingerprint wheel audits by contents, not wheel ZIP creation metadata."""

import argparse
import hashlib
import json
import os
import platform
from importlib.metadata import distributions
from pathlib import Path
from zipfile import ZipFile

AUDIT_FILES = (
    "scripts/audit_migration_coverage.py",
    "scripts/audit_uvek_2026_routes.py",
    "docs/migration-audit-baseline.json",
    "docs/uvek-2026-audit-baseline.json",
)


def audit_key(wheel, root, environment):
    """Return an exact key for the installed payload, auditors, baselines, and environment."""
    digest = hashlib.sha256()
    with ZipFile(wheel) as archive:
        wheel_files = {name: hashlib.sha256(archive.read(name)).hexdigest() for name in archive.namelist()}
    audit_files = {name: hashlib.sha256((root / name).read_bytes()).hexdigest() for name in AUDIT_FILES}
    digest.update(json.dumps([wheel_files, audit_files, environment], sort_keys=True).encode())
    return digest.hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("wheel", type=Path)
    args = parser.parse_args()
    environment = {
        "python": platform.python_version(),
        "python_implementation": platform.python_implementation(),
        "os": platform.system(),
        "architecture": platform.machine(),
        "image": [os.environ.get("ImageOS"), os.environ.get("ImageVersion")],
        "dependencies": sorted(
            (
                dist.metadata["Name"].lower(),
                dist.version,
                hashlib.sha256((dist.read_text("RECORD") or "").encode()).hexdigest(),
            )
            for dist in distributions()
            if dist.metadata["Name"].lower() != "brightpath"
        ),
    }
    print(f"key={audit_key(args.wheel, Path(__file__).resolve().parents[1], environment)}")


if __name__ == "__main__":
    main()
