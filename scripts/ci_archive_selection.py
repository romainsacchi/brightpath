"""Select archived review tests affected by a CI change."""

import argparse
import json
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
REPLAY_FRAMEWORK = {
    "brightpath/background/reference_signs.py",
    "brightpath/migrations/schema.py",
    "pytest.ini",
    "tests/conftest.py",
    "tests/ci_shard.py",
    "tests/uvek_review_helpers.py",
}
REVIEW_SCRIPTS = ("review_uvek_", "review_clic_", "generate_uvek_", "archive_uvek_", "scope_uvek_")


def archive_targets(root, paths):
    """Return test paths, or None when the change requires a full archive replay."""
    changed_tests = set()
    evidence = set()
    for path in paths:
        name = Path(path).name
        if (
            path in REPLAY_FRAMEWORK
            or path.startswith(("brightpath/data/migrations/uvek/archive/", "tests/fixtures/uvek_archived_"))
            or path.startswith("scripts/")
            and name.startswith(("generate_uvek_", "archive_uvek_", "scope_uvek_"))
        ):
            return None
        if path.startswith("tests/test_") and name.endswith(".py"):
            changed_tests.add(path)
        elif (
            path.startswith("scripts/")
            and name.startswith(REVIEW_SCRIPTS)
            or path.startswith("brightpath/data/export/")
            and name.startswith(("uvek_", "clic_"))
            and ("review." in name or "review_" in name or "evidence" in name)
        ):
            evidence.add(path)

    sources = {
        path.relative_to(root).as_posix(): path.read_text(encoding="utf-8")
        for directory, pattern in (("tests", "test_*.py"), ("scripts", "review_*.py"))
        for path in (root / directory).glob(pattern)
    }

    def dependents(path):
        marker = re.compile(rf"\b{re.escape(Path(path).stem)}\b")
        return {name for name, content in sources.items() if name != path and marker.search(content)}

    matched = set(changed_tests)
    for path in evidence:
        references = dependents(path)
        # Some older ledgers are loaded by computed paths. Don't infer that
        # their absence from the source text means nothing uses them.
        if not references:
            return None
        matched.update(references)

    pending = list(matched)
    while pending:
        references = dependents(pending.pop()) - matched
        matched.update(references)
        pending.extend(references)
    tests = sorted(
        path
        for path in matched
        if path.startswith("tests/")
        and path in sources
        and (
            path.startswith("tests/test_uvek_")
            or "archive_replay" in sources[path]
            or "authored_uvek_review" in sources[path]
        )
    )
    return None if evidence and not tests else tests


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    plan = sub.add_parser("plan")
    plan.add_argument("--all", action="store_true")
    run = sub.add_parser("run")
    run.add_argument("targets")
    run.add_argument("group", type=int)
    args = parser.parse_args()
    if args.command == "plan":
        targets = None if args.all else archive_targets(ROOT, sys.stdin.read().strip("\0").split("\0"))
        print(f"run={'true' if targets is None or targets else 'false'}")
        print(f"groups={[1, 2, 3, 4] if targets is None else [1]}")
        print(f"targets={json.dumps(targets)}")
        return 0

    targets = json.loads(args.targets)
    if targets == []:
        return 0
    command = [sys.executable, "-m", "pytest", "-m", "archive_replay"]
    if targets is None:
        command += ["-p", "tests.ci_shard", "--ci-shard", str(args.group), "4"]
    else:
        command += ["--", *targets]
    status = subprocess.run(command, cwd=ROOT, check=False).returncode
    # A changed module may contain only live tests. A full replay, however,
    # must never report success if it collects no archive tests.
    return 0 if targets is not None and status == 5 else status


if __name__ == "__main__":
    sys.exit(main())
