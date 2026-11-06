"""Fail when a test asserts a served version other than the FastAPI one."""
from __future__ import annotations

import argparse
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SERVED = re.compile(r'FastAPI\(\s*title="magneto-api",\s*version="(0\.\d+\.\d+)"')
PIN = re.compile(
    r'(?:\["version"\]|\.version)\s*==\s*"(0\.\d+\.\d+)"'
)


def _git_show(rev: str, path: str) -> str | None:
    proc = subprocess.run(
        ["git", "show", f"{rev}:{path}"],
        cwd=ROOT,
        text=True,
        capture_output=True,
    )
    if proc.returncode != 0:
        return None
    return proc.stdout


def _test_paths(rev: str | None) -> list[str]:
    if rev is None:
        return sorted(
            str(p.relative_to(ROOT))
            for p in (ROOT / "tests").rglob("*.py")
        )
    proc = subprocess.run(
        ["git", "ls-tree", "-r", "--name-only", rev, "tests"],
        cwd=ROOT,
        text=True,
        capture_output=True,
        check=True,
    )
    return sorted(
        line for line in proc.stdout.splitlines() if line.endswith(".py")
    )


def _read(rev: str | None, path: str) -> str | None:
    if rev is None:
        file = ROOT / path
        if not file.is_file():
            return None
        return file.read_text()
    return _git_show(rev, path)


def mismatches(rev: str | None) -> tuple[str, list[str]]:
    main = _read(rev, "app/main.py")
    if main is None:
        raise SystemExit("app/main.py is missing")
    found = SERVED.findall(main)
    if len(found) != 1:
        raise SystemExit(
            f"expected one FastAPI version in app/main.py, found {found!r}"
        )
    served = found[0]
    problems: list[str] = []
    for path in _test_paths(rev):
        text = _read(rev, path)
        if text is None:
            continue
        for lineno, line in enumerate(text.splitlines(), start=1):
            if "schema_version" in line:
                continue
            for pin in PIN.findall(line):
                if pin != served:
                    problems.append(
                        f"{path}:{lineno} asserts {pin} but app/main.py serves {served}"
                    )
    return served, problems


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--rev",
        help="git revision to read instead of the working tree",
    )
    args = parser.parse_args()
    served, problems = mismatches(args.rev)
    if not problems:
        print(f"served version pins match {served}")
        return 0
    print(f"served version is {served} in app/main.py", file=sys.stderr)
    print(
        "Update the assertion to that value, or delete it and read app.version.",
        file=sys.stderr,
    )
    print(
        "Do not copy a new literal. pyproject.toml is not the served version.",
        file=sys.stderr,
    )
    for problem in problems:
        print(problem, file=sys.stderr)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
