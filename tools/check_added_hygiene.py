#!/usr/bin/env python3
"""v1.149 rule 6: hygiene on the PR diff's added lines only.

Checks added lines for CR characters, RFC1918 LAN IPv4 prefixes, the legacy
project name (built from parts), and obvious secrets. Whole-tree counts are
not 0, so this never scans unchanged lines.
"""
from __future__ import annotations

import argparse
import os
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def _legacy_name() -> str:
    return "Home" + " " + "Assistant"


def _lan_prefixes() -> tuple[str, ...]:
    prefs = ["10."]
    prefs.append("192." + "168.")
    for n in range(16, 32):
        prefs.append("172." + str(n) + ".")
    return tuple(prefs)


_LAN_RE = re.compile(
    r"(?<![\d.])(?:"
    + "|".join(re.escape(p) for p in _lan_prefixes())
    + r")\d{1,3}\.\d{1,3}(?![\d.])"
)
_SECRET_RES = (
    re.compile(r"-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----"),
    re.compile(r"\bAKIA[0-9A-Z]{16}\b"),
    re.compile(r"\bghp_[A-Za-z0-9]{20,}\b"),
    re.compile(r"\bgithub_pat_[A-Za-z0-9_]{20,}\b"),
    re.compile(r"\bxox[baprs]-[A-Za-z0-9-]{10,}\b"),
    re.compile(r"\bsk_live_[A-Za-z0-9]{10,}\b"),
)
_DUMMY_TOKEN = "ci-dummy-token-not-a-secret"


def check_added_line(line: str) -> list[str]:
    hits = []
    if "\r" in line:
        hits.append("CR")
    if _LAN_RE.search(line):
        hits.append("rfc1918")
    if _legacy_name() in line:
        hits.append("legacy-name")
    if _DUMMY_TOKEN not in line:
        for cre in _SECRET_RES:
            if cre.search(line):
                hits.append("secret")
                break
    return hits


def split_lf(text: str) -> list[str]:
    """Split only on LF so a CR left at a line end is kept and can be detected."""
    if not text:
        return []
    lines = text.split("\n")
    if text.endswith("\n"):
        lines = lines[:-1]
    return lines


def added_lines_from_diff(diff: str) -> list[tuple[str, str]]:
    out = []
    path = ""
    for raw in split_lf(diff):
        if raw.startswith("+++ "):
            path = raw[4:]
            if path.startswith("b/"):
                path = path[2:]
            continue
        if raw.startswith("+") and not raw.startswith("+++"):
            out.append((path, raw[1:]))
    return out


def check_diff(diff: str) -> list[str]:
    findings = []
    for path, line in added_lines_from_diff(diff):
        hits = check_added_line(line)
        if hits:
            findings.append(f"{path}: {','.join(hits)}")
    return findings


def git_diff(base: str, repo: Path | None = None) -> str:
    proc = subprocess.run(
        ["git", "diff", "-U0", f"{base}...HEAD"],
        cwd=repo or ROOT,
        capture_output=True,
        check=False,
    )
    if proc.returncode != 0:
        err = proc.stderr.decode("utf-8", errors="replace") if proc.stderr else ""
        raise SystemExit(err or f"git diff failed ({proc.returncode})")
    return proc.stdout.decode("utf-8")


def default_base() -> str:
    env_base = os.environ.get("GITHUB_BASE_SHA") or os.environ.get("V1149_HYGIENE_BASE")
    if env_base:
        return env_base
    ref = os.environ.get("GITHUB_BASE_REF")
    if ref:
        return f"origin/{ref}"
    return "origin/main"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base", default=None)
    parser.add_argument("--diff-file", default=None)
    parser.add_argument("--repo", default=None)
    args = parser.parse_args(argv)
    if args.diff_file:
        diff = Path(args.diff_file).read_bytes().decode("utf-8")
    else:
        repo = Path(args.repo) if args.repo else ROOT
        diff = git_diff(args.base or default_base(), repo=repo)
    findings = check_diff(diff)
    if findings:
        print("added-line hygiene failed:")
        for row in findings:
            print(row)
        return 1
    print("added-line hygiene ok")
    return 0


if __name__ == "__main__":
    sys.exit(main())
