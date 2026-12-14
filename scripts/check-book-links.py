#!/usr/bin/env python3
"""Fail if a relative markdown link in the book or the root docs points nowhere."""

from __future__ import annotations

import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LINK = re.compile(r"!?\[[^\]]*\]\(([^)]+)\)")
ROOTS = [
    ROOT / "docs-book" / "src",
    ROOT / "README.md",
    ROOT / "CONTRIBUTING.md",
    ROOT / "SECURITY.md",
    ROOT / "examples" / "README.md",
    ROOT / "stasisd" / "README.md",
    ROOT / "stasis-wasm" / "README.md",
]


def markdown_files(path: Path) -> list[Path]:
    if path.is_file():
        return [path]
    return sorted(path.rglob("*.md"))


def skip_fences(text: str) -> str:
    parts = text.split("```")
    kept = []
    for index, part in enumerate(parts):
        if index % 2 == 0:
            kept.append(part)
    return "".join(kept)


def check(path: Path) -> list[str]:
    errors = []
    body = skip_fences(path.read_text(encoding="utf-8"))
    for match in LINK.finditer(body):
        raw = match.group(1).strip()
        if not raw or raw.startswith(("#", "http://", "https://", "mailto:")):
            continue
        target = raw.split("#", 1)[0].strip()
        if not target:
            continue
        if target.startswith("<") and target.endswith(">"):
            target = target[1:-1]
        resolved = (path.parent / target).resolve()
        try:
            resolved.relative_to(ROOT)
        except ValueError:
            errors.append(f"{path.relative_to(ROOT)}: link leaves the repo: {raw}")
            continue
        if not resolved.exists():
            errors.append(f"{path.relative_to(ROOT)}: missing {raw}")
    return errors


def main() -> int:
    errors: list[str] = []
    for root in ROOTS:
        for path in markdown_files(root):
            errors.extend(check(path))
    if errors:
        print("\n".join(errors))
        return 1
    print(f"relative links ok ({sum(len(markdown_files(root)) for root in ROOTS)} files)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
