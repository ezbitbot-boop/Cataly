#!/usr/bin/env python3
"""Verify repository documentation UTF-8 encoding, relative links, and CHANGELOG structure."""

from __future__ import annotations

import pathlib
import re
import sys
import urllib.parse

ROOT = pathlib.Path(__file__).resolve().parents[1]

UTF8_GLOBS = (
    "README.md",
    "README.ko.md",
    "CONTRIBUTING.md",
    "CHANGELOG.md",
    "DESIGN.md",
    "docs/**/*.md",
    "spec/**/*.md",
    "release-notes/**/*.md",
    ".github/**/*.md",
    ".github/**/*.yml",
    ".github/**/*.yaml",
)

LINK_CHECK_FILES = (
    "README.md",
    "README.ko.md",
    "CONTRIBUTING.md",
    "CHANGELOG.md",
    "docs/**/*.md",
    ".github/**/*.md",
)

MD_LINK_RE = re.compile(r"!?\[[^\]]*\]\(([^)\s]+)(?:\s+[\"'][^\"']*[\"'])?\)")
HTML_LINK_RE = re.compile(r"""(?:href|src)\s*=\s*["']([^"']+)["']""")
FENCE_RE = re.compile(r"^\s*(`{3,}|~{3,})")


def collect(patterns: tuple[str, ...]) -> list[pathlib.Path]:
    found: dict[pathlib.Path, None] = {}
    for pattern in patterns:
        if "*" in pattern:
            for path in sorted(ROOT.glob(pattern)):
                if path.is_file():
                    found[path] = None
        else:
            path = ROOT / pattern
            if path.is_file():
                found[path] = None
    return list(found.keys())


def strip_fenced_blocks(text: str) -> str:
    out: list[str] = []
    in_fence = False
    fence_char = ""
    fence_len = 0
    for line in text.splitlines():
        match = FENCE_RE.match(line)
        if match:
            marker = match.group(1)
            if not in_fence:
                in_fence = True
                fence_char = marker[0]
                fence_len = len(marker)
            elif marker[0] == fence_char and len(marker) >= fence_len:
                in_fence = False
            out.append("")
            continue
        out.append("" if in_fence else line)
    return "\n".join(out)


def is_external(target: str) -> bool:
    lower = target.lower()
    return (
        not target
        or target.startswith("#")
        or target.startswith("//")
        or lower.startswith(("http://", "https://", "mailto:", "tel:", "data:", "javascript:"))
        or "{{" in target
        or "<" in target
    )


def check_utf8(errors: list[str]) -> int:
    files = collect(UTF8_GLOBS)
    for path in files:
        try:
            path.read_text(encoding="utf-8")
        except UnicodeDecodeError as exc:
            rel = path.relative_to(ROOT)
            errors.append(f"{rel}: invalid UTF-8 ({exc})")
    return len(files)


def check_links(errors: list[str]) -> int:
    files = collect(LINK_CHECK_FILES)
    checked_links = 0
    for path in files:
        rel = path.relative_to(ROOT)
        try:
            raw = path.read_text(encoding="utf-8")
        except UnicodeDecodeError:
            continue
        body = strip_fenced_blocks(raw)
        for lineno, line in enumerate(body.splitlines(), 1):
            # Ignore inline code spans so example paths in backticks are not parsed as links.
            cleaned = re.sub(r"`[^`]*`", "", line)
            targets = [m.group(1) for m in MD_LINK_RE.finditer(cleaned)]
            targets.extend(m.group(1) for m in HTML_LINK_RE.finditer(cleaned))
            for target in targets:
                target = target.strip()
                if is_external(target):
                    continue
                path_part = urllib.parse.unquote(target.split("#", 1)[0].split("?", 1)[0])
                if not path_part:
                    continue
                checked_links += 1
                resolved = (path.parent / path_part).resolve()
                try:
                    resolved.relative_to(ROOT)
                except ValueError:
                    errors.append(f"{rel}:{lineno}: relative link escapes repository root: {target}")
                    continue
                if not resolved.exists():
                    errors.append(f"{rel}:{lineno}: broken relative link: {target}")
    return checked_links


def check_changelog(errors: list[str]) -> None:
    cargo_toml = (ROOT / "Cargo.toml").read_text(encoding="utf-8")
    pkg_section = cargo_toml.split("[package]", 1)[1].split("\n[", 1)[0]
    match = re.search(r'^version\s*=\s*"([^"]+)"', pkg_section, re.MULTILINE)
    if not match:
        errors.append("Cargo.toml: could not find package version")
        return
    version = match.group(1)

    changelog_path = ROOT / "CHANGELOG.md"
    if not changelog_path.is_file():
        errors.append("CHANGELOG.md: file is missing")
        return
    changelog = changelog_path.read_text(encoding="utf-8")
    if not changelog.startswith("# Changelog\n"):
        errors.append("CHANGELOG.md: must start with '# Changelog'")
    if "\n## Unreleased\n" not in changelog:
        errors.append("CHANGELOG.md: missing '## Unreleased' heading")
    if not re.search(rf"^## {re.escape(version)}(?:\s|$)", changelog, re.MULTILINE):
        errors.append(f"CHANGELOG.md: missing release heading for Cargo.toml version {version}")

    release_note = ROOT / "release-notes" / f"v{version}.md"
    if not release_note.is_file():
        errors.append(f"release-notes/v{version}.md: missing release notes for current version {version}")


def main() -> int:
    errors: list[str] = []
    utf8_count = check_utf8(errors)
    link_count = check_links(errors)
    check_changelog(errors)

    if errors:
        for err in errors:
            print(f"::error::{err}", file=sys.stderr)
        print(f"ci-docs-check: failed with {len(errors)} error(s)", file=sys.stderr)
        return 1

    print(f"ci-docs-check: ok ({utf8_count} files UTF-8 valid, {link_count} relative links verified, CHANGELOG ok)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
