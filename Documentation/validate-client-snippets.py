#!/usr/bin/env python3
# Copyright (c) Cratis. All rights reserved.
# Licensed under the MIT license. See LICENSE file in the project root for full license information.

"""Validate the Go snippets the shared Chronicle documentation shows in its language tabs.

Every snippet file holds fenced code. A ``go`` fence that carries its own ``import`` block is compiled against this
module: the snippet and the snippets it depends on (``DEPENDENCIES``) are merged into one throwaway package, so a
snippet may use a type another snippet declares, exactly as the page it appears on reads. A ``go`` fence without an
``import`` block is an excerpt of a compiled example; its text must appear in a Go source file of this repository.
``shell`` fences are allowed for installation steps. A ``text`` fence is allowed only as an explicit unsupported or
not-applicable note.

Exit codes: 0 every snippet passed, 1 a snippet failed, 2 the check could not run.
"""

from __future__ import annotations

import re
import shutil
import subprocess
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
SNIPPET_ROOT = REPO_ROOT / "Documentation" / "client-snippets"
WORK_DIR = REPO_ROOT / "zz_docsnippets"
FENCE_RE = re.compile(r"^```([^\s`]*)[^\n]*\n(.*?)^```\s*$", re.DOTALL | re.MULTILINE)
IMPORT_BLOCK_RE = re.compile(r"^import\s*\(\n(.*?)^\)\s*$", re.DOTALL | re.MULTILINE)
IMPORT_LINE_RE = re.compile(r"^import\s+(.+)$", re.MULTILINE)
NOTE_MARKERS = ("does not support this workflow yet", "does not apply to the Go client")
SETUP_LANGUAGES = {"shell", "sh", "bash"}

# A snippet that uses a name another snippet declares compiles together with that snippet.
DEPENDENCIES: dict[str, list[str]] = {
    "tutorial/first-event/append": ["tutorial/first-event/book-added", "tutorial/first-event/book-id"],
    "events/observing-appends/wait-for-completion-append": ["tutorial/first-event/book-added"],
    "tutorial/read-model/book": ["tutorial/first-event/book-added", "tutorial/read-model/a-events"],
    "tutorial/read-model/borrowed-book": ["tutorial/read-model/a-events"],
    "tutorial/read-model/query": [
        "tutorial/first-event/book-added",
        "tutorial/read-model/a-events",
        "tutorial/read-model/book",
    ],
    "tutorial/read-model/borrowed-books-query": ["tutorial/read-model/a-events", "tutorial/read-model/borrowed-book"],
    "tutorial/reacting/once-only": ["tutorial/read-model/a-events", "tutorial/reacting/waitlist-notifier"],
    "tutorial/reacting/side-effect": [
        "tutorial/read-model/a-events",
        "tutorial/reacting/waitlist-notifier",
        "tutorial/reacting/notification-sent-event",
    ],
    "tutorial/reacting/explicit-append": [
        "tutorial/read-model/a-events",
        "tutorial/reacting/waitlist-notifier",
        "tutorial/reacting/notification-sent-event",
    ],
    "tutorial/reacting/reading-state": [
        "tutorial/first-event/book-added",
        "tutorial/read-model/a-events",
        "tutorial/read-model/book",
        "tutorial/reacting/waitlist-notifier",
    ],
    "tutorial/reacting/waitlist-notifier": ["tutorial/read-model/a-events"],
    "site-concepts/event-store/book-history-reader": ["site-concepts/event-store/lending-service"],
    "site-concepts/event-sourcing/account-service": ["site-concepts/event-sourcing/events"],
    "site-concepts/projections-and-read-models/model-bound": ["site-concepts/projections-and-read-models/events"],
    "site-concepts/projections-and-read-models/fluent-projection": ["site-concepts/projections-and-read-models/events"],
    "site-concepts/projections-and-read-models/get-instance": [
        "site-concepts/projections-and-read-models/events",
        "site-concepts/projections-and-read-models/model-bound",
    ],
}


def snippet_files() -> list[Path]:
    return sorted(path for path in SNIPPET_ROOT.rglob("*") if path.suffix in {".md", ".mdx"})


def key_of(path: Path) -> str:
    return path.relative_to(SNIPPET_ROOT).with_suffix("").as_posix()


def fences(path: Path) -> list[tuple[str, str]]:
    return [(language, code) for language, code in FENCE_RE.findall(path.read_text(encoding="utf-8"))]


def split_imports(code: str) -> tuple[list[str], str]:
    imports: list[str] = []
    for block in IMPORT_BLOCK_RE.findall(code):
        imports.extend(line.strip() for line in block.splitlines() if line.strip())
    body = IMPORT_BLOCK_RE.sub("", code)
    for line in IMPORT_LINE_RE.findall(body):
        imports.append(line.strip())
    body = IMPORT_LINE_RE.sub("", body)
    return imports, body.strip()


def go_code(path: Path) -> str | None:
    blocks = [code for language, code in fences(path) if language == "go"]
    return "\n".join(blocks) if blocks else None


def normalise(text: str) -> str:
    return re.sub(r"\s+", "", text)


def repository_go_text() -> str:
    parts = []
    for source in REPO_ROOT.rglob("*.go"):
        if "zz_docsnippets" in source.parts or "node_modules" in source.parts:
            continue
        parts.append(source.read_text(encoding="utf-8", errors="ignore"))
    return normalise("\n".join(parts))


def check_shape(path: Path, problems: list[str]) -> None:
    blocks = fences(path)
    if not blocks:
        problems.append(f"{path.relative_to(REPO_ROOT)}: must contain a fenced block")
        return
    for language, code in blocks:
        if language == "go" or language in SETUP_LANGUAGES:
            continue
        if language == "text" and any(marker in code for marker in NOTE_MARKERS):
            continue
        problems.append(f"{path.relative_to(REPO_ROOT)}: unexpected {language or 'unlabelled'} fence")


def main() -> int:
    if shutil.which("go") is None:
        print("could not run: the go toolchain is not installed", file=sys.stderr)
        return 2

    files = snippet_files()
    by_key = {key_of(path): path for path in files}
    problems: list[str] = []
    for path in files:
        check_shape(path, problems)

    corpus = None
    units: dict[str, str] = {}
    for key, path in by_key.items():
        code = go_code(path)
        if code is None:
            continue
        imports, _ = split_imports(code)
        if not imports:
            corpus = corpus if corpus is not None else repository_go_text()
            if normalise(code) not in corpus:
                problems.append(f"{path.relative_to(REPO_ROOT)}: an import-free excerpt must appear in a repository Go source file")
            continue

        merged_imports: list[str] = []
        bodies: list[str] = []
        for dependency in [*DEPENDENCIES.get(key, []), key]:
            dependency_path = by_key.get(dependency)
            if dependency_path is None:
                problems.append(f"{path.relative_to(REPO_ROOT)}: dependency {dependency} has no snippet file")
                break
            dependency_imports, body = split_imports(go_code(dependency_path) or "")
            for line in dependency_imports:
                if line not in merged_imports:
                    merged_imports.append(line)
            bodies.append(body)
        else:
            import_block = "import (\n" + "\n".join(f"    {line}" for line in merged_imports) + "\n)\n\n"
            units[key] = "package snippet\n\n" + import_block + "\n\n".join(bodies) + "\n"

    if problems:
        print("\n".join(problems))
        return 1

    if WORK_DIR.exists():
        shutil.rmtree(WORK_DIR)
    try:
        for key, source in units.items():
            directory = WORK_DIR / re.sub(r"[^A-Za-z0-9_]", "_", key)
            directory.mkdir(parents=True)
            (directory / "snippet.go").write_text(source, encoding="utf-8")
        if units:
            result = subprocess.run(
                ["go", "vet", "./zz_docsnippets/..."], cwd=REPO_ROOT, capture_output=True, text=True, check=False
            )
            if result.returncode != 0:
                print(result.stdout + result.stderr)
                return 1
    finally:
        shutil.rmtree(WORK_DIR, ignore_errors=True)

    print(f"Checked {len(files)} snippet files ({len(units)} compiled), 0 problem(s).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
