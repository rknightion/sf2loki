"""Pin where `--config` sits in the CLI examples shown in the README and docs.

Only `deadletter list` and `deadletter replay` accept `--config` after the subcommand; every
other subcommand takes it as a global option before the subcommand name, so argparse rejects the
other order.
"""

from __future__ import annotations

import re
import shlex
from pathlib import Path

import pytest

from sf2loki.cli import main

_ROOT = Path(__file__).resolve().parent.parent
_SUBCOMMANDS = {"backfill", "config", "deadletter", "doctor", "state"}
_ACCEPTS_TRAILING_CONFIG = {"deadletter"}
_EXAMPLE = re.compile(r"^\s*(?:\$ )?sf2loki\s.*--config\b")


def _doc_files() -> list[Path]:
    return [_ROOT / "README.md", *sorted((_ROOT / "docs").rglob("*.md"))]


def _misplaced_config_examples() -> list[str]:
    bad: list[str] = []
    for path in _doc_files():
        for number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
            if not _EXAMPLE.match(line):
                continue
            tokens = shlex.split(
                line.replace("$ sf2loki", "sf2loki", 1).rstrip(" \\"), comments=True
            )
            sub = next((i for i, tok in enumerate(tokens) if tok in _SUBCOMMANDS), None)
            if sub is None or tokens[sub] in _ACCEPTS_TRAILING_CONFIG:
                continue
            if "--config" not in tokens[:sub]:
                bad.append(f"{path.relative_to(_ROOT)}:{number}: {line.strip()}")
    return bad


def test_docs_put_config_before_the_subcommand() -> None:
    assert _misplaced_config_examples() == []


def test_cli_rejects_config_after_backfill(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as excinfo:
        main(["backfill", "--config", "config.yaml", "--since", "2026-05-01"])
    assert excinfo.value.code == 2
    assert "unrecognized arguments: --config" in capsys.readouterr().err
