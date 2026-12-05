"""Validate archive retention and optional dependencies without opening a bucket."""

from __future__ import annotations

import importlib.util
from typing import TYPE_CHECKING

import pytest
import yaml

from sf2loki.cli import main

if TYPE_CHECKING:
    from importlib.machinery import ModuleSpec
    from pathlib import Path


@pytest.mark.parametrize(
    ("mode", "retain_for", "message"),
    [
        ("none", None, "pip install 'sf2loki[s3]'"),
        ("compliance", "2d", "pip install 'sf2loki[s3]'"),
        ("compliance", None, "retain_for"),
    ],
    ids=["bucket-default", "explicit-lock", "missing-lock-duration"],
)
def test_archive_config_check_fails_before_storage_access(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    mode: str,
    retain_for: str | None,
    message: str,
) -> None:
    real_find_spec = importlib.util.find_spec

    def find_spec(name: str, package: str | None = None) -> ModuleSpec | None:
        return None if name == "aiobotocore" else real_find_spec(name, package)

    monkeypatch.setattr(importlib.util, "find_spec", find_spec)
    path = tmp_path / "config.yaml"
    path.write_text(
        yaml.safe_dump(
            {
                "salesforce": {
                    "auth_mode": "client_credentials",
                    "login_url": "https://salesforce.invalid",
                    "client_id": "fixture-client",
                    "client_secret": "fixture-secret",
                },
                "state": {"file": {"path": str(tmp_path / "state.json")}},
                "sink": {
                    "loki": {"url": "https://loki.invalid/push"},
                    "archive": {
                        "bucket": "example-archive",
                        "object_lock_mode": mode,
                        "retain_for": retain_for,
                    },
                },
            }
        ),
        encoding="utf-8",
    )
    result = main(["--config", str(path), "--check"])
    captured = capsys.readouterr()
    output = captured.out + captured.err
    assert result == 2, output
    assert "fixture-secret" not in output
    assert message in output
    assert not (tmp_path / "state.json").exists()
