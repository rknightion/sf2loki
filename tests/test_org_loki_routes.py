"""Per-org Loki configuration at the CLI boundary, with inert destinations."""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml

from sf2loki.cli import main


@pytest.mark.parametrize(
    ("url", "own_credentials", "expected"),
    [
        (None, False, 0),
        ("https://LOKI.invalid:443/other-push", False, 0),
        ("https://separate.invalid/push", True, 0),
        ("https://separate.invalid/push", False, 2),
        ("https://loki.invalid:9443/push", False, 2),
    ],
    ids=["tenant-only", "same-origin", "separate-credentials", "changed-host", "changed-port"],
)
def test_org_loki_route_does_not_inherit_credentials_across_origins(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    url: str | None,
    own_credentials: bool,
    expected: int,
) -> None:
    override = {"tenant_id": "fixture-org-tenant"}
    if url is not None:
        override["url"] = url
    if own_credentials:
        override["auth_token"] = "fixture-org-token"
    path = tmp_path / "deployment.yaml"
    path.write_text(
        yaml.safe_dump(
            {
                "sink": {
                    "loki": {
                        "url": "https://loki.invalid/push",
                        "tenant_id": "fixture-shared-tenant",
                        "auth_token": "fixture-shared-token",
                    }
                },
                "state": {"file": {"path": str(tmp_path / "state.json")}},
                "orgs": [
                    {
                        "name": "fixture-org",
                        "salesforce": {
                            "auth_mode": "client_credentials",
                            "login_url": "https://salesforce.invalid",
                            "client_id": "fixture-client",
                            "client_secret": "fixture-client-secret",
                        },
                        "sources": {"pubsub": {"enabled": False}},
                        "sink": override,
                    }
                ],
            }
        ),
        encoding="utf-8",
    )
    result = main(["--config", str(path), "--check"])
    captured = capsys.readouterr()
    output = captured.out + captured.err
    assert "fixture-shared-token" not in output
    assert "fixture-org-token" not in output
    assert result == expected, output
    if expected:
        assert "origin" in output.lower()
