"""Tests for the checkpoint key namespace shared by the org view and metrics."""

from __future__ import annotations

import pytest

from sf2loki.state import org_view


@pytest.mark.parametrize(
    ("key", "expected"),
    [
        ("org=prod:pubsub:x", ("prod", "pubsub:x")),
        ("pubsub:x", ("", "pubsub:x")),
        ("org=a-b_1:apexlog", ("a-b_1", "apexlog")),
        ("pubsub:org=prod:x", ("", "pubsub:org=prod:x")),
        ("org=:pubsub:x", ("", "org=:pubsub:x")),
        ("org=bad.name:apexlog", ("", "org=bad.name:apexlog")),
    ],
)
def test_split_org_key(key: str, expected: tuple[str, str]) -> None:
    assert org_view.split_org_key(key) == expected
