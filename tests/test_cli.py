"""Tests for the CLI entrypoint and its offline configuration diagnostics."""

from __future__ import annotations

import importlib.util
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Never
from unittest.mock import AsyncMock, Mock

import pytest
import respx
from opentelemetry.exporter.otlp.proto.http.metric_exporter import OTLPMetricExporter

from sf2loki.app import App
from sf2loki.cli import main

if TYPE_CHECKING:
    from sf2loki.config import Config


def _valid_config(tmp_path: Path) -> Path:
    key = tmp_path / "key.pem"
    key.write_text("PK")
    p = tmp_path / "config.yaml"
    p.write_text(
        f"""
salesforce:
  client_id: cid
  username: svc@example.com
  private_key_file: {key}
sources:
  pubsub:
    enabled: false
sink:
  loki:
    url: http://loki:3100/loki/api/v1/push
""".lstrip()
    )
    return p


@pytest.mark.parametrize(("provider", "key_field"), [("s3", "key"), ("gcs", "object_name")])
def test_check_object_lease_reports_missing_extra_before_creating_clients(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    provider: str,
    key_field: str,
) -> None:
    path = _valid_config(tmp_path)
    with path.open("a") as stream:
        stream.write(f"""
state:
  store: {provider}
  {provider}:
    bucket: state-fixture
coordinate:
  type: {provider}_lease
  {provider}_lease:
    bucket: lease-fixture
    {key_field}: ha/leader.lease
""")

    def missing_spec(name: str) -> None:
        if name == "gcloud.aio.storage":
            msg = "No module named 'gcloud'"
            raise ModuleNotFoundError(msg, name="gcloud")

    monkeypatch.setattr(importlib.util, "find_spec", missing_spec)
    client = Mock(side_effect=AssertionError("configuration check must not construct a client"))
    monkeypatch.setattr("sf2loki.app.httpx.AsyncClient", client)

    assert main(["--config", str(path), "--check"]) == 2
    assert f"pip install 'sf2loki[{provider}]'" in capsys.readouterr().err
    client.assert_not_called()


def test_doctor_all_orgs_and_org_are_mutually_exclusive(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as exc:
        main(["doctor", "--org", "example", "--all-orgs"])

    assert exc.value.code == 2
    stderr = capsys.readouterr().err
    assert "usage:" in stderr
    assert "--all-orgs: not allowed with argument --org" in stderr


@pytest.mark.parametrize(
    ("org_args", "org_name", "legacy_fallback", "configured_type"),
    [
        pytest.param(["--org", "emea"], "emea", False, "Report", id="explicit-second"),
        pytest.param(["--org", "prod"], "prod", True, "Login", id="explicit-first"),
        pytest.param([], "prod", True, "Login", id="implicit-first"),
    ],
)
def test_backfill_dispatches_selected_org(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    org_args: list[str],
    org_name: str,
    legacy_fallback: bool,
    configured_type: str,
) -> None:
    key = tmp_path / "key.pem"
    key.write_text("PK")
    path = tmp_path / "config.yaml"
    path.write_text(
        f"""
orgs:
  - name: prod
    salesforce:
      client_id: cid-prod
      username: svc@example.com
      private_key_file: {key}
    sources:
      pubsub:
        enabled: false
      eventlogfile:
        event_types: [Login]
  - name: emea
    salesforce:
      client_id: cid-emea
      username: svc@example.com
      private_key_file: {key}
    sources:
      pubsub:
        enabled: false
      eventlogfile:
        event_types: [Report]
sink:
  loki:
    url: http://loki:3100/loki/api/v1/push
""".lstrip()
    )
    runner = AsyncMock(return_value=0)
    monkeypatch.setattr("sf2loki.backfill.run_backfill", runner)

    assert main(["--config", str(path), "backfill", "--since", "2026-01-01", *org_args]) == 0

    runner.assert_awaited_once()
    assert runner.await_args is not None
    (cfg,) = runner.await_args.args
    assert runner.await_args.kwargs == {
        "org_name": org_name,
        "legacy_fallback": legacy_fallback,
        "since": datetime(2026, 1, 1, tzinfo=UTC),
        "until": None,
        "event_types": None,
        "interval": "Daily",
        "ingest_timestamps": False,
        "concurrency": 2,
        "dry_run": False,
        "json_output": False,
    }
    assert cfg.orgs == []
    assert cfg.salesforce.client_id == f"cid-{org_name}"
    assert [item.name for item in cfg.sources.eventlogfile.event_types] == [configured_type]
    err = capsys.readouterr().err
    assert "multiple orgs configured" in err
    assert f"'{org_name}' only" in err
    assert "--org" in err


def test_backfill_dispatches_explicit_flags_in_single_org_mode(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    runner = AsyncMock(return_value=0)
    monkeypatch.setattr("sf2loki.backfill.run_backfill", runner)

    assert (
        main(
            [
                "--config",
                str(_valid_config(tmp_path)),
                "backfill",
                "--since",
                "2026-01-01",
                "--until",
                "2026-02-01",
                "--event-types",
                "Login, Report",
                "--interval",
                "Hourly",
                "--ingest-timestamps",
                "--concurrency",
                "4",
            ]
        )
        == 0
    )

    runner.assert_awaited_once()
    assert runner.await_args is not None
    flags = runner.await_args.kwargs
    assert flags["org_name"] == ""
    assert flags["since"] == datetime(2026, 1, 1, tzinfo=UTC)
    assert flags["until"] == datetime(2026, 2, 1, tzinfo=UTC)
    assert flags["event_types"] == ["Login", "Report"]
    assert flags["interval"] == "Hourly"
    assert flags["ingest_timestamps"] is True
    assert flags["concurrency"] == 4


@pytest.mark.parametrize("flags", [[], ["--dry-run"], ["--dry-run", "--json"]])
def test_backfill_cli_forwards_preview_flags(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, flags: list[str]
) -> None:
    runner = AsyncMock(return_value=0)
    monkeypatch.setattr("sf2loki.backfill.run_backfill", runner)

    assert (
        main(
            [
                "--config",
                str(_valid_config(tmp_path)),
                "backfill",
                "--since",
                "2026-06-01",
                *flags,
            ]
        )
        == 0
    )
    assert runner.await_count == 1
    assert runner.await_args.kwargs["dry_run"] == ("--dry-run" in flags)
    assert runner.await_args.kwargs["json_output"] == ("--json" in flags)


def test_backfill_json_without_dry_run_is_rejected(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    with respx.mock as http, pytest.raises(SystemExit) as exc:
        main(
            [
                "--config",
                str(_valid_config(tmp_path)),
                "backfill",
                "--since",
                "2026-06-01",
                "--json",
            ]
        )

    assert exc.value.code == 2
    assert "--json requires --dry-run" in capsys.readouterr().err
    assert not http.calls


def test_backfill_reports_missing_s3_extra(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    path = _valid_config(tmp_path)
    blocker = tmp_path / "unused-local"
    blocker.touch()
    state_dir = blocker / "state"
    path.write_text(
        path.read_text() + "state:\n  store: s3\n  s3:\n    bucket: test-bucket\n"
        f"  file:\n    path: {state_dir / 'state.json'}\n"
    )
    find_spec = importlib.util.find_spec
    monkeypatch.setattr(
        importlib.util,
        "find_spec",
        lambda name, *args: None if name == "aiobotocore" else find_spec(name, *args),
    )

    rc = main(
        ["--config", str(path), "backfill", "--since", "2026-06-01", "--event-types", "Login"]
    )

    err = capsys.readouterr().err
    assert rc == 2
    assert "install the extra: pip install 'sf2loki[s3]'" in err
    assert "Traceback" not in err
    assert not state_dir.exists()


def test_backfill_reports_unusable_file_state_directory(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    path = _valid_config(tmp_path)
    state_dir = tmp_path / "not-a-directory"
    state_dir.touch()  # A file at the directory path fails even if pytest runs as root.
    path.write_text(path.read_text() + f"state:\n  file:\n    path: {state_dir / 'state.json'}\n")

    rc = main(
        ["--config", str(path), "backfill", "--since", "2026-06-01", "--event-types", "Login"]
    )

    err = capsys.readouterr().err
    assert rc == 2
    assert len(err.splitlines()) == 1
    assert str(state_dir) in err
    assert "uid" in err
    assert "Traceback" not in err


def test_check_ok_returns_zero(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    rc = main(["--config", str(_valid_config(tmp_path)), "--check"])
    assert rc == 0
    assert "OK" in capsys.readouterr().out


def test_check_starts_no_telemetry_exporter(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    started: list[object] = []

    def record_exporter(*args: object, **kwargs: object) -> None:
        started.append(args)
        raise RuntimeError("no exporter in this test")

    monkeypatch.setattr(OTLPMetricExporter, "__init__", record_exporter)
    path = _valid_config(tmp_path)
    with path.open("a") as stream:
        stream.write("""
service:
  telemetry:
    enabled: true
    endpoint: http://otlp.example/v1/metrics
    auth: none
""")

    rc = main(["--config", str(path), "--check"])

    assert started == []
    assert rc == 0
    assert "OK" in capsys.readouterr().out


@pytest.mark.parametrize(("enabled", "code"), [("true", 2), ("false", 0)])
def test_check_rejects_a_zero_export_interval_when_telemetry_is_on(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], enabled: str, code: int
) -> None:
    """The exporter refuses this value, and --check no longer builds one."""
    path = _valid_config(tmp_path)
    with path.open("a") as stream:
        stream.write(f"""
service:
  telemetry:
    enabled: {enabled}
    endpoint: http://otlp.example/v1/metrics
    auth: none
    export_interval: 0s
""")

    assert main(["--config", str(path), "--check"]) == code
    if code:
        assert "export_interval" in capsys.readouterr().err


def test_check_fails_on_missing_secret(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    p = tmp_path / "bad.yaml"
    p.write_text(
        """
salesforce:
  client_id: cid
  username: svc@example.com
  private_key_file: /does/not/exist.pem
sink:
  loki:
    url: http://loki:3100/loki/api/v1/push
""".lstrip()
    )
    rc = main(["--config", str(p), "--check"])
    assert rc == 2
    assert "FAILED" in capsys.readouterr().err


def test_check_fails_on_source_overlap(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Two sources feeding the same category must fail both entry points."""
    monkeypatch.setattr(App, "run", _unexpected_daemon_start)
    key = tmp_path / "key.pem"
    key.write_text("PK")
    p = tmp_path / "overlap.yaml"
    p.write_text(
        f"""
salesforce:
  client_id: cid
  username: svc@example.com
  private_key_file: {key}
sources:
  pubsub:
    enabled: true
    topics: ["/event/LoginEventStream"]
  eventlog_objects:
    enabled: true
    objects:
      - {{name: LoginEvent}}
sink:
  loki:
    url: http://loki:3100/loki/api/v1/push
""".lstrip()
    )
    rc_check = main(["--config", str(p), "--check"])
    capsys.readouterr()
    rc_run = main(["--config", str(p)])
    assert rc_check == rc_run == 2
    err = capsys.readouterr().err
    assert "overlap" in err.lower()
    assert "Traceback" not in err
    assert len(err.splitlines()) == 1


def _unexpected_daemon_start(_app: App) -> None:
    pytest.fail("invalid wiring must not start the daemon")


def _config_with_static_label(tmp_path: Path, label_key: str) -> Path:
    p = _valid_config(tmp_path)
    p.write_text(p.read_text() + f"    labels: {{{label_key}: synthetic-label-value}}\n")
    return p


@pytest.mark.parametrize("label_key", ["user_id", "event_type", "synthetic-marker"])
def test_run_path_rejects_invalid_static_label(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    label_key: str,
) -> None:
    monkeypatch.setattr(App, "run", _unexpected_daemon_start)
    p = _config_with_static_label(tmp_path, label_key)

    assert main(["--config", str(p)]) == 2

    err = capsys.readouterr().err
    assert "sink.loki.labels" in err
    assert "Traceback" not in err
    assert "synthetic-" not in err
    assert len(err.splitlines()) == 1


def test_backfill_rejects_invalid_static_label_before_network(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    p = _config_with_static_label(tmp_path, "user_id")
    # --config is global. Putting it after backfill would exit 2 in argparse.
    with respx.mock as http:
        rc = main(["--config", str(p), "backfill", "--since", "2026-01-01"])
        assert not http.calls

    assert rc == 2
    err = capsys.readouterr().err
    assert "sink.loki.labels" in err
    assert "Traceback" not in err


@pytest.mark.parametrize("error_type", [RuntimeError, ValueError])
def test_run_path_keeps_unexpected_build_errors_visible(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, error_type: type[Exception]
) -> None:
    def broken_build(_cfg: Config) -> Never:
        raise error_type("broken wiring implementation")

    monkeypatch.setattr(App, "build", broken_build)

    with pytest.raises(error_type, match="broken wiring implementation"):
        main(["--config", str(_valid_config(tmp_path))])


def test_config_example_subcommand_prints_yaml(capsys):
    rc = main(["config", "example"])
    out = capsys.readouterr().out
    assert rc == 0 and "salesforce:" in out


def test_config_schema_subcommand_prints_json(capsys):
    rc = main(["config", "schema"])
    out = capsys.readouterr().out
    assert rc == 0 and '"title": "Config"' in out


def test_version_flag_prints_version_and_exits_zero(capsys):
    # argparse's action="version" prints to stdout and raises SystemExit(0).
    from sf2loki import __version__

    with pytest.raises(SystemExit) as exc:
        main(["--version"])
    assert exc.value.code == 0
    out = capsys.readouterr().out
    assert out.startswith("sf2loki ")
    # Installed metadata should agree with the in-tree constant.
    assert __version__ in out


def test_run_path_config_error_prints_message_and_exits_2(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """The normal run path must not dump a traceback on bad config (D6a)."""
    p = tmp_path / "bad.yaml"
    p.write_text(
        """
salesforce:
  client_id: cid
  username: svc@example.com
  private_key_file: /does/not/exist.pem
sink:
  loki:
    url: http://loki:3100/loki/api/v1/push
""".lstrip()
    )
    rc = main(["--config", str(p)])
    assert rc == 2
    err = capsys.readouterr().err
    assert "cannot read" in err
    assert "Traceback" not in err


def test_state_show_subcommand_dispatches_and_prints_checkpoints(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    from sf2loki.config import load
    from sf2loki.state.file_store import FileCheckpointStore

    state_path = tmp_path / "state.json"
    p = _valid_config(tmp_path)
    p.write_text(
        p.read_text()
        + f"""
state:
  store: file
  file:
    path: {state_path}
"""
    )
    cfg = load(p)
    store = FileCheckpointStore(cfg.state.file.path)
    import asyncio

    asyncio.run(store.commit("pubsub:/event/A", "42"))
    store.close()

    rc = main(["--config", str(p), "state", "show"])
    out = capsys.readouterr().out
    assert rc == 0
    assert "pubsub:/event/A" in out
    assert "42" in out


def test_state_migration_cli_round_trip(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from io import StringIO

    config = _valid_config(tmp_path)
    state = tmp_path / "state.json"
    with config.open("a", encoding="utf-8") as stream:
        stream.write(f"\nstate:\n  store: file\n  file:\n    path: {state}\n")
    checkpoints = {"pubsub:/event/Test__e": "AAEC", "org=sample:apexlog": '{"ids":[]}'}
    state.write_text(json.dumps({**checkpoints, "__fence_epoch__": "12"}))
    argv = ["--config", str(config), "state"]

    assert main([*argv, "export"]) == 0
    exported = capsys.readouterr()
    assert exported.out == json.dumps(checkpoints, indent=2, sort_keys=True) + "\n"
    assert exported.err == ""

    state.write_text('{"__fence_epoch__": "37"}')
    monkeypatch.setattr("sys.stdin", StringIO(exported.out))
    assert main([*argv, "import", "--if-empty"]) == 0
    imported = capsys.readouterr()
    assert imported.out == "sf2loki: imported 2 checkpoint(s)\n"
    assert imported.err == ""
    assert json.loads(state.read_bytes()) == {**checkpoints, "__fence_epoch__": "37"}


def test_state_show_subcommand_key_glob_arg_is_parsed(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    state_path = tmp_path / "state.json"
    p = _valid_config(tmp_path)
    p.write_text(
        p.read_text()
        + f"""
state:
  store: file
  file:
    path: {state_path}
"""
    )
    rc = main(["--config", str(p), "state", "show", "--key", "no-match-*"])
    out = capsys.readouterr().out
    assert rc == 0
    assert "no checkpoints match" in out


def test_state_set_subcommand_dispatches_and_writes(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    from sf2loki.config import load
    from sf2loki.state.file_store import FileCheckpointStore

    state_path = tmp_path / "state.json"
    p = _valid_config(tmp_path)
    p.write_text(
        p.read_text()
        + f"""
state:
  store: file
  file:
    path: {state_path}
"""
    )
    rc = main(["--config", str(p), "state", "set", "pubsub:/event/A", "99"])
    assert rc == 0
    assert "set pubsub:/event/A = 99" in capsys.readouterr().out

    cfg = load(p)
    store = FileCheckpointStore(cfg.state.file.path, exclusive_lock=False)
    import asyncio

    assert asyncio.run(store.load("pubsub:/event/A")) == "99"


def test_state_delete_subcommand_dispatches_and_removes(tmp_path: Path) -> None:
    import asyncio

    from sf2loki.config import load
    from sf2loki.state.file_store import FileCheckpointStore

    state_path = tmp_path / "state.json"
    p = _valid_config(tmp_path)
    p.write_text(
        p.read_text()
        + f"""
state:
  store: file
  file:
    path: {state_path}
"""
    )
    cfg = load(p)
    store = FileCheckpointStore(cfg.state.file.path)
    asyncio.run(store.commit("pubsub:/event/A", "42"))
    store.close()

    rc = main(["--config", str(p), "state", "delete", "pubsub:/event/A"])
    assert rc == 0

    store2 = FileCheckpointStore(cfg.state.file.path, exclusive_lock=False)
    assert asyncio.run(store2.load("pubsub:/event/A")) is None


def test_state_subcommand_refuses_locked_file_store_unless_force(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    import asyncio

    from sf2loki.config import load
    from sf2loki.state.file_store import FileCheckpointStore

    state_path = tmp_path / "state.json"
    p = _valid_config(tmp_path)
    p.write_text(
        p.read_text()
        + f"""
state:
  store: file
  file:
    path: {state_path}
"""
    )
    cfg = load(p)
    daemon_store = FileCheckpointStore(cfg.state.file.path)
    asyncio.run(daemon_store.commit("k1", "v1"))
    try:
        rc = main(["--config", str(p), "state", "show"])
        err = capsys.readouterr().err
        assert rc != 0
        assert "--force" in err

        rc_forced = main(["--config", str(p), "state", "show", "--force"])
        assert rc_forced == 0
    finally:
        daemon_store.close()


def _ha_state_config(tmp_path: Path, coordinator: str) -> Path:
    path = _valid_config(tmp_path)
    with path.open("a", encoding="utf-8") as config:
        config.write(
            f"""
state:
  store: file
  file:
    path: {tmp_path / "state.json"}
coordinate:
  type: {coordinator}
  file_lease:
    path: {tmp_path / "leader.lease"}
"""
        )
    return path


@pytest.mark.parametrize("coordinator", ["file_lease", "k8s_lease"])
@pytest.mark.parametrize(
    ("command", "forced_state"),
    [
        (("show",), {"test-key": "before"}),
        (("set", "test-key", "after"), {"test-key": "after"}),
        (("delete", "test-key"), {}),
        (("export",), {"test-key": "before"}),
        (("import",), {"test-key": "after"}),
    ],
    ids=["show", "set", "delete", "export", "import"],
)
def test_state_ha_refuses_even_without_a_daemon_flock(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    coordinator: str,
    command: tuple[str, ...],
    forced_state: dict[str, str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncio
    from io import StringIO

    from sf2loki.state.file_store import FileCheckpointStore

    config = _ha_state_config(tmp_path, coordinator)
    state = tmp_path / "state.json"
    daemon_store = FileCheckpointStore(state, exclusive_lock=False)
    asyncio.run(daemon_store.commit("test-key", "before"))
    before = state.read_bytes()
    lock = tmp_path / "state.json.lock"
    assert not lock.exists()

    argv = ["--config", str(config), "state", *command]
    if command == ("import",):
        monkeypatch.setattr("sys.stdin", StringIO(json.dumps(forced_state)))
    rc = main(argv)
    output = capsys.readouterr()

    assert rc == 1
    assert f"coordinate.type={coordinator}" in output.err
    assert "Stop the leader and all standbys" in output.err
    assert "--force" in output.err
    assert output.out == ""
    assert state.read_bytes() == before
    assert not lock.exists()

    if command == ("import",):
        monkeypatch.setattr("sys.stdin", StringIO(json.dumps(forced_state)))
    assert main([*argv, "--force"]) == 0
    forced = capsys.readouterr()
    assert forced.err == ""
    assert json.loads(state.read_bytes()) == forced_state
    assert not lock.exists()  # --force still bypasses the flock
    if command == ("show",):
        assert "test-key\tbefore" in forced.out
        assert state.read_bytes() == before
    if command == ("export",):
        assert json.loads(forced.out) == forced_state
        assert state.read_bytes() == before
    if command == ("import",):
        assert forced.out == "sf2loki: imported 1 checkpoint(s)\n"


@pytest.mark.parametrize(
    ("lease_data", "hint"),
    [
        (None, "file lease looks stale"),
        (b"not a lease", "file lease looks stale"),
        (b"\xff", "file lease looks stale"),
        (b'{"holder":"test-holder","expires_at":"2000-01-01T00:00:00Z"}', "file lease looks stale"),
        (
            b'{"holder":"test-holder","expires_at":"2099-01-01T00:00:00Z"}',
            "expires_at=2099-01-01T00:00:00+00:00",
        ),
    ],
    ids=["missing", "corrupt-json", "invalid-encoding", "expired", "unexpired"],
)
def test_state_ha_file_lease_hint_does_not_disclose_holder(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], lease_data: bytes | None, hint: str
) -> None:
    config = _ha_state_config(tmp_path, "file_lease")
    if lease_data is not None:
        (tmp_path / "leader.lease").write_bytes(lease_data)

    assert main(["--config", str(config), "state", "show"]) == 1
    output = capsys.readouterr()
    assert hint in output.err
    assert "test-holder" not in output.err
    assert "Stop the leader and all standbys" in output.err
    assert output.out == ""


def test_state_subcommand_requires_a_sub_subcommand(tmp_path: Path) -> None:
    """`sf2loki state` with no show/set/delete must be an argparse error, not a crash."""
    with pytest.raises(SystemExit) as exc_info:
        main(["state"])
    assert exc_info.value.code != 0


def test_check_and_run_and_backfill_share_one_config_error_exit_code(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Prod-readiness audit #71 item 4: --check, run, and backfill must all
    report the same exit code for the same bad config (previously 1 vs 2)."""
    p = tmp_path / "bad.yaml"
    p.write_text(
        """
salesforce:
  client_id: cid
  username: svc@example.com
  private_key_file: /does/not/exist.pem
sink:
  loki:
    url: http://loki:3100/loki/api/v1/push
""".lstrip()
    )

    rc_check = main(["--config", str(p), "--check"])
    capsys.readouterr()
    rc_run = main(["--config", str(p)])
    capsys.readouterr()
    rc_backfill = main(["--config", str(p), "backfill", "--since", "2026-01-01"])
    capsys.readouterr()

    assert rc_check == rc_run == rc_backfill == 2


@pytest.mark.parametrize(
    ("event_types", "diagnostics"),
    [
        ("Login,Report'", (repr("Report'"), "[A-Za-z0-9_]+")),
        (r"Login,Report\Export", (repr(r"Report\Export"), "[A-Za-z0-9_]+")),
        ("Login,*", ("'*' cannot be combined",)),
        ("", ("at least 1 character",)),
    ],
    ids=["stray-quote", "stray-backslash", "mixed-wildcard", "empty-flag"],
)
def test_backfill_rejects_invalid_event_types_before_run(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    event_types: str,
    diagnostics: tuple[str, ...],
) -> None:
    # Stop at dispatch even on a regression: the invalid tokens must never
    # enter the backfill runner or reach any outbound call.
    runner = Mock(side_effect=AssertionError("backfill entered with invalid event types"))
    monkeypatch.setattr("sf2loki.backfill.run_backfill", runner)

    rc = main(
        [
            "--config",
            str(_valid_config(tmp_path)),
            "backfill",
            "--since",
            "2026-01-01",
            "--event-types",
            event_types,
        ]
    )

    assert rc == 2
    err = capsys.readouterr().err
    assert "--event-types" in err
    for diagnostic in diagnostics:
        assert diagnostic in err
    runner.assert_not_called()
