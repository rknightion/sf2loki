from __future__ import annotations

import base64
from datetime import timedelta
from pathlib import Path

import pydantic
import pytest
from pydantic import SecretStr, ValidationError

from sf2loki import config as cfg_mod
from sf2loki.config import (
    Config,
    ConfigError,
    EventLogFileConfig,
    EventLogFileTypeConfig,
    EventLogObjectConfig,
    LokiBatchConfig,
    LokiConfig,
    SalesforceConfig,
    ServiceConfig,
    SourcesConfig,
    TelemetryConfig,
    load,
    telemetry_headers,
)


def _all_config_models():
    seen = set()
    stack = [cfg_mod.Config]
    while stack:
        model = stack.pop()
        if model in seen or not (isinstance(model, type) and issubclass(model, pydantic.BaseModel)):
            continue
        seen.add(model)
        for f in model.model_fields.values():
            ann = f.annotation
            # descend into nested BaseModel annotations (incl. list[Model])
            for candidate in (ann, *getattr(ann, "__args__", ())):
                if isinstance(candidate, type) and issubclass(candidate, pydantic.BaseModel):
                    stack.append(candidate)
    return seen


def test_every_config_field_has_a_description():
    missing = []
    for model in _all_config_models():
        for name, f in model.model_fields.items():
            if not (f.description and f.description.strip()):
                missing.append(f"{model.__name__}.{name}")
    assert not missing, f"fields missing Field(description=...): {sorted(missing)}"


def _write_config(tmp_path: Path, key_file: Path) -> Path:
    p = tmp_path / "config.yaml"
    p.write_text(
        f"""
salesforce:
  client_id: cid
  username: svc@example.com
  private_key_file: {key_file}
sink:
  loki:
    url: http://loki:3100/loki/api/v1/push
    labels:
      environment: test
""".lstrip()
    )
    return p


def test_load_yaml_with_env_override(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    key = tmp_path / "k.pem"
    key.write_text("PK")
    cfg_path = _write_config(tmp_path, key)
    monkeypatch.setenv("SF2LOKI_SERVICE__LOG_LEVEL", "debug")
    cfg = load(cfg_path)
    assert cfg.service.log_level == "debug"  # env wins over YAML default
    assert cfg.salesforce.client_id == "cid"  # YAML value preserved
    assert cfg.sink.loki.labels == {"environment": "test"}


def test_secret_file_resolution(tmp_path: Path) -> None:
    key = tmp_path / "k.pem"
    key.write_text("PKDATA\n")
    cfg = load(_write_config(tmp_path, key))
    assert cfg.salesforce.private_key is not None
    assert cfg.salesforce.private_key.get_secret_value() == "PKDATA"


def test_missing_secret_file_is_fatal(tmp_path: Path) -> None:
    cfg_path = _write_config(tmp_path, tmp_path / "does-not-exist.pem")
    with pytest.raises(ConfigError):
        load(cfg_path)


def _write_client_secret_config(tmp_path: Path, inline_yaml: str, secret_file: Path | None) -> Path:
    cfg_path = tmp_path / "config.yaml"
    file_field = f"  client_secret_file: {secret_file}\n" if secret_file is not None else ""
    cfg_path.write_text(
        "salesforce:\n"
        "  client_id: cid\n"
        "  auth_mode: client_credentials\n"
        "  login_url: https://salesforce.invalid\n"
        f"  client_secret: {inline_yaml}\n"
        f"{file_field}"
        "sink:\n"
        "  loki:\n"
        "    url: http://loki.invalid/loki/api/v1/push\n"
    )
    return cfg_path


@pytest.mark.parametrize(
    ("inline_yaml", "env_override", "expected"),
    [
        ("${TEST_CLIENT_SECRET}", None, "file-placeholder"),
        ('"   "', None, "file-placeholder"),
        ("inline-placeholder", "", "file-placeholder"),
        ("inline-placeholder", " \t", "file-placeholder"),
        ('" inline-placeholder "', None, " inline-placeholder "),
        ("inline-placeholder", " env-placeholder ", " env-placeholder "),
    ],
    ids=["interpolated", "yaml-blank", "env-empty", "env-blank", "yaml-wins", "env-wins"],
)
def test_client_secret_file_precedence(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    inline_yaml: str,
    env_override: str | None,
    expected: str,
) -> None:
    secret_file = tmp_path / "client-secret"
    if expected == "file-placeholder":
        secret_file.write_text("file-placeholder\n")
    # In the nonblank cases a missing file proves it was not read.
    monkeypatch.setenv("TEST_CLIENT_SECRET", "")
    if env_override is not None:
        monkeypatch.setenv("SF2LOKI_SALESFORCE__CLIENT_SECRET", env_override)
    cfg_path = _write_client_secret_config(tmp_path, inline_yaml, secret_file)
    sf = load(cfg_path).resolved_orgs()[0].salesforce
    assert sf.client_secret is not None
    assert sf.client_secret.get_secret_value() == expected


@pytest.mark.parametrize("file_configured", [False, True], ids=["unset", "missing"])
def test_blank_interpolated_client_secret_without_usable_file_is_fatal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, file_configured: bool
) -> None:
    monkeypatch.setenv("TEST_CLIENT_SECRET", "")
    secret_file = tmp_path / "missing-client-secret" if file_configured else None
    cfg_path = _write_client_secret_config(tmp_path, "${TEST_CLIENT_SECRET}", secret_file)
    with pytest.raises(ConfigError) as excinfo:
        load(cfg_path)
    message = str(excinfo.value)
    if secret_file is None:
        assert "salesforce client secret required for auth_mode=client_credentials" in message
    else:
        assert "cannot read salesforce client secret" in message
        assert str(secret_file) in message


@pytest.mark.parametrize("content", ["", " \t\n"], ids=["empty", "whitespace"])
@pytest.mark.parametrize(
    ("file_setting", "label"),
    [
        ("SALESFORCE__PRIVATE_KEY_FILE", "salesforce private key"),
        ("SALESFORCE__CLIENT_SECRET_FILE", "salesforce client secret"),
        ("SINK__LOKI__AUTH_TOKEN_FILE", "loki auth token"),
        ("SERVICE__TELEMETRY__BASIC_AUTH_TOKEN_FILE", "telemetry basic auth token"),
        ("SOURCES__TRANSFORM_SALT_FILE", "transform hash salt"),
    ],
)
def test_blank_secret_file_is_fatal_without_echoing_secrets(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    caplog: pytest.LogCaptureFixture,
    content: str,
    file_setting: str,
    label: str,
) -> None:
    blank_file = tmp_path / "blank-secret"
    blank_file.write_text(content)
    monkeypatch.setenv(f"SF2LOKI_{file_setting}", str(blank_file))
    if file_setting == "SALESFORCE__CLIENT_SECRET_FILE":
        cfg_path = _write_client_secret_config(tmp_path, "''", None)
    else:
        key_file = tmp_path / "key"
        key_file.write_text("private-key-placeholder")
        cfg_path = _write_config(tmp_path, key_file)
    if file_setting == "SERVICE__TELEMETRY__BASIC_AUTH_TOKEN_FILE":
        monkeypatch.setenv("SF2LOKI_SERVICE__TELEMETRY__ENABLED", "true")
        monkeypatch.setenv("SF2LOKI_SERVICE__TELEMETRY__AUTH", "basic")
        monkeypatch.setenv("SF2LOKI_SERVICE__TELEMETRY__BASIC_AUTH_USER", "test-user")
        monkeypatch.setenv(
            "SF2LOKI_SERVICE__TELEMETRY__ENDPOINT", "https://otlp.invalid/v1/metrics"
        )
    with pytest.raises(ConfigError) as excinfo:
        load(cfg_path)
    message = str(excinfo.value)
    assert label in message
    assert str(blank_file) in message
    assert "empty" in message
    out, err = capsys.readouterr()
    assert "private-key-placeholder" not in message + out + err + caplog.text


def test_optional_blank_inline_secrets_without_files_are_absent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    key_file = tmp_path / "key"
    key_file.write_text("private-key-placeholder")
    monkeypatch.setenv("SF2LOKI_SINK__LOKI__AUTH_TOKEN", "")
    monkeypatch.setenv("SF2LOKI_SERVICE__TELEMETRY__BASIC_AUTH_TOKEN", " \t")
    monkeypatch.setenv("SF2LOKI_SOURCES__TRANSFORM_SALT", " \t")

    cfg = load(_write_config(tmp_path, key_file))
    assert cfg.sink.loki.auth_token is None
    assert cfg.service.telemetry.basic_auth_token is None
    assert cfg.sources.transform_salt is None


def test_blank_jwt_private_key_without_file_is_fatal(tmp_path: Path) -> None:
    cfg_path = tmp_path / "config.yaml"
    cfg_path.write_text(
        "salesforce:\n"
        "  client_id: cid\n"
        "  username: service@example.invalid\n"
        '  private_key: "   "\n'
        "sink:\n"
        "  loki:\n"
        "    url: http://loki.invalid/loki/api/v1/push\n"
    )
    with pytest.raises(
        ConfigError, match="salesforce private key required for auth_mode=jwt_bearer"
    ):
        load(cfg_path)


def test_missing_required_field_is_config_error(tmp_path: Path) -> None:
    p = tmp_path / "bad.yaml"
    p.write_text("sink:\n  loki:\n    url: http://x\n")  # no salesforce block
    with pytest.raises(ConfigError):
        load(p)


# --- Duration shorthand (docs/config-reference.md: "5m", "1s", "25s") ------


@pytest.mark.parametrize(
    ("shorthand", "expected"),
    [
        ("5m", timedelta(minutes=5)),
        ("1h", timedelta(hours=1)),
        ("25s", timedelta(seconds=25)),
        ("1h30m", timedelta(hours=1, minutes=30)),
        ("500ms", timedelta(milliseconds=500)),
        ("1d", timedelta(days=1)),
    ],
)
def test_duration_shorthand_parses(shorthand: str, expected: timedelta) -> None:
    cfg = ServiceConfig(shutdown_grace=shorthand)  # type: ignore[arg-type]
    assert cfg.shutdown_grace == expected

    obj = EventLogObjectConfig(name="LoginEvent", poll_interval=shorthand)  # type: ignore[arg-type]
    assert obj.poll_interval == expected


def test_duration_passthrough_for_timedelta_and_iso8601() -> None:
    # Existing forms (timedelta object, ISO-8601, plain seconds) still work.
    assert ServiceConfig(shutdown_grace=timedelta(seconds=9)).shutdown_grace == timedelta(seconds=9)
    assert ServiceConfig(shutdown_grace="PT9S").shutdown_grace == timedelta(seconds=9)  # type: ignore[arg-type]
    assert ServiceConfig(shutdown_grace=9).shutdown_grace == timedelta(seconds=9)  # type: ignore[arg-type]


def test_duration_shorthand_rejects_garbage() -> None:
    with pytest.raises(ValidationError):
        ServiceConfig(shutdown_grace="5x")  # type: ignore[arg-type]


# --- ${ENV} interpolation (docs/config-reference.md: "client_id: ${SF_CLIENT_ID}") -----


def test_env_interpolation_in_yaml(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    key = tmp_path / "k.pem"
    key.write_text("PK")
    p = tmp_path / "config.yaml"
    p.write_text(
        f"""
salesforce:
  client_id: ${{SF_CLIENT_ID}}
  username: svc@example.com
  private_key_file: {key}
sink:
  loki:
    url: ${{LOKI_URL}}
""".lstrip()
    )
    monkeypatch.setenv("SF_CLIENT_ID", "real-client-id")
    monkeypatch.setenv("LOKI_URL", "http://loki:3100/loki/api/v1/push")

    cfg = load(p)

    assert cfg.salesforce.client_id == "real-client-id"
    assert cfg.sink.loki.url == "http://loki:3100/loki/api/v1/push"


def test_env_interpolation_embedded_in_string(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    key = tmp_path / "k.pem"
    key.write_text("PK")
    p = tmp_path / "config.yaml"
    p.write_text(
        f"""
salesforce:
  client_id: cid
  username: svc@example.com
  private_key_file: {key}
sink:
  loki:
    url: https://${{LOKI_HOST}}/loki/api/v1/push
""".lstrip()
    )
    monkeypatch.setenv("LOKI_HOST", "logs-prod-42.grafana.net")

    cfg = load(p)

    assert cfg.sink.loki.url == "https://logs-prod-42.grafana.net/loki/api/v1/push"


def test_env_interpolation_missing_var_is_config_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    key = tmp_path / "k.pem"
    key.write_text("PK")
    p = tmp_path / "config.yaml"
    p.write_text(
        f"""
salesforce:
  client_id: ${{NOT_SET_ANYWHERE}}
  username: svc@example.com
  private_key_file: {key}
sink:
  loki:
    url: http://loki:3100/loki/api/v1/push
""".lstrip()
    )
    monkeypatch.delenv("NOT_SET_ANYWHERE", raising=False)

    with pytest.raises(ConfigError, match="NOT_SET_ANYWHERE"):
        load(p)


# ---------------------------------------------------------------------------
# EventLogFile config (Phase 3)


def test_eventlogfile_config_defaults() -> None:
    cfg = EventLogFileConfig(enabled=True, event_types=["Login"])
    assert cfg.interval == "Hourly"
    # Bare strings coerce to per-type objects (backward compatible).
    assert [t.name for t in cfg.event_types] == ["Login"]
    assert cfg.event_types[0].structured_metadata_fields is None
    assert cfg.event_types[0].labels == []
    assert cfg.poll_interval == timedelta(hours=1)
    assert cfg.lookback == timedelta(hours=24)
    assert cfg.timestamp_column == "TIMESTAMP_DERIVED"
    assert cfg.page_size == 1000
    # Resiliency knobs: settle_window auto-defaults to 5m for the (default) Hourly
    # interval — Hourly blobs can be listed while server-side incomplete (#66);
    # abandon after 24h.
    assert cfg.settle_window == timedelta(minutes=5)
    assert cfg.download_max_age == timedelta(hours=24)


def test_eventlogfile_hourly_settle_window_defaults_and_overrides() -> None:
    # Unset on Hourly (the default interval) → 5m insurance against incomplete blobs.
    hourly = EventLogFileConfig(enabled=True, event_types=["Login"], interval="Hourly")
    assert hourly.settle_window == timedelta(minutes=5)
    # Daily files land long after the day closes → stays 0.
    daily = EventLogFileConfig(enabled=True, event_types=["Login"], interval="Daily")
    assert daily.settle_window == timedelta(0)
    # An explicit value always wins, even 0 on Hourly.
    explicit_zero = EventLogFileConfig(
        enabled=True,
        event_types=["Login"],
        interval="Hourly",
        settle_window="0s",  # type: ignore[arg-type]
    )
    assert explicit_zero.settle_window == timedelta(0)


def test_eventlogfile_resiliency_durations_parse() -> None:
    cfg = EventLogFileConfig(
        enabled=True,
        event_types=["Login"],
        settle_window="5m",  # type: ignore[arg-type]
        download_max_age="48h",  # type: ignore[arg-type]
    )
    assert cfg.settle_window == timedelta(minutes=5)
    assert cfg.download_max_age == timedelta(hours=48)


def test_eventlogfile_rich_per_type_objects() -> None:
    cfg = EventLogFileConfig(
        enabled=True,
        event_types=[
            "Login",
            {
                "name": "ReportExport",
                "structured_metadata_fields": ["REPORT_ID", "OWNER_ID"],
                "labels": ["DELEGATED_USER"],
            },
        ],
    )
    assert [t.name for t in cfg.event_types] == ["Login", "ReportExport"]
    # Bare string -> no overrides (falls back to global at runtime).
    assert cfg.event_types[0].structured_metadata_fields is None
    assert cfg.event_types[0].labels == []
    # Rich object carries per-type sm + label promotion.
    assert cfg.event_types[1].structured_metadata_fields == ["REPORT_ID", "OWNER_ID"]
    assert cfg.event_types[1].labels == ["DELEGATED_USER"]


def test_eventlogfile_type_rejects_reserved_label() -> None:
    with pytest.raises(ValidationError):
        EventLogFileTypeConfig(name="Login", labels=["source"])


def test_eventlogfile_type_rejects_invalid_label_identifier() -> None:
    with pytest.raises(ValidationError):
        EventLogFileTypeConfig(name="Login", labels=["not-a-valid-label"])


def test_eventlogfile_type_accepts_valid_label() -> None:
    cfg = EventLogFileTypeConfig(name="API", labels=["API_TYPE", "METHOD_NAME"])
    assert cfg.labels == ["API_TYPE", "METHOD_NAME"]


def test_loki_batch_max_line_bytes_default() -> None:
    assert LokiBatchConfig().max_line_bytes == 262144


def test_loki_batch_max_line_bytes_override() -> None:
    assert LokiBatchConfig(max_line_bytes=0).max_line_bytes == 0


def test_eventlogfile_interval_rejects_junk() -> None:
    with pytest.raises(ValidationError):
        EventLogFileConfig(enabled=True, event_types=["Login"], interval="weekly")  # type: ignore[arg-type]


def test_eventlogfile_enabled_requires_event_types() -> None:
    with pytest.raises(ValidationError):
        EventLogFileConfig(enabled=True, event_types=[])


def test_eventlogfile_disabled_allows_empty_event_types() -> None:
    cfg = EventLogFileConfig(enabled=False)
    assert cfg.event_types == []


def test_eventlogfile_duration_shorthand() -> None:
    cfg = EventLogFileConfig(
        enabled=True,
        event_types=["Login"],
        poll_interval="15m",  # type: ignore[arg-type]
        lookback="2h",  # type: ignore[arg-type]
    )
    assert cfg.poll_interval == timedelta(minutes=15)
    assert cfg.lookback == timedelta(hours=2)


def test_sources_config_allow_overlap_default_false() -> None:
    assert SourcesConfig().allow_overlap is False


# ---------------------------------------------------------------------------
# Auth mode + environment toggle


def test_environment_sandbox_derives_login_url() -> None:
    cfg = SalesforceConfig(client_id="cid", username="svc@example.com", environment="sandbox")
    assert cfg.login_url == "https://test.salesforce.com"


def test_environment_production_is_default_login_url() -> None:
    cfg = SalesforceConfig(client_id="cid", username="svc@example.com")
    assert cfg.environment == "production"
    assert cfg.login_url == "https://login.salesforce.com"


def test_explicit_login_url_overrides_environment() -> None:
    cfg = SalesforceConfig(
        client_id="cid",
        username="svc@example.com",
        environment="sandbox",
        login_url="https://acme.my.salesforce.com",
    )
    assert cfg.login_url == "https://acme.my.salesforce.com"


def test_auth_mode_defaults_to_jwt_bearer() -> None:
    cfg = SalesforceConfig(client_id="cid", username="svc@example.com")
    assert cfg.auth_mode == "jwt_bearer"


def test_jwt_bearer_requires_username() -> None:
    with pytest.raises(ValidationError):
        SalesforceConfig(client_id="cid", auth_mode="jwt_bearer")


def test_client_credentials_does_not_require_username() -> None:
    cfg = SalesforceConfig(
        client_id="cid",
        auth_mode="client_credentials",
        login_url="https://acme.my.salesforce.com",
    )
    assert cfg.username == ""
    assert cfg.auth_mode == "client_credentials"


def _write_cc_config(tmp_path: Path, secret_file: Path) -> Path:
    p = tmp_path / "cc.yaml"
    p.write_text(
        f"""
salesforce:
  auth_mode: client_credentials
  client_id: cid
  login_url: https://acme.my.salesforce.com
  client_secret_file: {secret_file}
sink:
  loki:
    url: http://loki:3100/loki/api/v1/push
""".lstrip()
    )
    return p


def test_client_credentials_resolves_secret_file(tmp_path: Path) -> None:
    sec = tmp_path / "secret.txt"
    sec.write_text("topsecret\n")
    cfg = load(_write_cc_config(tmp_path, sec))
    assert cfg.salesforce.client_secret is not None
    assert cfg.salesforce.client_secret.get_secret_value() == "topsecret"
    # private key is NOT required in client_credentials mode
    assert cfg.salesforce.private_key is None


def test_client_credentials_missing_secret_is_fatal(tmp_path: Path) -> None:
    cfg_path = _write_cc_config(tmp_path, tmp_path / "nope.txt")
    with pytest.raises(ConfigError):
        load(cfg_path)


# ---------------------------------------------------------------------------
# Telemetry (OTLP metrics egress) config + auth header resolution


def test_telemetry_disabled_by_default() -> None:
    t = TelemetryConfig()
    assert t.enabled is False
    assert t.auth == "basic"


@pytest.mark.parametrize(
    ("enabled", "metrics_url", "traces_url", "ratio", "error"),
    [
        ("false", "https://collector.invalid/v1/metrics", "", "1", "enabled must be true"),
        ("true", "https://collector.invalid/wrong", "", "1", "traces_endpoint: set"),
        ("true", "", "https://private-marker@collector.invalid/path", "1", "traces_endpoint: set"),
        (
            "true",
            "https://collector.invalid/v1/metrics",
            "",
            "1.01",
            "trace_sample_ratio: Input should be",
        ),
        (
            "true",
            "https://collector.invalid/v1/metrics",
            "",
            "-0.01",
            "trace_sample_ratio: Input should be",
        ),
        ("true", "https://collector.invalid/v1/metrics", "", "0", None),
        ("true", "https://collector.invalid/wrong", "https://collector.invalid/trace", "1", None),
    ],
    ids=(
        "metrics-disabled",
        "no-derived-route",
        "userinfo",
        "ratio-high",
        "ratio-low",
        "ratio-zero",
        "override",
    ),
)
def test_enabled_trace_config_validates_without_exposing_endpoints(
    tmp_path: Path,
    enabled: str,
    metrics_url: str,
    traces_url: str,
    ratio: str,
    error: str | None,
) -> None:
    path = _write_client_secret_config(tmp_path, "fixture-secret", None)
    with path.open("a") as stream:
        stream.write(
            f"service:\n  telemetry:\n    enabled: {enabled}\n    auth: none\n"
            f"    endpoint: '{metrics_url}'\n    traces_enabled: true\n"
            f"    traces_endpoint: '{traces_url}'\n    trace_sample_ratio: {ratio}\n"
        )
    if error is None:
        cfg = load(path)
        assert cfg.service.telemetry.traces_endpoint == traces_url
        assert cfg.service.telemetry.trace_sample_ratio == float(ratio)
    else:
        with pytest.raises(ConfigError, match=rf"service\.telemetry\.{error}") as exc:
            load(path)
        assert "private-marker" not in str(exc.value)
        assert "collector.invalid" not in str(exc.value)


def test_disabled_traces_do_not_validate_route(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("SF2LOKI_SERVICE__TELEMETRY__TRACES_ENDPOINT", "not-a-url")
    cfg = load(_write_client_secret_config(tmp_path, "fixture-secret", None))
    assert not cfg.service.telemetry.traces_enabled
    assert cfg.service.telemetry.traces_endpoint == "not-a-url"


def test_telemetry_headers_basic_defaults_to_loki_creds() -> None:
    t = TelemetryConfig(enabled=True, endpoint="https://otlp/otlp/v1/metrics")
    loki = LokiConfig(url="http://loki/push", tenant_id="12345", auth_token=SecretStr("glc_tok"))
    headers = telemetry_headers(t, loki)
    expected = "Basic " + base64.b64encode(b"12345:glc_tok").decode("ascii")
    assert headers["Authorization"] == expected
    assert "\n" not in headers["Authorization"]


def test_telemetry_headers_explicit_creds_override_loki() -> None:
    t = TelemetryConfig(enabled=True, basic_auth_user="999", basic_auth_token=SecretStr("tok2"))
    loki = LokiConfig(url="http://loki/push", tenant_id="12345", auth_token=SecretStr("glc_tok"))
    headers = telemetry_headers(t, loki)
    assert headers["Authorization"] == "Basic " + base64.b64encode(b"999:tok2").decode("ascii")


def test_telemetry_headers_none_auth_omits_authorization() -> None:
    t = TelemetryConfig(enabled=True, auth="none")
    loki = LokiConfig(url="http://loki/push", tenant_id="12345", auth_token=SecretStr("glc_tok"))
    assert "Authorization" not in telemetry_headers(t, loki)


def test_telemetry_headers_explicit_headers_merge() -> None:
    t = TelemetryConfig(enabled=True, auth="none", headers={"X-Scope-OrgID": "7"})
    headers = telemetry_headers(t, LokiConfig(url="http://loki/push"))
    assert headers["X-Scope-OrgID"] == "7"


def test_eventlogfile_wildcard_and_exclude() -> None:
    from sf2loki.config import EventLogFileConfig

    cfg = EventLogFileConfig(enabled=True, event_types=["*"], exclude=["ApexCallout", "Login"])
    assert cfg.discover is True
    assert cfg.exclude == ["ApexCallout", "Login"]
    assert any(t.name == "*" for t in cfg.event_types)


def test_eventlogfile_no_wildcard_discover_false() -> None:
    from sf2loki.config import EventLogFileConfig

    cfg = EventLogFileConfig(enabled=True, event_types=["Login", "API"])
    assert cfg.discover is False
    assert cfg.exclude == []


# ---------------------------------------------------------------------------
# extra="forbid": unknown/typo'd keys must fail loudly, not silently no-op


def test_unknown_top_level_key_is_config_error(tmp_path: Path) -> None:
    key = tmp_path / "k.pem"
    key.write_text("PK")
    p = tmp_path / "config.yaml"
    p.write_text(
        f"""
salesforce:
  client_id: cid
  username: svc@example.com
  private_key_file: {key}
sink:
  loki:
    url: http://loki:3100/loki/api/v1/push
sourcess:
  pubsub:
    enabled: false
""".lstrip()
    )
    with pytest.raises(ConfigError, match="sourcess"):
        load(p)


def test_typoed_nested_key_fails_with_path_and_hint(tmp_path: Path) -> None:
    """The exact real-world trap: `event_type:` (singular) used to be silently
    ignored, disabling ELF ingestion while --check passed."""
    key = tmp_path / "k.pem"
    key.write_text("PK")
    p = tmp_path / "config.yaml"
    p.write_text(
        f"""
salesforce:
  client_id: cid
  username: svc@example.com
  private_key_file: {key}
sources:
  eventlogfile:
    enabled: true
    event_type: ["Login"]
    event_types: ["Login"]
sink:
  loki:
    url: http://loki:3100/loki/api/v1/push
""".lstrip()
    )
    with pytest.raises(ConfigError) as excinfo:
        load(p)
    msg = str(excinfo.value)
    assert "sources.eventlogfile.event_type" in msg
    assert "unknown" in msg.lower()


def test_every_config_model_forbids_extras() -> None:
    for model in _all_config_models():
        assert model.model_config.get("extra") == "forbid", (
            f"{model.__name__} must set extra='forbid'"
        )


# ---------------------------------------------------------------------------
# client_credentials requires a My Domain token endpoint (Salesforce rejects
# the grant at login.salesforce.com / test.salesforce.com)


def test_client_credentials_rejects_generic_login_url() -> None:
    with pytest.raises(ValidationError, match=r"my\.salesforce\.com"):
        SalesforceConfig(
            client_id="cid",
            auth_mode="client_credentials",
            login_url="https://login.salesforce.com",
        )


def test_client_credentials_rejects_derived_generic_login_url() -> None:
    # No explicit login_url -> derived https://login.salesforce.com -> must fail.
    with pytest.raises(ValidationError, match="login_url"):
        SalesforceConfig(client_id="cid", auth_mode="client_credentials")


def test_client_credentials_rejects_sandbox_generic_login_url() -> None:
    with pytest.raises(ValidationError):
        SalesforceConfig(client_id="cid", auth_mode="client_credentials", environment="sandbox")


def test_client_credentials_accepts_my_domain_login_url() -> None:
    cfg = SalesforceConfig(
        client_id="cid",
        auth_mode="client_credentials",
        login_url="https://acme.my.salesforce.com",
    )
    assert cfg.login_url == "https://acme.my.salesforce.com"


# ---------------------------------------------------------------------------
# Validation hardening: identifiers, bounds, enums


def test_client_id_must_be_non_empty() -> None:
    with pytest.raises(ValidationError):
        SalesforceConfig(client_id="", username="svc@example.com")


def test_loki_url_must_be_non_empty() -> None:
    with pytest.raises(ValidationError):
        LokiConfig(url="")


def test_eventlog_object_name_must_be_soql_identifier() -> None:
    with pytest.raises(ValidationError):
        EventLogObjectConfig(name="Login'Event")
    with pytest.raises(ValidationError):
        EventLogObjectConfig(name="")


def test_eventlog_object_custom_object_name_is_valid() -> None:
    assert EventLogObjectConfig(name="MyAudit__c").name == "MyAudit__c"


def test_eventlog_object_timestamp_field_must_be_soql_identifier() -> None:
    with pytest.raises(ValidationError):
        EventLogObjectConfig(name="LoginEvent", timestamp_field="EventDate;DROP")


def test_eventlog_object_fields_omit_nulls_and_level_field_defaults() -> None:
    obj = EventLogObjectConfig(name="LogEntry__c")
    assert obj.fields == []
    assert obj.omit_nulls is False
    assert obj.level_field is None


def test_eventlog_object_accepts_valid_fields_and_level_field() -> None:
    obj = EventLogObjectConfig(
        name="LogEntry__c",
        timestamp_field="Timestamp__c",
        fields=["Id", "Message__c", "LoggingLevel__c", "Log__r.Name"],
        omit_nulls=True,
        level_field="LoggingLevel__c",
    )
    assert obj.fields == ["Id", "Message__c", "LoggingLevel__c", "Log__r.Name"]
    assert obj.omit_nulls is True
    assert obj.level_field == "LoggingLevel__c"


@pytest.mark.parametrize(
    "bad_field",
    [
        "",
        "Id'",
        "Id, Name",
        "FIELDS(ALL)",
        "Id;DROP",
        ".Name",
        "Name.",
        "Log__r..Name",
        "Id\n",
    ],
)
def test_eventlog_object_rejects_invalid_fields(bad_field: str) -> None:
    with pytest.raises(ValidationError):
        EventLogObjectConfig(name="LogEntry__c", fields=[bad_field])


@pytest.mark.parametrize(
    "bad_level_field",
    ["", "Level;DROP", "Level'", "Log__r.Level__c", "Level Name"],
)
def test_eventlog_object_rejects_invalid_level_field(bad_level_field: str) -> None:
    with pytest.raises(ValidationError):
        EventLogObjectConfig(name="LogEntry__c", level_field=bad_level_field)


def test_eventlogfile_event_type_must_be_soql_identifier_or_wildcard() -> None:
    with pytest.raises(ValidationError):
        EventLogFileTypeConfig(name="Login'")
    with pytest.raises(ValidationError):
        EventLogFileTypeConfig(name="")
    assert EventLogFileTypeConfig(name="*").name == "*"
    assert EventLogFileTypeConfig(name="ReportExport").name == "ReportExport"


def test_pubsub_default_num_requested_bounds() -> None:
    from sf2loki.config import PubSubConfig

    with pytest.raises(ValidationError):
        PubSubConfig(default_num_requested=0)
    with pytest.raises(ValidationError):
        PubSubConfig(default_num_requested=101)  # Salesforce clamps at 100
    assert PubSubConfig(default_num_requested=100).default_num_requested == 100
    assert PubSubConfig(default_num_requested=1).default_num_requested == 1


def test_pubsub_omit_nulls_and_level_field_defaults_and_valid() -> None:
    from sf2loki.config import PubSubConfig

    default = PubSubConfig()
    assert default.omit_nulls is False
    assert default.level_field is None

    configured = PubSubConfig(omit_nulls=True, level_field="LoggingLevel__c")
    assert configured.omit_nulls is True
    assert configured.level_field == "LoggingLevel__c"


@pytest.mark.parametrize(
    "bad_level_field",
    ["", "Level;DROP", "Level'", "Log__r.Level__c", "Level Name"],
)
def test_pubsub_rejects_invalid_level_field(bad_level_field: str) -> None:
    from sf2loki.config import PubSubConfig

    with pytest.raises(ValidationError):
        PubSubConfig(level_field=bad_level_field)


def test_log_level_rejects_typo() -> None:
    with pytest.raises(ValidationError):
        ServiceConfig(log_level="inof")  # used to silently fall back to INFO


def test_log_level_is_case_insensitive() -> None:
    assert ServiceConfig(log_level="INFO").log_level == "info"
    assert ServiceConfig(log_level="Debug").log_level == "debug"


# ---------------------------------------------------------------------------
# Telemetry basic-auth credentials must resolve at load time (no silent
# unauthenticated OTLP)


def _write_telemetry_config(tmp_path: Path, *, with_loki_creds: bool) -> Path:
    key = tmp_path / "k.pem"
    key.write_text("PK")
    loki_creds = ""
    if with_loki_creds:
        tok = tmp_path / "loki-token"
        tok.write_text("glc_tok")
        loki_creds = f"    tenant_id: '12345'\n    auth_token_file: {tok}\n"
    p = tmp_path / "config.yaml"
    p.write_text(
        f"""
salesforce:
  client_id: cid
  username: svc@example.com
  private_key_file: {key}
sink:
  loki:
    url: http://loki:3100/loki/api/v1/push
{loki_creds}service:
  telemetry:
    enabled: true
    endpoint: https://otlp-gateway-prod-eu-west-2.grafana.net/otlp/v1/metrics
    auth: basic
""".lstrip()
    )
    return p


def test_telemetry_basic_auth_unresolvable_is_fatal_at_load(tmp_path: Path) -> None:
    p = _write_telemetry_config(tmp_path, with_loki_creds=False)
    with pytest.raises(ConfigError, match="telemetry"):
        load(p)


def test_telemetry_basic_auth_blank_inline_tokens_without_files_are_fatal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    p = _write_telemetry_config(tmp_path, with_loki_creds=False)
    monkeypatch.setenv("SF2LOKI_SERVICE__TELEMETRY__BASIC_AUTH_USER", "test-user")
    monkeypatch.setenv("SF2LOKI_SERVICE__TELEMETRY__BASIC_AUTH_TOKEN", " \t")
    monkeypatch.setenv("SF2LOKI_SINK__LOKI__AUTH_TOKEN", "")
    with pytest.raises(
        ConfigError, match=r"service\.telemetry\.auth is 'basic' but no credentials"
    ):
        load(p)


def test_telemetry_basic_auth_falls_back_to_loki_creds_ok(tmp_path: Path) -> None:
    p = _write_telemetry_config(tmp_path, with_loki_creds=True)
    cfg = load(p)
    assert telemetry_headers(cfg.service.telemetry, cfg.sink.loki)["Authorization"].startswith(
        "Basic "
    )


# ---------------------------------------------------------------------------
# Secret file permission errors must be actionable (uid-10001 crash-loop trap)


def test_secret_file_permission_error_is_actionable(tmp_path: Path) -> None:
    import os

    if os.geteuid() == 0:
        pytest.skip("running as root; permission bits are not enforced")
    key = tmp_path / "k.pem"
    key.write_text("PK")
    key.chmod(0o000)
    try:
        cfg_path = _write_config(tmp_path, key)
        with pytest.raises(ConfigError) as excinfo:
            load(cfg_path)
        msg = str(excinfo.value)
        assert "chmod 640" in msg
        assert "10001" in msg
    finally:
        key.chmod(0o600)


# ---------------------------------------------------------------------------
# Configurable assumed token TTL (real expiry = org session timeout)


def test_salesforce_token_ttl_defaults_to_one_hour() -> None:
    cfg = SalesforceConfig(client_id="cid", username="svc@example.com")
    assert cfg.token_ttl == timedelta(hours=1)


@pytest.mark.parametrize(("raw", "minutes"), [("2m", 2), ("15m", 15)])
def test_salesforce_token_ttl_accepts_shorthand(raw: str, minutes: int) -> None:
    cfg = SalesforceConfig.model_validate(
        {"client_id": "cid", "username": "svc@example.com", "token_ttl": raw}
    )
    assert cfg.token_ttl == timedelta(minutes=minutes)


@pytest.mark.parametrize(
    ("raw", "seconds"), [("60s", 60), ("30s", 30), ("30", 30), ("0", 0), ("-300", -300)]
)
def test_salesforce_token_ttl_rejects_below_floor(tmp_path: Path, raw: str, seconds: int) -> None:
    key = tmp_path / "k.pem"
    key.write_text("PK")
    cfg_path = _write_config(tmp_path, key)
    cfg_path.write_text(
        cfg_path.read_text().replace("salesforce:\n", f"salesforce:\n  token_ttl: {raw}\n", 1)
    )

    with pytest.raises(ConfigError) as excinfo:
        load(cfg_path)
    message = str(excinfo.value)
    assert "salesforce.token_ttl" in message
    assert f"{float(seconds)}s" in message
    assert "2m" in message
    assert "60s proactive refresh skew" in message


def test_apexlog_config_defaults_and_user_validation() -> None:
    from sf2loki.config import ApexLogConfig

    c = ApexLogConfig()
    assert c.enabled is False
    assert c.poll_interval == timedelta(minutes=1)
    assert c.lookback == timedelta(hours=1)
    assert c.users == []
    assert c.max_body_bytes == 5_242_880
    assert c.sample == 1.0

    # a username with a single quote would break the SOQL IN(...) clause
    with pytest.raises(ValueError, match="username"):
        ApexLogConfig(users=["ok@example.com", "bad'; DROP--"])


def test_sources_config_has_apexlog() -> None:
    from sf2loki.config import ApexLogConfig, SourcesConfig

    assert isinstance(SourcesConfig().apexlog, ApexLogConfig)


def test_eventlog_object_big_object_flag_defaults_false() -> None:
    from sf2loki.config import EventLogObjectConfig

    assert EventLogObjectConfig(name="MyAudit__c").big_object is False
    assert EventLogObjectConfig(name="LoginEvent", big_object=True).big_object is True


# --- GCS state store + k8s_lease coordinator config seams (#37, #36) ----------


def test_state_store_gcs_requires_bucket() -> None:
    from sf2loki.config import StateConfig

    with pytest.raises(ValueError, match="bucket"):
        StateConfig(store="gcs")  # gcs.bucket empty
    StateConfig(store="gcs", gcs={"bucket": "b"})  # ok


def test_gcs_state_config_defaults() -> None:
    from sf2loki.config import GcsStateConfig

    c = GcsStateConfig(bucket="b")
    assert c.object_name == "sf2loki/state.json"
    assert c.service_file is None


def test_state_store_s3_still_requires_bucket() -> None:
    # The validator rename must not regress the existing s3 rule.
    from sf2loki.config import StateConfig

    with pytest.raises(ValueError, match="bucket"):
        StateConfig(store="s3")


def test_k8s_lease_renew_must_beat_duration() -> None:
    from sf2loki.config import K8sLeaseConfig

    with pytest.raises(ValueError, match="less than half"):
        K8sLeaseConfig(lease_duration=timedelta(seconds=10), renew_interval=timedelta(seconds=8))
    K8sLeaseConfig(lease_duration=timedelta(seconds=30), renew_interval=timedelta(seconds=10))  # ok


def test_k8s_lease_config_defaults() -> None:
    from sf2loki.config import K8sLeaseConfig

    c = K8sLeaseConfig()
    assert c.namespace == "default"
    assert c.name == "sf2loki-leader"
    assert c.identity == ""
    assert c.kubeconfig is None


def test_coordinate_type_accepts_k8s_lease() -> None:
    from sf2loki.config import CoordinateConfig

    c = CoordinateConfig(type="k8s_lease", k8s_lease={"namespace": "ns", "name": "l"})
    assert c.type == "k8s_lease" and c.k8s_lease.namespace == "ns"


_MANAGED_TOPIC = "/event/Order__e"


def _managed(**overrides: object) -> dict[str, object]:
    base: dict[str, object] = {
        "topics": [_MANAGED_TOPIC],
        "managed_subscriptions": [{"topic": _MANAGED_TOPIC, "developer_name": "sf2loki_orders"}],
    }
    base.update(overrides)
    return base


def test_pubsub_managed_subscriptions_default_off() -> None:
    from sf2loki.config import PubSubConfig

    assert PubSubConfig().managed_subscriptions == []
    cfg = PubSubConfig(**_managed())  # type: ignore[arg-type]
    assert cfg.managed_subscriptions[0].name == "sf2loki_orders"


@pytest.mark.parametrize(
    ("overrides", "message"),
    [
        ({"topics": ["/event/Other__e"]}, "listed explicitly in pubsub.topics"),
        ({"topics": ["*"]}, "listed explicitly in pubsub.topics"),
        ({"exclude": ["/event/Order*"]}, "filtered out by pubsub.include/exclude"),
        ({"sample": {"/event/*": 0.5}}, "cannot be sampled"),
        ({"sample": {"*": 0.5}}, "cannot be sampled"),
        ({"sample": {_MANAGED_TOPIC: 0.5, "*": 1.0}}, "cannot be sampled"),
        (
            {
                "topics": ["/event/Managed__e"],
                "managed_subscriptions": [
                    {"topic": "/event/Managed__e", "developer_name": "sf2loki_managed"}
                ],
                "sample": {"/event/Managed__e": 0.5, "*": 1.0},
            },
            "cannot be sampled",
        ),
        (
            {"transforms": [{"action": "drop_row", "match": {"Status": "Test"}}]},
            "drop_row cannot be combined",
        ),
        (
            {
                "managed_subscriptions": [
                    {"topic": _MANAGED_TOPIC, "developer_name": "a"},
                    {"topic": _MANAGED_TOPIC, "developer_name": "b"},
                ]
            },
            "twice",
        ),
        (
            {"managed_subscriptions": [{"topic": _MANAGED_TOPIC}]},
            "exactly one of developer_name or subscription_id",
        ),
        (
            {
                "managed_subscriptions": [
                    {
                        "topic": _MANAGED_TOPIC,
                        "developer_name": "a",
                        "subscription_id": "0Xx000000000001AAA",
                    }
                ]
            },
            "exactly one of developer_name or subscription_id",
        ),
        (
            {"managed_subscriptions": [{"topic": _MANAGED_TOPIC, "developer_name": "a' OR"}]},
            "developer_name",
        ),
    ],
)
def test_pubsub_managed_subscriptions_reject_unsafe_config(
    overrides: dict[str, object], message: str
) -> None:
    from sf2loki.config import PubSubConfig

    with pytest.raises(ValidationError, match=message):
        PubSubConfig(**_managed(**overrides))  # type: ignore[arg-type]


def test_pubsub_managed_subscription_accepts_full_sampling_rate() -> None:
    from sf2loki.config import PubSubConfig

    cfg = PubSubConfig(**_managed(sample={"/event/*": 1.0}))  # type: ignore[arg-type]
    assert cfg.sample == {"/event/*": 1.0}


def test_pubsub_managed_subscription_allows_specific_full_rate_under_helm_sorted_star() -> None:
    """Helm toYaml sorts '*' before '/', so exact 1.0 must still beat '*' < 1.0."""
    from sf2loki.config import PubSubConfig

    cfg = PubSubConfig(
        topics=["/event/Managed__e"],
        managed_subscriptions=[{"topic": "/event/Managed__e", "developer_name": "sf2loki_managed"}],  # type: ignore[list-item]
        sample={"*": 0.5, "/event/Managed__e": 1.0},
    )
    assert cfg.sample == {"*": 0.5, "/event/Managed__e": 1.0}


def test_pubsub_managed_subscriptions_allow_omit_nulls_and_level_field() -> None:
    from sf2loki.config import PubSubConfig

    cfg = PubSubConfig(**_managed(omit_nulls=True, level_field="LoggingLevel__c"))  # type: ignore[arg-type]
    assert cfg.omit_nulls is True
    assert cfg.level_field == "LoggingLevel__c"


# ---------------------------------------------------------------------------
# salesforce.limits.enabled conditional default when Pub/Sub is configured (#692)
# ---------------------------------------------------------------------------


def _limits_sf(**overrides: object) -> dict[str, object]:
    base: dict[str, object] = {
        "client_id": "cid",
        "username": "svc@example.com",
        "private_key": "PK",
    }
    base.update(overrides)
    return base


@pytest.mark.parametrize(
    ("pubsub", "limits", "expected"),
    [
        ({"enabled": True, "topics": ["/event/LoginEventStream"]}, None, True),
        ({"enabled": True, "topics": ["*"]}, None, True),
        ({"enabled": True, "topics": ["/event/LoginEventStream"]}, {"poll_interval": "10m"}, True),
        ({"enabled": True, "topics": ["/event/LoginEventStream"]}, {"enabled": False}, False),
        ({"enabled": True, "topics": []}, None, False),
        ({"enabled": False, "topics": ["/event/LoginEventStream"]}, None, False),
        ({"enabled": False, "topics": []}, {"enabled": True}, True),
    ],
    ids=[
        "pubsub-explicit-topic-defaults-true",
        "pubsub-wildcard-topic-defaults-true",
        "pubsub-with-limits-interval-only-defaults-true",
        "pubsub-explicit-false-overrides-default",
        "pubsub-empty-topics-defaults-false",
        "pubsub-disabled-with-topics-defaults-false",
        "pubsub-disabled-explicit-true-honoured",
    ],
)
def test_salesforce_limits_enabled_default_single_org(
    pubsub: dict[str, object], limits: dict[str, object] | None, expected: bool
) -> None:
    sf = _limits_sf(**({"limits": limits} if limits is not None else {}))
    cfg = Config(
        salesforce=sf,  # type: ignore[arg-type]
        sources={"pubsub": pubsub},  # type: ignore[arg-type]
        sink={"loki": {"url": "http://loki:3100/loki/api/v1/push"}},  # type: ignore[arg-type]
    )
    assert cfg.salesforce is not None
    assert cfg.salesforce.limits.enabled is expected


def test_salesforce_limits_enabled_env_false_overrides_pubsub_default(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("SF2LOKI_SALESFORCE__LIMITS__ENABLED", "false")
    cfg = Config(
        salesforce=_limits_sf(),  # type: ignore[arg-type]
        sources={"pubsub": {"enabled": True, "topics": ["/event/LoginEventStream"]}},  # type: ignore[arg-type]
        sink={"loki": {"url": "http://loki:3100/loki/api/v1/push"}},  # type: ignore[arg-type]
    )
    assert cfg.salesforce is not None
    assert cfg.salesforce.limits.enabled is False


def test_salesforce_limits_enabled_default_per_org_in_multi_org() -> None:
    cfg = Config(
        orgs=[
            {
                "name": "pubsub-default",
                "salesforce": _limits_sf(),
                "sources": {"pubsub": {"enabled": True, "topics": ["/event/LoginEventStream"]}},
            },
            {
                "name": "pubsub-wildcard",
                "salesforce": _limits_sf(),
                "sources": {"pubsub": {"enabled": True, "topics": ["*"]}},
            },
            {
                "name": "pubsub-opt-out",
                "salesforce": _limits_sf(limits={"enabled": False}),
                "sources": {"pubsub": {"enabled": True, "topics": ["/event/LoginEventStream"]}},
            },
            {
                "name": "pubsub-disabled",
                "salesforce": _limits_sf(),
                "sources": {"pubsub": {"enabled": False, "topics": ["/event/LoginEventStream"]}},
            },
            {
                "name": "pubsub-empty",
                "salesforce": _limits_sf(),
                "sources": {"pubsub": {"enabled": True, "topics": []}},
            },
        ],  # type: ignore[arg-type]
        sink={"loki": {"url": "http://loki:3100/loki/api/v1/push"}},  # type: ignore[arg-type]
    )
    resolved = {org.name: org.salesforce.limits.enabled for org in cfg.resolved_orgs()}
    assert resolved == {
        "pubsub-default": True,
        "pubsub-wildcard": True,
        "pubsub-opt-out": False,
        "pubsub-disabled": False,
        "pubsub-empty": False,
    }


# ---------------------------------------------------------------------------
# pubsub.expired_replay_fallback (#696)
# ---------------------------------------------------------------------------


def test_pubsub_expired_replay_fallback_defaults_empty_and_accepts_glob_map() -> None:
    from sf2loki.config import PubSubConfig

    assert PubSubConfig().expired_replay_fallback == {}
    cfg = PubSubConfig(
        expired_replay_fallback={
            "/event/LoginEventStream": "EARLIEST",
            "/data/*": "LATEST",
            "/event/*__e": "LATEST",
        }
    )
    assert cfg.expired_replay_fallback == {
        "/event/LoginEventStream": "EARLIEST",
        "/data/*": "LATEST",
        "/event/*__e": "LATEST",
    }


@pytest.mark.parametrize(
    "value",
    [
        {"/data/*": "CUSTOM"},
        {"/data/*": "latest"},
        {"*": "INVALID"},
        "LATEST",
    ],
    ids=["custom-rejected", "lowercase-rejected", "unknown-string-rejected", "scalar-rejected"],
)
def test_pubsub_expired_replay_fallback_rejects_invalid_values(value: object) -> None:
    from sf2loki.config import PubSubConfig

    with pytest.raises(ValidationError):
        PubSubConfig(expired_replay_fallback=value)  # type: ignore[arg-type]


def test_pubsub_expired_replay_fallback_coexists_with_managed_subscriptions() -> None:
    from sf2loki.config import PubSubConfig

    cfg = PubSubConfig(**_managed(expired_replay_fallback={"*": "LATEST"}))  # type: ignore[arg-type]
    assert cfg.expired_replay_fallback == {"*": "LATEST"}
