"""Configuration: pydantic models loaded from YAML and/or env, with file-injected secrets.

Precedence (highest first): environment (``SF2LOKI_*`` with ``__`` nesting) >
YAML file > model defaults. A nonblank inline secret takes precedence over its
``*_file`` path. Otherwise, a configured secret file must be readable and nonblank.
"""

from __future__ import annotations

import base64
import fnmatch
import os
import re
from collections.abc import Mapping
from datetime import timedelta
from pathlib import Path
from typing import Annotated, Any, Literal
from urllib.parse import urlsplit

import httpx
import yaml
from pydantic import (
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    SecretStr,
    ValidationError,
    field_validator,
    model_validator,
)
from pydantic_settings import (
    BaseSettings,
    PydanticBaseSettingsSource,
    SettingsConfigDict,
)

from sf2loki.sinks.loki.labels import (
    MULTI_ORG_RESERVED_STATIC_LABELS,
    LabelGuardError,
    guard_static_labels,
)

DEFAULT_LABEL_VALUE_LIMIT = 100


class ConfigError(Exception):
    """Raised for any invalid or unreadable configuration."""


class StrictModel(BaseModel):
    """Base for all config models: unknown keys are fatal, not ignored.

    A typo'd key (e.g. ``event_type:`` for ``event_types:``) must fail loudly
    at load time rather than silently disabling the feature it was meant to
    configure (``--check`` would otherwise pass).
    """

    model_config = ConfigDict(extra="forbid")


# ---------------------------------------------------------------------------
# Duration shorthand: "5m", "1h30m", "25s", "500ms" (docs/config-reference.md), in
# addition to pydantic's own timedelta/ISO-8601/numeric-seconds parsing.

_DURATION_TOKEN_RE = re.compile(r"(\d+(?:\.\d+)?)(ms|s|m|h|d|w)")
_DURATION_UNIT_SECONDS: dict[str, float] = {
    "ms": 0.001,
    "s": 1,
    "m": 60,
    "h": 3600,
    "d": 86400,
    "w": 604800,
}


def _parse_duration(value: object) -> object:
    """Accept Go-style shorthand strings; pass everything else through unchanged.

    Non-strings (timedelta, int, float) and strings that don't look like
    shorthand (ISO-8601 "PT5M", plain numeric "30") fall through to pydantic's
    own timedelta parsing.
    """
    if not isinstance(value, str):
        return value
    tokens = list(_DURATION_TOKEN_RE.finditer(value))
    if not tokens or sum(len(t.group(0)) for t in tokens) != len(value):
        return value
    total_seconds = sum(float(t.group(1)) * _DURATION_UNIT_SECONDS[t.group(2)] for t in tokens)
    return timedelta(seconds=total_seconds)


Duration = Annotated[timedelta, BeforeValidator(_parse_duration)]

# Maximum time before the assumed expiry at which the provider refreshes a token.
REFRESH_SKEW = timedelta(seconds=60)
_MIN_TOKEN_TTL = 2 * REFRESH_SKEW


# ---------------------------------------------------------------------------
# ${VAR} interpolation in YAML-sourced values (docs/config-reference.md): a referenced
# environment variable that is unset is fatal at load time (fail fast, no
# silent blanks — same policy as *_file secrets below).

_ENV_VAR_RE = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")


def _interpolate_env(value: Any) -> Any:
    if isinstance(value, str):
        if not _ENV_VAR_RE.search(value):
            return value

        def _sub(match: re.Match[str]) -> str:
            name = match.group(1)
            try:
                return os.environ[name]
            except KeyError:
                raise ConfigError(
                    f"config references undefined environment variable ${{{name}}}"
                ) from None

        return _ENV_VAR_RE.sub(_sub, value)
    if isinstance(value, dict):
        return {k: _interpolate_env(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_interpolate_env(v) for v in value]
    return value


class SalesforceLimitsConfig(StrictModel):
    """Org-limits metric poller.

    Polls ``/services/data/vXX.0/limits`` and emits a max/remaining gauge per
    limit (DailyApiRequests, DataStorageMB, DailyDeliveredPlatformEvents, ...).
    Cheap (one REST call per interval) and useful product telemetry.
    """

    enabled: bool = Field(
        default=False,
        description=(
            "Poll /services/data/vXX.0/limits for org-limit gauges (API usage, "
            "storage, platform-event delivery limits, ...). Left unset it defaults "
            "to true when Pub/Sub is enabled with at least one topic configured "
            '(including "*"), and false otherwise. Set explicitly to false or true '
            "to override."
        ),
    )
    poll_interval: Duration = Field(
        default=timedelta(minutes=5), description="How often to poll the limits endpoint."
    )


class SalesforceConfig(StrictModel):
    """Salesforce org connection and authentication.

    Two OAuth flows are supported via ``auth_mode``: ``jwt_bearer`` (asymmetric
    key + cert, no shared secret) or ``client_credentials`` (consumer key +
    secret, no keypair/cert/pre-auth). Defaults to ``jwt_bearer`` for backward
    compatibility.
    """

    login_url: str = Field(
        default="",
        description=(
            "Optional: derived from `environment` when omitted; set to a custom "
            "My Domain URL to override. An explicit value always takes precedence "
            "over the environment-derived default."
        ),
    )
    environment: Literal["production", "sandbox"] = Field(
        default="production",
        description=(
            "production | sandbox — derives login_url when login_url is unset; "
            "an explicit login_url takes precedence."
        ),
    )
    auth_mode: Literal["jwt_bearer", "client_credentials"] = Field(
        default="jwt_bearer",
        description=(
            "jwt_bearer (private key + cert) | client_credentials (consumer key + secret)."
        ),
    )
    client_id: str = Field(
        min_length=1,
        description="External Client App consumer key.",
        examples=["${SF_CLIENT_ID}"],
    )
    client_secret: SecretStr | None = Field(
        default=None,
        description=(
            "client_credentials flow secret (injectable from file/env like the key). "
            "Required when auth_mode is client_credentials; unused for jwt_bearer."
        ),
    )
    client_secret_file: Path | None = Field(
        default=None,
        description=(
            "File path to the client_credentials secret (alternative to client_secret; "
            "one of the two is required when auth_mode: client_credentials)."
        ),
        examples=["/etc/sf2loki/secrets/client-secret"],
    )
    username: str = Field(
        default="",
        description=(
            "Integration user (pre-authorised on the app's Policies tab). Required "
            "for jwt_bearer (the JWT `sub` claim); not needed when auth_mode: client_credentials."
        ),
        examples=["svc@example.com"],
    )
    private_key_file: Path | None = Field(
        default=None,
        description=(
            "File path to the jwt_bearer private key; not needed when "
            "auth_mode: client_credentials."
        ),
        examples=["/etc/sf2loki/secrets/server.key"],
    )
    private_key: SecretStr | None = Field(
        default=None,
        description="jwt_bearer private key, inline (alternative to private_key_file).",
    )
    api_version: str = Field(
        default="60.0", description="Salesforce REST/SOAP API version to target."
    )
    org_id: str | None = Field(
        default=None,
        description=(
            "Set this to keep the app on the `api` scope alone; left null it is "
            "auto-resolved via /services/oauth2/userinfo (which then needs the `openid` scope)."
        ),
    )
    token_ttl: Duration = Field(
        default=timedelta(hours=1),
        description=(
            "Assumed access-token lifetime (Salesforce returns no expires_in for "
            "these flows; the real lifetime is the org's session timeout, which "
            "can be as short as 15m). Refresh is also reactive on 401, so this "
            "only tunes proactive re-mint cadence. Minimum: 2m."
        ),
    )
    limits: SalesforceLimitsConfig = Field(
        default_factory=SalesforceLimitsConfig, description="Org-limits metric poller settings."
    )

    @field_validator("token_ttl")
    @classmethod
    def _validate_token_ttl(cls, ttl: timedelta) -> timedelta:
        if ttl < _MIN_TOKEN_TTL:
            raise ValueError(
                f"salesforce.token_ttl of {ttl.total_seconds()}s is below the "
                f"{_MIN_TOKEN_TTL.total_seconds() / 60:g}m minimum (twice the "
                f"{REFRESH_SKEW.total_seconds():g}s proactive refresh skew)"
            )
        return ttl

    @model_validator(mode="after")
    def _resolve_login_url_and_validate_mode(self) -> SalesforceConfig:
        # Derive login_url from environment when not set explicitly. An explicit
        # custom My Domain URL is left untouched (takes precedence).
        if not self.login_url:
            self.login_url = (
                "https://test.salesforce.com"
                if self.environment == "sandbox"
                else "https://login.salesforce.com"
            )
        # jwt_bearer needs a username for the JWT ``sub`` claim; client_credentials
        # runs as the External Client App's "Run As" user and needs none.
        if self.auth_mode == "jwt_bearer" and not self.username:
            raise ValueError("salesforce.username is required when auth_mode is 'jwt_bearer'")
        # Salesforce rejects the client_credentials grant at the generic
        # login/test hosts — only the org's My Domain token endpoint works.
        if self.auth_mode == "client_credentials" and self.login_url in (
            "https://login.salesforce.com",
            "https://test.salesforce.com",
        ):
            raise ValueError(
                "auth_mode 'client_credentials' requires the org's My Domain token "
                f"endpoint; Salesforce rejects this grant at {self.login_url}. Set "
                "salesforce.login_url to your My Domain URL, e.g. "
                "https://yourorg.my.salesforce.com"
            )
        return self


class TransformRule(StrictModel):
    """One declarative redaction/filter rule, applied at a source's decode boundary.

    Rules run on the decoded payload BEFORE field routing, label promotion, and
    timestamp extraction — so redacting the timestamp column triggers the
    timestamp-fallback path, and a ``drop_field`` of a label-promoted column is
    rejected at load time (it would silently drop the label).
    """

    action: Literal["hash", "mask", "drop_field", "drop_row", "regex_replace"] = Field(
        description=(
            "hash (salted SHA-256 -> stable pseudonym) | mask (format-aware: emails "
            "keep the domain, IPv4 truncates to /24, else '***') | drop_field | "
            "drop_row (row filter via `match`) | regex_replace (pattern -> replacement)."
        ),
    )
    fields: list[str] = Field(
        default_factory=list,
        description=(
            "Payload field names the action applies to (required for hash/mask/"
            "drop_field/regex_replace; not used by drop_row)."
        ),
        examples=[["SOURCE_IP", "CLIENT_IP"]],
    )
    match: dict[str, str] = Field(
        default_factory=dict,
        description=(
            "drop_row only: drop rows where EVERY field equals (or glob-matches) "
            "its value, e.g. {EVENT_TYPE: Sites}."
        ),
    )
    pattern: str | None = Field(
        default=None,
        description="regex_replace only: the regular expression to replace (must compile).",
    )
    replacement: str = Field(
        default="",
        description="regex_replace only: the replacement text (backrefs allowed).",
    )
    name: str = Field(
        default="",
        description=(
            "Optional stable rule name used as the `rule` metric label for drop_row "
            'counts; defaults to "<action>-<index>".'
        ),
    )

    @model_validator(mode="after")
    def _validate_action_requirements(self) -> TransformRule:
        if self.action == "drop_row":
            if not self.match:
                raise ValueError("transform action 'drop_row' requires a non-empty `match`")
            if self.fields:
                raise ValueError("transform action 'drop_row' takes `match`, not `fields`")
        elif not self.fields:
            raise ValueError(f"transform action {self.action!r} requires non-empty `fields`")
        if self.action == "regex_replace":
            if not self.pattern:
                raise ValueError("transform action 'regex_replace' requires `pattern`")
            try:
                re.compile(self.pattern)
            except re.error as exc:
                raise ValueError(
                    f"transform pattern {self.pattern!r} does not compile: {exc}"
                ) from exc
        elif self.pattern is not None:
            raise ValueError(f"transform action {self.action!r} does not take `pattern`")
        return self


# Sampling rates are a keep-fraction in (0, 1]; 1.0 = keep everything (default).
SampleRate = Annotated[float, Field(gt=0.0, le=1.0)]

# Shape of a 15- or 18-character Salesforce record Id (a managed subscription id).
_SALESFORCE_ID_PATTERN = r"^[A-Za-z0-9]{15}(?:[A-Za-z0-9]{3})?$"
# A DeveloperName is a bare identifier; doctor also interpolates it into SOQL.
_DEVELOPER_NAME_PATTERN = r"^[A-Za-z0-9_]+$"


class PubSubManagedSubscription(StrictModel):
    """One operator-provisioned Pub/Sub managed event subscription (Salesforce Beta).

    The record itself (a ManagedEventSubscription in the org) is created by the
    operator; sf2loki never provisions it. Salesforce stores the replay cursor
    server-side and sf2loki commits to it only after a record has been delivered.
    """

    topic: str = Field(
        min_length=1,
        description=(
            "The topic the subscription delivers (its topicName). Must also be listed "
            "in pubsub.topics; it names the stream for labels, filters and doctor."
        ),
        examples=["/event/Order_Shipped__e"],
    )
    developer_name: str | None = Field(
        default=None,
        min_length=1,
        pattern=_DEVELOPER_NAME_PATTERN,
        description="The subscription's DeveloperName. Set this or subscription_id, not both.",
        examples=["sf2loki_orders"],
    )
    subscription_id: str | None = Field(
        default=None,
        pattern=_SALESFORCE_ID_PATTERN,
        description="The subscription's record Id. Set this or developer_name, not both.",
    )

    @model_validator(mode="after")
    def _validate_identity(self) -> PubSubManagedSubscription:
        if (self.developer_name is None) == (self.subscription_id is None):
            raise ValueError(
                f"managed subscription for {self.topic!r} needs exactly one of "
                "developer_name or subscription_id"
            )
        return self

    @property
    def name(self) -> str:
        """The configured identity, for logs and doctor output."""
        return self.developer_name or self.subscription_id or ""


def glob_specificity(pattern: str) -> tuple[bool, int, int]:
    """Rank matching fnmatch globs by specificity, independent of dict key order.

    Returns ``(is_exact, literal_chars, pattern_len)``: exact topic strings
    beat any wildcard, and among wildcards more literal characters beat fewer
    (with pattern length, then map order via ``max``, breaking ties). Keeps
    specific rules ahead of ``"*"`` even after Helm's ``toYaml`` sorts keys.
    """
    literals = 0
    has_wildcard = False
    i = 0
    n = len(pattern)
    while i < n:
        ch = pattern[i]
        if ch in ("*", "?"):
            has_wildcard = True
            i += 1
        elif ch == "[":
            j = i + 1
            if j < n and pattern[j] == "!":
                j += 1
            if j < n and pattern[j] == "]":
                j += 1
            close = pattern.find("]", j)
            if close == -1:
                literals += 1
                i += 1
            else:
                has_wildcard = True
                i = close + 1
        else:
            literals += 1
            i += 1
    return (not has_wildcard, literals, n)


def match_most_specific[T](rules: Mapping[str, T], topic: str, default: T) -> T:
    """Return the value for the most specific matching ``fnmatch`` glob, else *default*.

    Specificity is ranked by :func:`glob_specificity`; ``max`` keeps the first
    item on equal keys, so exact ties fall back to map insertion order.
    """
    matches = [
        (pattern, value) for pattern, value in rules.items() if fnmatch.fnmatchcase(topic, pattern)
    ]
    if not matches:
        return default
    _, value = max(matches, key=lambda item: glob_specificity(item[0]))
    return value


# SOQL/field identifier safety: object/field/EventType names are bare
# identifiers (and for SOQL, interpolated into query strings), so restrict them
# to alphanumeric and underscore characters.
_SOQL_IDENTIFIER_PATTERN = r"^[A-Za-z0-9_]+$"
_SOQL_IDENTIFIER_RE = re.compile(_SOQL_IDENTIFIER_PATTERN)
# Explicit SELECT lists may also traverse relationships via dot-separated
# identifiers (e.g. Log__r.Name); \A...\Z rejects trailing newlines as well.
_SOQL_FIELD_PATH_RE = re.compile(r"\A[A-Za-z0-9_]+(?:\.[A-Za-z0-9_]+)*\Z")


class PubSubConfig(StrictModel):
    """Salesforce Pub/Sub API (real-time event streaming) source."""

    enabled: bool = Field(default=True, description="Enable the Pub/Sub streaming source.")
    endpoint: str = Field(
        default="api.pubsub.salesforce.com:7443", description="Pub/Sub API gRPC endpoint."
    )
    default_num_requested: int = Field(
        default=100,
        ge=1,
        le=100,
        description=(
            "Flow-control batch size (1-100; Salesforce clamps at 100 and returns "
            "INVALID_ARGUMENT when over-asked)."
        ),
    )
    replay_preset: Literal["LATEST", "EARLIEST", "CUSTOM"] = Field(
        default="CUSTOM",
        description="Replay position; falls back to LATEST when no stored replay_id.",
    )
    expired_replay_fallback: dict[str, Literal["EARLIEST", "LATEST"]] = Field(
        default_factory=dict,
        description=(
            "Fallback replay preset when Salesforce rejects a stored replay_id as expired "
            "or corrupt: topic glob -> EARLIEST | LATEST, most specific matching glob wins "
            "(exact matches beat wildcards, longer literal patterns beat '*'; safe under "
            "Helm toYaml key sorting). Unmatched topics default to EARLIEST (safe for RTEM "
            "streams, which do not consume DailyDeliveredPlatformEvents). Set LATEST for "
            'custom platform event or CDC topics (e.g. {"/data/*": LATEST, "/event/*__e": '
            'LATEST} or {"*": LATEST}) to skip past an aged-out cursor rather than replaying '
            "up to 72h of backlog. Ignored for managed_subscriptions (Salesforce uses "
            "errorRecoveryReplay)."
        ),
    )
    topics: list[str] = Field(
        default_factory=list,
        description=(
            'Explicit topics, or "*" to discover RTEM *EventStream channels and *Event '
            "channels with a matching *EventStore. Include/exclude filters apply."
        ),
        examples=[["/event/LoginEventStream", "/event/ApiAnomalyEvent"]],
    )
    include: list[str] = Field(
        default_factory=lambda: ["*"],
        description="Operator inclusion globs applied to discovered/explicit topics.",
    )
    exclude: list[str] = Field(
        default_factory=list,
        description="Operator exclusion globs applied to discovered/explicit topics.",
    )
    rediscovery_interval: Duration = Field(
        default=timedelta(hours=1),
        description=(
            'How often to re-run wildcard ("*") topic discovery while running, so channels '
            "enabled after startup are picked up without a restart. 0 disables (discovery "
            "then runs only at startup)."
        ),
    )
    sample: dict[str, SampleRate] = Field(
        default_factory=dict,
        description=(
            "Opt-in lossy volume control: topic glob -> keep fraction (0-1], most "
            "specific matching glob wins (exact matches beat wildcards, longer literal "
            "patterns beat '*'; safe under Helm toYaml key sorting). Sampling is "
            "deterministic by replay_id hash, so a replay keeps exactly the same rows "
            "(Loki dedup stays intact). Sampled-out events still advance checkpoints."
        ),
        examples=[{"/event/ApiEventStream": 0.25}],
    )
    transforms: list[TransformRule] = Field(
        default_factory=list,
        description=(
            "Redaction/filter rules applied to each decoded event payload before "
            "shaping (see TransformRule)."
        ),
        json_schema_extra={"doc_list_example_commented": True},
    )
    omit_nulls: bool = Field(
        default=False,
        description=(
            "Strip top-level fields with null values from the emitted JSON log line "
            "without affecting structured_metadata or level derivation."
        ),
    )
    level_field: str | None = Field(
        default=None,
        min_length=1,
        pattern=_SOQL_IDENTIFIER_PATTERN,
        description=(
            "Optional field name used to derive the Loki level structured metadata "
            "(case-insensitive: DEBUG/FINE/FINER/FINEST -> debug, INFO -> info, "
            "WARN/WARNING -> warn, ERROR/FATAL/CRITICAL/SEVERE -> error; falls back "
            "to standard status fields if missing or unrecognised)."
        ),
    )
    bridge_max_bytes: int = Field(
        default=134_217_728,
        ge=0,
        description=(
            "Approximate byte budget for the Pub/Sub source's internal topic->events "
            "bridge queue, which sits UPSTREAM of the pipeline's sink.loki.batch."
            "queue_max_bytes. Topic tasks block (structural backpressure, propagated to "
            "flow-control credits) once the bridged-but-undrained bytes exceed this, so "
            "a sink outage can't balloon per-org buffering past the count bound. Default "
            "128 MiB; 0 disables byte accounting on the bridge."
        ),
    )
    managed_subscriptions: list[PubSubManagedSubscription] = Field(
        default_factory=list,
        description=(
            "Opt-in, Salesforce Beta: topics read through an existing managed event "
            "subscription (ManagedSubscribe) instead of Subscribe. Salesforce keeps the "
            "replay cursor; sf2loki commits it only after a record is delivered to Loki "
            "or the archive, and keeps no local checkpoint for these topics. sf2loki never "
            "creates the subscription. Empty (the default) keeps every topic unmanaged."
        ),
        examples=[[{"topic": "/event/Order_Shipped__e", "developer_name": "sf2loki_orders"}]],
        # Generated docs (config.example.yaml / Helm values) render this as [] with
        # the example item commented: an active example names a topic that is not
        # in the default pubsub.topics, so the default config would refuse to
        # load. See configdoc._is_list_example_commented.
        json_schema_extra={"doc_list_example_commented": True},
    )

    @model_validator(mode="after")
    def _validate_managed_subscriptions(self) -> PubSubConfig:
        """Reject managed entries that could never subscribe or would freeze the cursor.

        A drop holds a managed cursor (only delivered records advance it), so
        sampling or drop_row on a managed topic would stop every later commit.
        """
        if not self.managed_subscriptions:
            return self
        topics: set[str] = set()
        names: set[str] = set()
        for sub in self.managed_subscriptions:
            if sub.topic in topics:
                raise ValueError(f"pubsub.managed_subscriptions lists {sub.topic!r} twice")
            if sub.name in names:
                raise ValueError(f"pubsub.managed_subscriptions repeats subscription {sub.name!r}")
            topics.add(sub.topic)
            names.add(sub.name)
            if sub.topic == "*" or sub.topic not in self.topics:
                raise ValueError(
                    f"managed topic {sub.topic!r} must also be listed explicitly in pubsub.topics"
                )
            if not any(fnmatch.fnmatchcase(sub.topic, p) for p in self.include) or any(
                fnmatch.fnmatchcase(sub.topic, p) for p in self.exclude
            ):
                raise ValueError(
                    f"managed topic {sub.topic!r} is filtered out by pubsub.include/exclude"
                )
            rate = match_most_specific(self.sample, sub.topic, 1.0)
            if rate < 1.0:
                raise ValueError(
                    f"managed topic {sub.topic!r} cannot be sampled: a sampled-out record "
                    "holds the managed cursor, so no later record would commit"
                )
        if any(rule.action == "drop_row" for rule in self.transforms):
            raise ValueError(
                "pubsub.transforms drop_row cannot be combined with managed_subscriptions: "
                "a dropped record holds the managed cursor, so no later record would commit"
            )
        return self


class EventLogObjectConfig(StrictModel):
    """A single Salesforce event object polled via SOQL."""

    name: str = Field(
        min_length=1,
        pattern=_SOQL_IDENTIFIER_PATTERN,
        description="The event object API name to poll (e.g. LoginEvent).",
    )
    timestamp_field: str = Field(
        default="EventDate",
        min_length=1,
        pattern=_SOQL_IDENTIFIER_PATTERN,
        description="The field used as the per-row event time for polling/checkpointing.",
    )
    poll_interval: Duration = Field(
        default=timedelta(minutes=5), description="How often to poll this object."
    )
    lookback: Duration = Field(
        default=timedelta(hours=1),
        description="Initial history to fetch without a checkpoint, measured back from the cutoff.",
    )
    settle_window: Duration = Field(
        default=timedelta(0),
        ge=timedelta(0),
        description=(
            "Poll only timestamps strictly before local UTC now minus this duration. "
            "Adds ingest delay to reduce the risk of missing late-visible rows. "
            "Defaults to 5m for big_object: true and 0 for standard and custom objects. "
            "Set explicitly to 0 to disable."
        ),
    )
    sample: SampleRate = Field(
        default=1.0,
        description=(
            "Opt-in lossy volume control: keep fraction (0-1] of rows, deterministic "
            "by record Id (ASC path) or EventIdentifier (big_object path). 1.0 keeps everything."
        ),
    )
    big_object: bool = Field(
        default=False,
        description=(
            "Set true for Salesforce Big Objects (the stored RTEM event family: "
            "LoginEvent, ApiEvent, FileEventStore, *EventStore, ...). Big Objects "
            "reject ORDER BY ASC, so the source drains them newest-first (ORDER BY "
            "timestamp_field DESC) with a ratcheting upper bound and re-sorts each "
            "cycle's window ascending before emitting. Leave false for standard and "
            "custom objects (LoginHistory, MyAudit__c), which use the ASC path."
        ),
    )
    max_catchup_records: int = Field(
        default=200_000,
        ge=0,
        description=(
            "Cap on records collected into memory per big_object DESC drain cycle. "
            "The drain buffers a cycle's window in memory to re-sort it ascending; a "
            "post-outage catch-up over a large gap would otherwise be unbounded and "
            "can OOM. When the cap is hit the drain keeps the oldest max_catchup_records "
            "uncommitted rows in memory (evicting newer ones from the buffer) so catch-up "
            "proceeds oldest-first in bounded chunks across cycles. 0 = unbounded (pre-cap "
            "behaviour). Ignored on the ASC path (streamed page-by-page, already bounded)."
        ),
    )
    fields: list[str] = Field(
        default_factory=list,
        description=(
            "Explicit SOQL fields (or dot-separated relationship paths) to select instead "
            "of FIELDS(ALL). Empty selects all accessible fields via FIELDS(ALL). "
            "Id (or EventIdentifier for big_object), timestamp_field, and level_field are "
            "included automatically."
        ),
    )
    omit_nulls: bool = Field(
        default=False,
        description=(
            "Strip top-level fields with null values from the emitted JSON log line "
            "without affecting structured_metadata or level derivation."
        ),
    )
    level_field: str | None = Field(
        default=None,
        min_length=1,
        pattern=_SOQL_IDENTIFIER_PATTERN,
        description=(
            "Optional field name used to derive the Loki level structured metadata "
            "(case-insensitive: DEBUG/FINE/FINER/FINEST -> debug, INFO -> info, "
            "WARN/WARNING -> warn, ERROR/FATAL/CRITICAL/SEVERE -> error; falls back "
            "to standard status fields if missing or unrecognised)."
        ),
    )

    @field_validator("fields")
    @classmethod
    def _validate_fields(cls, value: list[str]) -> list[str]:
        for item in value:
            if not _SOQL_FIELD_PATH_RE.match(item):
                raise ValueError(
                    f"invalid SOQL field identifier or relationship path {item!r}: "
                    "expected alphanumeric/underscore segments separated by single dots"
                )
        return value

    @model_validator(mode="after")
    def _default_big_object_settle_window(self) -> EventLogObjectConfig:
        if self.big_object and "settle_window" not in self.model_fields_set:
            self.settle_window = timedelta(minutes=5)
        return self


class EventLogObjectsConfig(StrictModel):
    """Poll stored event objects via SOQL.

    Use for categories you'd rather poll than stream (or that have no stream).
    Do NOT also stream the same category.
    """

    enabled: bool = Field(default=False, description="Enable the event-object polling source.")
    objects: list[EventLogObjectConfig] = Field(
        default_factory=list,
        description="Event objects to poll.",
        json_schema_extra={"doc_list_example_commented": True},
    )
    transforms: list[TransformRule] = Field(
        default_factory=list,
        description=(
            "Redaction/filter rules applied to each polled record before shaping "
            "(see TransformRule)."
        ),
        json_schema_extra={"doc_list_example_commented": True},
    )


# Salesforce usernames are interpolated into a SOQL `LogUser.Username IN (...)`
# clause; anything with a quote/backslash/control char could break the query or
# inject SOQL, so restrict to a conservative username charset.
_SF_USERNAME_RE = re.compile(r"^[A-Za-z0-9._%+\-@]+$")


class ApexLogConfig(StrictModel):
    """Poll Apex debug logs (``ApexLog``) via the Tooling API.

    Opt-in developer-focused source. ``ApexLog`` rows only exist while a
    ``TraceFlag`` is active for a user (24h retention, TraceFlags expire by
    design) — sf2loki does NOT manage TraceFlags; enable them via ``sf debug``
    or Setup -> Debug Logs. Each log costs one extra API call to download its
    body, so this is disabled by default and excluded from the free-tier path.
    """

    enabled: bool = Field(default=False, description="Enable the ApexLog polling source.")
    poll_interval: Duration = Field(
        default=timedelta(minutes=1), description="How often to poll for new ApexLog rows."
    )
    lookback: Duration = Field(
        default=timedelta(hours=1),
        description="Initial window to fetch on first run (no checkpoint).",
    )
    users: list[str] = Field(
        default_factory=list,
        description=(
            "Salesforce usernames whose logs to ingest (matched via LogUser.Username). "
            "Empty = every ApexLog visible to the integration user."
        ),
        examples=[["integration@example.com"]],
    )
    max_body_bytes: int = Field(
        default=5_242_880,
        gt=0,
        description=(
            "Skip the body download for logs whose LogLength exceeds this (the metadata "
            "line is still shipped, flagged body_skipped); the per-line cap "
            "(sink.loki.batch.max_line_bytes) truncates whatever is shipped."
        ),
    )
    download_max_age: Duration = Field(
        default=timedelta(hours=2),
        description=(
            "Defer a failed body download until the next poll while the log is at most "
            "this old. Older logs ship metadata only and let the checkpoint advance."
        ),
    )
    sample: SampleRate = Field(
        default=1.0,
        description=(
            "Opt-in lossy volume control: keep fraction (0-1] of logs, deterministic "
            "by log Id hash (replay-stable). 1.0 keeps everything."
        ),
    )
    transforms: list[TransformRule] = Field(
        default_factory=list,
        description="Redaction/filter rules applied to each log's metadata before shaping.",
        json_schema_extra={"doc_list_example_commented": True},
    )

    @model_validator(mode="after")
    def _validate_users(self) -> ApexLogConfig:
        for user in self.users:
            if not _SF_USERNAME_RE.match(user):
                raise ValueError(
                    f"apexlog user username {user!r} contains characters not allowed in a "
                    "Salesforce username (must match [A-Za-z0-9._%+-@]+)"
                )
        return self


# Label keys injected/reserved by the pipeline + sink; a promoted ELF column
# must not reuse these (it would clobber source identity or be silently
# overridden by the injected static labels in app._produce).
_RESERVED_LABEL_KEYS: frozenset[str] = frozenset(
    {"source", "event_type", "job", "sf_org_id", "environment", "org"}
)
_LABEL_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


# Wildcard event-type: expands (at poll time) to every EventType the org
# currently produces for the configured interval — see EventLogFileSource.
EVENT_TYPE_WILDCARD = "*"


class EventLogFileTypeConfig(StrictModel):
    """Per-event-type ELF ingestion config.

    A bare string in ``eventlogfile.event_types`` coerces to ``{name: <string>}``
    (backward compatible). ``structured_metadata_fields`` defaults to ``None``,
    meaning "fall back to the global ``sink.loki.structured_metadata_fields``";
    set it to a list (including ``[]``) to override per type. ``labels`` lists
    columns promoted to stream labels — keep these LOW cardinality.
    """

    name: str = Field(
        min_length=1,
        description=(
            'The ELF EventType this override applies to (e.g. ReportExport), or "*" '
            "to discover all types."
        ),
    )
    structured_metadata_fields: list[str] | None = Field(
        default=None,
        description=(
            "Per-type override of the global sink.loki.structured_metadata_fields; "
            "omit (None) to inherit the global list, or set to [] to suppress it."
        ),
        examples=[["REPORT_ID", "OWNER_ID"]],
    )
    labels: list[str] = Field(
        default_factory=list,
        description=(
            "Columns promoted to Loki stream labels for this event type. Keep these "
            "LOW cardinality — each distinct value is a new Loki stream."
        ),
        examples=[["REQUEST_STATUS"]],
    )
    sample: SampleRate = Field(
        default=1.0,
        description=(
            "Opt-in lossy volume control: keep fraction (0-1] of this type's rows, "
            "deterministic by row key hash (replay-stable, Loki-dedup-safe). "
            "1.0 keeps everything."
        ),
    )

    @model_validator(mode="after")
    def _validate_labels(self) -> EventLogFileTypeConfig:
        # EventType names are interpolated into the SOQL file-listing query; a
        # non-identifier (stray quote, semicolon, ...) would crash at poll time
        # with MALFORMED_QUERY. "*" is the discovery wildcard, allowed as-is.
        if self.name != EVENT_TYPE_WILDCARD and not _SOQL_IDENTIFIER_RE.match(self.name):
            raise ValueError(
                f"eventlogfile event type {self.name!r} is not a valid EventType name "
                '(must match [A-Za-z0-9_]+ or be the discovery wildcard "*")'
            )
        for label in self.labels:
            if label in _RESERVED_LABEL_KEYS:
                raise ValueError(
                    f"eventlogfile type {self.name!r}: cannot promote reserved label "
                    f"key {label!r} (reserved: {', '.join(sorted(_RESERVED_LABEL_KEYS))})"
                )
            if not _LABEL_NAME_RE.match(label):
                raise ValueError(
                    f"eventlogfile type {self.name!r}: promoted label {label!r} is not a "
                    "valid Loki label name (must match [A-Za-z_][A-Za-z0-9_]*)"
                )
        return self


def _coerce_event_type(value: object) -> object:
    """Coerce a bare string event-type into a per-type mapping."""
    if isinstance(value, str):
        return {"name": value}
    return value


def _coerce_event_types(value: object) -> object:
    if isinstance(value, list):
        return [_coerce_event_type(v) for v in value]
    return value


class EventLogFileConfig(StrictModel):
    """EventLogFile (CSV) ingestion.

    Salesforce exposes ~70 EventType values (query ``SELECT EventType FROM
    EventLogFile``, or the EventType picklist, to see which your org actually
    produces); schema is read per-file. This is the workhorse for breadth —
    most activity only surfaces here, not as a streaming event.

    Ingest exactly ONE interval (``Hourly`` or ``Daily``); hourly and daily
    files are redundant copies of the same events (Salesforce), so ingesting
    both double-counts. ``Daily`` is settled (~1 day lag) and works for every
    org; ``Hourly`` is fresher but needs the Event Monitoring hourly opt-in in
    Setup, and some orgs generate ONLY Daily files — check before choosing
    Hourly.

    Use ``event_types: ["*"]`` to DISCOVER and ingest every EventType the org
    produces for the configured interval (re-checked each poll, so newly
    enabled types appear with no restart), then use ``exclude`` to drop
    categories owned by another source or high-volume types you don't want.
    Or list types explicitly — each item is a bare string (uses the global
    structured_metadata_fields, promotes no labels) or a per-type object
    (name + optional structured_metadata_fields/labels overrides). Explicit
    entries always win over discovered ones.
    """

    enabled: bool = Field(default=False, description="Enable the EventLogFile ingestion source.")
    interval: Literal["Hourly", "Daily"] = Field(
        default="Hourly",
        description=(
            "Daily (settled, ~1d lag) | Hourly (fresher, needs the Event Monitoring "
            "hourly opt-in in Setup) — pick ONE. Many orgs generate ONLY Daily files; "
            "check before Hourly."
        ),
    )
    event_types: Annotated[list[EventLogFileTypeConfig], BeforeValidator(_coerce_event_types)] = (
        Field(
            default_factory=list,
            description=(
                "ELF EventTypes to ingest (required when enabled — there is no sensible "
                '"all" default given ~70 types and the either/or-per-category model). '
                'Each item is a bare string (e.g. "Login") or a per-type object (name + '
                'optional structured_metadata_fields/labels/sample). Use "*" to discover and '
                "ingest every EventType the org produces for this interval."
            ),
            examples=[["API", "RestApi", "BulkApi", "Report", "Login"]],
            json_schema_extra={"doc_list_example_commented": True},
        )
    )
    exclude: list[str] = Field(
        default_factory=list,
        description=(
            'EventTypes to skip when the wildcard "*" is used (e.g. a category served '
            "by another source, or a high-volume type you don't want). Ignored otherwise."
        ),
    )
    poll_interval: Duration = Field(
        default=timedelta(hours=1),
        description="How often to list new EventLogFile blobs (Hourly or Daily).",
    )
    lookback: Duration = Field(
        default=timedelta(hours=24),
        description=(
            "Initial window on first run (no checkpoint); reach back far enough to "
            "cover recent settled EventLogFile blobs."
        ),
    )
    timestamp_column: str = Field(
        default="TIMESTAMP_DERIVED", description="Per-row event time column."
    )
    page_size: int = Field(default=1000, description="SOQL LIMIT for the file-listing query.")
    settle_window: Duration = Field(
        default=timedelta(0),
        description=(
            "Skip files whose CreatedDate is newer than now-settle_window, so we don't "
            "pull a half-written hourly CSV whose tail rows would then be skipped when "
            "the watermark passes it. Left unset it defaults to 5m for interval: Hourly "
            "(Hourly blobs can be listed while server-side incomplete) and 0 for Daily "
            "(files land long after the day closes). Set explicitly to override either."
        ),
    )
    download_max_age: Duration = Field(
        default=timedelta(hours=24),
        description=(
            "A file whose body keeps failing to download and is older than this is "
            "abandoned (checkpoint advances past it) so a permanently-missing file "
            "can't wedge the watermark forever. Files younger than this are retried."
        ),
    )
    transforms: list[TransformRule] = Field(
        default_factory=list,
        description=(
            "Redaction/filter rules applied to each CSV row before shaping (see TransformRule)."
        ),
        json_schema_extra={"doc_list_example_commented": True},
    )
    concurrency: int = Field(
        default=4,
        ge=1,
        description=(
            "Event types processed concurrently per poll cycle (per-type ordering "
            "and checkpoints are unaffected — types are independent). Peak memory "
            "is roughly concurrency x 8 MiB of download spool."
        ),
    )

    @property
    def discover(self) -> bool:
        """True when the wildcard "*" is present — ingest all discovered EventTypes."""
        return any(t.name == EVENT_TYPE_WILDCARD for t in self.event_types)

    @model_validator(mode="after")
    def _default_hourly_settle_window(self) -> EventLogFileConfig:
        # Hourly EventLogFile blobs can be listed while Salesforce is still writing
        # them; if ingested incomplete and the watermark then passes, the missing
        # tail rows are permanently skipped. Default a conservative settle window
        # for Hourly (only when the operator left it unset) as cheap insurance;
        # Daily files land long after the day closes and stay at 0.
        if "settle_window" not in self.model_fields_set and self.interval == "Hourly":
            self.settle_window = timedelta(minutes=5)
        return self

    @model_validator(mode="after")
    def _require_event_types_when_enabled(self) -> EventLogFileConfig:
        if self.enabled and not self.event_types:
            raise ValueError(
                "eventlogfile.enabled is true but event_types is empty; "
                'list the ELF EventType values to ingest (e.g. [Login, API]) or "*" to '
                "discover and ingest all types the org produces"
            )
        return self

    @model_validator(mode="after")
    def _forbid_dropping_promoted_labels(self) -> EventLogFileConfig:
        # drop_field of a label-promoted column would silently drop the label per
        # row; hash/mask are allowed (a pseudonymised label is a legitimate choice).
        dropped = {
            f for rule in self.transforms if rule.action == "drop_field" for f in rule.fields
        }
        if not dropped:
            return self
        for t in self.event_types:
            clash = dropped.intersection(t.labels)
            if clash:
                raise ValueError(
                    f"eventlogfile type {t.name!r}: transform drop_field removes "
                    f"column(s) {sorted(clash)} promoted to labels; remove the label "
                    "or use hash/mask instead"
                )
        return self


class SourcesConfig(StrictModel):
    """Event source selection: Pub/Sub streaming, event-object polling, and EventLogFile.

    Either/or per event category: by default ingest each category (Login,
    API, Report, ...) from exactly ONE source. Streaming
    ``/event/LoginEventStream`` AND polling ``LoginEvent`` AND pulling the
    "Login" EventLogFile are the SAME activity via different channels. A
    fail-fast guard refuses to start on an EXPLICIT overlap, and the ELF "*"
    wildcard auto-excludes categories a stream/object source already owns.
    Set ``allow_overlap: true`` to ingest a category via MULTIPLE sources on
    purpose — e.g. the real-time-but-lean stream AND the slower-but-richer
    EventLogFile rows for the same category (they are NOT byte-identical, so
    both flow — build dashboards on whichever fits).
    """

    pubsub: PubSubConfig = Field(
        default_factory=PubSubConfig, description="Pub/Sub API streaming source."
    )
    eventlog_objects: EventLogObjectsConfig = Field(
        default_factory=EventLogObjectsConfig, description="Event-object SOQL polling source."
    )
    eventlogfile: EventLogFileConfig = Field(
        default_factory=EventLogFileConfig, description="EventLogFile (CSV) ingestion source."
    )
    apexlog: ApexLogConfig = Field(
        default_factory=ApexLogConfig,
        description="ApexLog (Tooling API debug log) polling source.",
    )
    allow_overlap: bool = Field(
        default=False,
        description=(
            "Bypass the fail-fast overlap guard that refuses to start when one "
            "event category is enabled on more than one source."
        ),
    )
    label_value_limit: int = Field(
        default=DEFAULT_LABEL_VALUE_LIMIT,
        ge=0,
        description=(
            "Maximum distinct promoted values per EventLogFile event type and column. "
            "New values past the limit move the column to structured metadata until restart. "
            "Set 0 to disable this safeguard."
        ),
    )
    transform_salt: SecretStr | None = Field(
        default=None,
        description=(
            "Salt for `hash` transform rules (stable pseudonyms across sources and restarts; "
            "per-org when configured under orgs[]). Strongly recommended whenever a "
            "hash rule is configured - unsalted hashes of low-entropy values (IPs, "
            "usernames) are trivially reversible by table lookup."
        ),
    )
    transform_salt_file: Path | None = Field(
        default=None,
        description="File path to the transform hash salt (alternative to transform_salt).",
        examples=["/etc/sf2loki/secrets/transform-salt"],
    )


class LokiBatchConfig(StrictModel):
    """Loki push batching."""

    max_entries: int = Field(
        default=1000, description="Flush the batch after this many log entries."
    )
    max_bytes: int = Field(default=1_048_576, description="Flush the batch after this many bytes.")
    flush_interval: Duration = Field(
        default=timedelta(seconds=1),
        description="Flush the batch after this much time, regardless of size.",
    )
    max_line_bytes: int = Field(
        default=262144,
        description=(
            "Per-line UTF-8 byte cap; lines longer than this are truncated (with a "
            "marker) before push so one oversized row can't 400 its whole batch. "
            "Mirrors Loki's server-side `max_line_size` default (256 KiB). 0 disables."
        ),
    )
    queue_maxsize: int = Field(
        default=10_000,
        ge=100,
        description=(
            "Entry-count bound of each internal source->sink lane queue. Producers block "
            "(structural backpressure) when full. Applied PER LANE (streaming vs bulk), so "
            "the worst-case entry count is queue_maxsize x number-of-lanes (<= 2)."
        ),
    )
    queue_max_bytes: int = Field(
        default=268_435_456,
        ge=0,
        description=(
            "Approximate byte budget for queued entries, applied PER LANE (streaming vs bulk). "
            "Producers on a lane block when its budget is exceeded, even if the entry-count "
            "bound is not reached. Worst-case buffered memory during a sink outage is therefore "
            "queue_max_bytes x number-of-lanes (<= 2x). Default 256 MiB; 0 disables accounting."
        ),
    )


class EgressConfig(StrictModel):
    """Egress guardrails: rate caps and a daily byte budget (all OFF by default).

    Bytes are counted pre-compression (sum of pushed line bytes) — the closest
    approximation of what Loki-based platforms meter and bill. The rate caps
    delay pushes (lossless backpressure, propagated upstream to polling/stream
    flow control); the budget either pauses pushes until the next UTC day
    (lossless, delayed — bounded by Salesforce-side retention) or drops
    (lossy, counted in loki_entries_dropped{reason="budget"}).
    """

    max_lines_per_second: float = Field(
        default=0,
        ge=0,
        description="Token-bucket cap on pushed lines/second; 0 disables.",
    )
    max_bytes_per_second: float = Field(
        default=0,
        ge=0,
        description="Token-bucket cap on pushed (pre-compression) bytes/second; 0 disables.",
    )
    daily_byte_budget: int = Field(
        default=0,
        ge=0,
        description=(
            "Maximum pre-compression bytes pushed per UTC day; 0 disables. The used "
            "counter persists in the state store, so restarts don't reset it. WARN at "
            "80%, ERROR + budget_action at 100%."
        ),
    )
    budget_action: Literal["pause", "drop"] = Field(
        default="pause",
        description=(
            "What to do when the daily budget is exhausted: pause (hold pushes + "
            "checkpoints until the next UTC day; data delayed, never lost, readiness "
            "reports degraded) | drop (keep running, discard over-budget entries)."
        ),
    )


class DeadLetterConfig(StrictModel):
    """Optional private, bounded spool for shaped entries dropped by Loki delivery."""

    enabled: bool = Field(default=False, description="Capture permanently dropped entries.")
    path: Path = Field(
        default=Path("/var/lib/sf2loki/deadletter"),
        description="Private spool directory under a trusted, existing parent.",
    )
    max_bytes: int = Field(
        default=67_108_864, ge=65, description="Total spool bytes; prune oldest segments first."
    )
    max_file_bytes: int = Field(default=8_388_608, ge=65, description="Rotate at this byte limit.")
    retention: Duration = Field(
        default=timedelta(days=7), gt=timedelta(0), description="Prune older segments on capture."
    )
    include_budget_drops: bool = Field(
        default=False, description="Also capture entries discarded by the egress budget."
    )

    @model_validator(mode="after")
    def _validate_limits(self) -> DeadLetterConfig:
        if self.max_file_bytes > self.max_bytes:
            raise ValueError("max_file_bytes must not exceed max_bytes")
        return self


class LokiConfig(StrictModel):
    """Loki push-API sink.

    Grafana Cloud: https://logs-prod-xx.grafana.net/loki/api/v1/push (+ tenant_id + auth_token).
    Self-hosted: http://loki:3100/loki/api/v1/push (+ tenant_id -> X-Scope-OrgID).
    Local Alloy: http://alloy:3100/loki/api/v1/push (no auth).
    """

    url: str = Field(min_length=1, description="Loki push API URL.", examples=["${GC_LOKI}"])
    tenant_id: str | None = Field(
        default=None,
        description=(
            "Loki tenant (X-Scope-OrgID); required for Grafana Cloud and multi-tenant Loki."
        ),
        examples=["${GC_TENANT_ID}"],
    )
    auth_token_file: Path | None = Field(
        default=None,
        description="File path to the Loki auth token.",
        examples=["/etc/sf2loki/secrets/loki-token"],
    )
    auth_token: SecretStr | None = Field(
        default=None, description="Loki auth token, inline (alternative to auth_token_file)."
    )
    encoding: Literal["protobuf", "json"] = Field(
        default="protobuf", description="Wire encoding for the push request."
    )
    compression: Literal["snappy", "gzip", "none"] = Field(
        default="snappy",
        description=(
            "Compression: snappy (always used for protobuf) | gzip (json) | none (json only)."
        ),
    )
    batch: LokiBatchConfig = Field(
        default_factory=LokiBatchConfig, description="Push batching settings."
    )
    egress: EgressConfig = Field(
        default_factory=EgressConfig,
        description="Egress guardrails: rate caps + daily byte budget (all off by default).",
    )
    dead_letter: DeadLetterConfig = Field(
        default_factory=DeadLetterConfig, description="Local dead-letter capture and replay."
    )
    labels: dict[str, str] = Field(
        default_factory=dict,
        description=(
            "Static stream labels merged onto every push. With `orgs`, only `job` and "
            "`service_name` may be set here; `org`, `environment` and `sf_org_id` belong "
            "to each org. Single-org overrides are unchanged."
        ),
        examples=[{"service_name": "salesforce"}],
    )
    structured_metadata_fields: list[str] = Field(
        default_factory=list,
        description=(
            "Exact, case-sensitive payload field names to copy to Loki structured metadata "
            "(not stream labels). For Pub/Sub, selecting replay_id copies the base64 replay "
            "cursor instead of any payload field of the same name."
        ),
        examples=[["replay_id", "UserId", "Username", "SourceIp", "SessionKey"]],
    )


class ArchiveConfig(StrictModel):
    """Optional S3 retention for admitted daemon events before Loki delivery.

    Set bucket to enable. Use the s3 extra and configure Object Lock on the
    bucket separately. Leave object_lock_mode at none to inherit a bucket rule.
    """

    bucket: str = Field(min_length=1, description="S3 bucket name (required to enable).")
    prefix: str = Field(default="sf2loki/", description="Prefix for archived objects.")
    region: str | None = Field(default=None, description="AWS region; omit for the SDK default.")
    endpoint_url: str | None = Field(default=None, description="Optional S3-compatible endpoint.")
    compression: Literal["gzip", "none"] = Field(
        default="gzip", description="Compression of archived NDJSON objects."
    )
    object_lock_mode: Literal["none", "governance", "compliance"] = Field(
        default="none", description="Per-object lock mode; none uses any bucket default."
    )
    retain_for: Annotated[timedelta | None, BeforeValidator(_parse_duration)] = Field(
        default=None, description="Required with governance or compliance."
    )
    on_error: Literal["retry", "drop"] = Field(
        default="retry", description="Retry and hold the lane, or count the gap and send to Loki."
    )

    @model_validator(mode="after")
    def _require_retention(self) -> ArchiveConfig:
        if not self.bucket.strip():
            raise ValueError("archive bucket must not be blank")
        if self.retain_for is not None and self.retain_for <= timedelta(0):
            raise ValueError("archive retain_for must be positive")
        if self.object_lock_mode != "none" and self.retain_for is None:
            raise ValueError(
                "retain_for is required with archive Object Lock mode governance or compliance"
            )
        return self


class SinkConfig(StrictModel):
    loki: LokiConfig = Field(description="Loki sink settings.")
    archive: ArchiveConfig | None = Field(
        default=None,
        description="S3 Object Lock archive for daemon ingestion. Disabled when omitted.",
        json_schema_extra={"doc_optional_override": True},
    )


class OrgLokiConfig(StrictModel):
    """An org's Loki destination and credentials, not its delivery settings.

    Omit fields to inherit from sink.loki on the same HTTP origin. A different
    origin requires an explicit tenant and auth choice. Use auth_token: null
    for no Basic auth and tenant_id: null for no tenant header.
    """

    url: str | None = Field(
        default=None,
        description="Push URL; omit to use sink.loki.url.",
        examples=["${ORG_LOKI_URL}"],
    )
    tenant_id: str | None = Field(
        default=None,
        description="Loki tenant, or null to use no tenant identity.",
        examples=["${ORG_LOKI_TENANT_ID}"],
    )
    auth_token_file: Path | None = Field(
        default=None,
        description="Path to this route's token; omit when using auth_token.",
        examples=["/etc/sf2loki/secrets/org-loki-token"],
    )
    auth_token: SecretStr | None = Field(
        default=None,
        description="Route token, or null to use no Basic auth.",
        examples=["${ORG_LOKI_TOKEN}"],
    )


class FileStateConfig(StrictModel):
    path: Path = Field(
        default=Path("/var/lib/sf2loki/state.json"),
        description="Checkpoint file path; persist on a mounted volume for durable resume.",
    )


class S3StateConfig(StrictModel):
    """S3-compatible object-storage checkpoint store (stateless deployments).

    The whole checkpoint document lives at one key; commits use conditional
    writes (ETag If-Match) so two instances against the same key fail fast
    instead of clobbering each other. Requires the ``s3`` extra
    (``uv sync --extra s3``). Credentials come from the standard AWS
    default chain (env vars, instance/task role, shared config).
    """

    bucket: str = Field(
        default="",
        description="Bucket name (required when state.store is s3).",
    )
    key: str = Field(
        default="sf2loki/state.json",
        description="Object key holding the checkpoint document.",
    )
    region: str | None = Field(
        default=None,
        description="AWS region; omit to use the default-chain region.",
    )
    endpoint_url: str | None = Field(
        default=None,
        description="Custom S3 endpoint for MinIO/R2/Ceph; omit for AWS S3.",
        examples=["http://minio:9000"],
    )


class GcsStateConfig(StrictModel):
    """Google Cloud Storage checkpoint store (stateless deployments).

    The whole checkpoint document lives at one object; commits use GCS
    generation preconditions (ifGenerationMatch) so two instances against the
    same object fail fast instead of clobbering each other. Requires the ``gcs``
    extra (``uv sync --extra gcs``). Auth via Application Default
    Credentials (ADC); set ``service_file`` only for an explicit key file.
    """

    bucket: str = Field(
        default="",
        description="Bucket name (required when state.store is gcs).",
    )
    object_name: str = Field(
        default="sf2loki/state.json",
        description="Object name holding the checkpoint document.",
    )
    service_file: Path | None = Field(
        default=None,
        description=(
            "Path to a service-account JSON key; omit to use Application Default Credentials."
        ),
    )


class AzureStateConfig(StrictModel):
    """Azure Blob checkpoints, authenticated by Azure Identity or a mounted secret."""

    account_url: str = Field(
        default="",
        description=(
            "HTTPS storage account URL without credentials or a SAS query; "
            "required unless connection_string_file is set."
        ),
    )
    container: str = Field(
        default="",
        description="Existing container name (required when state.store is azure).",
    )
    blob_name: str = Field(
        default="sf2loki/state.json",
        description="Blob name holding the checkpoint document.",
    )
    connection_string_file: Path | None = Field(
        default=None,
        description="Path to a mounted connection string; omit to use DefaultAzureCredential.",
    )


_K8S_DNS_LABEL_RE = re.compile(r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?$")
_K8S_DNS_SUBDOMAIN_RE = re.compile(
    r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$"
)


class ConfigMapStateConfig(StrictModel):
    """Kubernetes ConfigMap checkpoint store for in-cluster or kubeconfig deployments.

    Stores the checkpoint document inside one ConfigMap using resourceVersion
    compare-and-swap writes so a second writer fails fast instead of silently
    clobbering checkpoints. Concurrent commits are grouped for
    ``batch_interval`` to keep Kubernetes API and etcd write load bounded when
    running many orgs; set ``batch_interval: 0s`` for immediate writes. Subject
    to a 900 KiB checkpoint budget under the 1 MiB ConfigMap limit. Requires
    the ``k8s`` extra (``uv sync --extra k8s``).
    """

    namespace: str = Field(
        default="default",
        description="Namespace holding the checkpoint ConfigMap.",
    )
    name: str = Field(
        default="sf2loki-checkpoints",
        description="ConfigMap name holding the checkpoint document.",
    )
    batch_interval: Duration = Field(
        default=timedelta(milliseconds=750),
        description=(
            "Wait from the first pending commit to group concurrent writes into one "
            "ConfigMap update; every caller waits for API acknowledgement. Set 0s for "
            "immediate writes."
        ),
    )
    kubeconfig: Path | None = Field(
        default=None,
        description="Path to a kubeconfig for out-of-cluster use; omit to use in-cluster config.",
    )

    @model_validator(mode="after")
    def _validate_batch_interval(self) -> ConfigMapStateConfig:
        if self.batch_interval < timedelta(0):
            raise ValueError("state.configmap.batch_interval must be >= 0")
        return self


class StateConfig(StrictModel):
    store: Literal["file", "s3", "gcs", "azure", "configmap"] = Field(
        default="file",
        description=(
            "State backend: file (local JSON, needs a persistent volume) | s3 "
            "(S3-compatible object storage, for stateless deployments; needs the "
            "sf2loki[s3] extra) | gcs (Google Cloud Storage, for stateless "
            "deployments; needs the sf2loki[gcs] extra) | azure (Azure Blob Storage, "
            "for stateless deployments; needs the sf2loki[azure] extra) | configmap "
            "(Kubernetes ConfigMap with batched writes; needs the sf2loki[k8s] extra)."
        ),
    )
    file: FileStateConfig = Field(
        default_factory=FileStateConfig, description="File-backed state store settings."
    )
    s3: S3StateConfig = Field(
        default_factory=S3StateConfig, description="S3-backed state store settings."
    )
    gcs: GcsStateConfig = Field(
        default_factory=GcsStateConfig, description="GCS-backed state store settings."
    )
    azure: AzureStateConfig = Field(
        default_factory=AzureStateConfig, description="Azure Blob state store settings."
    )
    configmap: ConfigMapStateConfig = Field(
        default_factory=ConfigMapStateConfig,
        description="Kubernetes ConfigMap state store settings.",
    )

    @model_validator(mode="after")
    def _require_remote_location(self) -> StateConfig:
        if self.store == "s3" and not self.s3.bucket:
            raise ValueError("state.store is 's3' but state.s3.bucket is empty")
        if self.store == "gcs" and not self.gcs.bucket:
            raise ValueError("state.store is 'gcs' but state.gcs.bucket is empty")
        if self.store == "azure":
            if not self.azure.container.strip():
                raise ValueError("state.store is 'azure' but state.azure.container is empty")
            if not self.azure.blob_name.strip():
                raise ValueError("state.store is 'azure' but state.azure.blob_name is empty")
            if not self.azure.account_url and self.azure.connection_string_file is None:
                raise ValueError(
                    "set state.azure.account_url or state.azure.connection_string_file"
                )
            if self.azure.account_url and not _is_azure_account_url(self.azure.account_url):
                raise ValueError(
                    "state.azure.account_url must be an HTTPS account URL without a path, "
                    "credentials, query or fragment; mount connection strings as files"
                )
        if self.store == "configmap":
            ns = self.configmap.namespace
            if not ns or len(ns) > 63 or not _K8S_DNS_LABEL_RE.match(ns):
                raise ValueError(
                    "state.configmap.namespace must be a valid Kubernetes namespace name "
                    "(lowercase letters, digits, hyphens; max 63 chars)"
                )
            cm_name = self.configmap.name
            if not cm_name or len(cm_name) > 253 or not _K8S_DNS_SUBDOMAIN_RE.match(cm_name):
                raise ValueError(
                    "state.configmap.name must be a valid Kubernetes ConfigMap name "
                    "(lowercase letters, digits, hyphens, dots; max 253 chars)"
                )
        return self


def _is_azure_account_url(value: str) -> bool:
    try:
        url = urlsplit(value)
    except ValueError:
        return False
    return (
        url.scheme == "https"
        and bool(url.hostname)
        and url.path in ("", "/")
        and not any(char.isspace() or char in "@?#" for char in value)
    )


class FileLeaseConfig(StrictModel):
    """File lease on shared storage (NFS/EFS) for active-passive failover.

    Lease-expiry semantics rather than flock (advisory locks are unreliable
    over NFS): the leader renews a holder+expiry document via atomic
    tmp+rename; a standby takes over once the lease has expired. Expiry uses
    wall-clock time, so keep the hosts NTP-synced — the ttl must comfortably
    exceed worst-case clock skew between replicas.
    """

    path: Path = Field(
        default=Path("/var/lib/sf2loki/leader.lease"),
        description="Lease file path on storage shared by all replicas.",
    )
    ttl: Duration = Field(
        default=timedelta(seconds=30),
        description=(
            "Lease lifetime: a standby takes over once the lease is this stale. "
            "Failover time is bounded by ttl; must exceed inter-host clock skew."
        ),
    )
    renew_interval: Duration = Field(
        default=timedelta(seconds=10),
        description="How often the leader re-writes the lease (must be < ttl/2).",
    )
    holder_id: str = Field(
        default="",
        description=(
            "Stable identity written into the lease; defaults to hostname-pid at "
            "startup. Set explicitly when hostnames aren't unique."
        ),
    )

    @model_validator(mode="after")
    def _renew_must_beat_ttl(self) -> FileLeaseConfig:
        if self.renew_interval.total_seconds() * 2 >= self.ttl.total_seconds():
            raise ValueError(
                "coordinate.file_lease.renew_interval must be less than half the ttl "
                f"(renew {self.renew_interval.total_seconds():g}s vs "
                f"ttl {self.ttl.total_seconds():g}s) so a single missed renewal "
                "cannot cost leadership"
            )
        return self


class K8sLeaseConfig(StrictModel):
    """Kubernetes Lease for active-passive failover (coordination.k8s.io/v1).

    The leader renews a Lease object (holderIdentity + renewTime); a standby
    watches and takes over once the lease is stale (renewTime + duration in the
    past). Optimistic concurrency uses the Lease's resourceVersion. Requires the
    ``k8s`` extra (``uv sync --extra k8s``). In-cluster config by default;
    set ``kubeconfig`` for out-of-cluster dev.
    """

    namespace: str = Field(default="default", description="Namespace holding the Lease object.")
    name: str = Field(
        default="sf2loki-leader",
        description="Lease object name (shared by all replicas).",
    )
    identity: str = Field(
        default="",
        description=(
            "holderIdentity written into the Lease; defaults to the pod name "
            "($HOSTNAME) at startup."
        ),
    )
    lease_duration: Duration = Field(
        default=timedelta(seconds=30),
        description=(
            "Lease lifetime: a standby takes over once the lease is this stale. "
            "Failover time is bounded by this."
        ),
    )
    renew_interval: Duration = Field(
        default=timedelta(seconds=10),
        description="How often the leader renews the Lease (must be < lease_duration/2).",
    )
    kubeconfig: Path | None = Field(
        default=None,
        description=("Path to a kubeconfig for out-of-cluster dev; omit to use in-cluster config."),
    )

    @model_validator(mode="after")
    def _renew_must_beat_duration(self) -> K8sLeaseConfig:
        if self.renew_interval.total_seconds() * 2 >= self.lease_duration.total_seconds():
            raise ValueError(
                "coordinate.k8s_lease.renew_interval must be less than half the "
                f"lease_duration (renew {self.renew_interval.total_seconds():g}s vs "
                f"lease_duration {self.lease_duration.total_seconds():g}s) so a single "
                "missed renewal cannot cost leadership"
            )
        return self


# Doctor objects must be separate from every live object named in the same config.
LEASE_PROBE_PREFIX = "sf2loki/doctor/leases/"
STATE_PROBE_SUFFIX = ".sf2loki-doctor-probe"


class _ObjectLeaseConfig(StrictModel):
    bucket: str = Field(default="", description="Lease bucket; required when selected.")
    ttl: Duration = Field(
        default=timedelta(seconds=30),
        description="How long a standby must observe an unchanged lease before takeover.",
    )
    renew_interval: Duration = Field(
        default=timedelta(seconds=5),
        description="Renewal and polling interval; positive and less than half the ttl.",
    )
    holder_id: str = Field(
        default="",
        max_length=256,
        description="Diagnostic holder identity; omit to use hostname-pid.",
    )

    @model_validator(mode="after")
    def _renew_must_beat_ttl(self) -> _ObjectLeaseConfig:
        if not timedelta() < self.renew_interval < self.ttl / 2:
            raise ValueError("renew_interval must be positive and less than half the ttl")
        return self


class S3LeaseConfig(_ObjectLeaseConfig):
    """Lease on a private S3 object with create-only and ETag-conditional PUTs."""

    key: str = Field(
        default="sf2loki/leader.lease",
        description="Lease key shared by all replicas, distinct from the checkpoint key.",
    )
    region: str | None = Field(default=None, description="AWS region; omit for the default.")
    endpoint_url: str | None = Field(
        default=None,
        description="Custom S3 endpoint; it must enforce conditional PUTs and strong consistency.",
    )


class GcsLeaseConfig(_ObjectLeaseConfig):
    """Lease on a private GCS object with generation-conditional writes."""

    object_name: str = Field(
        default="sf2loki/leader.lease",
        description="Lease object shared by all replicas, distinct from the checkpoint object.",
    )
    service_file: Path | None = Field(
        default=None,
        description="Path to a service-account JSON key; omit for Application Default Credentials.",
    )


class CoordinateConfig(StrictModel):
    """Leadership coordination for active-passive HA; noop is single-instance."""

    type: Literal["noop", "file_lease", "k8s_lease", "s3_lease", "gcs_lease"] = Field(
        default="noop",
        description=(
            "noop (single instance) | file_lease (shared lease file) | "
            "k8s_lease (Kubernetes Lease; needs sf2loki[k8s]) | "
            "s3_lease (S3 object; needs sf2loki[s3]) | gcs_lease (GCS object; needs sf2loki[gcs])."
        ),
    )
    file_lease: FileLeaseConfig = Field(
        default_factory=FileLeaseConfig, description="File-lease coordinator settings."
    )
    k8s_lease: K8sLeaseConfig = Field(
        default_factory=K8sLeaseConfig, description="Kubernetes-Lease coordinator settings."
    )
    s3_lease: S3LeaseConfig = Field(
        default_factory=S3LeaseConfig, description="S3 object-lease coordinator settings."
    )
    gcs_lease: GcsLeaseConfig = Field(
        default_factory=GcsLeaseConfig, description="GCS object-lease coordinator settings."
    )

    @model_validator(mode="after")
    def _require_lease_location(self) -> CoordinateConfig:
        if self.type == "s3_lease":
            bucket, name, field = self.s3_lease.bucket, self.s3_lease.key, "key"
        elif self.type == "gcs_lease":
            bucket, name, field = self.gcs_lease.bucket, self.gcs_lease.object_name, "object_name"
        else:
            return self
        if not bucket.strip():
            raise ValueError(f"coordinate.{self.type}.bucket is empty")
        if not name.strip():
            raise ValueError(f"coordinate.{self.type}.{field} is empty")
        if name.startswith(LEASE_PROBE_PREFIX) or name.endswith(STATE_PROBE_SUFFIX):
            raise ValueError(f"coordinate.{self.type}.{field} uses a reserved doctor probe name")
        return self


class TelemetryConfig(StrictModel):
    """OTLP/HTTP metrics and optional stage traces.

    When ``enabled`` is false, metrics are still recorded in-process (cheap, used
    by tests via the in-memory reader) but exported nowhere — there is no
    Prometheus scrape endpoint; sf2loki is OTLP-push-native.
    """

    enabled: bool = Field(default=False, description="Push all metrics via OTLP/HTTP.")
    endpoint: str = Field(
        default="",
        description=(
            "Full OTLP/HTTP metrics URL. For Grafana Cloud this is the stack OTLP "
            "gateway, e.g. https://otlp-gateway-<zone>.grafana.net/otlp/v1/metrics; "
            "for a local Alloy otelcol.receiver.otlp, e.g. http://alloy:4318/v1/metrics."
        ),
        examples=["https://otlp-gateway-<zone>.grafana.net/otlp/v1/metrics"],
    )
    traces_enabled: bool = Field(
        default=False, description="Export stage traces via OTLP/HTTP; requires enabled."
    )
    traces_endpoint: str = Field(
        default="",
        description=(
            "Full OTLP/HTTP traces URL. If blank, derive it by replacing the terminal "
            "/v1/metrics path with /v1/traces (no query on the metrics URL)."
        ),
    )
    trace_sample_ratio: float = Field(
        default=1.0,
        ge=0.0,
        le=1.0,
        description="Fraction of root stage traces to sample when enabled (0 to 1 inclusive).",
    )
    auth: Literal["basic", "none"] = Field(
        default="basic",
        description=(
            'Auth for the OTLP endpoint. "basic" sends Authorization: Basic '
            'base64(user:token); "none" sends none (e.g. in-cluster Alloy). For '
            "basic, the credentials default to the Loki sink's tenant_id/auth_token "
            "when left blank — Grafana Cloud uses one stack credential for both "
            "Loki and OTLP."
        ),
    )
    basic_auth_user: str = Field(
        default="",
        description="Basic-auth username; defaults to the Loki sink's tenant_id when blank.",
    )
    basic_auth_token: SecretStr | None = Field(
        default=None,
        description="Basic-auth token, inline; defaults to the Loki sink's auth_token when blank.",
    )
    basic_auth_token_file: Path | None = Field(
        default=None,
        description="File path to the basic-auth token (alternative to basic_auth_token).",
        examples=["/etc/sf2loki/secrets/otlp-token"],
    )
    headers: dict[str, str] = Field(
        default_factory=dict,
        description=(
            "Explicit headers, merged on top of any computed Authorization header. "
            "Values support ${ENV} interpolation at config load."
        ),
    )
    export_interval: Duration = Field(
        default=timedelta(seconds=60),
        description="How often to export accumulated metrics via OTLP.",
    )
    resource_attributes: dict[str, str] = Field(
        default_factory=dict,
        description="Extra OTel resource attributes merged onto the defaults (service.name, etc.).",
    )

    @model_validator(mode="after")
    def _export_interval_must_be_usable(self) -> TelemetryConfig:
        # The exporter takes whole milliseconds and refuses zero.
        if self.enabled and self.export_interval < timedelta(milliseconds=1):
            raise ValueError("service.telemetry.export_interval must be at least 1ms")
        return self

    def resolved_traces_endpoint(self) -> str:
        """Return the trace route when enabled, otherwise leave it unused."""
        if not self.traces_enabled:
            return ""
        if not self.enabled:
            raise ConfigError("service.telemetry.enabled must be true to enable traces")
        from sf2loki.obs.tracing import resolve_traces_endpoint

        try:
            return resolve_traces_endpoint(self.endpoint, self.traces_endpoint)
        except ValueError as exc:
            raise ConfigError(f"service.telemetry.traces_endpoint: {exc}") from None


def _lowercase_str(value: object) -> object:
    return value.lower() if isinstance(value, str) else value


LogLevel = Literal["debug", "info", "warning", "warn", "error", "critical"]


class ServiceConfig(StrictModel):
    log_level: Annotated[LogLevel, BeforeValidator(_lowercase_str)] = Field(
        default="info",
        description=(
            "Application log level: debug | info | warning | error | critical (case-insensitive)."
        ),
    )
    log_format: Literal["json", "logfmt"] = Field(
        default="json", description="Application log output format."
    )
    health_addr: str = Field(
        default=":8080", description="Address to bind the health-check HTTP server."
    )
    status_endpoint: bool = Field(
        default=True,
        description="Serve the runtime summary at /statusz on the existing health listener. "
        "Set false to disable it without changing the health probes.",
    )
    shutdown_grace: Duration = Field(
        default=timedelta(seconds=25),
        description="Grace period allowed for in-flight work to finish on shutdown.",
    )
    unready_after_sink_failing: Duration = Field(
        default=timedelta(minutes=15),
        description=(
            "/readyz reports 503 when Loki pushes have been failing continuously for this "
            "long (data is retried and safe, but the instance is degraded and an "
            "orchestrator should surface it). 0 disables the readiness degradation."
        ),
    )
    telemetry: TelemetryConfig = Field(
        default_factory=TelemetryConfig, description="OTLP metrics and optional stage traces."
    )


_ORG_NAME_PATTERN = r"^[A-Za-z0-9_-]+$"


def _default_limits_enabled(salesforce: SalesforceConfig, sources: SourcesConfig) -> None:
    """Default ``salesforce.limits.enabled`` to True when Pub/Sub topics are configured.

    Leaves an explicit operator setting (``enabled: false`` or ``enabled: true``)
    untouched. Gives Pub/Sub deployments ``DailyDeliveredPlatformEvents`` headroom
    visibility out of the box without polling ``/limits`` on deployments that do
    not subscribe to any Pub/Sub topic (#692).
    """
    limits = salesforce.limits
    if (
        "enabled" not in limits.model_fields_set
        and sources.pubsub.enabled
        and bool(sources.pubsub.topics)
    ):
        limits.enabled = True


class OrgConfig(StrictModel):
    """One Salesforce org in a multi-org deployment.

    ``name`` becomes the ``org`` stream label value and the checkpoint-key
    prefix (``org=<name>:``), so it must be a short slug (letters, digits,
    ``_``, ``-``). Each org carries its own ``salesforce`` connection and its
    own ``sources`` selection. A sink override selects a destination, but
    delivery settings, state store, coordinator and service stay shared.
    """

    name: str = Field(
        min_length=1,
        pattern=_ORG_NAME_PATTERN,
        description=(
            "Org identifier: becomes the `org` stream label and the checkpoint "
            "key prefix. Letters, digits, underscore, hyphen only; must be unique."
        ),
        examples=["prod"],
    )
    salesforce: SalesforceConfig = Field(
        description="This org's Salesforce connection and authentication."
    )
    sources: SourcesConfig = Field(
        default_factory=SourcesConfig, description="This org's event source selection and settings."
    )
    sink: OrgLokiConfig | None = Field(
        default=None,
        description="Optional Loki destination and auth override; omit for the deployment route.",
        json_schema_extra={"doc_optional_override": True},
    )

    @model_validator(mode="after")
    def _resolve_limits_default(self) -> OrgConfig:
        _default_limits_enabled(self.salesforce, self.sources)
        return self


class Config(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="SF2LOKI_",
        env_nested_delimiter="__",
        extra="forbid",
    )

    salesforce: SalesforceConfig | None = Field(
        default=None,
        description=(
            "Single-org Salesforce connection and authentication. Set this OR `orgs` "
            "(exactly one). Omit when using the multi-org `orgs` list."
        ),
    )
    orgs: list[OrgConfig] = Field(
        default_factory=list,
        description=(
            "Multi-org list: ingest several Salesforce orgs from one process. Set this OR "
            "top-level `salesforce` (exactly one). Each entry carries its own salesforce "
            "+ sources and an optional sink destination; delivery, state, coordinate and "
            "service stay shared."
        ),
        # Generated docs (config.example.yaml / Helm values) render this block
        # COMMENTED OUT: it is the multi-org alternative to the single-org
        # `salesforce` block above, and the two are mutually exclusive (exactly
        # one), so the generated default is a valid single-org shape rather than
        # an invalid both-set one. See configdoc._is_doc_commented.
        json_schema_extra={"doc_commented": True},
    )
    sources: SourcesConfig = Field(
        default_factory=SourcesConfig,
        description=(
            "Single-org event source selection and settings. Ignored (and rejected if "
            "customized) when `orgs` is used — put per-org sources under each org."
        ),
    )
    sink: SinkConfig = Field(description="Log sink settings.")
    state: StateConfig = Field(
        default_factory=StateConfig, description="Checkpoint/state store settings."
    )
    coordinate: CoordinateConfig = Field(
        default_factory=CoordinateConfig,
        description="Leadership coordination for active-passive HA.",
    )
    service: ServiceConfig = Field(
        default_factory=ServiceConfig, description="Application-level service settings."
    )

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        # env overrides the YAML-derived init values (env first = highest priority).
        return (env_settings, init_settings, dotenv_settings, file_secret_settings)

    @model_validator(mode="after")
    def _validate_org_topology(self) -> Config:
        """Enforce exactly-one-of (top-level salesforce | non-empty orgs) + unique names.

        The old single-org shape (top-level ``salesforce:``) stays valid; the new
        multi-org shape uses ``orgs:``. Setting both, or neither, is fatal — with a
        message as actionable as the old "missing salesforce" error. When ``orgs`` is
        used, top-level ``sources`` must be left at its default (per-org sources live
        under each org, so a top-level block would be silently ignored otherwise).
        """
        has_top = self.salesforce is not None
        has_orgs = bool(self.orgs)
        if has_top and has_orgs:
            raise ValueError(
                "set EITHER top-level 'salesforce' (single-org) OR 'orgs' (multi-org), not both"
            )
        if not has_top and not has_orgs:
            raise ValueError(
                "no Salesforce org configured: set top-level 'salesforce' (single-org) "
                "or a non-empty 'orgs' list (multi-org)"
            )
        if has_orgs:
            names = [o.name for o in self.orgs]
            dupes = sorted({n for n in names if names.count(n) > 1})
            if dupes:
                raise ValueError(
                    f"duplicate org name(s) {dupes}; each orgs[].name must be unique "
                    "(it is the 'org' label value and checkpoint key prefix)"
                )
            if self.sources != SourcesConfig():
                raise ValueError(
                    "top-level 'sources' cannot be combined with 'orgs'; move per-org "
                    "source config under each entry's 'sources' key"
                )
        return self

    @model_validator(mode="after")
    def _validate_multi_org_static_labels(self) -> Config:
        if self.orgs:
            try:
                guard_static_labels(
                    self.sink.loki.labels, reserved=MULTI_ORG_RESERVED_STATIC_LABELS
                )
            except LabelGuardError as exc:
                # The guard reports unknown keys first. Include any reserved keys
                # in the remedy so users can fix both problems in one edit.
                reserved = sorted(self.sink.loki.labels.keys() & MULTI_ORG_RESERVED_STATIC_LABELS)
                if not reserved:
                    raise ValueError(f"Invalid sink.loki.labels: {exc}") from exc
                raise ValueError(
                    f"{exc}. With 'orgs', remove these keys from sink.loki.labels: "
                    f"{', '.join(reserved)}. "
                    "Per-org labels: org comes from orgs[].name; environment comes from "
                    "orgs[].salesforce.environment (production or sandbox); sf_org_id comes "
                    "from orgs[].salesforce.org_id if set, otherwise from Salesforce userinfo "
                    "using that org's token."
                ) from exc
        return self

    @model_validator(mode="after")
    def _validate_routed_default_auth(self) -> Config:
        loki = self.sink.loki
        if loki.auth_token is None or not any(org.sink is not None for org in self.orgs):
            return self
        if loki.auth_token_file is not None:
            raise ValueError(
                "with org sink overrides, set only one of sink.loki.auth_token or auth_token_file"
            )
        if not loki.auth_token.get_secret_value().strip():
            raise ValueError(
                "with org sink overrides, sink.loki.auth_token must be non-blank or null"
            )
        return self

    @model_validator(mode="after")
    def _validate_object_lease_topology(self) -> Config:
        coord = self.coordinate
        if coord.type == "s3_lease":
            lease = coord.s3_lease.bucket, coord.s3_lease.key
        elif coord.type == "gcs_lease":
            lease = coord.gcs_lease.bucket, coord.gcs_lease.object_name
        else:
            return self
        if self.state.store == "s3":
            checkpoint = self.state.s3.bucket, self.state.s3.key
        elif self.state.store == "gcs":
            checkpoint = self.state.gcs.bucket, self.state.gcs.object_name
        else:
            raise ValueError(f"coordinate.type={coord.type} requires shared state.store: s3 or gcs")
        if not all(part.strip() for part in checkpoint):
            raise ValueError("object leases require a non-blank checkpoint bucket and object name")
        if checkpoint[1].startswith(LEASE_PROBE_PREFIX):
            raise ValueError(
                "the checkpoint object uses the reserved coordinator doctor probe prefix"
            )
        # Endpoint and credential strings do not prove that two names refer to different
        # objects (for example, an alias or an interoperability endpoint).
        if checkpoint == lease:
            raise ValueError("the lease and checkpoint must use separate bucket/object pairs")
        # Backfill derives its own object from the configured checkpoint key.
        if lease == (checkpoint[0], f"{checkpoint[1]}-backfill"):
            raise ValueError("the lease must not use the backfill checkpoint object")
        return self

    @model_validator(mode="after")
    def _resolve_limits_default(self) -> Config:
        if self.salesforce is not None:
            _default_limits_enabled(self.salesforce, self.sources)
        return self

    def resolved_orgs(self) -> list[OrgConfig]:
        """Normalise single-org and multi-org configs into one org list.

        A single-org config (top-level ``salesforce``) yields exactly one entry with
        an EMPTY name — the legacy/no-prefix mode: no ``org`` label is added and
        checkpoint keys stay unprefixed, so existing state files and streams are
        bit-identical. A multi-org config returns its ``orgs`` list verbatim.
        """
        if self.orgs:
            return list(self.orgs)
        assert self.salesforce is not None  # guaranteed by _validate_org_topology
        # model_construct: bypass validation for the empty-name legacy sentinel
        # (name="" violates OrgConfig's min_length/pattern by design).
        return [
            OrgConfig.model_construct(name="", salesforce=self.salesforce, sources=self.sources)
        ]


def select_org(cfg: Config, name: str | None) -> tuple[OrgConfig, str | None]:
    """Pick one org for the single-org CLI commands (``doctor``/``backfill``).

    ``name`` None selects the first configured org (the legacy empty-name org for
    single-org configs). Returns ``(org, note)`` where ``note`` is a human message
    printed when more than one org is configured (so the operator knows the command
    scoped to one). Raises :class:`ConfigError` for an unknown ``--org`` name.
    """
    orgs = cfg.resolved_orgs()
    chosen: OrgConfig
    if not name:
        chosen = orgs[0]
    else:
        match = next((o for o in orgs if o.name == name), None)
        if match is None:
            available = [o.name for o in orgs if o.name] or ["<single-org>"]
            raise ConfigError(f"--org {name!r} is not configured; available orgs: {available}")
        chosen = match
    note = None
    if len([o for o in orgs if o.name]) > 1:
        names = [o.name for o in orgs]
        note = (
            f"multiple orgs configured {names}; this command operates on org "
            f"'{chosen.name}' only (use --org to choose another)"
        )
    return chosen, note


def as_single_org_view(cfg: Config, org: OrgConfig) -> Config:
    """Return a single-org ``Config`` view scoped to *org* for the CLI commands.

    ``doctor`` and ``backfill`` consume ``cfg.salesforce``/``cfg.sources`` directly;
    this hands them the selected org's connection + sources with a guaranteed
    non-None ``salesforce`` (shared sink/state/service/coordinate untouched). Uses
    ``model_copy`` so no re-validation runs on the already-resolved secrets.
    """
    return cfg.model_copy(update={"salesforce": org.salesforce, "sources": org.sources, "orgs": []})


def _resolve_secret_file(
    file: Path | None, existing: SecretStr | None, what: str
) -> SecretStr | None:
    if existing is not None and existing.get_secret_value().strip():
        return existing
    if file is None:
        return None
    try:
        value = file.read_text().strip()
    except PermissionError as exc:
        raise ConfigError(
            f"cannot read {what} from {file}: permission denied. The service runs "
            "as uid 10001 in the container, so host-side secret files must be "
            "readable by it — e.g. `chmod 640` + `chown` the file to a group the "
            "container user is in, or mount the secrets group-readable "
            "(chmod 0600 root-owned files crash-loop the container)."
        ) from exc
    except OSError as exc:
        raise ConfigError(f"cannot read {what} from {file}: {exc}") from exc
    if not value:
        raise ConfigError(f"{what} file {file} is empty or contains only whitespace")
    return SecretStr(value)


def _loki_origin(url: str, where: str) -> tuple[str, bytes, int]:
    # Compare the host and scheme as HTTPX will send them (including IDNA),
    # and reject even an empty userinfo delimiter before HTTPX can elide it.
    try:
        parsed = httpx.URL(url)
        has_userinfo = bool(parsed.userinfo) or "@" in urlsplit(url).netloc
    except httpx.InvalidURL, ValueError, UnicodeError:
        raise ConfigError(f"{where}: expected an absolute HTTP(S) push URL") from None
    if has_userinfo:
        raise ConfigError(f"{where}: URL userinfo is forbidden; use the Loki auth fields")
    if parsed.scheme not in {"http", "https"} or not parsed.raw_host:
        raise ConfigError(f"{where}: expected an absolute HTTP(S) push URL")
    if parsed.port is not None and not 1 <= parsed.port <= 65535:
        raise ConfigError(f"{where}: push URL port is out of range")
    return parsed.scheme, parsed.raw_host, parsed.port or (443 if parsed.scheme == "https" else 80)


def _org_loki_route(
    default: LokiConfig, origin: tuple[str, bytes, int], org: OrgConfig
) -> LokiConfig:
    override = org.sink
    if override is None:
        return default
    where = f"org {org.name!r} sink"
    fields = override.model_fields_set
    if "url" in fields and override.url is None:
        raise ConfigError(f"{where}.url: omit this key to inherit the deployment URL")
    url = default.url if override.url is None else override.url
    same_origin = _loki_origin(url, f"{where}.url") == origin
    inline = "auth_token" in fields
    from_file = "auth_token_file" in fields
    if inline and from_file:
        raise ConfigError(f"{where}: set only one of auth_token or auth_token_file")
    if not same_origin and (not (inline or from_file) or "tenant_id" not in fields):
        raise ConfigError(
            f"{where}: a different URL origin requires an explicit tenant_id and "
            "auth_token or auth_token_file; use auth_token: null for no Basic auth"
        )
    if from_file:
        if override.auth_token_file is None:
            raise ConfigError(f"{where}.auth_token_file: set a file or use auth_token: null")
        try:
            token = _resolve_secret_file(override.auth_token_file, None, "Loki auth token")
        except ConfigError, UnicodeError:
            raise ConfigError(
                f"{where}.auth_token_file: expected a readable, non-empty token file"
            ) from None
    else:
        token = override.auth_token if inline else default.auth_token
        if token is not None and not token.get_secret_value().strip():
            raise ConfigError(f"{where}.auth_token: expected a non-blank token or null")
    tenant = override.tenant_id if "tenant_id" in fields else default.tenant_id
    route = default.model_copy(
        update={"url": url, "tenant_id": tenant, "auth_token": token, "auth_token_file": None}
    )
    _validate_loki_tenant(route, where)
    return route


def _validate_loki_tenant(route: LokiConfig, where: str) -> None:
    tenant = route.tenant_id
    if tenant is not None and (not tenant or not all(33 <= ord(ch) <= 126 for ch in tenant)):
        raise ConfigError(f"{where}.tenant_id: use a non-blank ASCII identifier or null")
    if tenant is not None and ":" in tenant and route.auth_token is not None:
        raise ConfigError(f"{where}.tenant_id: a Basic auth username cannot contain a colon")


def resolve_loki_routes(cfg: Config) -> dict[str, LokiConfig]:
    """Resolve all trusted aliases before probing or sending to any routed destination.

    An empty map means the deployment uses the original shared-sink path.
    Never change cfg.sink.loki: it remains the fallback route and the source
    of deployment-wide OTLP defaults. Do not cache partially resolved routes.
    """
    if not any(org.sink is not None for org in cfg.orgs):
        return {}
    default = cfg.sink.loki
    origin = _loki_origin(default.url, "sink.loki.url")
    _validate_loki_tenant(default, "sink.loki")
    return {org.name: _org_loki_route(default, origin, org) for org in cfg.orgs}


def _resolve_salesforce_secrets(sf: SalesforceConfig, *, where: str = "") -> None:
    """Resolve one Salesforce config's required secret in place (auth_mode-dependent).

    ``where`` (e.g. ``"org 'prod': "``) is prefixed to the error so a multi-org
    misconfiguration names the offending org.
    """
    if sf.auth_mode == "client_credentials":
        sf.client_secret = _resolve_secret_file(
            sf.client_secret_file, sf.client_secret, "salesforce client secret"
        )
        if sf.client_secret is None:
            raise ConfigError(
                f"{where}salesforce client secret required for "
                "auth_mode=client_credentials (set client_secret or client_secret_file)"
            )
    else:  # jwt_bearer
        sf.private_key = _resolve_secret_file(
            sf.private_key_file, sf.private_key, "salesforce private key"
        )
        if sf.private_key is None:
            raise ConfigError(
                f"{where}salesforce private key required for auth_mode=jwt_bearer "
                "(set private_key or private_key_file)"
            )


def resolve_secrets(cfg: Config) -> Config:
    """Load file-injected secrets in place; fail fast on missing required secrets.

    The required Salesforce secret depends on ``auth_mode``: ``client_credentials``
    needs ``client_secret``; ``jwt_bearer`` needs ``private_key``. Per-org configs
    resolve each org's salesforce secret and each org's transform hash salt (both
    live under the org); the legacy single-org path resolves the same objects via
    the one-entry ``resolved_orgs()`` view.
    """
    for org in cfg.resolved_orgs():
        where = f"org {org.name!r}: " if org.name else ""
        _resolve_salesforce_secrets(org.salesforce, where=where)
        # Transform hash salt is optional (hash rules work unsalted, with a documented
        # rainbow-table caveat), so resolve a file if given but never require it.
        org.sources.transform_salt = _resolve_secret_file(
            org.sources.transform_salt_file,
            org.sources.transform_salt,
            "transform hash salt",
        )
    cfg.sink.loki.auth_token = _resolve_secret_file(
        cfg.sink.loki.auth_token_file,
        cfg.sink.loki.auth_token,
        "loki auth token",
    )
    # Telemetry basic-auth token is optional (falls back to the Loki token when
    # left unset), so resolve it if a file is given but never require it here.
    cfg.service.telemetry.basic_auth_token = _resolve_secret_file(
        cfg.service.telemetry.basic_auth_token_file,
        cfg.service.telemetry.basic_auth_token,
        "telemetry basic auth token",
    )
    # Telemetry auth="basic" with no resolvable credentials would silently
    # export unauthenticated OTLP (the gateway 401s every batch) — fail fast.
    telemetry = cfg.service.telemetry
    if telemetry.enabled and telemetry.auth == "basic":
        user = telemetry.basic_auth_user or (cfg.sink.loki.tenant_id or "")
        token = telemetry.basic_auth_token or cfg.sink.loki.auth_token
        if not (user and token):
            raise ConfigError(
                "service.telemetry.auth is 'basic' but no credentials resolve: set "
                "basic_auth_user + basic_auth_token(_file), or set the Loki sink's "
                "tenant_id + auth_token(_file) (the telemetry defaults), or use "
                "service.telemetry.auth: none for an unauthenticated endpoint"
            )
    return cfg


def telemetry_headers(telemetry: TelemetryConfig, loki: LokiConfig) -> dict[str, str]:
    """Build the final OTLP export headers (Basic auth + any explicit headers).

    For ``auth="basic"`` the credentials default to the Loki sink's
    ``tenant_id``/``auth_token`` when not set explicitly (Grafana Cloud shares one
    stack credential across Loki and OTLP). ``auth="none"`` sends no Authorization
    header (e.g. an in-cluster Alloy receiver). Explicit ``headers`` always merge
    on top. The base64 value carries no trailing newline (required by the gateway).
    """
    headers: dict[str, str] = {}
    if telemetry.auth == "basic":
        user = telemetry.basic_auth_user or (loki.tenant_id or "")
        token_secret = telemetry.basic_auth_token or loki.auth_token
        token = token_secret.get_secret_value() if token_secret is not None else ""
        if user and token:
            encoded = base64.b64encode(f"{user}:{token}".encode()).decode("ascii")
            headers["Authorization"] = f"Basic {encoded}"
    headers.update(telemetry.headers)
    return headers


def load(path: Path | None = None) -> Config:
    """Load config from an optional YAML file, apply env overrides, resolve secrets."""
    data: dict[str, Any] = {}
    if path is not None:
        try:
            raw = path.read_text()
        except OSError as exc:
            raise ConfigError(f"cannot read config file {path}: {exc}") from exc
        loaded = yaml.safe_load(raw) or {}
        if not isinstance(loaded, dict):
            raise ConfigError(f"config file {path} must be a YAML mapping")
        data = _interpolate_env(loaded)
    try:
        cfg = Config(**data)
    except ValidationError as exc:
        # Pydantic's chained traceback can repeat the raw input, including secrets.
        raise ConfigError(f"invalid configuration:\n{_format_validation_error(exc)}") from None
    cfg.service.telemetry.resolved_traces_endpoint()
    return resolve_secrets(cfg)


def _format_validation_error(exc: ValidationError) -> str:
    """Render a pydantic ValidationError as one readable line per problem.

    Unknown keys (``extra_forbidden``) get a dedicated message — they are the
    most common operator mistake (a typo'd key silently disabling a feature)
    and pydantic's default wording doesn't say "unknown key".
    """
    lines: list[str] = []
    for err in exc.errors():
        path = ".".join(str(part) for part in err["loc"]) or "<root>"
        if err["type"] == "extra_forbidden":
            lines.append(
                f"  {path}: unknown configuration key (check for typos; "
                "see docs/config-reference.md for valid keys)"
            )
        else:
            lines.append(f"  {path}: {err['msg']}")
    return "\n".join(lines)
