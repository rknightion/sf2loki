"""Salesforce OAuth 2.0 JWT bearer flow — server-to-server token provider.

Ref: docs/getting-started.md (auth), docs/deployment/high-availability.md (HA).
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TypeGuard

import httpx
import jwt
import tenacity

from sf2loki.config import REFRESH_SKEW, SalesforceConfig
from sf2loki.obs.metrics import Metrics

# JWT assertion lifetime — Salesforce rejects exp > 3 minutes in the future.
_JWT_LIFETIME: timedelta = timedelta(seconds=180)

# Domains Salesforce serves org APIs from, including Government Cloud and China.
_SALESFORCE_DOMAINS = (
    ".salesforce.com",
    ".salesforce.mil",
    ".sfcrmproducts.cn",
    ".force.com",
    ".cloudforce.com",
    ".database.com",
)


class AuthError(Exception):
    """Raised when Salesforce authentication or userinfo resolution fails."""


def _should_retry(exc: BaseException) -> bool:
    """Return True only for transport errors or 5xx HTTP responses."""
    if isinstance(exc, httpx.TransportError):
        return True
    if isinstance(exc, _TokenEndpointError):
        return exc.status_code >= 500
    return False


class _TokenEndpointError(Exception):
    """Internal: wraps an HTTP error response from a Salesforce OAuth endpoint."""

    def __init__(self, status_code: int, body: str, what: str = "token endpoint") -> None:
        super().__init__(f"{what} HTTP {status_code}: {body}")
        self.status_code = status_code


def _userinfo_rejects_token(response: httpx.Response) -> bool:
    if response.status_code == 401:
        return True
    if response.status_code != 403:
        return False

    # A missing openid scope can also give 403. Match codes, not descriptions.
    markers = ("Bad_OAuth_Token", "INVALID_SESSION_ID")
    try:
        body = response.json()
    except ValueError:
        return response.text.strip() in markers
    entries = body if isinstance(body, list) else [body]
    return any(
        isinstance(entry, dict)
        and (entry.get("error") in markers or entry.get("errorCode") in markers)
        for entry in entries
    )


def _instance_origin(value: object, login_url: str) -> str | None:
    """Return *value* as an origin if it is safe to send the bearer token to, else None.

    It must be a bare HTTPS origin on a Salesforce domain, or on the host and
    port of the configured ``login_url``.
    """
    if not isinstance(value, str):
        return None
    try:
        url = httpx.URL(value)
        login = httpx.URL(login_url)
    except httpx.InvalidURL:
        return None
    if url.scheme != "https" or url.userinfo or url.raw_path != b"/" or url.fragment:
        return None
    is_login_host = (url.host, url.port) == (login.host, login.port)
    is_salesforce = url.port is None and url.host.endswith(_SALESFORCE_DOMAINS)
    if not (is_login_host or is_salesforce):
        return None
    return str(url).rstrip("/")


@dataclass(frozen=True, slots=True)
class AccessToken:
    """A Salesforce access token with its associated metadata."""

    value: str
    instance_url: str
    expires_at: datetime


class TokenProvider:
    """Manages Salesforce access tokens via the OAuth 2.0 JWT bearer flow.

    Tokens are cached in memory; the cache is cleared either reactively via
    :meth:`invalidate` (called by callers that receive a 401) or proactively
    when the remaining lifetime reaches a quarter of the configured TTL,
    capped at :data:`~sf2loki.config.REFRESH_SKEW`.

    Thread-/task-safety: an :class:`asyncio.Lock` ensures that concurrent
    ``await token()`` calls do not double-mint.
    """

    def __init__(
        self,
        cfg: SalesforceConfig,
        client: httpx.AsyncClient,
        *,
        metrics: Metrics | None = None,
    ) -> None:
        self._cfg = cfg
        self._client = client
        self._cached: AccessToken | None = None
        self._org_id_cached: str | None = None
        self._org_id_lock = asyncio.Lock()
        self._lock: asyncio.Lock = asyncio.Lock()
        self._rejected_during_mint: str | None = None
        self._metrics = metrics if metrics is not None else Metrics()

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    async def token(self) -> AccessToken:
        """Return a valid access token, minting a new one if necessary.

        Concurrent callers share the same lock; only one mint request is
        in-flight at a time (double-checked inside the lock).
        """
        # Fast path: check outside the lock first to avoid contention when the
        # token is still valid.
        cached = self._cached
        if self._is_valid(cached):
            return cached

        async with self._lock:
            # Double-check: another coroutine may have minted while we waited.
            cached = self._cached
            if self._is_valid(cached):
                return cached
            try:
                minted = await self._mint_token()
                # A refresh can reissue the same bearer value. Do not put it
                # back if a caller saw it rejected while the mint was pending.
                if minted.value == self._rejected_during_mint:
                    raise AuthError("token endpoint reissued a rejected access token")
                self._cached = minted
                return minted
            finally:
                self._rejected_during_mint = None

    async def org_id(self) -> str:
        """Return the Salesforce organisation ID.

        Uses :attr:`~SalesforceConfig.org_id` from config if provided;
        otherwise resolves once via the ``/services/oauth2/userinfo`` endpoint
        and caches the result.
        """
        if self._cfg.org_id is not None:
            return self._cfg.org_id

        if self._org_id_cached is not None:
            return self._org_id_cached

        # Separate from the mint lock: this resolution may itself mint a token.
        async with self._org_id_lock:
            if self._org_id_cached is None:
                self._org_id_cached = await self._resolve_org_id()
            return self._org_id_cached

    async def _resolve_org_id(self) -> str:
        tok = await self.token()
        response = await self._fetch_userinfo(tok)
        if _userinfo_rejects_token(response):
            self.invalidate(tok)
            tok = await self.token()
            response = await self._fetch_userinfo(tok)
            if _userinfo_rejects_token(response):
                # Do not report the rejected replacement as ready or reuse it later.
                self.invalidate(tok)

        if not response.is_success:
            # This error is logged by callers. Omit the raw response and URL.
            raise AuthError(f"userinfo endpoint HTTP {response.status_code}")
        organization_id: str = response.json()["organization_id"]
        return organization_id

    async def _fetch_userinfo(self, tok: AccessToken) -> httpx.Response:
        # Keep transient retries separate from the single session recovery attempt.
        try:
            async for attempt in self._retry_policy():
                with attempt:
                    response = await self._client.get(
                        f"{tok.instance_url}/services/oauth2/userinfo",
                        headers={"Authorization": f"Bearer {tok.value}"},
                    )
                    if response.status_code >= 500:
                        raise _TokenEndpointError(response.status_code, "server error", "userinfo")
                    return response
        except tenacity.RetryError:
            raise AuthError("userinfo endpoint unreachable after retries") from None

        raise AuthError("userinfo fetch failed unexpectedly")  # pragma: no cover

    def invalidate(self, failed: AccessToken | None = None) -> None:
        """Clear the cache if it still holds the rejected bearer value.

        Pass the token sent with the failed request. Without it, clear the
        cache unconditionally. A different cached token may still be rejected
        on retry; this does not change the caller's retry budget.
        """
        if failed is not None:
            if self._cached is None or self._cached.value != failed.value:
                return
            if self._lock.locked():
                self._rejected_during_mint = failed.value
        self._cached = None

    def has_token(self) -> bool:
        """True if a currently-valid (non-near-expiry) token is cached.

        Used by the multi-org readiness check to tell whether an org that failed
        the startup auth probe has since recovered (its sources mint reactively).
        """
        return self._is_valid(self._cached)

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------

    def _is_valid(self, token: AccessToken | None) -> TypeGuard[AccessToken]:
        """Return True if *token* is present and not near expiry."""
        if token is None:
            return False
        skew = min(REFRESH_SKEW, self._cfg.token_ttl / 4)
        return datetime.now(UTC) < token.expires_at - skew

    def _mint_jwt(self) -> str:
        """Mint a signed RS256 JWT assertion for the token endpoint."""
        now = datetime.now(UTC)
        payload = {
            "iss": self._cfg.client_id,
            "sub": self._cfg.username,
            "aud": self._cfg.login_url,
            "exp": now + _JWT_LIFETIME,
        }
        assert self._cfg.private_key is not None, "private key must be resolved before use"
        return jwt.encode(payload, self._cfg.private_key.get_secret_value(), algorithm="RS256")

    async def _request_token(self) -> AccessToken:
        """POST to the token endpoint and parse the response.

        Raises :class:`_TokenEndpointError` on any non-2xx response so that
        tenacity can inspect the status code and decide whether to retry.
        """
        token_url = f"{self._cfg.login_url}/services/oauth2/token"
        if self._cfg.auth_mode == "client_credentials":
            assert self._cfg.client_secret is not None, "client secret must be resolved before use"
            data = {
                "grant_type": "client_credentials",
                "client_id": self._cfg.client_id,
                "client_secret": self._cfg.client_secret.get_secret_value(),
            }
        else:
            data = {
                "grant_type": "urn:ietf:params:oauth:grant-type:jwt-bearer",
                "assertion": self._mint_jwt(),
            }
        response = await self._client.post(token_url, data=data)
        if not response.is_success:
            raise _TokenEndpointError(response.status_code, response.text)

        body = response.json()
        instance_url = _instance_origin(body.get("instance_url"), self._cfg.login_url)
        if instance_url is None:
            raise _TokenEndpointError(
                response.status_code,
                "instance_url is not an HTTPS origin on a Salesforce domain "
                "or the salesforce.login_url host",
            )
        # Neither the JWT bearer nor the client_credentials response carries
        # expires_in — the real lifetime is the org's session timeout, so we
        # assume the configured salesforce.token_ttl (default 1h) and rely on
        # reactive invalidate()-on-401 for orgs with shorter timeouts.
        return AccessToken(
            value=body["access_token"],
            instance_url=instance_url,
            expires_at=datetime.now(UTC) + self._cfg.token_ttl,
        )

    @staticmethod
    def _retry_policy() -> tenacity.AsyncRetrying:
        """Shared retry policy: 5xx/transport errors retried, 4xx fail fast."""
        return tenacity.AsyncRetrying(
            retry=tenacity.retry_if_exception(_should_retry),
            stop=tenacity.stop_after_attempt(4),
            wait=tenacity.wait_exponential_jitter(initial=0.5, max=10.0),
            reraise=False,
        )

    async def _mint_token(self) -> AccessToken:
        """Mint a new token with tenacity retry on 5xx / transport errors.

        A 4xx response is immediately re-raised as :class:`AuthError` without
        any retry.
        """
        try:
            async for attempt in self._retry_policy():
                with attempt:
                    token = await self._request_token()
                    self._metrics.auth_refreshes.inc()
                    return token
        except tenacity.RetryError as exc:
            self._metrics.auth_errors.inc()
            # Unwrap the underlying exception for a cleaner error message.
            cause = exc.last_attempt.exception()
            if isinstance(cause, _TokenEndpointError):
                raise AuthError(str(cause)) from cause
            raise AuthError(f"token endpoint unreachable after retries: {cause}") from cause
        except _TokenEndpointError as exc:
            self._metrics.auth_errors.inc()
            # 4xx: not retried; surface immediately.
            raise AuthError(str(exc)) from exc

        # Defensive fallback if the retry iterator ends without a result.
        raise AuthError("token minting failed unexpectedly")  # pragma: no cover
