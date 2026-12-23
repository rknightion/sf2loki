"""Authenticated GET requests to Salesforce REST endpoints."""

from __future__ import annotations

import httpx

from sf2loki.auth.jwt_auth import AccessToken, TokenProvider


async def get_with_token_refresh(
    client: httpx.AsyncClient,
    tokens: TokenProvider,
    tok: AccessToken,
    url: str,
    *,
    params: dict[str, str] | None = None,
) -> tuple[httpx.Response, AccessToken]:
    """Retry a 401 once on the same URL, returning the final response and token used."""

    async def get(token: AccessToken) -> httpx.Response:
        return await client.get(
            url, params=params, headers={"Authorization": f"Bearer {token.value}"}
        )

    response = await get(tok)
    if response.status_code == 401:
        tokens.invalidate(tok)
        tok = await tokens.token()
        response = await get(tok)
    return response, tok
