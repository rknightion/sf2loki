"""Salesforce metadata client: lightweight describeGlobal-based discovery.

Finds Real-Time Event Monitoring topic candidates for the Pub/Sub ``"*"``
wildcard: ``*EventStream`` channels and ``*Event`` channels visible alongside
their ``*EventStore`` twins, such as Threat Detection's ``ApiAnomalyEvent``.
"""

from __future__ import annotations

import httpx

from sf2loki.auth.jwt_auth import TokenProvider
from sf2loki.config import SalesforceConfig


class MetadataClient:
    """Reads global sObject metadata via the REST describeGlobal endpoint."""

    def __init__(
        self,
        sf_cfg: SalesforceConfig,
        tokens: TokenProvider,
        client: httpx.AsyncClient,
    ) -> None:
        self._cfg = sf_cfg
        self._tokens = tokens
        self._client = client

    async def list_event_stream_topics(self) -> list[str]:
        """Discover the org's RTEM streaming channels as Pub/Sub topic names.

        Returns sorted, unique ``/event/<Name>`` candidates. In addition to
        ``*EventStream`` names (e.g. ``LoginEventStream``), a ``*EventStore``
        name qualifies its ``*Event`` twin only if both appear in the response.
        Metadata visibility does not prove permission to subscribe.
        """
        tok = await self._tokens.token()
        url = f"{tok.instance_url}/services/data/v{self._cfg.api_version}/sobjects/"
        headers = {"Authorization": f"Bearer {tok.value}"}
        response = await self._client.get(url, headers=headers)
        if response.status_code == 401:
            self._tokens.invalidate(tok)
            tok = await self._tokens.token()
            response = await self._client.get(url, headers={"Authorization": f"Bearer {tok.value}"})
        response.raise_for_status()
        names = {str(s.get("name", "")) for s in response.json().get("sobjects", [])}
        streams = {name for name in names if name.endswith("EventStream")}
        for name in names:
            if name.endswith("EventStore"):
                twin = name.removesuffix("Store")
                if twin in names:
                    streams.add(twin)
        return sorted(f"/event/{name}" for name in streams)
