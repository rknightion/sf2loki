"""Client setup shared by the Kubernetes backends and their doctor probes."""

from __future__ import annotations

from contextlib import asynccontextmanager
from typing import TYPE_CHECKING, Any, Literal

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator
    from pathlib import Path


@asynccontextmanager
async def open_k8s_api(
    api_name: Literal["CoordinationV1Api", "CoreV1Api"], kubeconfig: Path | None
) -> AsyncGenerator[Any]:
    """Open an API with private settings, without loading the SDK until needed."""
    from kubernetes_asyncio import client, config

    configuration = client.Configuration()
    if kubeconfig is None:
        config.load_incluster_config(client_configuration=configuration)
    else:
        await config.load_kube_config(
            config_file=str(kubeconfig), client_configuration=configuration
        )
    api_client = client.ApiClient(configuration=configuration)
    try:
        yield getattr(client, api_name)(api_client)
    finally:
        await api_client.close()


def k8s_status(exc: BaseException) -> int | None:
    """Read an ApiException-shaped status without importing the optional SDK."""
    status = getattr(exc, "status", None)
    return status if isinstance(status, int) else None
