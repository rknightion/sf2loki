"""Exercise Kubernetes consumers with an offline SDK boundary."""

from __future__ import annotations

import asyncio
import importlib.util
import json
import sys
from dataclasses import dataclass, replace
from pathlib import Path
from types import ModuleType, SimpleNamespace

import pytest

from sf2loki.config import Config, ConfigMapStateConfig, K8sLeaseConfig
from sf2loki.coordinate.k8s_lease import K8sLeaseCoordinator
from sf2loki.doctor import _check_coordinator, _check_state
from sf2loki.state.configmap_store import ConfigMapCheckpointStore


async def test_k8s_consumers_keep_private_client_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    @dataclass
    class Configuration:
        host: str = "unconfigured"

    default = Configuration("unrelated-client")
    default_writes: list[str] = []
    clients: list[ApiClient] = []

    def load_settings(host: str, configuration: Configuration | None) -> None:
        # The SDK changes its process default only when no configuration is supplied.
        if configuration is None:
            default_writes.append(host)
            configuration = default
        configuration.host = host

    async def load_kube_config(
        *, config_file: str, client_configuration: Configuration | None = None
    ) -> None:
        load_settings(Path(config_file).stem, client_configuration)

    def load_incluster_config(*, client_configuration: Configuration | None = None) -> None:
        load_settings("in-cluster", client_configuration)

    class ApiClient:
        def __init__(self, configuration: Configuration | None = None) -> None:
            self.configuration = replace(default) if configuration is None else configuration
            self.close_count = 0
            clients.append(self)

        async def close(self) -> None:
            self.close_count += 1

        async def read_config_map(self, name: str, namespace: str) -> SimpleNamespace:
            assert not self.close_count
            return SimpleNamespace(
                metadata=SimpleNamespace(resource_version="1", labels=None, annotations=None),
                data={"state.json": json.dumps({"cursor": self.configuration.host})},
                binary_data=None,
            )

        async def read_lease(self, name: str, namespace: str) -> SimpleNamespace:
            return SimpleNamespace(metadata=SimpleNamespace(resource_version="1"), spec=None)

        async def replace_resource(
            self, name: str, namespace: str, body: SimpleNamespace, *, dry_run: str | None = None
        ) -> SimpleNamespace:
            assert not self.close_count
            assert dry_run == (None if namespace == "runtime" else "All")
            return body

        async def create_resource(
            self, namespace: str, body: SimpleNamespace, *, dry_run: str | None = None
        ) -> SimpleNamespace:
            assert not self.close_count
            assert dry_run == "All"
            return body

    sdk = ModuleType("kubernetes_asyncio")
    sdk.client = SimpleNamespace(
        Configuration=Configuration,
        ApiClient=ApiClient,
        CoreV1Api=lambda api: SimpleNamespace(
            read_namespaced_config_map=api.read_config_map,
            replace_namespaced_config_map=api.replace_resource,
            create_namespaced_config_map=api.create_resource,
        ),
        CoordinationV1Api=lambda api: SimpleNamespace(
            read_namespaced_lease=api.read_lease,
            replace_namespaced_lease=api.replace_resource,
            create_namespaced_lease=api.create_resource,
        ),
        V1ConfigMap=SimpleNamespace,
        V1Lease=SimpleNamespace,
        V1LeaseSpec=SimpleNamespace,
        V1ObjectMeta=SimpleNamespace,
    )
    sdk.config = SimpleNamespace(
        load_kube_config=load_kube_config, load_incluster_config=load_incluster_config
    )
    monkeypatch.setitem(sys.modules, sdk.__name__, sdk)
    find_spec = importlib.util.find_spec
    monkeypatch.setattr(
        importlib.util,
        "find_spec",
        lambda name: object() if name == sdk.__name__ else find_spec(name),
    )

    doctor_cfg = Config(
        salesforce={
            "client_id": "test",
            "auth_mode": "client_credentials",
            "client_secret": "test",
            "login_url": "https://salesforce.example",
        },
        sink={"loki": {"url": "https://loki.example"}},
        state={"store": "configmap", "configmap": {"kubeconfig": "doctor-state.yaml"}},
        coordinate={"type": "k8s_lease", "k8s_lease": {"kubeconfig": "doctor-lease.yaml"}},
    )
    store = ConfigMapCheckpointStore(ConfigMapStateConfig())
    coordinator = K8sLeaseCoordinator(
        K8sLeaseConfig(namespace="runtime", kubeconfig=Path("runtime-lease.yaml")), holder="test"
    )
    stop = asyncio.Event()

    async def on_acquire() -> None:
        assert coordinator.is_leader
        store.reset()
        assert await store.load("cursor") == "in-cluster"
        stop.set()

    async def on_lose() -> None:
        assert not coordinator.is_leader

    try:
        assert await store.load("cursor") == "in-cluster"
        for probe in (_check_state, _check_coordinator):
            result = await probe(doctor_cfg)
            assert result.status == "PASS", result.detail
        async with asyncio.timeout(2):
            await coordinator.run(on_acquire=on_acquire, on_lose=on_lose, stop=stop)
        assert [api.close_count for api in clients] == [0, 1, 1, 1]
    finally:
        await store.close()

    assert [api.close_count for api in clients] == [1, 1, 1, 1]
    assert [api.configuration.host for api in clients] == [
        "in-cluster",
        "doctor-state",
        "doctor-lease",
        "runtime-lease",
    ]
    assert len({id(api.configuration) for api in clients}) == 4
    assert not default_writes, "Kubernetes clients changed the SDK default"
    assert default.host == "unrelated-client"
