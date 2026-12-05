"""Azure checkpoint operations at the SDK boundary, with no Azure dependencies."""

from __future__ import annotations

import importlib
import json
from contextlib import asynccontextmanager
from types import SimpleNamespace
from typing import Any

import pytest

from sf2loki.config import ConfigError, StateConfig
from sf2loki.state import build_store
from sf2loki.state.s3_store import StateObjectCorruptError, StateStoreConflictError


def config(**azure: Any) -> StateConfig:
    return StateConfig.model_validate(
        {"store": "azure", "azure": {"container": "checkpoints", **azure}}
    )


def test_azure_requires_container_and_auth_location() -> None:
    with pytest.raises(ValueError, match=r"state\.azure\.container"):
        StateConfig(store="azure")
    with pytest.raises(ValueError, match=r"state\.azure\.account_url"):
        config()
    assert config(connection_string_file="/mount/azure-secret").azure.account_url == ""


def test_azure_namespace_without_blob_extra(monkeypatch: pytest.MonkeyPatch) -> None:
    def find_spec(name: str) -> None:
        # An unrelated Azure package can provide the top-level namespace.
        raise ModuleNotFoundError(name)

    monkeypatch.setattr("sf2loki.state.importlib.util.find_spec", find_spec)
    cfg = config(account_url="https://account.example.invalid")
    with pytest.raises(ConfigError, match=r"uv sync --extra azure"):
        build_store(cfg)


class StorageError(Exception):
    def __init__(self, status: int, code: str = "") -> None:
        super().__init__("synthetic provider error detail")
        self.status_code = status
        self.error_code = code


class Blob:
    def __init__(self) -> None:
        self.body: bytes | None = None
        self.etag: str | None = None
        self.metadata: dict[str, str] = {}
        self.uploads: list[dict[str, Any]] = []
        self.downloads = 0
        self.closed = False
        self.write_errors: list[int] = []
        self.read_errors: list[StorageError] = []
        self.lose_ack = False
        self.other_writer = False
        self.version = 0

    @asynccontextmanager
    async def connect(self):
        try:
            yield self
        finally:
            self.closed = True

    async def download_blob(self):
        self.downloads += 1
        if self.read_errors:
            raise self.read_errors.pop(0)
        if self.body is None:
            raise StorageError(404, "BlobNotFound")
        body = self.body

        async def readall() -> bytes:
            return body

        return SimpleNamespace(
            readall=readall,
            properties=SimpleNamespace(
                etag=self.etag,
                metadata={key.upper(): value for key, value in self.metadata.items()},
            ),
        )

    async def upload_blob(self, body: bytes, **kwargs: Any):
        self.uploads.append(kwargs)
        if self.write_errors:
            raise StorageError(self.write_errors.pop(0))
        if self.etag is None:
            assert kwargs.get("if_none_match") == "*"
        elif kwargs.get("if_match") != self.etag:
            raise StorageError(412)
        self.body = body
        self.version += 1
        self.etag = f'"v{self.version}"'
        self.metadata = {} if self.other_writer else kwargs.get("metadata", {})
        if self.lose_ack:
            self.lose_ack = False
            raise StorageError(503)
        return {"etag": self.etag}


@pytest.fixture
async def store(monkeypatch: pytest.MonkeyPatch):
    module = importlib.import_module("sf2loki.state.azure_store")

    monkeypatch.setattr("sf2loki.state.s3_store._WAIT_MIN", 0)
    monkeypatch.setattr("sf2loki.state.s3_store._WAIT_MAX", 0)
    blob = Blob()
    store = module.AzureCheckpointStore(
        config(account_url="https://account.example.invalid").azure, client_factory=blob.connect
    )
    try:
        yield store, blob
    finally:
        await store.close()


async def test_create_update_batch_delete_and_close(store) -> None:
    state, blob = store
    assert await state.load("a") is None
    await state.commit_many({"a": "one", "b": "two"})
    assert len(blob.uploads) == 1
    assert blob.uploads[0]["if_none_match"] == "*"
    assert json.loads(blob.body) == {"a": "one", "b": "two"}
    assert [await state.load(k) for k in ("a", "b")] == ["one", "two"]
    etag = blob.etag
    await state.delete("a")
    await state.delete("a")
    assert len(blob.uploads) == 2
    assert blob.uploads[1]["if_match"] == etag
    assert json.loads(blob.body) == {"b": "two"}
    assert not hasattr(state, "set_epoch")
    await state.close()
    assert blob.closed


@pytest.mark.parametrize("status", [409, 412])
async def test_conflicts_are_not_retried(store, status: int) -> None:
    state, blob = store
    await state.commit("a", "one")
    blob.write_errors = [status]
    with pytest.raises(StateStoreConflictError):
        await state.commit("a", "two")
    assert len(blob.uploads) == 2
    assert json.loads(blob.body) == {"a": "one"}


async def test_retry_transient_read_and_write(store) -> None:
    state, blob = store
    blob.read_errors = [StorageError(503)]
    assert await state.load("a") is None
    assert blob.downloads == 2
    blob.write_errors = [503]
    await state.commit("a", "one")
    assert len(blob.uploads) == 2
    assert json.loads(blob.body) == {"a": "one"}


async def test_lost_acknowledgement_is_reconciled_after_conflict(store) -> None:
    state, blob = store
    await state.commit("a", "one")
    blob.lose_ack = True
    await state.commit("a", "two")
    assert [request["if_match"] for request in blob.uploads[1:]] == ['"v1"', '"v1"']
    assert await state.load("a") == "two"
    await state.commit("b", "three")
    assert blob.uploads[-1]["if_match"] == '"v2"'
    assert json.loads(blob.body) == {"a": "two", "b": "three"}


async def test_same_bytes_from_another_writer_do_not_reconcile(store) -> None:
    state, blob = store
    await state.commit("a", "one")
    blob.lose_ack = True
    blob.other_writer = True
    with pytest.raises(StateStoreConflictError):
        await state.commit("a", "two")
    assert await state.load("a") == "one"
    assert len(blob.uploads) == 3


async def test_missing_container_does_not_get_treated_as_missing_blob(store) -> None:
    state, blob = store
    blob.read_errors = [StorageError(404, "ContainerNotFound")]
    with pytest.raises(RuntimeError, match="HTTP 404") as error:
        await state.commit("a", "one")
    assert "synthetic provider error detail" not in str(error.value)
    assert error.value.__context__ is None
    assert blob.downloads == 1
    assert not blob.uploads


async def test_missing_etag_does_not_allow_a_write(store) -> None:
    state, blob = store
    blob.body = b'{"a":"one"}'
    with pytest.raises(RuntimeError, match="no usable ETag"):
        await state.commit("a", "two")
    assert not blob.uploads


async def test_corrupt_blob_does_not_get_replaced(store) -> None:
    state, blob = store
    blob.body = b'{"truncated":'
    blob.etag = '"known"'
    with pytest.raises(StateObjectCorruptError):
        await state.commit("a", "one")
    assert not blob.uploads


async def test_reset_refreshes_state_and_fence_prevents_writes(store) -> None:
    state, blob = store
    await state.commit("a", "one")
    blob.body = b'{"a":"external"}'
    blob.etag = '"external"'
    state.reset()
    assert await state.load("a") == "external"

    def lost() -> None:
        raise RuntimeError("lease lost")

    state.set_fence(lost)
    with pytest.raises(RuntimeError, match="lease lost"):
        await state.commit("a", "two")
    assert len(blob.uploads) == 1
