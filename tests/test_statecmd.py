"""Tests for `sf2loki state` (issue #63): checkpoint inspect/repair.

Three layers:
1. The new `delete` method on each of the three CheckpointStore backends
   (file/s3/gcs) — CAS/fence discipline mirroring `commit`/`commit_many`.
2. `statecmd.run_state_show/set/delete` — config loading, the file store's
   lock-refusal-unless-`--force`, and object-store conflict-safety, with
   `build_store` monkeypatched (mirrors tests/test_doctor.py's pattern) so
   s3/gcs paths run without the optional extras installed.
3. `cli.main`'s forced fence-epoch repair against a real file. General
   `state` argument parsing and dispatch are covered in tests/test_cli.py.
"""

from __future__ import annotations

import importlib.util
import json
from collections.abc import AsyncGenerator, Mapping
from contextlib import asynccontextmanager
from importlib.machinery import ModuleSpec
from io import StringIO
from pathlib import Path
from typing import Any, Self

import pytest

from sf2loki.config import GcsStateConfig, S3StateConfig
from sf2loki.state._object_store import StateStoreConflictError
from sf2loki.state.file_store import FileCheckpointStore
from sf2loki.state.gcs_store import GcsCheckpointStore
from sf2loki.state.s3_store import S3CheckpointStore

# ---------------------------------------------------------------------------
# Layer 1a: FileCheckpointStore.delete
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_file_store_delete_removes_existing_key(tmp_path: Path) -> None:
    store = FileCheckpointStore(tmp_path / "state.json")
    await store.commit("k1", "v1")
    await store.delete("k1")
    assert await store.load("k1") is None


@pytest.mark.asyncio
async def test_file_store_delete_persists_across_instances(tmp_path: Path) -> None:
    path = tmp_path / "state.json"
    store1 = FileCheckpointStore(path)
    await store1.commit("k1", "v1")
    await store1.commit("k2", "v2")
    await store1.delete("k1")
    store1.close()

    store2 = FileCheckpointStore(path)
    assert await store2.load("k1") is None
    assert await store2.load("k2") == "v2"


@pytest.mark.asyncio
async def test_file_store_delete_missing_key_is_noop(tmp_path: Path) -> None:
    store = FileCheckpointStore(tmp_path / "state.json")
    await store.commit("k1", "v1")
    await store.delete("no-such-key")  # must not raise
    assert await store.load("k1") == "v1"


@pytest.mark.asyncio
async def test_file_store_delete_respects_fence(tmp_path: Path) -> None:
    store = FileCheckpointStore(tmp_path / "state.json")
    await store.commit("k1", "v1")

    def fence() -> None:
        raise RuntimeError("lease expired")

    store.set_fence(fence)
    with pytest.raises(RuntimeError, match="lease expired"):
        await store.delete("k1")
    assert await store.load("k1") == "v1"  # untouched


@pytest.mark.asyncio
async def test_file_store_delete_epoch_fenced_rejects_stale_epoch(tmp_path: Path) -> None:
    path = tmp_path / "state.json"
    leader1 = FileCheckpointStore(path)
    leader1.set_epoch(lambda: 1)
    await leader1.commit("k1", "v1")

    leader2 = FileCheckpointStore(path, exclusive_lock=False)
    leader2.set_epoch(lambda: 2)
    await leader2.commit("k2", "v2")  # advances the persisted epoch to 2

    from sf2loki.coordinate.base import StateFenceError

    with pytest.raises(StateFenceError):
        await leader1.delete("k1")  # leader1's epoch (1) is now stale


@pytest.mark.asyncio
async def test_file_store_delete_epoch_fenced_removes_key(tmp_path: Path) -> None:
    path = tmp_path / "state.json"
    store = FileCheckpointStore(path)
    store.set_epoch(lambda: 5)
    await store.commit("k1", "v1")
    await store.delete("k1")
    assert await store.load("k1") is None


# ---------------------------------------------------------------------------
# Layer 1b: S3CheckpointStore.delete (minimal in-memory fake client)
# ---------------------------------------------------------------------------


class _FakeS3ClientError(Exception):
    def __init__(self, code: str, status: int) -> None:
        self.response = {
            "Error": {"Code": code, "Message": code},
            "ResponseMetadata": {"HTTPStatusCode": status},
        }
        super().__init__(code)


class _FakeStreamingBody:
    def __init__(self, data: bytes) -> None:
        self._data = data

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *_exc: object) -> None:
        pass

    async def read(self) -> bytes:
        return self._data


class _FakeS3Backend:
    def __init__(self) -> None:
        self._objects: dict[str, tuple[bytes, str]] = {}
        self._etag_counter = 0
        self.put_object_calls = 0

    async def get_object(self, *, Bucket: str, Key: str) -> dict[str, Any]:
        obj = self._objects.get(Key)
        if obj is None:
            raise _FakeS3ClientError("NoSuchKey", 404)
        body, etag = obj
        return {"Body": _FakeStreamingBody(body), "ETag": etag}

    async def put_object(
        self,
        *,
        Bucket: str,
        Key: str,
        Body: bytes,
        IfMatch: str | None = None,
        IfNoneMatch: str | None = None,
    ) -> dict[str, Any]:
        self.put_object_calls += 1
        existing = self._objects.get(Key)
        if IfNoneMatch == "*":
            if existing is not None:
                raise _FakeS3ClientError("PreconditionFailed", 412)
        elif IfMatch is not None and (existing is None or existing[1] != IfMatch):
            raise _FakeS3ClientError("PreconditionFailed", 412)
        self._etag_counter += 1
        etag = f"etag-{self._etag_counter}"
        self._objects[Key] = (Body, etag)
        return {"ETag": etag}


def _s3_store(backend: _FakeS3Backend) -> S3CheckpointStore:
    @asynccontextmanager
    async def factory():  # type: ignore[no-untyped-def]
        yield backend

    cfg = S3StateConfig(bucket="b", key="sf2loki/state.json")
    return S3CheckpointStore(cfg, client_factory=factory)


@pytest.mark.asyncio
async def test_s3_store_delete_removes_key_via_conditional_put() -> None:
    backend = _FakeS3Backend()
    store = _s3_store(backend)
    await store.commit("k1", "v1")
    await store.commit("k2", "v2")

    await store.delete("k1")

    assert await store.load("k1") is None
    assert await store.load("k2") == "v2"


@pytest.mark.asyncio
async def test_s3_store_delete_missing_key_is_noop_no_put() -> None:
    backend = _FakeS3Backend()
    store = _s3_store(backend)
    await store.commit("k1", "v1")
    calls_before = backend.put_object_calls

    await store.delete("no-such-key")

    assert backend.put_object_calls == calls_before
    assert await store.load("k1") == "v1"


@pytest.mark.asyncio
async def test_s3_store_delete_conflict_raises_state_store_conflict_error() -> None:
    """Two stores race: one commits, the other's delete loses the CAS."""
    backend = _FakeS3Backend()
    store1 = _s3_store(backend)
    store2 = _s3_store(backend)

    await store1.commit("k1", "v1")
    await store2.load("k1")  # store2 caches the pre-race etag

    await store1.commit("k1", "v2")  # store1 advances the object
    with pytest.raises(StateStoreConflictError):
        await store2.delete("k1")  # store2's stale etag is rejected


@pytest.mark.asyncio
async def test_s3_store_delete_respects_fence() -> None:
    backend = _FakeS3Backend()
    store = _s3_store(backend)
    await store.commit("k1", "v1")

    def fence() -> None:
        raise RuntimeError("lease expired")

    store.set_fence(fence)
    with pytest.raises(RuntimeError, match="lease expired"):
        await store.delete("k1")
    assert await store.load("k1") == "v1"


# ---------------------------------------------------------------------------
# Layer 1c: GcsCheckpointStore.delete (minimal in-memory fake client)
# ---------------------------------------------------------------------------


class _FakeGcsError(Exception):
    def __init__(self, status: int) -> None:
        self.status = status
        super().__init__(status)


class _FakeGcsBackend:
    def __init__(self) -> None:
        self._objects: dict[str, tuple[bytes, int]] = {}
        self._generation_counter = 0
        self.upload_calls = 0

    async def download(self, bucket: str, object_name: str) -> bytes:
        obj = self._objects.get(object_name)
        if obj is None:
            raise _FakeGcsError(404)
        return obj[0]

    async def download_metadata(self, bucket: str, object_name: str) -> dict[str, Any]:
        obj = self._objects.get(object_name)
        if obj is None:
            raise _FakeGcsError(404)
        return {"generation": obj[1]}

    async def upload(
        self, bucket: str, object_name: str, data: bytes, *, parameters: dict[str, str]
    ) -> dict[str, Any]:
        self.upload_calls += 1
        existing = self._objects.get(object_name)
        match = parameters.get("ifGenerationMatch")
        if match == "0":
            if existing is not None:
                raise _FakeGcsError(412)
        elif match is not None and (existing is None or str(existing[1]) != match):
            raise _FakeGcsError(412)
        self._generation_counter += 1
        generation = self._generation_counter
        self._objects[object_name] = (data, generation)
        return {"generation": generation}


def _gcs_store(backend: _FakeGcsBackend) -> GcsCheckpointStore:
    @asynccontextmanager
    async def factory():  # type: ignore[no-untyped-def]
        yield backend

    cfg = GcsStateConfig(bucket="b", object_name="sf2loki/state.json")
    return GcsCheckpointStore(cfg, client_factory=factory)


@pytest.mark.asyncio
async def test_gcs_store_delete_removes_key_via_conditional_upload() -> None:
    backend = _FakeGcsBackend()
    store = _gcs_store(backend)
    await store.commit("k1", "v1")
    await store.commit("k2", "v2")

    await store.delete("k1")

    assert await store.load("k1") is None
    assert await store.load("k2") == "v2"


@pytest.mark.asyncio
async def test_gcs_store_delete_missing_key_is_noop_no_upload() -> None:
    backend = _FakeGcsBackend()
    store = _gcs_store(backend)
    await store.commit("k1", "v1")
    calls_before = backend.upload_calls

    await store.delete("no-such-key")

    assert backend.upload_calls == calls_before
    assert await store.load("k1") == "v1"


@pytest.mark.asyncio
async def test_gcs_store_delete_conflict_raises_state_store_conflict_error() -> None:
    backend = _FakeGcsBackend()
    store1 = _gcs_store(backend)
    store2 = _gcs_store(backend)

    await store1.commit("k1", "v1")
    await store2.load("k1")  # store2 caches the pre-race generation

    await store1.commit("k1", "v2")  # store1 advances the object
    with pytest.raises(StateStoreConflictError):
        await store2.delete("k1")  # store2's stale generation is rejected


@pytest.mark.asyncio
async def test_gcs_store_delete_respects_fence() -> None:
    backend = _FakeGcsBackend()
    store = _gcs_store(backend)
    await store.commit("k1", "v1")

    def fence() -> None:
        raise RuntimeError("lease expired")

    store.set_fence(fence)
    with pytest.raises(RuntimeError, match="lease expired"):
        await store.delete("k1")
    assert await store.load("k1") == "v1"


# ---------------------------------------------------------------------------
# Layer 2: statecmd.run_state_show/set/delete
# ---------------------------------------------------------------------------


def _config_yaml(tmp_path: Path, state_yaml: str = "") -> Path:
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
{state_yaml}
""".lstrip()
    )
    return p


def _file_config(tmp_path: Path) -> Path:
    state_path = tmp_path / "state.json"
    return _config_yaml(
        tmp_path,
        f"""
state:
  store: file
  file:
    path: {state_path}
""",
    )


@pytest.mark.asyncio
async def test_run_state_show_lists_all_keys_by_default(tmp_path: Path) -> None:
    from sf2loki.statecmd import run_state_show

    cfg_path = _file_config(tmp_path)
    from sf2loki.config import load

    cfg = load(cfg_path)
    store = FileCheckpointStore(cfg.state.file.path)
    await store.commit_many({"pubsub:/event/A": "1", "eventlog_objects:LoginEvent": "2"})
    store.close()

    rc = await run_state_show(cfg_path)
    assert rc == 0


@pytest.mark.asyncio
async def test_run_state_show_filters_by_glob(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    from sf2loki.config import load
    from sf2loki.statecmd import run_state_show

    cfg_path = _file_config(tmp_path)
    cfg = load(cfg_path)
    store = FileCheckpointStore(cfg.state.file.path)
    await store.commit_many({"pubsub:/event/A": "1", "eventlog_objects:LoginEvent": "2"})
    store.close()

    rc = await run_state_show(cfg_path, key_glob="pubsub:*")
    out = capsys.readouterr().out
    assert rc == 0
    assert "pubsub:/event/A" in out
    assert "eventlog_objects:LoginEvent" not in out


@pytest.mark.asyncio
async def test_run_state_show_does_not_redact_values(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    from sf2loki.config import load
    from sf2loki.statecmd import run_state_show

    cfg_path = _file_config(tmp_path)
    cfg = load(cfg_path)
    store = FileCheckpointStore(cfg.state.file.path)
    await store.commit("pubsub:/event/A", "replay-id-abc123")
    store.close()

    rc = await run_state_show(cfg_path)
    out = capsys.readouterr().out
    assert rc == 0
    assert "replay-id-abc123" in out


@pytest.mark.asyncio
async def test_run_state_show_hides_reserved_epoch_key(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    from sf2loki.config import load
    from sf2loki.statecmd import run_state_show

    cfg_path = _file_config(tmp_path)
    cfg = load(cfg_path)
    store = FileCheckpointStore(cfg.state.file.path)
    store.set_epoch(lambda: 1)
    await store.commit("k1", "v1")
    store.close()

    rc = await run_state_show(cfg_path)
    out = capsys.readouterr().out
    assert rc == 0
    assert "__fence_epoch__" not in out
    assert "k1" in out


@pytest.mark.asyncio
async def test_run_state_set_writes_key(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    from sf2loki.config import load
    from sf2loki.statecmd import run_state_set

    cfg_path = _file_config(tmp_path)
    rc = await run_state_set(cfg_path, "pubsub:/event/A", "42")
    assert rc == 0
    assert "set pubsub:/event/A = 42" in capsys.readouterr().out

    cfg = load(cfg_path)
    store = FileCheckpointStore(cfg.state.file.path, exclusive_lock=False)
    assert await store.load("pubsub:/event/A") == "42"


@pytest.mark.asyncio
async def test_run_state_set_preserves_success_when_store_close_fails(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from sf2loki import statecmd
    from sf2loki.config import load

    class FailingCloseStore(FileCheckpointStore):
        def close(self) -> None:
            super().close()
            raise RuntimeError("store close failed")

    cfg_path = _file_config(tmp_path)
    path = load(cfg_path).state.file.path
    monkeypatch.setattr(statecmd, "build_store", lambda *_args, **_kwargs: FailingCloseStore(path))

    assert await statecmd.run_state_set(cfg_path, "pubsub:/event/A", "42") == 0
    captured = capsys.readouterr()
    assert "set pubsub:/event/A = 42" in captured.out
    assert captured.err == ""
    assert await FileCheckpointStore(path, exclusive_lock=False).load("pubsub:/event/A") == "42"


@pytest.mark.asyncio
async def test_run_state_set_refuses_reserved_key(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    from sf2loki.statecmd import run_state_set

    cfg_path = _file_config(tmp_path)
    rc = await run_state_set(cfg_path, "__fence_epoch__", "99")
    assert rc != 0
    assert "reserved" in capsys.readouterr().err


@pytest.mark.parametrize("value", ["99", "-1", "invalid"], ids=["valid", "negative", "not-integer"])
def test_state_cli_force_repairs_only_valid_file_epoch(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], value: str
) -> None:
    from sf2loki.cli import main

    cfg_path = _file_config(tmp_path)
    path = tmp_path / "state.json"
    path.write_text('{"cursor":"previous","__fence_epoch__":"broken"}')
    rc = main(["--config", str(cfg_path), "state", "set", "__fence_epoch__", value, "--force"])
    state = json.loads(path.read_text())
    if value == "99":
        assert rc == 0
        assert state == {"cursor": "previous", "__fence_epoch__": "99"}
    else:
        assert rc != 0
        assert "non-negative integer" in capsys.readouterr().err
        assert state == {"cursor": "previous", "__fence_epoch__": "broken"}


@pytest.mark.asyncio
async def test_run_state_delete_removes_key(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    from sf2loki.config import load
    from sf2loki.statecmd import run_state_delete

    cfg_path = _file_config(tmp_path)
    cfg = load(cfg_path)
    store = FileCheckpointStore(cfg.state.file.path)
    await store.commit("pubsub:/event/A", "42")
    store.close()

    rc = await run_state_delete(cfg_path, "pubsub:/event/A")
    assert rc == 0
    assert "deleted pubsub:/event/A" in capsys.readouterr().out

    store2 = FileCheckpointStore(cfg.state.file.path, exclusive_lock=False)
    assert await store2.load("pubsub:/event/A") is None


@pytest.mark.asyncio
async def test_run_state_delete_missing_key_is_noop_and_still_exits_zero(
    tmp_path: Path,
) -> None:
    from sf2loki.statecmd import run_state_delete

    cfg_path = _file_config(tmp_path)
    rc = await run_state_delete(cfg_path, "no-such-key")
    assert rc == 0


@pytest.mark.asyncio
async def test_run_state_delete_refuses_reserved_key(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    from sf2loki.statecmd import run_state_delete

    cfg_path = _file_config(tmp_path)
    rc = await run_state_delete(cfg_path, "__fence_epoch__")
    assert rc != 0
    assert "reserved" in capsys.readouterr().err


@pytest.mark.asyncio
async def test_run_state_show_config_error_exits_2(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    from sf2loki.statecmd import run_state_show

    bad = tmp_path / "bad.yaml"
    bad.write_text(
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
    rc = await run_state_show(bad)
    assert rc == 2
    assert "sf2loki:" in capsys.readouterr().err


# ---------------------------------------------------------------------------
# Layer 2b: file-store lock refusal (the daemon is running) unless --force.
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_run_state_show_refuses_when_daemon_holds_the_lock(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    from sf2loki.statecmd import run_state_show

    cfg_path = _file_config(tmp_path)
    from sf2loki.config import load

    cfg = load(cfg_path)
    daemon_store = FileCheckpointStore(cfg.state.file.path)
    await daemon_store.commit("k1", "v1")  # acquires + holds the exclusive lock
    try:
        rc = await run_state_show(cfg_path)
        err = capsys.readouterr().err
        assert rc != 0
        assert "--force" in err
    finally:
        daemon_store.close()


@pytest.mark.asyncio
async def test_run_state_show_force_bypasses_the_lock(tmp_path: Path) -> None:
    from sf2loki.statecmd import run_state_show

    cfg_path = _file_config(tmp_path)
    from sf2loki.config import load

    cfg = load(cfg_path)
    daemon_store = FileCheckpointStore(cfg.state.file.path)
    await daemon_store.commit("k1", "v1")
    try:
        rc = await run_state_show(cfg_path, force=True)
        assert rc == 0
    finally:
        daemon_store.close()


@pytest.mark.asyncio
async def test_run_state_set_refuses_when_daemon_holds_the_lock(tmp_path: Path) -> None:
    from sf2loki.statecmd import run_state_set

    cfg_path = _file_config(tmp_path)
    from sf2loki.config import load

    cfg = load(cfg_path)
    daemon_store = FileCheckpointStore(cfg.state.file.path)
    await daemon_store.commit("k1", "v1")
    try:
        rc = await run_state_set(cfg_path, "k2", "v2")
        assert rc != 0
    finally:
        daemon_store.close()


@pytest.mark.asyncio
async def test_run_state_delete_refuses_when_daemon_holds_the_lock(tmp_path: Path) -> None:
    from sf2loki.statecmd import run_state_delete

    cfg_path = _file_config(tmp_path)
    from sf2loki.config import load

    cfg = load(cfg_path)
    daemon_store = FileCheckpointStore(cfg.state.file.path)
    await daemon_store.commit("k1", "v1")
    try:
        rc = await run_state_delete(cfg_path, "k1")
        assert rc != 0
    finally:
        daemon_store.close()


# ---------------------------------------------------------------------------
# Layer 2c: object-store conflict-safety surfaced through statecmd, with
# build_store monkeypatched (mirrors tests/test_doctor.py's pattern) so this
# runs without the sf2loki[s3]/[gcs] extras installed.
# ---------------------------------------------------------------------------


def _s3_config_yaml(tmp_path: Path) -> Path:
    return _config_yaml(
        tmp_path,
        """
state:
  store: s3
  s3:
    bucket: test-bucket
    key: sf2loki/state.json
""",
    )


@pytest.mark.asyncio
async def test_run_state_set_surfaces_s3_conflict_as_clear_message(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    import sf2loki.statecmd as statecmd_module

    backend = _FakeS3Backend()
    # Pre-populate so the store's cached etag goes stale the moment another
    # writer commits underneath it.
    seed = _s3_store(backend)
    await seed.load("k1")  # seed observes the (absent) object

    racer = _s3_store(backend)
    await racer.commit("k1", "raced-in")  # a concurrent writer wins first

    monkeypatch.setattr(statecmd_module, "build_store", lambda cfg, **kw: seed)

    rc = await statecmd_module.run_state_set(_s3_config_yaml(tmp_path), "k1", "mine")
    err = capsys.readouterr().err
    assert rc != 0
    assert "retry" in err.lower()


@pytest.mark.asyncio
async def test_run_state_delete_surfaces_s3_conflict_as_clear_message(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    import sf2loki.statecmd as statecmd_module

    backend = _FakeS3Backend()
    seed = _s3_store(backend)
    await seed.commit("k1", "v1")  # seed's cached etag is now the pre-race one

    racer = _s3_store(backend)
    await racer.commit("k1", "raced-in")

    monkeypatch.setattr(statecmd_module, "build_store", lambda cfg, **kw: seed)

    rc = await statecmd_module.run_state_delete(_s3_config_yaml(tmp_path), "k1")
    err = capsys.readouterr().err
    assert rc != 0
    assert "retry" in err.lower()


@pytest.mark.asyncio
async def test_run_state_show_works_against_s3_store(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    import sf2loki.statecmd as statecmd_module

    backend = _FakeS3Backend()
    store = _s3_store(backend)
    await store.commit_many({"pubsub:/event/A": "1", "pubsub:/event/B": "2"})

    monkeypatch.setattr(statecmd_module, "build_store", lambda cfg, **kw: store)

    rc = await statecmd_module.run_state_show(_s3_config_yaml(tmp_path))
    out = capsys.readouterr().out
    assert rc == 0
    assert "pubsub:/event/A" in out
    assert "pubsub:/event/B" in out


@pytest.mark.parametrize("via_cli", [False, True], ids=["handler", "cli"])
def test_state_show_reports_corrupt_object_as_operation_error(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    *,
    via_cli: bool,
) -> None:
    import asyncio

    from sf2loki import cli, statecmd

    backend = _FakeS3Backend()
    backend._objects["sf2loki/state.json"] = (b'{"k1": "not-for-output"', "etag-x")
    store = _s3_store(backend)
    monkeypatch.setattr(statecmd, "build_store", lambda cfg, **kw: store)
    cfg_path = _s3_config_yaml(tmp_path)

    if via_cli:
        rc = cli.main(["--config", str(cfg_path), "state", "show"])
    else:
        rc = asyncio.run(statecmd.run_state_show(cfg_path))

    captured = capsys.readouterr()
    assert rc == 1
    assert captured.out == ""
    assert "s3://b/sf2loki/state.json" in captured.err
    assert "restore a known-good copy" in captured.err
    assert "not-for-output" not in captured.err
    assert "Traceback" not in captured.err


def _gcs_config_yaml(tmp_path: Path) -> Path:
    return _config_yaml(
        tmp_path,
        """
state:
  store: gcs
  gcs:
    bucket: test-bucket
    object_name: sf2loki/state.json
""",
    )


@pytest.mark.asyncio
async def test_run_state_delete_surfaces_gcs_conflict_as_clear_message(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    import sf2loki.statecmd as statecmd_module

    backend = _FakeGcsBackend()
    seed = _gcs_store(backend)
    await seed.commit("k1", "v1")

    racer = _gcs_store(backend)
    await racer.commit("k1", "raced-in")

    monkeypatch.setattr(statecmd_module, "build_store", lambda cfg, **kw: seed)

    rc = await statecmd_module.run_state_delete(_gcs_config_yaml(tmp_path), "k1")
    err = capsys.readouterr().err
    assert rc != 0
    assert "retry" in err.lower()


@pytest.mark.asyncio
async def test_run_state_show_works_against_gcs_store(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    import sf2loki.statecmd as statecmd_module

    backend = _FakeGcsBackend()
    store = _gcs_store(backend)
    await store.commit_many({"pubsub:/event/A": "1"})

    monkeypatch.setattr(statecmd_module, "build_store", lambda cfg, **kw: store)

    rc = await statecmd_module.run_state_show(_gcs_config_yaml(tmp_path))
    out = capsys.readouterr().out
    assert rc == 0
    assert "pubsub:/event/A" in out


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["file", "s3", "gcs"])
async def test_state_migration_batches_and_checks_target(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], kind: str
) -> None:
    from sf2loki.statecmd import run_state_export, run_state_import

    # Replace only the optional SDK boundary, not the configured store factory.
    find_spec = importlib.util.find_spec

    def stub_sdk(name: str, package: str | None = None) -> ModuleSpec | None:
        if name in {"aiobotocore", "gcloud"}:
            return ModuleSpec(name, loader=None)
        return find_spec(name, package)

    monkeypatch.setattr(importlib.util, "find_spec", stub_sdk)
    if kind == "s3":
        s3 = _FakeS3Backend()
        config = _s3_config_yaml(tmp_path)

        @asynccontextmanager
        async def s3_client(_store: S3CheckpointStore) -> AsyncGenerator[_FakeS3Backend]:
            yield s3

        monkeypatch.setattr(S3CheckpointStore, "_default_client_factory", s3_client)

        def write_count() -> int:
            return s3.put_object_calls

    elif kind == "gcs":
        gcs = _FakeGcsBackend()
        config = _gcs_config_yaml(tmp_path)

        @asynccontextmanager
        async def gcs_client(_store: GcsCheckpointStore) -> AsyncGenerator[_FakeGcsBackend]:
            yield gcs

        monkeypatch.setattr(GcsCheckpointStore, "_default_client_factory", gcs_client)

        def write_count() -> int:
            return gcs.upload_calls

    else:
        config = _file_config(tmp_path)
        commit_many = FileCheckpointStore.commit_many
        file_writes: list[dict[str, str]] = []

        async def record_batch(store: FileCheckpointStore, items: Mapping[str, str]) -> None:
            file_writes.append(dict(items))
            await commit_many(store, items)

        monkeypatch.setattr(FileCheckpointStore, "commit_many", record_batch)

        def write_count() -> int:
            return len(file_writes)

    source_dir = tmp_path / "source"
    source_dir.mkdir()
    source = _file_config(source_dir)
    cursors = {"pubsub:/event/Test__e": "AAEC", "org=sample:apexlog": '{"ids":[]}'}
    (source_dir / "state.json").write_text(json.dumps({**cursors, "__fence_epoch__": "12"}))
    assert await run_state_export(source) == 0
    dumped = capsys.readouterr()
    assert json.loads(dumped.out) == cursors
    assert dumped.err == ""

    assert await run_state_import(config, stream=StringIO(dumped.out), if_empty=True) == 0
    assert capsys.readouterr().out == "sf2loki: imported 2 checkpoint(s)\n"
    assert write_count() == 1

    update = json.dumps({"pubsub:/event/Test__e": "BAUG", "eventlog_objects:LoginEvent": "marker"})
    assert await run_state_import(config, stream=StringIO(update), if_empty=True) == 1
    refused = capsys.readouterr()
    assert refused.out == ""
    assert "2 checkpoint(s)" in refused.err
    assert write_count() == 1
    assert await run_state_export(config) == 0
    assert json.loads(capsys.readouterr().out) == cursors

    assert await run_state_import(config, stream=StringIO(update)) == 0
    assert capsys.readouterr().out == "sf2loki: imported 2 checkpoint(s)\n"
    assert write_count() == 2
    assert await run_state_export(config) == 0
    assert json.loads(capsys.readouterr().out) == {**cursors, **json.loads(update)}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("payload", "diagnostic"),
    [
        ('["private-value"]', "must be a JSON object"),
        ('{"private-key":"private-value","__fence_epoch__":"99"}', "__fence_epoch__ is reserved"),
        ('{"private-key":"private-value","private-second":7}', "member 2 must be a string"),
        ('{"private-key":7,"private-key":"private-value"}', "duplicate key"),
        ('{"private-key":"private-value"} trailing', "cannot read checkpoint import as JSON"),
    ],
    ids=["not-object", "reserved", "non-string", "duplicate", "malformed"],
)
async def test_state_migration_rejects_invalid_import_before_opening_file(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    payload: str,
    diagnostic: str,
) -> None:
    from sf2loki import statecmd

    config = _file_config(tmp_path)
    path = tmp_path / "state.json"
    original = b'{"__fence_epoch__":"12","existing":"original"}'
    path.write_bytes(original)

    def unexpected_build(*_args: Any, **_kwargs: Any) -> None:
        pytest.fail("Invalid import must not open the store")

    monkeypatch.setattr(statecmd, "build_store", unexpected_build)
    assert await statecmd.run_state_import(config, stream=StringIO(payload), force=True) == 2
    captured = capsys.readouterr()
    assert captured.out == ""
    assert diagnostic in captured.err
    assert "private-" not in captured.err
    assert path.read_bytes() == original


@pytest.mark.asyncio
async def test_state_migration_bad_config_does_not_print_config_data(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    from sf2loki.statecmd import run_state_export

    config = tmp_path / "config.yaml"
    config.write_text("secret: [config-data-not-for-output\n")
    assert await run_state_export(config) == 2
    captured = capsys.readouterr()
    assert captured.out == ""
    assert "cannot load configuration" in captured.err
    assert "config-data-not-for-output" not in captured.err


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["s3", "gcs"])
async def test_state_migration_if_empty_cannot_overwrite_racing_writer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], kind: str
) -> None:
    from sf2loki import statecmd

    if kind == "s3":
        s3 = _FakeS3Backend()
        target = _s3_store(s3)
        writer = _s3_store(s3)
        cfg = _s3_config_yaml(tmp_path)
    else:
        gcs = _FakeGcsBackend()
        target = _gcs_store(gcs)
        writer = _gcs_store(gcs)
        cfg = _gcs_config_yaml(tmp_path)
    assert await target.load("cursor") is None  # Pin the snapshot used by the emptiness check.
    await writer.commit("cursor", "winner")
    monkeypatch.setattr(statecmd, "build_store", lambda *_args, **_kwargs: target)

    rc = await statecmd.run_state_import(cfg, stream=StringIO('{"cursor":"loser"}'), if_empty=True)
    captured = capsys.readouterr()
    assert rc == 1
    assert captured.out == ""
    assert "Another writer raced" in captured.err
    assert "winner" not in captured.err
    assert "loser" not in captured.err
    writer.reset()
    assert await writer.load("cursor") == "winner"
    await writer.close()


@pytest.mark.asyncio
async def test_state_migration_refuses_locked_file(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    from sf2loki.statecmd import run_state_export, run_state_import

    config = _file_config(tmp_path)
    path = tmp_path / "state.json"
    daemon = FileCheckpointStore(path)
    try:
        await daemon.commit("cursor", "original")
        before = path.read_bytes()
        assert await run_state_export(config) == 1
        assert await run_state_import(config, stream=StringIO('{"cursor":"replacement"}')) == 1
        captured = capsys.readouterr()
        assert captured.out == ""
        assert "--force" in captured.err
        assert path.read_bytes() == before
    finally:
        daemon.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("fail", [False, True], ids=["complete", "partial"])
async def test_state_migration_falls_back_to_per_key_commit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], fail: bool
) -> None:
    from sf2loki import statecmd

    accepted: dict[str, str] = {}

    class SingleKeyStore:
        async def commit(self, key: str, value: str) -> None:
            if fail and key == "second":
                raise OSError("synthetic private store diagnostic")
            accepted[key] = value

    monkeypatch.setattr(statecmd, "build_store", lambda *_args, **_kwargs: SingleKeyStore())
    config = _file_config(tmp_path)
    doc = {"first": "cursor-one", "second": "cursor-two"}
    result = await statecmd.run_state_import(config, stream=StringIO(json.dumps(doc)))
    captured = capsys.readouterr()

    if fail:
        assert result == 1
        assert accepted == {"first": "cursor-one"}
        assert captured.out == ""
        assert "1 of 2" in captured.err
        assert "synthetic private" not in captured.err
    else:
        assert result == 0
        assert accepted == doc
        assert "imported 2" in captured.out
        assert captured.err == ""


@pytest.mark.asyncio
async def test_state_commands_roundtrip_configmap_store(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from datetime import timedelta

    from sf2loki import statecmd
    from sf2loki.config import ConfigMapStateConfig
    from sf2loki.state.configmap_store import ConfigMapCheckpointStore, _ConfigMap

    class _FakeConfigMapBackend:
        def __init__(self) -> None:
            self.cm: _ConfigMap | None = None
            self.version = 0

        @asynccontextmanager
        async def connect(self) -> AsyncGenerator[Self]:
            yield self

        async def read_config_map(self) -> _ConfigMap | None:
            return self.cm

        async def create_config_map(
            self,
            data: dict[str, str],
            *,
            labels: dict[str, str],
            annotations: dict[str, str],
        ) -> _ConfigMap:
            self.version += 1
            self.cm = _ConfigMap(
                data=dict(data),
                resource_version=str(self.version),
                labels=dict(labels),
                annotations=dict(annotations),
            )
            return self.cm

        async def replace_config_map(
            self,
            data: dict[str, str],
            *,
            resource_version: str,
            labels: dict[str, str],
            annotations: dict[str, str],
        ) -> _ConfigMap:
            assert self.cm is not None and self.cm.resource_version == resource_version
            self.version += 1
            self.cm = _ConfigMap(
                data=dict(data),
                resource_version=str(self.version),
                labels=dict(labels),
                annotations=dict(annotations),
            )
            return self.cm

    backend = _FakeConfigMapBackend()
    cfg_path = _file_config(tmp_path)

    def make_store(*_args: Any, **_kwargs: Any) -> ConfigMapCheckpointStore:
        return ConfigMapCheckpointStore(
            ConfigMapStateConfig(batch_interval=timedelta(0)),
            api_factory=backend.connect,
        )

    monkeypatch.setattr(statecmd, "build_store", make_store)

    payload = {
        "org=prod:pubsub:/event/LoginEventStream": "AAAAAQ==",
        "org=emea:eventlogfile:Login": '{"last_created":"2026-06-01T00:00:00Z"}',
    }
    assert await statecmd.run_state_import(cfg_path, stream=StringIO(json.dumps(payload))) == 0
    assert "imported 2" in capsys.readouterr().out

    assert await statecmd.run_state_show(cfg_path, key_glob="org=prod:*") == 0
    shown = capsys.readouterr().out
    assert "org=prod:pubsub:/event/LoginEventStream\tAAAAAQ==" in shown
    assert "org=emea:" not in shown

    assert await statecmd.run_state_export(cfg_path) == 0
    assert json.loads(capsys.readouterr().out) == payload

    assert (
        await statecmd.run_state_set(cfg_path, "org=prod:apexlog", '{"last_ts":"2026-06-02"}') == 0
    )
    capsys.readouterr()
    assert await statecmd.run_state_delete(cfg_path, "org=emea:eventlogfile:Login") == 0
    capsys.readouterr()

    assert await statecmd.run_state_export(cfg_path) == 0
    assert json.loads(capsys.readouterr().out) == {
        "org=prod:pubsub:/event/LoginEventStream": "AAAAAQ==",
        "org=prod:apexlog": '{"last_ts":"2026-06-02"}',
    }
