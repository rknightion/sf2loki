"""`sf2loki state`: inspect/repair checkpoints in the CONFIGURED store (issue #63).

There was previously no supported way to inspect or repair a checkpoint: on
the file store an operator could hand-edit the JSON (undocumented, risky, and
racing the flock); on s3/gcs there was nothing at all. The state commands
inspect, repair or migrate checkpoints through the same
:func:`sf2loki.state.build_store` factory the daemon uses.

Checkpoint values are not secret — ``state show`` redacts nothing.

Safety model:
- With a real coordinator, the daemon does not take the state-file flock.
  All state commands refuse before opening the store unless ``--force`` is
  passed. Stop all replicas before using the override.
- With ``coordinate.type: noop``, the file backend takes an exclusive flock
  on first ``load``/``commit``/``delete``. Every command, including ``show``,
  refuses if the lock is held, unless ``--force`` was passed.
- The s3/gcs backends have no sidecar lock, but a
  concurrent writer against the same object can still lose a compare-and-swap
  race; that surfaces as
  :class:`~sf2loki.state._object_store.StateStoreConflictError`, reported here as
  a clear "another writer raced; retry" message.

``state show`` needs to enumerate every key, which the frozen
``CheckpointStore`` Protocol's per-key ``load(key)`` cannot do. Rather than
adding a new "list all keys" method to the stores (out of scope for #63,
which only asks for a minimal ``delete``), this reads the store's private
in-memory document cache directly once ``load`` has populated it — every
concrete store keeps the whole checkpoint document in a ``_cache`` dict (see
``file_store.py``/``s3_store.py``/``gcs_store.py``'s ``_ensure_loaded``). The
file store's internal fencing bookkeeping key (``__fence_epoch__``) is
filtered out of the listing — it is plumbing, not a checkpoint.
"""

from __future__ import annotations

import fnmatch
import inspect
import json
import sys
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import IO, Any, Protocol, cast

import yaml

from sf2loki.config import ConfigError, load
from sf2loki.state import build_store
from sf2loki.state._object_store import StateObjectCorruptError, StateStoreConflictError
from sf2loki.state.file_store import _EPOCH_KEY as _FILE_STORE_EPOCH_KEY
from sf2loki.state.file_store import StateFileCorruptError, StateFileLockError

# Mirrors cli.py's _CONFIG_ERROR_EXIT_CODE: a bad/unloadable config, or a
# state backend selected without its extra installed.
_CONFIG_ERROR_EXIT_CODE = 2
# An operational failure after loading a valid config.
_OPERATION_ERROR_EXIT_CODE = 1

# Internal bookkeeping, not a source checkpoint. Only forced repair of a
# file store can set the epoch; list and delete never expose it.
_RESERVED_KEYS = frozenset({_FILE_STORE_EPOCH_KEY})


class _StateOperationError(Exception):
    """A state command refusal whose message contains no data from the store or config."""


class _ImportDataError(ValueError):
    """An invalid import whose message contains no data from stdin."""


class _CacheCapable(Protocol):
    """Duck-typed view onto a store's whole-document in-memory cache.

    Not part of the frozen ``CheckpointStore`` Protocol (state/base.py) —
    see the module docstring for why ``state show`` reads it directly.
    """

    _cache: dict[str, str] | None


class _DeleteCapable(Protocol):
    """Duck-typed ``delete`` hook added to all three stores for issue #63."""

    async def delete(self, key: str) -> None: ...


async def _close_store(store: Any) -> None:
    """Best-effort close: FileCheckpointStore.close() is sync; s3/gcs's is async."""
    close = getattr(store, "close", None)
    if close is None:
        return
    try:
        result = close()
        if inspect.isawaitable(result):
            await result
    # Best-effort cleanup must not replace the operation's result or error.
    except Exception:  # noqa: BLE001, S110
        pass


def _file_lease_hint(path: Path) -> str:
    """Best-effort status only: a lease snapshot cannot establish quiescence."""
    stale = "The file lease looks stale (missing, invalid or expired)."
    try:
        lease = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(lease, dict) or not isinstance(lease.get("holder"), str):
            return stale
        expiry = lease.get("expires_at")
        if not isinstance(expiry, str):
            return stale
        expires_at = datetime.fromisoformat(expiry)
    except FileNotFoundError, ValueError, RecursionError:
        return stale
    except OSError:
        return "The file lease could not be read."

    if expires_at.tzinfo is None:
        expires_at = expires_at.replace(tzinfo=UTC)
    if expires_at <= datetime.now(UTC):
        return stale
    # Holder IDs can contain internal hostnames. Do not echo them.
    return f"The file lease looks unexpired (expires_at={expires_at.isoformat()})."


async def _run(
    config_path: Path | None,
    *,
    force: bool,
    op: Callable[[Any], Awaitable[None]],
    file_only: bool = False,
    hide_details: bool = False,
) -> int:
    """Load config, build the store, run *op* and report failures on stderr."""
    try:
        cfg = load(config_path)
    except (ConfigError, yaml.YAMLError, UnicodeError) as exc:
        if not hide_details and not isinstance(exc, ConfigError):
            raise
        detail = (
            "cannot load configuration; check the supplied config" if hide_details else str(exc)
        )
        print(f"sf2loki: {detail}", file=sys.stderr)
        return _CONFIG_ERROR_EXIT_CODE

    if file_only and cfg.state.store != "file":
        print(
            "sf2loki: repairing the reserved fence epoch requires the file store", file=sys.stderr
        )
        return _OPERATION_ERROR_EXIT_CODE

    coordinator = cfg.coordinate.type
    if coordinator != "noop" and not force:
        print(
            f"sf2loki: refusing state command with coordinate.type={coordinator}.\n"
            "Coordinated daemons do not take the state-file lock. "
            "Stop the leader and all standbys before inspecting or repairing checkpoints, "
            "then rerun with --force to bypass this check.",
            file=sys.stderr,
        )
        if coordinator == "file_lease":
            print(_file_lease_hint(cfg.coordinate.file_lease.path), file=sys.stderr)
        return _OPERATION_ERROR_EXIT_CODE

    try:
        store = build_store(cfg.state, exclusive_lock=not force)
    except ConfigError as exc:
        print(f"sf2loki: {exc}", file=sys.stderr)
        return _CONFIG_ERROR_EXIT_CODE

    try:
        await op(store)
    except StateFileLockError as exc:
        detail = "the state file is locked" if hide_details else str(exc)
        print(
            f"sf2loki: {detail}\n"
            "Refusing to touch the state file while another sf2loki instance holds "
            "its lock. Stop the running daemon first, or pass --force to bypass the "
            "lock (unsafe if the daemon is actually still running — a write from "
            "here can race the daemon's own and clobber checkpoints).",
            file=sys.stderr,
        )
        return _OPERATION_ERROR_EXIT_CODE
    except StateStoreConflictError as exc:
        prefix = "sf2loki: " if hide_details else f"sf2loki: {exc}\n"
        print(
            f"{prefix}Another writer raced this state object; retry the command.", file=sys.stderr
        )
        return _OPERATION_ERROR_EXIT_CODE
    except (StateObjectCorruptError, StateFileCorruptError) as exc:
        if not hide_details and isinstance(exc, StateFileCorruptError):
            raise
        detail = (
            "checkpoint document is corrupt; restore a known-good copy"
            if hide_details
            else str(exc)
        )
        print(f"sf2loki: {detail}", file=sys.stderr)
        return _OPERATION_ERROR_EXIT_CODE
    except _StateOperationError as exc:
        print(f"sf2loki: {exc}", file=sys.stderr)
        return _OPERATION_ERROR_EXIT_CODE
    # Cloud SDK and I/O exception strings can contain request or configuration data.
    except Exception:
        if not hide_details:
            raise
        print(
            "sf2loki: checkpoint store operation failed; check access and configuration",
            file=sys.stderr,
        )
        return _OPERATION_ERROR_EXIT_CODE
    finally:
        await _close_store(store)
    return 0


async def _whole_document(store: Any) -> dict[str, str]:
    """Load the store's full document and copy only operator-visible checkpoints."""
    await store.load("")  # any key: populates the store's cache as a side effect
    cache = cast(_CacheCapable, store)._cache
    return {key: value for key, value in (cache or {}).items() if key not in _RESERVED_KEYS}


async def run_state_show(
    config_path: Path | None,
    *,
    key_glob: str = "*",
    force: bool = False,
) -> int:
    """``sf2loki state show``: pretty-print checkpoints from the configured store.

    Values are never redacted — checkpoint state is not secret. *key_glob* is
    an ``fnmatch`` pattern (default ``"*"``, i.e. every key).
    """

    async def _op(store: Any) -> None:
        doc = await _whole_document(store)
        matched = {k: v for k, v in doc.items() if fnmatch.fnmatch(k, key_glob)}
        if not matched:
            print("(no checkpoints match)")
            return
        for key in sorted(matched):
            print(f"{key}\t{matched[key]}")
        suffix = "" if key_glob == "*" else f" matching {key_glob!r}"
        print(f"\n{len(matched)} checkpoint(s){suffix}")

    return await _run(config_path, force=force, op=_op)


async def run_state_export(config_path: Path | None, *, force: bool = False) -> int:
    """Write the configured store's checkpoints as one JSON object on stdout."""

    async def _op(store: Any) -> None:
        doc = await _whole_document(store)
        if not all(isinstance(value, str) for value in doc.values()):
            raise _StateOperationError("checkpoint document contains a non-string value")
        print(json.dumps(doc, indent=2, sort_keys=True))

    return await _run(config_path, force=force, op=_op, hide_details=True)


def _unique_import_members(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    doc = dict(pairs)
    if len(doc) != len(pairs):
        raise _ImportDataError("checkpoint import contains a duplicate key")
    return doc


async def run_state_import(
    config_path: Path | None,
    *,
    stream: IO[str] | None = None,
    if_empty: bool = False,
    force: bool = False,
) -> int:
    """Validate stdin in full, then merge checkpoints offline."""
    try:
        doc = json.load(
            sys.stdin if stream is None else stream, object_pairs_hook=_unique_import_members
        )
        if not isinstance(doc, dict):
            raise _ImportDataError("checkpoint import must be a JSON object")
        for index, (key, value) in enumerate(doc.items(), start=1):
            if key in _RESERVED_KEYS:
                raise _ImportDataError(
                    f"{_FILE_STORE_EPOCH_KEY} is reserved; refusing to import it"
                )
            if not isinstance(value, str):
                raise _ImportDataError(
                    f"checkpoint import value at member {index} must be a string"
                )
    except _ImportDataError as exc:
        print(f"sf2loki: {exc}", file=sys.stderr)
        return _CONFIG_ERROR_EXIT_CODE
    except OSError, ValueError, RecursionError:
        print("sf2loki: cannot read checkpoint import as JSON", file=sys.stderr)
        return _CONFIG_ERROR_EXIT_CODE

    async def _op(store: Any) -> None:
        if if_empty and (existing := await _whole_document(store)):
            raise _StateOperationError(
                f"target already contains {len(existing)} checkpoint(s); refusing --if-empty import"
            )
        commit_many = getattr(store, "commit_many", None)
        if callable(commit_many):
            # A file lock (unless forced) or the cached object version protects
            # the same snapshot on which the emptiness check was made.
            await commit_many(doc)
        else:
            acknowledged = 0
            try:
                for key, value in doc.items():
                    await store.commit(key, value)
                    acknowledged += 1
            except Exception as exc:  # Report progress without leaking key or backend detail.
                raise _StateOperationError(
                    f"checkpoint import stopped after {acknowledged} of {len(doc)} writes were "
                    "acknowledged; the target may be partially imported. Keep all writers stopped."
                ) from exc
        print(f"sf2loki: imported {len(doc)} checkpoint(s)")

    return await _run(config_path, force=force, op=_op, hide_details=True)


async def run_state_set(
    config_path: Path | None,
    key: str,
    value: str,
    *,
    force: bool = False,
) -> int:
    """Write one checkpoint, or repair the file fence epoch offline with ``--force``."""
    repair_epoch = key == _FILE_STORE_EPOCH_KEY and force
    if key in _RESERVED_KEYS and not repair_epoch:
        print(f"sf2loki: {key!r} is a reserved internal key; refusing to set it", file=sys.stderr)
        return _OPERATION_ERROR_EXIT_CODE
    if repair_epoch:
        try:
            epoch = int(value)
        except ValueError:
            epoch = -1
        if epoch < 0:
            print("sf2loki: the fence epoch must be a non-negative integer", file=sys.stderr)
            return _OPERATION_ERROR_EXIT_CODE
        value = str(epoch)

    async def _op(store: Any) -> None:
        await store.commit(key, value)
        print(f"sf2loki: set {key} = {value}")

    return await _run(config_path, force=force, op=_op, file_only=repair_epoch)


async def run_state_delete(
    config_path: Path | None,
    key: str,
    *,
    force: bool = False,
) -> int:
    """``sf2loki state delete KEY``: remove a checkpoint so its source restarts
    from its preset/lookback default on the next run.

    Deleting a key that ingestion has already advanced past means the
    source's next run re-lists its lookback/preset window from scratch —
    records already pushed to Loki within that window are pushed again
    (a duplicate window), not lost. See the runbook linked from
    ``docs/deployment/state.md`` for the exact recovery procedure.
    """
    if key in _RESERVED_KEYS:
        print(
            f"sf2loki: {key!r} is a reserved internal key; refusing to delete it",
            file=sys.stderr,
        )
        return _OPERATION_ERROR_EXIT_CODE

    async def _op(store: Any) -> None:
        deleter = cast(_DeleteCapable, store)
        await deleter.delete(key)
        print(f"sf2loki: deleted {key} (its source restarts from preset/lookback on next run)")

    return await _run(config_path, force=force, op=_op)
