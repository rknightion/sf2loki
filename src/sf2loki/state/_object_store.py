"""Shared checkpoint document, errors and retry policy for remote stores."""

from __future__ import annotations

import json
from collections.abc import Callable
from typing import Any
from uuid import uuid4

import tenacity

_MAX_ATTEMPTS: int = 4
_WAIT_MIN: float = 0.1
_WAIT_MAX: float = 2.0


class StateStoreConflictError(RuntimeError):
    """A conditional checkpoint write lost a compare-and-swap race.

    A failed precondition is a conflict unless the store can verify its own
    earlier, unacknowledged write. Never overwrite the current object to
    recover from a failed precondition.
    """


class StateObjectCorruptError(RuntimeError):
    """The checkpoint object exists but does not contain a valid JSON object."""


def _decode_state_object(body: bytes, location: str) -> dict[str, str]:
    """Decode the persisted UTF-8 JSON document without exposing corrupt contents."""
    try:
        data = json.loads(body.decode("utf-8-sig"))
    except UnicodeDecodeError, json.JSONDecodeError:
        reason = "must contain valid UTF-8 JSON"
    else:
        if isinstance(data, dict):
            return data
        reason = f"must contain a JSON object, got {type(data).__name__}"

    # Raise outside the handler: parser exceptions can retain the raw document.
    raise StateObjectCorruptError(
        f"state object {location} is corrupt ({reason}). Stop all writers and "
        "restore a known-good copy. If none is available, back up and remove the "
        "object in storage to reset all checkpoints. `sf2loki state delete` "
        "cannot read a corrupt document."
    )


def _encode_state_write(data: dict[str, str]) -> bytes:
    # Encode a fresh operation ID in trailing JSON whitespace. The flat map
    # has no reserved key, so old readers can still read every checkpoint,
    # while independent writers of the same map send different bytes. Keep
    # the ID in the body so content-derived ETags also see it.
    bits = f"{uuid4().int:0128b}"
    whitespace = bits.translate(str.maketrans("01", " \t")).encode("ascii")
    return json.dumps(data).encode("utf-8") + b"\n" + whitespace


async def _retry_transient(
    attempt: Callable[[], Any], *, is_transient: Callable[[BaseException], bool]
) -> Any:
    """Retry only provider-classified transient errors, surfacing the original exception."""
    retrying: tenacity.AsyncRetrying = tenacity.AsyncRetrying(
        reraise=True,
        stop=tenacity.stop_after_attempt(_MAX_ATTEMPTS),
        wait=tenacity.wait_random_exponential(min=_WAIT_MIN, max=_WAIT_MAX),
        retry=tenacity.retry_if_exception(is_transient),
    )
    return await retrying(attempt)
