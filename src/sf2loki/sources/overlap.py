"""Fail-fast overlap guard: one event category, one source.

Salesforce exposes the same monitoring activity through up to three channels:
Pub/Sub streaming (e.g. ``/event/LoginEventStream``), stored event objects
queried via SOQL (e.g. ``LoginEvent``), and EventLogFile (e.g. ``Login``).
Ingesting one category from more than one channel double-counts events
(``LoginEventStream`` and ``LoginEvent`` are the *same* records).

This guard normalises each enabled source's identifiers to a canonical
*category* key and refuses to start when one category is fed by more than one
source — mirroring the label-allowlist guard's fail-fast philosophy. The
operator can bypass it with ``sources.allow_overlap: true`` when they have
deliberately accepted the duplication (e.g. relying on Loki to collapse
byte-identical entries).
"""

from __future__ import annotations

from collections import defaultdict
from collections.abc import Sequence

# Identifiers whose normalised (suffix-stripped, lowercased, de-spaced) stem
# does NOT already match the canonical category. Most do (e.g. ELF "API" ->
# "api" matches the ApiEventStream/ApiEvent stem "api"), so this map only
# holds true exceptions. Applied to Pub/Sub monitoring topics, stored objects,
# and ELF EventTypes. Keyed by normalised stem -> canonical category.
#
# - loginhistory: the standard LoginHistory object covers the same login
#   activity as LoginEvent / /event/LoginEventStream / ELF "Login" — without
#   this alias it would normalise to its own category and silently bypass the
#   guard, double-ingesting login data.
_CATEGORY_ALIASES: dict[str, str] = {
    "loginhistory": "login",
}

# Suffixes that distinguish a Salesforce channel name from its category stem.
# Ordered longest-first so "EventStream"/"EventStore" win over "Event".
_CHANNEL_SUFFIXES: tuple[str, ...] = ("EventStream", "EventStore", "Event")


class OverlapError(Exception):
    """Raised when source selections overlap or cannot be proven disjoint."""


def check_wildcard_overlap(
    *, pubsub_wildcard: bool, elf_discover: bool, allow_overlap: bool
) -> None:
    """Reject two active discovery wildcards unless duplication is allowed."""
    if pubsub_wildcard and elf_discover and not allow_overlap:
        raise OverlapError(
            "Dual wildcard overlap: sources.pubsub.topics and sources.eventlogfile.event_types "
            'both include "*". Replace either wildcard with explicit entries, disable one source, '
            "or set sources.allow_overlap: true to accept duplicate ingestion. Discovery "
            "exclusions cannot establish that the two sources are disjoint."
        )


def _basename(topic: str) -> str:
    """Return the last path segment of a Pub/Sub topic name."""
    return topic.rstrip("/").rsplit("/", 1)[-1]


def _strip_channel_suffix(name: str) -> str:
    for suffix in _CHANNEL_SUFFIXES:
        if name.endswith(suffix) and len(name) > len(suffix):
            return name[: -len(suffix)]
    return name


def _object_category(api_name: str) -> str:
    """Keep CDC object identities separate from monitoring categories."""
    return f"object:{api_name.lower()}"


def category_of_pubsub(topic: str) -> str:
    """Canonical category for a Pub/Sub topic, including single-object CDC."""
    prefix, _, name = topic.rpartition("/")
    if prefix == "/data" and name.endswith("ChangeEvent"):
        stem = name.removesuffix("ChangeEvent")
        if stem.endswith("__"):
            if base := stem.removesuffix("__"):
                return _object_category(f"{base}__c")
        elif stem:
            return _object_category(stem)

    key = _strip_channel_suffix(_basename(topic)).lower()
    return _CATEGORY_ALIASES.get(key, key)


def category_of_stored_object(name: str) -> str:
    """Canonical category for a stored event object (``LoginEvent`` -> ``login``,
    ``LoginHistory`` -> ``login``)."""
    key = _strip_channel_suffix(name).lower()
    return _CATEGORY_ALIASES.get(key, key)


def category_of_elf(event_type: str) -> str:
    """Canonical category for an ELF EventType (``Login`` -> ``login``, ``API`` -> ``api``).

    Spaces are stripped so a display-style EventType (``"Login As"``) matches the
    RTEM stem (``LoginAsEventStream`` -> ``loginas``).
    """
    key = event_type.lower().replace(" ", "")
    return _CATEGORY_ALIASES.get(key, key)


def check_overlap(
    *,
    pubsub_topics: Sequence[str] = (),
    stored_objects: Sequence[str] = (),
    elf_event_types: Sequence[str] = (),
    allow_overlap: bool = False,
) -> None:
    """Raise :class:`OverlapError` if a category is fed by more than one source.

    Each argument lists the identifiers for an *enabled* source (empty when the
    source is disabled). When ``allow_overlap`` is true the guard returns without
    checking. Single-object CDC topics match SOQL polling by exact object API name
    (ignoring case), not by the monitoring category stem.
    """
    if allow_overlap:
        return

    buckets: dict[str, set[tuple[str, str]]] = defaultdict(set)
    for topic in pubsub_topics:
        buckets[category_of_pubsub(topic)].add(("pubsub", topic))
    for obj in stored_objects:
        member = ("eventlog_objects", obj)
        buckets[category_of_stored_object(obj)].add(member)
        # Also match a single-object CDC topic by its full API name, without
        # stripping monitoring suffixes or mapping history to its parent.
        buckets[_object_category(obj)].add(member)
    for et in elf_event_types:
        buckets[category_of_elf(et)].add(("eventlogfile", et))

    collisions = {
        category: members
        for category, members in buckets.items()
        if len({source for source, _ in members}) > 1
    }
    if not collisions:
        return

    lines = [
        f"  category {category!r}: "
        + ", ".join(f"{source}={ident}" for source, ident in sorted(members))
        for category, members in sorted(collisions.items())
    ]
    raise OverlapError(
        "the same event category is enabled on more than one source, which would "
        "ingest duplicate events:\n"
        + "\n".join(lines)
        + "\n\nEnable each category on exactly one source, or set "
        "sources.allow_overlap: true to ingest anyway (relying on Loki to drop "
        "byte-identical duplicates)."
    )
