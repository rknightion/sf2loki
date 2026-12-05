"""Tests for the fail-fast overlap guard (sources/overlap.py)."""

from __future__ import annotations

import pytest

from sf2loki.sources.overlap import (
    OverlapError,
    category_of_elf,
    category_of_pubsub,
    category_of_stored_object,
    check_overlap,
    check_wildcard_overlap,
)

# --- normalization ----------------------------------------------------------


def test_category_of_pubsub_strips_event_stream() -> None:
    assert category_of_pubsub("/event/LoginEventStream") == "login"
    assert category_of_pubsub("/event/ReportEventStream") == "report"
    assert category_of_pubsub("/event/ApiAnomalyEvent") == "apianomaly"


def test_category_of_stored_object_strips_event() -> None:
    assert category_of_stored_object("LoginEvent") == "login"
    assert category_of_stored_object("ApiAnomalyEventStore") == "apianomaly"


def test_category_of_elf_lowercases() -> None:
    assert category_of_elf("Login") == "login"
    assert category_of_elf("API") == "api"
    assert category_of_elf("Report") == "report"


def test_category_of_elf_strips_spaces() -> None:
    # A display-style "Login As" must match the RTEM stem loginas.
    assert category_of_elf("Login As") == "loginas"
    assert category_of_elf("Login As") == category_of_stored_object("LoginAsEvent")


def test_pubsub_and_stored_object_agree_on_category() -> None:
    # The whole point: streaming a category and polling its stored object are
    # the same data -> they must normalise to the same category.
    assert category_of_pubsub("/event/LoginEventStream") == category_of_stored_object("LoginEvent")


def test_category_of_pubsub_custom_platform_event() -> None:
    # Custom platform events (`/event/X__e`) have no Event/EventStream suffix to
    # strip, so the `__e` stem IS the category. Distinct per event -> they never
    # collide with an RTEM stream or an ELF EventType.
    assert category_of_pubsub("/event/Order_Shipped__e") == "order_shipped__e"
    assert category_of_pubsub("/event/My_Event__e") == "my_event__e"


@pytest.mark.parametrize(
    ("stored_objects", "elf_event_types"),
    [
        (["LoginEvent", "AccountEvent"], ["API", "Report"]),
        (["LoginEvent"], ["Account", "Employee__c"]),
    ],
)
def test_cdc_does_not_collide_with_monitoring_categories(
    stored_objects: list[str], elf_event_types: list[str]
) -> None:
    # Synthetic matching stems catch an implementation that drops ChangeEvent
    # without keeping CDC object names separate from monitoring categories.
    check_overlap(
        pubsub_topics=["/data/AccountChangeEvent", "/data/Employee__ChangeEvent"],
        stored_objects=stored_objects,
        elf_event_types=elf_event_types,
    )


def test_category_of_pubsub_custom_channel() -> None:
    # Custom channels (`/data/X__chn`) have no strippable suffix -> stem is the key.
    assert category_of_pubsub("/data/MyChannel__chn") == "mychannel__chn"


def test_custom_platform_event_does_not_collide_with_elf() -> None:
    # A custom platform event category is orthogonal to the RTEM/ELF categories,
    # so streaming it alongside ELF ingestion never trips the overlap guard.
    check_overlap(
        pubsub_topics=["/event/Order_Shipped__e"],
        elf_event_types=["Login", "API"],
    )


def test_category_of_login_history_aliases_to_login() -> None:
    # LoginHistory (a standard object, no Event/EventStream suffix) covers the
    # same login activity as LoginEvent/LoginEventStream/ELF "Login" — it must
    # land in the same category or the guard silently misses the overlap.
    assert category_of_stored_object("LoginHistory") == "login"
    assert category_of_stored_object("LoginHistory") == category_of_elf("Login")
    assert category_of_stored_object("LoginHistory") == category_of_pubsub(
        "/event/LoginEventStream"
    )


# --- check_overlap ----------------------------------------------------------


@pytest.mark.parametrize(
    ("pubsub_wildcard", "elf_discover", "allow_overlap"),
    [(False, False, False), (True, False, False), (False, True, False), (True, True, True)],
)
def test_wildcard_overlap_allows_unambiguous_or_opted_in_configs(
    pubsub_wildcard: bool, elf_discover: bool, allow_overlap: bool
) -> None:
    check_wildcard_overlap(
        pubsub_wildcard=pubsub_wildcard, elf_discover=elf_discover, allow_overlap=allow_overlap
    )


def test_wildcard_overlap_rejects_two_active_wildcards_by_default() -> None:
    with pytest.raises(OverlapError, match="Dual wildcard overlap"):
        check_wildcard_overlap(pubsub_wildcard=True, elf_discover=True, allow_overlap=False)


def test_stream_plus_stored_object_same_category_raises() -> None:
    with pytest.raises(OverlapError, match="login"):
        check_overlap(
            pubsub_topics=["/event/LoginEventStream"],
            stored_objects=["LoginEvent"],
        )


def test_stream_plus_elf_same_category_raises() -> None:
    with pytest.raises(OverlapError, match="login"):
        check_overlap(
            pubsub_topics=["/event/LoginEventStream"],
            elf_event_types=["Login"],
        )


def test_login_history_plus_elf_login_raises() -> None:
    # Regression: the login-history preset documents this protection; before the
    # loginhistory->login alias it silently double-ingested.
    with pytest.raises(OverlapError, match="login"):
        check_overlap(
            stored_objects=["LoginHistory"],
            elf_event_types=["Login"],
        )


def test_login_history_plus_login_event_stream_raises() -> None:
    with pytest.raises(OverlapError, match="login"):
        check_overlap(
            pubsub_topics=["/event/LoginEventStream"],
            stored_objects=["LoginHistory"],
        )


def test_allow_overlap_bypasses() -> None:
    # Must not raise.
    check_overlap(
        pubsub_topics=["/event/LoginEventStream"],
        stored_objects=["LoginEvent"],
        allow_overlap=True,
    )


def test_disjoint_categories_pass() -> None:
    check_overlap(
        pubsub_topics=["/event/LoginEventStream"],
        elf_event_types=["Report", "API"],
    )


def test_single_source_many_topics_passes() -> None:
    check_overlap(
        pubsub_topics=["/event/LoginEventStream", "/event/ApiEventStream"],
    )


def test_three_way_overlap_raises_and_lists_all() -> None:
    with pytest.raises(OverlapError) as exc:
        check_overlap(
            pubsub_topics=["/event/ApiEventStream"],
            stored_objects=["ApiEvent"],
            elf_event_types=["API"],
        )
    msg = str(exc.value)
    assert "pubsub=" in msg and "eventlog_objects=" in msg and "eventlogfile=" in msg


def test_no_sources_passes() -> None:
    check_overlap()
