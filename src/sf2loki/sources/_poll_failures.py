"""Consecutive failure escalation shared by Salesforce polling sources."""

import logging

_ERROR_THRESHOLD = 3


class PollFailures:
    """Track failure streaks independently for each polling target."""

    def __init__(self) -> None:
        self._counts: dict[str, int] = {}

    def record(self, target: str) -> tuple[int, int]:
        """Count a failure and return its streak length and log level."""
        count = self._counts[target] = self._counts.get(target, 0) + 1
        return count, logging.ERROR if count >= _ERROR_THRESHOLD else logging.WARNING

    def clear(self, target: str) -> None:
        """End a target's streak after a successful poll, even an empty one."""
        self._counts.pop(target, None)
