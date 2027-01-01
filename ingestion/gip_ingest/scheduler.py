"""When each live source is due. Pure logic, so it is unit-tested without threads or a clock."""
from __future__ import annotations


class Scheduler:
    """Tracks the next due time per source.

    A source is only started when it is due AND not still running: a slow poll (GDACS can take
    minutes) must neither block the other sources nor pile up behind itself.
    """

    def __init__(self, intervals: dict[str, int], retry_s: float = 60.0) -> None:
        self.intervals = dict(intervals)
        self.retry_s = retry_s
        self._next = {name: 0.0 for name in intervals}

    def due(self, now: float, running: set[str]) -> list[str]:
        return [name for name, at in self._next.items() if now >= at and name not in running]

    def started(self, name: str, now: float) -> None:
        """Schedule the next run from the START of this one, so a slow poll does not drift the cadence."""
        self._next[name] = now + self.intervals[name]

    def request(self, name: str) -> None:
        """Due as soon as possible: at once, or right after the poll that is running now."""
        self._next[name] = 0.0

    def failed(self, name: str, now: float) -> None:
        """Retry sooner than the normal interval, but never later than it."""
        self._next[name] = now + min(self.intervals[name], self.retry_s)
