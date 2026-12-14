"""In-memory event store, safe to query while events are being added.

Layout::

    _times[event_type][tag_id] -> list[datetime]   (sorted ascending, aware UTC)
    _seen_tags                 -> set[int]          (every tag with any stored event)

Writes append (arrivals are almost always in order; ``insort`` handles the rare case
where they are not). Reads binary-search the cutoff per tag, so a query costs
O(tags · log n + k) for k results instead of scanning every event.

All access to the shared structures happens under one lock, and queries copy the
slices they need before releasing it, so callers never see a list being modified.
The demo runs on a single asyncio event loop, where that is already guaranteed; the
lock keeps the store safe if the query functions are also called from another thread
(a web server, a test harness).
"""

from __future__ import annotations

import heapq
import threading
from bisect import bisect_right, insort
from datetime import datetime

from eagl.events import Event, EventType
from eagl.timeutil import to_utc, utc_now


class UnknownTagError(LookupError):
    """The requested tag_id has never appeared in any stored event."""

    def __init__(self, tag_id: int) -> None:
        super().__init__(f"tag_id {tag_id} has never been seen")
        self.tag_id = tag_id


class EventStore:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._times: dict[EventType, dict[int, list[datetime]]] = {t: {} for t in EventType}
        self._seen_tags: set[int] = set()

    def add(self, event: Event) -> None:
        received_at = to_utc(event.received_at)  # one timezone everywhere, so comparisons are safe
        with self._lock:
            times = self._times[event.event_type].setdefault(event.tag_id, [])
            if not times or times[-1] <= received_at:
                times.append(received_at)  # normal case: newest goes on the end
            else:
                insort(times, received_at)  # rare late arrival: slot it in order
            self._seen_tags.add(event.tag_id)

    def query(
        self,
        event_type: EventType,
        timestamp: datetime | None = None,
        tag_id: int | None = None,
    ) -> list[Event]:
        """Events of ``event_type`` with ``received_at <= timestamp``, oldest first.

        ``timestamp`` defaults to now. With ``tag_id``, only that tag's events are
        returned; an unseen tag raises ``UnknownTagError``, a seen tag with no events of
        this type returns ``[]``.
        """
        cutoff = utc_now() if timestamp is None else to_utc(timestamp)  # no timestamp = "up to now"

        with self._lock:
            by_tag = self._times[event_type]
            if tag_id is not None:
                # Never seen -> error; seen but no events of this type -> empty list.
                if tag_id not in self._seen_tags:
                    raise UnknownTagError(tag_id)
                times = by_tag.get(tag_id, [])
                # bisect_right finds where the cutoff falls; "right" keeps events exactly at it.
                slices = [(tag_id, times[: bisect_right(times, cutoff)])]
            else:
                slices = [(tag, times[: bisect_right(times, cutoff)]) for tag, times in by_tag.items()]

        # Slices are private copies now; build results outside the lock.
        per_tag = (
            [Event(event_type, tag, t) for t in times] for tag, times in slices if times
        )
        # Each tag's list is already sorted, so merging them is cheaper than a full sort.
        return list(heapq.merge(*per_tag, key=lambda e: e.received_at))

    def seen_tags(self) -> set[int]:
        with self._lock:
            return set(self._seen_tags)
