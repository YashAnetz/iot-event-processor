"""Public query API, with the signatures from the brief.

Both functions read from ``default_store`` unless a ``store`` is passed explicitly
(used by tests and by anyone running more than one pipeline in a process).
"""

from __future__ import annotations

from datetime import datetime
from typing import Optional

from eagl.events import Event, EventType
from eagl.store import EventStore

default_store = EventStore()


def get_alarms(
    timestamp: Optional[datetime] = None,
    tag_id: Optional[int] = None,
    *,
    store: Optional[EventStore] = None,
) -> list[Event]:
    return (store or default_store).query(EventType.ALARM, timestamp, tag_id)


def get_heartbeats(
    timestamp: Optional[datetime] = None,
    tag_id: Optional[int] = None,
    *,
    store: Optional[EventStore] = None,
) -> list[Event]:
    return (store or default_store).query(EventType.HEARTBEAT, timestamp, tag_id)
