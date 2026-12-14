"""Consumer: the ingest path.

``Consumer.receive`` is what a transport (the local producer here, an MQTT
``on_message`` callback in production) calls for every message, on the event loop.
It never awaits anything and must stay fast, so it only:

    1. stamps the arrival time (first thing, before any other work)
    2. decodes and validates
    3. stores the event
    4. for alarms, hands off to the ``AlarmDispatcher`` queue and returns

Malformed input is logged, counted and dropped; ``receive`` never raises because of
message content.
"""

from __future__ import annotations

import logging
from collections import Counter
from datetime import datetime

from eagl.events import Event, EventType, InvalidEventError, decode
from eagl.notifications import AlarmDispatcher
from eagl.store import EventStore
from eagl.timeutil import to_utc, utc_now

log = logging.getLogger(__name__)


class Consumer:
    def __init__(self, store: EventStore, dispatcher: AlarmDispatcher | None = None) -> None:
        self.store = store
        self.dispatcher = dispatcher
        self._accepted: Counter[EventType] = Counter()
        self._rejected: Counter[str] = Counter()

    def receive(self, raw: str | bytes, received_at: datetime | None = None) -> Event | None:
        # Stamp first: this is when the event arrived, not when we got round to it.
        received_at = utc_now() if received_at is None else to_utc(received_at)

        try:
            event_type, tag_id = decode(raw)
        except InvalidEventError as exc:
            # Bad input: count it, log it, skip it. One bad message must not stop the stream.
            self._rejected[exc.reason] += 1
            log.warning("rejected event (%s): %.40r", exc, raw)
            return None

        event = Event(event_type, tag_id, received_at)
        self.store.add(event)
        self._accepted[event_type] += 1

        if event_type is EventType.ALARM:
            if self.dispatcher is not None:
                log.info("alarm received tag=%s -> queued", tag_id)
                self.dispatcher.submit(event)  # just a queue put; returns immediately
            else:
                log.info("alarm received tag=%s (stored, no dispatcher)", tag_id)
        else:
            log.debug("heartbeat tag=%s", tag_id)
        return event

    def stats(self) -> dict:
        return {
            "accepted": {t.name.lower(): n for t, n in self._accepted.items()},
            "rejected": dict(self._rejected),
        }
