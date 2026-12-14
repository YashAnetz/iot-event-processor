"""Local event producer standing in for the MQTT feed.

It replays the ten sample events from the brief, then emits random events forever:
``alarm_ratio`` of them alarms (default 0.1 -> ~9 heartbeats per alarm), spread across a
handful of tag IDs, paced at ``rate`` events per second.
"""

from __future__ import annotations

import asyncio
import random
from typing import Callable, Iterator, Sequence

from eagl.events import EVENT_SIZE_BYTES, EventType, encode
from eagl.samples import SAMPLE_EVENTS

DEFAULT_TAGS: tuple[int, ...] = (7, 42, 500, 1203, 3001)

# Deliberately malformed messages, mixed in with --inject-bad to exercise rejection.
BAD_EVENTS: tuple[str, ...] = (
    "0201F4",                                   # too short
    "ZZ" + "0" * 358,                           # non-hex
    "07002A" + "0" * 354,                       # unknown type byte 0x07
)


def generate_events(
    tags: Sequence[int] = DEFAULT_TAGS,
    alarm_ratio: float = 0.1,
    rng: random.Random | None = None,
    replay_samples: bool = True,
    bad_ratio: float = 0.0,
) -> Iterator[str]:
    rng = rng or random.Random()
    if replay_samples:
        for raw, _, _ in SAMPLE_EVENTS:
            yield raw
    payload_size = EVENT_SIZE_BYTES - 3
    while True:  # endless stream; the caller decides when to stop
        if bad_ratio and rng.random() < bad_ratio:
            yield rng.choice(BAD_EVENTS)
            continue
        event_type = EventType.ALARM if rng.random() < alarm_ratio else EventType.HEARTBEAT
        yield encode(event_type, rng.choice(tags), rng.randbytes(payload_size))


async def run_producer(
    sink: Callable[[str], object],
    events: Iterator[str],
    rate: float = 10.0,
    stop: asyncio.Event | None = None,
    max_events: int | None = None,
) -> int:
    """Push events into ``sink`` at ``rate``/s until ``stop`` is set. Returns count sent.

    Pacing uses an absolute schedule (not sleep(1/rate) after each send), so the
    producer does not drift below the target rate.
    """
    if rate <= 0:
        raise ValueError("rate must be > 0")
    stop = stop or asyncio.Event()
    loop = asyncio.get_running_loop()
    interval = 1.0 / rate
    next_at = loop.time()
    sent = 0
    for raw in events:
        if stop.is_set() or (max_events is not None and sent >= max_events):
            break
        delay = next_at - loop.time()
        try:
            # Sleep until the next send is due, waking early if stop is set.
            await asyncio.wait_for(stop.wait(), max(delay, 0))
            break
        except asyncio.TimeoutError:
            pass
        sink(raw)
        sent += 1
        next_at += interval  # schedule from the plan, not from "now", so no drift
    return sent
