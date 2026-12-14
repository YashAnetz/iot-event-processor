# Plan

## Problem in one paragraph

A producer emits ~10 hex-encoded events/second (≈9 heartbeats : 1 alarm) across a few
tags. A consumer decodes each event (byte 0 = type, bytes 1–2 = big-endian `tag_id`),
stores `(tag_id, arrival time)`, and for alarms runs a 1 s `process_alarm` step followed
by email / SMS / VoIP notifications (VoIP takes 2 s). Two query functions return stored
alarms / heartbeats up to a timestamp, optionally filtered by tag, with a specific
"unknown tag → error, known tag with no events → empty" rule.

## Key observation that drives the design

Alarms arrive at ~0.9/s, and each costs ~3 s of work if done inline (1 s + 2 s).
A single loop that handles alarms inline can only clear ~0.33 alarms/s, so the backlog
grows forever and heartbeats sit behind alarms. Therefore:

* **Ingestion is fast and never blocks**: stamp arrival time, decode, store, hand
  alarms to a queue. Microseconds per event.
* **Alarm handling is off the ingest path**: 8 asyncio worker tasks take alarms from a
  queue; each awaits `process_alarm`, then starts a notification task and moves on.
* **The notification task sends all channels at once** (`asyncio.gather`), each with a
  timeout: ≈1 s + max(channel) ≈ 3 s per alarm, not 1 + sum. A slow provider only delays
  its own channel. 8 workers × 1 s processing = ~8 alarms/s of capacity against ~0.9/s.

## Components

| Module | Responsibility |
|---|---|
| `eagl/events.py` | Decode + validate a raw hex event → `(type, tag_id)`; raise `InvalidEventError` (bad length, non-hex, unknown type, non-ASCII, wrong type) |
| `eagl/store.py` | In-memory store (locked, safe to query while saving): per type → per tag → sorted list of UTC arrival times; set of seen tags; `bisect` queries; returns copies |
| `eagl/notifications.py` | `process_alarm`, the three channel placeholders, and `AlarmDispatcher` (asyncio queue + worker tasks + concurrent channels with timeouts, each channel isolated) |
| `eagl/consumer.py` | `Consumer.receive(raw)`: stamp time first, decode, store, enqueue alarm; logs + counts rejects, never raises |
| `eagl/producer.py` | Paced generator: replays the 10 sample events, then random events at a configurable rate / alarm ratio / tag set |
| `eagl/queries.py` | `get_alarms` / `get_heartbeats` with the brief's exact signatures, backed by a default store |
| `eagl/__main__.py` | `python3 -m eagl` demo run wiring producer → consumer → dispatcher, with periodic query output |

## Decisions

* **Language / deps**: Python 3.10+, standard library only (`asyncio`, `bisect`,
  `heapq`). No broker needed to run; MQTT is discussed in SOLUTION.md.
* **asyncio, not threads**: the work is almost all waiting (sleeps standing in for
  provider calls). One event loop handles thousands of waits cheaply, `gather` runs the
  channels together, and `wait_for` gives each a timeout.
* **Time**: all stored times are timezone-aware UTC. Query timestamps that are naive are
  interpreted as local time (Python's own convention) and converted to UTC, so naive
  and aware inputs both work.
* **"Up to and including"**: `bisect_right` on the cutoff.
* **Bad input**: logged at WARNING, counted by reason, skipped.
* **Unknown tag**: `UnknownTagError` (subclass of `LookupError`).
