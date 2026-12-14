# EAGL sensor event stream processor

Consumes a stream of sensor events (heartbeats and alarms), stores them in memory,
handles alarms (processing + email / SMS / VoIP) without blocking ingestion, and answers
queries. Design and production notes are in [SOLUTION.md](SOLUTION.md).

**Requirements:** Python 3.10+. Standard library only (built on `asyncio`), nothing to install.

## Run

```bash
python3 -m eagl                       # 20 s demo: 10 events/s, ~1 in 10 alarms
python3 -m eagl --inject-bad 0.03     # also mix in ~3% malformed messages
python3 -m eagl --help                # all options (duration, rate, workers, seed, ...)
```

The producer replays the 10 sample events from the brief, then sends random events.
For one alarm the log shows:

```
17:02:54.557 INFO  worker-0 picked up alarm tag=500 (queued 0.001s)
17:02:55.558 INFO  [email] -> on-call list: ALARM from tag 500 ...   <- all three
17:02:55.558 INFO  [sms]   -> on-call phones: ALARM tag 500          <- start in the
17:02:55.558 INFO  [voip]  dialling on-call for tag 500 ...          <- same ms
17:02:57.559 INFO  alarm tag=500 handled in 3.002s: email=ok, sms=ok, voip=ok
```

A `REPORT` line every 5 s shows event totals, the alarm backlog and rejected-message
counts.

## Test

```bash
python3 -m unittest discover -s tests -t . -v      # 46 tests, ~1.5 s
```

- `test_events.py`: the 10 brief samples, big-endian `tag_id`, every kind of bad input
- `test_store.py`: query rules, time zones, reads during concurrent writes
- `test_pipeline.py`: ingest never waits, channels run in parallel, slow, failing and
  timed-out channels, shutdown, producer rate and ratio

## Query API

```python
from eagl import get_alarms, get_heartbeats, UnknownTagError

get_heartbeats()             # all heartbeats up to now, oldest first
get_alarms(tag_id=500)       # [Event(event_type=ALARM, tag_id=500, received_at=...), ...]
get_alarms(tag_id=1203)      # [] - tag seen, but no alarms
get_alarms(tag_id=9999)      # raises UnknownTagError - tag never seen
```

`timestamp` can be naive (read as local time) or timezone-aware. Results use UTC.

## Files

| File | Purpose |
|---|---|
| `eagl/events.py` | Decode and validate an event |
| `eagl/consumer.py` | Ingest: stamp time, decode, store, queue alarms |
| `eagl/store.py` | In-memory store, safe to query while saving |
| `eagl/queries.py` | `get_alarms`, `get_heartbeats` |
| `eagl/notifications.py` | `process_alarm`, channels, alarm workers |
| `eagl/producer.py` | Event generator |
| `eagl/__main__.py` | The demo |
| `plan.md` | Working plan |
| `SOLUTION.md` | Design write-up |
