# Solution


- About **1 alarm arrives every second**, and each takes about **3 seconds** of work
  (1 s processing + 2 s VoIP call). One loop doing everything could finish only 1 alarm
  every 3 s (0.33/s) while 1/s arrive, so the backlog would grow by about 2 alarms every
  3 seconds, forever, and heartbeats would wait behind it.
- So the work is split in two:
  1. **Receiving** an event is instant: record the time, decode, store, and if it's an
     alarm, put it on a queue.
  2. **Alarm work** happens in separate worker tasks on one `asyncio` event loop, and
     the three channels (email, SMS, VoIP) are sent at the same time.
- Result: heartbeats never wait, every alarm is handled about 3 s after it arrives, and
  a slow provider only slows down its own channel.

## 1. Approach

```
Producer ──▶ Consumer.receive()                         instant, never waits
               1. record arrival time   (first line, before anything else)
               2. decode + validate     (bad input: log it, count it, skip it)
               3. save to the store
               4. alarm? put it on the alarm queue, return
                         │
                         ▼
             8 alarm worker tasks                        1 s each
               await process_alarm(), then start a notify task and move on
                         │
             notify task: asyncio.gather(...)            all start together
          ┌──────────────┼──────────────┐
        Email           SMS          VoIP call (2 s)     each with a 10 s timeout

get_alarms() / get_heartbeats() ──▶ read the store (under a lock, return copies)
```

**Why each piece is built this way:**

- **Receiving never waits.** It only records and queues, so a burst of alarms can't
  delay heartbeats, and the arrival time is always accurate.
- **Workers only do processing (1 s).** They hand alarms to the channels and move on.
  8 workers can process about 8 alarms per second, far above the 1 per second arriving.
- **Channels are sent together with `asyncio.gather`.** All three start at the same
  moment, so an alarm takes 1 s + the slowest channel (2 s) = **3 s**, not 1 + 2 + the
  others. Each channel has its own error handling and a timeout (`asyncio.wait_for`,
  10 s), so a slow or broken channel never affects the others.
- **The store** keeps, for each event type and each tag, a sorted list of arrival times,
  plus a set of every tag ever seen. Queries return copies. On one event loop, a query
  and a write can never run at the same moment anyway; a small lock also keeps the store
  safe if queries come from another thread.
- **Queries** use binary search (`bisect`) to find "everything up to and including this
  time" quickly. An unknown tag raises `UnknownTagError`; a known tag with no events of
  that type returns an empty list.
- **Times** are stored in UTC with a time zone. Queries accept times with or without a
  time zone (without one, it's read as local time), so they never crash on a mix.
- **Decoding the tag:** bytes 1–2, read big-endian. For `0201F4`: `02` = alarm,
  `01 F4` = 1 × 256 + 244 = **tag 500**.
- **asyncio, not threads:** almost all the work is waiting (for processing, for the
  phone call). One event loop can wait on thousands of things at once at almost no cost,
  `gather` sends the channels together, and `wait_for` adds timeouts. Standard library
  only.

## 2. An alarm's journey

Timings are from a real run of `python3 -m eagl`:

| Time | What happens |
|---|---|
| 0 s | `receive` records the time, decodes, saves the alarm and queues it, in microseconds. `get_alarms()` can already see it. |
| 0.001 s | A free worker picks it up (log: `queued 0.001s`). |
| 0 → 1 s | `process_alarm` runs. If it fails, the error is logged and people are still notified. |
| 1 s | The worker hands the alarm to email, SMS and VoIP, which all start in the same millisecond. The worker is now free. |
| 3 s | The VoIP call ends. Log: `handled in 3.002s: email=ok, sms=ok, voip=ok`. If every channel failed, an error is logged for escalation. |

**What if VoIP took 30 seconds instead of 2?** Workers, email and SMS carry on as
normal: waiting on a call costs the event loop nothing. After 10 s the call times out
and is recorded as failed (`voip=FAILED`), so nothing waits forever. Receiving and
arrival times are never affected, because the time is recorded before anything is queued.

## 3. Notification failures (partly built)

**Already in the code:** each channel runs separately, so if SMS is down, email and VoIP
still go out. Every channel call has a 10 s timeout. Each channel's result is recorded,
and an alarm where every channel failed is flagged.

**What I'd add for production:**

| Problem | Solution |
|---|---|
| A provider is slow or hangs | Done: a timeout on every call. Next: retry it (below) |
| A provider fails briefly | Retry with increasing waits (1 s, 2 s, 4 s ...). Don't retry errors that can't succeed, like a bad phone number |
| A provider is down for a while | Stop calling it for a short time (circuit breaker) and switch to a backup provider |
| A retry could send a message twice | Give each message a unique key (alarm + channel + person) and skip it if already sent |
| Retries run out | Move the message to a "dead-letter" queue, alert the team, and resend once fixed |
| Every channel failed | Escalate: page the next on-call person |
| The process crashes mid-send | Keep each (alarm, channel) as a saved job, not just in memory, so it is resent after restart |

## 4. The real system

**Key idea:** heartbeats are many and low-value; alarms are few and must never be lost.
So they travel separate paths after arriving.

```
Sensors ─▶ Gateways ─MQTT (QoS 1)─▶ MQTT broker
                                        │  topic: tenant/site/gateway/events
                                        │  shared subscription: copies split the messages
                                        ▼
                         Ingest service (many copies)
                           record time, decode, validate, add tenant_id
                                        │
                                  Kafka (durable log)
                   ┌────────────────────┴────────────────────┐
             heartbeats topic                           alarms topic
                   │                                         │
     Writers ─▶ TimescaleDB (time-series DB)       Alarm service ─▶ Postgres
     + "sensor offline" check                       └▶ email / SMS / VoIP workers (§3)
```

- **Nothing is lost (at-least-once delivery):** gateways use MQTT QoS 1 (resend until
  acknowledged). The ingest service acknowledges only after Kafka has saved the event.
  An alarm is marked as handled only after it is saved and its notifications are queued.
  If anything crashes before that, the alarm is delivered again. Each event has a unique
  ID, so duplicates are ignored.
- **Spreading the load:** with MQTT shared subscriptions, the broker splits messages
  across all ingest copies, so adding copies adds capacity. (A bridge from the broker into
  Kafka or RabbitMQ does the same job.)
- **Many customers (multitenancy):** each gateway logs in with its own certificate and can
  only publish to its customer's topic. The customer ID (`tenant_id`) is on every message
  and every database row, so one customer can never see another's data.
- **Scaling:** every service runs as several copies on Kubernetes (e.g. AWS EKS) and adds
  copies when its queue grows. Kafka and the databases are managed services spread over
  several data centres.
- **Timestamps:** store both the sensor's own time (if it sends one) and the time we
  received it. The sensor's time survives outages; ours is the trusted clock.

| If this fails ... | ... this happens |
|---|---|
| An ingest copy crashes | Its message was never acknowledged, so MQTT resends it to another copy |
| The alarm service crashes mid-send | The alarm wasn't marked done, so it is processed again; unique keys stop duplicate messages |
| The time-series database is slow | Heartbeats wait safely in Kafka; alarms use a separate path and are unaffected |
| A notification provider is down | Retries, backup provider, dead-letter queue, escalation (§3) |
| A gateway goes offline | It buffers events locally; the missing heartbeats trigger an "offline" alert |

**What to monitor:** how far behind each consumer is, time from alarm to first successful
notification, success rate per channel, rejected messages, dead-letter queue size.

## 5. Limitations (what I'd do with more time)

- **Memory only:** a crash loses stored events and any alarms not yet sent. Next step:
  save alarms to a database before handling them.
- **No retries yet:** a channel that fails or times out is recorded as failed, but not
  tried again.
- **Blocking libraries:** the placeholders are async. A real provider library that
  blocks (no async version) must be wrapped in `asyncio.to_thread(...)`, or it would
  freeze the whole event loop.
- **Memory keeps growing:** old events are never deleted, and the queue has no size limit.
- **No priorities:** alarms are handled first in, first out.
- **One lock for the store:** fine at this scale; a database would replace it.
- **No paging:** queries return the full list.
- **No real MQTT connection:** `Consumer.receive(raw)` is shaped like an MQTT message
  handler, but the demo uses a local producer.
- **No sensor timestamp:** the payload is ignored, so only arrival time is stored.
