"""Consumer + dispatcher + producer behaviour, on an asyncio event loop.

Channels and processing are no-ops unless a test needs them to wait, so the suite is
fast; concurrency is proven with events and gates rather than wall-clock thresholds.
"""

import asyncio
import random
import unittest
from datetime import datetime, timedelta, timezone

from eagl.consumer import Consumer
from eagl.events import Event, EventType, decode, encode
from eagl.notifications import AlarmDispatcher
from eagl.producer import BAD_EVENTS, generate_events, run_producer
from eagl.queries import get_alarms, get_heartbeats
from eagl.samples import SAMPLE_EVENTS
from eagl.store import EventStore


async def noop(alarm):
    return None


NOOP = {"email": noop, "sms": noop, "voip": noop}


def make_pipeline(workers=4, channels=NOOP, process=noop, **kwargs):
    """Must be called inside a running event loop (i.e. from an async test)."""
    results = []
    dispatcher = AlarmDispatcher(workers=workers, process=process, channels=channels,
                                 on_done=results.append, **kwargs)
    store = EventStore()
    return store, Consumer(store, dispatcher), dispatcher, results


def alarm(tag=1):
    return encode(EventType.ALARM, tag)


async def wait_until(condition, timeout=5.0):
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while not condition():
        if loop.time() > deadline:
            raise AssertionError("condition not met in time")
        await asyncio.sleep(0.005)


class ConsumerTest(unittest.IsolatedAsyncioTestCase):
    async def test_samples_end_to_end(self):
        store, consumer, dispatcher, results = make_pipeline()
        for raw, _, _ in SAMPLE_EVENTS:
            consumer.receive(raw)
        await dispatcher.shutdown()

        self.assertEqual(len(get_heartbeats(store=store)), 8)
        self.assertEqual([e.tag_id for e in get_alarms(store=store)], [500, 42])
        self.assertEqual(get_alarms(tag_id=1203, store=store), [])
        self.assertEqual(sorted(r.alarm.tag_id for r in results), [42, 500])

    async def test_bad_input_is_skipped_and_counted(self):
        store, consumer, dispatcher, _ = make_pipeline()
        consumer.receive(SAMPLE_EVENTS[0][0])
        for bad in [*BAD_EVENTS, "", b"\xff\xfe", None]:
            self.assertIsNone(consumer.receive(bad))
        consumer.receive(SAMPLE_EVENTS[3][0])  # still works afterwards
        await dispatcher.shutdown()

        stats = consumer.stats()
        self.assertEqual(stats["accepted"], {"heartbeat": 1, "alarm": 1})
        self.assertEqual(stats["rejected"],
                         {"bad_length": 2, "not_hex": 1, "unknown_type": 1, "not_ascii": 1, "bad_type": 1})
        self.assertEqual(store.seen_tags(), {42, 500})

    async def test_arrival_time_is_stamped_on_receive_not_on_processing(self):
        async def slow(a):
            await asyncio.sleep(0.05)

        store, consumer, dispatcher, results = make_pipeline(workers=1, process=slow)
        before = datetime.now(timezone.utc)
        for _ in range(3):
            consumer.receive(alarm())
        after = datetime.now(timezone.utc)
        await dispatcher.shutdown()

        for e in get_alarms(store=store):
            self.assertTrue(before <= e.received_at <= after)
        # With one worker the third alarm waited behind the first two, but its stored
        # arrival time does not include that wait.
        last = max(results, key=lambda r: r.dequeued_at)
        self.assertGreater(last.dequeued_at - last.alarm.received_at, timedelta(seconds=0.09))

    async def test_ingest_does_not_wait_for_alarm_handling(self):
        gate = asyncio.Event()  # processing waits until the test releases it

        async def blocked(a):
            await gate.wait()

        store, consumer, dispatcher, results = make_pipeline(workers=1, process=blocked)
        for i in range(50):
            consumer.receive(alarm(i) if i % 2 else encode(EventType.HEARTBEAT, i))
        await asyncio.sleep(0.01)  # let the single worker start on the first alarm
        # Every event is stored even though the only worker is stuck on alarm #1.
        self.assertEqual(len(get_heartbeats(store=store)) + len(get_alarms(store=store)), 50)
        self.assertEqual(dispatcher.backlog, 24)
        self.assertEqual(results, [])
        gate.set()
        await dispatcher.shutdown()
        self.assertEqual(len(results), 25)

    async def test_explicit_received_at_is_kept(self):
        store, consumer, dispatcher, _ = make_pipeline()
        ts = datetime(2026, 1, 1, tzinfo=timezone.utc)
        consumer.receive(SAMPLE_EVENTS[0][0], received_at=ts)
        await dispatcher.shutdown()
        self.assertEqual(get_heartbeats(store=store)[0].received_at, ts)


class DispatcherTest(unittest.IsolatedAsyncioTestCase):
    async def test_channels_run_concurrently(self):
        # Each channel waits until all three have started. If they ran one after another
        # the first would never see the others start, time out, and be marked failed.
        started, all_started = [], asyncio.Event()

        def channel(name):
            async def send(a):
                started.append(name)
                if len(started) == 3:
                    all_started.set()
                await all_started.wait()
            return send

        channels = {n: channel(n) for n in ("email", "sms", "voip")}
        _, consumer, dispatcher, results = make_pipeline(channels=channels, channel_timeout=2)
        consumer.receive(alarm())
        await dispatcher.shutdown()
        self.assertTrue(all(r.ok for r in results[0].channels.values()), results[0].channels)

    async def test_slow_channel_does_not_block_workers_or_other_channels(self):
        voip_gate, emailed = asyncio.Event(), []

        async def email(a):
            emailed.append(a.tag_id)

        async def voip(a):
            await voip_gate.wait()

        _, consumer, dispatcher, results = make_pipeline(workers=1, channels={"email": email, "voip": voip})
        for tag in range(3):
            consumer.receive(alarm(tag))
        # One worker, VoIP stuck: all three alarms still get processed and emailed.
        await wait_until(lambda: len(emailed) == 3)
        self.assertEqual(sorted(emailed), [0, 1, 2])
        self.assertEqual(results, [])  # not finished: VoIP still pending
        voip_gate.set()
        await dispatcher.shutdown()
        self.assertEqual(len(results), 3)

    async def test_channel_timeout(self):
        async def hangs(a):
            await asyncio.sleep(10)

        _, consumer, dispatcher, results = make_pipeline(
            channels={"email": noop, "voip": hangs}, channel_timeout=0.05)
        consumer.receive(alarm())
        await dispatcher.shutdown()
        r = results[0]
        self.assertTrue(r.channels["email"].ok)
        self.assertFalse(r.channels["voip"].ok)
        self.assertIn("timed out", r.channels["voip"].error)

    async def test_failing_channel_does_not_block_others(self):
        sent = []

        async def ok(name):
            sent.append(name)

        async def broken(a):
            raise ConnectionError("SMS provider down")

        channels = {"email": lambda a: ok("email"), "sms": broken, "voip": lambda a: ok("voip")}
        _, consumer, dispatcher, results = make_pipeline(channels=channels)
        consumer.receive(alarm(9))
        consumer.receive(alarm(9))
        await dispatcher.shutdown()

        self.assertEqual(len(results), 2)
        for r in results:
            self.assertTrue(r.channels["email"].ok and r.channels["voip"].ok)
            self.assertFalse(r.channels["sms"].ok)
            self.assertIn("SMS provider down", r.channels["sms"].error)
            self.assertFalse(r.all_failed)
        self.assertEqual(sorted(sent), ["email", "email", "voip", "voip"])

    async def test_process_failure_still_notifies(self):
        notified = []

        async def broken(a):
            raise RuntimeError("processing bug")

        async def email(a):
            notified.append(a.tag_id)

        _, consumer, dispatcher, _ = make_pipeline(process=broken, channels={"email": email})
        consumer.receive(alarm(3))
        await dispatcher.shutdown()
        self.assertEqual(notified, [3])

    async def test_alarm_with_naive_time_is_still_handled(self):
        _, _, dispatcher, results = make_pipeline()
        dispatcher.submit(Event(EventType.ALARM, 8, datetime.now()))  # no tzinfo
        await dispatcher.shutdown()
        self.assertEqual([r.alarm.tag_id for r in results], [8])

    async def test_all_channels_failing_is_flagged(self):
        async def boom(a):
            raise RuntimeError("down")

        _, consumer, dispatcher, results = make_pipeline(channels={"email": boom, "sms": boom})
        consumer.receive(alarm())
        await dispatcher.shutdown()
        self.assertTrue(results[0].all_failed)
        self.assertEqual(dispatcher.failed, 1)

    async def test_on_done_error_does_not_kill_worker(self):
        def bad_callback(r):
            raise RuntimeError("callback bug")

        dispatcher = AlarmDispatcher(workers=1, process=noop, channels=NOOP, on_done=bad_callback)
        consumer = Consumer(EventStore(), dispatcher)
        consumer.receive(alarm(1))
        consumer.receive(alarm(2))
        await dispatcher.shutdown()
        self.assertEqual(dispatcher.completed, 2)

    async def test_submit_after_shutdown_is_rejected_and_shutdown_is_idempotent(self):
        _, consumer, dispatcher, results = make_pipeline()
        await dispatcher.shutdown()
        consumer.receive(alarm())  # stored, but the dispatcher refuses it (logged as an error)
        self.assertEqual(dispatcher.backlog, 0)
        await dispatcher.shutdown()  # second call is a no-op
        self.assertEqual(results, [])

    async def test_shutdown_without_wait_drops_queued_alarms(self):
        gate, started = asyncio.Event(), asyncio.Event()

        async def process(a):
            started.set()
            await gate.wait()

        _, consumer, dispatcher, results = make_pipeline(workers=1, process=process)
        for tag in range(5):
            consumer.receive(alarm(tag))
        await started.wait()  # alarm 0 is in progress, 1-4 are queued
        stopping = asyncio.create_task(dispatcher.shutdown(wait_for_pending=False))
        await asyncio.sleep(0)  # shutdown drops the queued alarms, then waits for alarm 0
        self.assertEqual(dispatcher.backlog, 0)
        gate.set()
        await stopping
        self.assertEqual([r.alarm.tag_id for r in results], [0])


class ProducerTest(unittest.IsolatedAsyncioTestCase):
    def test_replays_samples_first(self):
        gen = generate_events(rng=random.Random(1))
        self.assertEqual([next(gen) for _ in range(10)], [raw for raw, _, _ in SAMPLE_EVENTS])

    def test_ratio_and_tags(self):
        tags = (1, 2, 3)
        gen = generate_events(tags, alarm_ratio=0.1, rng=random.Random(7), replay_samples=False)
        decoded = [decode(next(gen)) for _ in range(5000)]
        alarms = sum(t is EventType.ALARM for t, _ in decoded)
        self.assertTrue(400 < alarms < 600, alarms)
        self.assertEqual({tag for _, tag in decoded}, set(tags))

    async def test_rate(self):
        self.assertEqual(await run_producer(lambda raw: None, generate_events(), rate=10_000, max_events=50), 50)

        stop = asyncio.Event()
        asyncio.get_running_loop().call_later(0.5, stop.set)
        sent = await run_producer(lambda raw: None, generate_events(), rate=40, stop=stop)
        self.assertLessEqual(abs(sent - 20), 4)  # 40/s for 0.5 s

    async def test_rate_must_be_positive(self):
        for bad in (0, -1):
            with self.assertRaises(ValueError):
                await run_producer(lambda raw: None, generate_events(), rate=bad)

    async def test_full_pipeline_with_concurrent_queries(self):
        store, consumer, dispatcher, results = make_pipeline(workers=8)
        stop = asyncio.Event()
        queries = 0

        async def query_loop():
            nonlocal queries
            while not stop.is_set():
                get_heartbeats(store=store)
                get_alarms(store=store)
                queries += 1
                await asyncio.sleep(0)

        q = asyncio.create_task(query_loop())
        sent = await run_producer(consumer.receive,
                                  generate_events(alarm_ratio=0.2, rng=random.Random(3), bad_ratio=0.05),
                                  rate=2000, max_events=300)
        stop.set()
        await q
        await dispatcher.shutdown()

        stats = consumer.stats()
        accepted = sum(stats["accepted"].values())
        self.assertEqual(accepted + sum(stats["rejected"].values()), sent)
        self.assertEqual(len(get_heartbeats(store=store)) + len(get_alarms(store=store)), accepted)
        self.assertEqual(len(results), stats["accepted"]["alarm"])
        self.assertGreater(queries, 0)


if __name__ == "__main__":
    unittest.main()
