import threading
import unittest
from datetime import datetime, timedelta, timezone

from eagl.events import Event, EventType
from eagl.queries import get_alarms, get_heartbeats
from eagl.store import EventStore, UnknownTagError

T0 = datetime(2026, 12, 14, 12, 0, 0, tzinfo=timezone.utc)
HB, AL = EventType.HEARTBEAT, EventType.ALARM


def at(seconds: float) -> datetime:
    return T0 + timedelta(seconds=seconds)


class QueryRulesTest(unittest.TestCase):
    def setUp(self):
        self.store = EventStore()
        for t, tag, s in [(HB, 42, 0), (HB, 500, 1), (AL, 500, 2), (HB, 42, 3), (AL, 42, 4), (HB, 7, 5)]:
            self.store.add(Event(t, tag, at(s)))

    def hb(self, ts=None, tag=None):
        return get_heartbeats(ts, tag, store=self.store)

    def al(self, ts=None, tag=None):
        return get_alarms(ts, tag, store=self.store)

    def test_timestamp_is_inclusive(self):
        self.assertEqual([e.received_at for e in self.al(at(2))], [at(2)])
        self.assertEqual(self.al(at(2) - timedelta(microseconds=1)), [])

    def test_default_timestamp_is_now(self):
        self.assertEqual(len(self.hb()), 4)
        future = Event(HB, 42, datetime.now(timezone.utc) + timedelta(hours=1))
        self.store.add(future)
        self.assertNotIn(future, self.hb())
        self.assertIn(future, self.hb(future.received_at))

    def test_all_tags_merged_in_time_order(self):
        events = self.hb()
        self.assertEqual([(e.tag_id, e.received_at) for e in events],
                         [(42, at(0)), (500, at(1)), (42, at(3)), (7, at(5))])
        self.assertTrue(all(e.event_type is HB for e in events))

    def test_filter_by_tag(self):
        self.assertEqual([e.received_at for e in self.hb(tag=42)], [at(0), at(3)])
        self.assertEqual([e.tag_id for e in self.al(tag=500)], [500])

    def test_unknown_tag_raises(self):
        with self.assertRaises(UnknownTagError):
            self.al(tag=9999)
        with self.assertRaises(UnknownTagError):
            self.hb(tag=9999)
        self.assertTrue(issubclass(UnknownTagError, LookupError))

    def test_known_tag_without_events_of_type_returns_empty(self):
        self.assertEqual(self.al(tag=7), [])  # tag 7 has only heartbeats

    def test_known_tag_with_no_events_before_cutoff_returns_empty(self):
        self.assertEqual(self.hb(at(-10), tag=42), [])

    def test_empty_store(self):
        store = EventStore()
        self.assertEqual(get_alarms(store=store), [])
        with self.assertRaises(UnknownTagError):
            get_alarms(tag_id=1, store=store)

    def test_naive_and_aware_timestamps_both_work(self):
        local_tz = datetime.now().astimezone().tzinfo
        naive_local = at(2).astimezone(local_tz).replace(tzinfo=None)
        self.assertEqual(len(self.al(naive_local)), 1)
        other_tz = at(2).astimezone(timezone(timedelta(hours=5, minutes=30)))
        self.assertEqual(len(self.al(other_tz)), 1)
        self.hb(datetime.now())  # must not raise TypeError

    def test_naive_event_time_is_normalised(self):
        store = EventStore()
        store.add(Event(HB, 1, datetime.now()))
        self.assertEqual(len(get_heartbeats(tag_id=1, store=store)), 1)
        self.assertIsNotNone(get_heartbeats(store=store)[0].received_at.tzinfo)

    def test_out_of_order_insert_stays_sorted(self):
        self.store.add(Event(HB, 42, at(1.5)))
        self.assertEqual([e.received_at for e in self.hb(tag=42)], [at(0), at(1.5), at(3)])

    def test_results_are_copies(self):
        result = self.hb(tag=42)
        result.clear()
        self.assertEqual(len(self.hb(tag=42)), 2)


class ConcurrentAccessTest(unittest.TestCase):
    def test_queries_during_ingestion_are_consistent(self):
        store = EventStore()
        n_writes = 20_000
        errors = []
        stop = threading.Event()

        def writer():
            for i in range(n_writes):
                store.add(Event(HB if i % 10 else AL, i % 5, at(i * 0.001)))
            stop.set()

        def reader():
            last = 0
            try:
                while not stop.is_set():
                    hb = get_heartbeats(at(10**6), store=store)
                    times = [e.received_at for e in hb]
                    assert times == sorted(times), "unsorted result"
                    assert len(hb) >= last, "result shrank"
                    last = len(hb)
                    if store.seen_tags():
                        get_alarms(at(10**6), tag_id=0, store=store)
            except Exception as exc:  # pragma: no cover - reported below
                errors.append(exc)

        readers = [threading.Thread(target=reader) for _ in range(3)]
        w = threading.Thread(target=writer)
        for t in readers:
            t.start()
        w.start()
        w.join()
        for t in readers:
            t.join()

        self.assertEqual(errors, [])
        self.assertEqual(len(get_heartbeats(at(10**6), store=store)), n_writes * 9 // 10)
        self.assertEqual(len(get_alarms(at(10**6), store=store)), n_writes // 10)


if __name__ == "__main__":
    unittest.main()
