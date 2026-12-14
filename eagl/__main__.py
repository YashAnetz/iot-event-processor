"""Demo run: producer -> consumer -> store + alarm dispatcher, with periodic queries.

    python3 -m eagl                       # 20 s run, 10 events/s, 1 in 10 alarms
    python3 -m eagl --duration 60 --inject-bad 0.02
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import random

from eagl.consumer import Consumer
from eagl.notifications import AlarmDispatcher
from eagl.producer import DEFAULT_TAGS, generate_events, run_producer
from eagl.queries import default_store, get_alarms, get_heartbeats
from eagl.store import UnknownTagError

log = logging.getLogger("eagl.demo")


def _positive(kind):
    def parse(text):
        value = kind(text)
        if value <= 0:
            raise argparse.ArgumentTypeError(f"must be > 0, got {text}")
        return value
    return parse


def _ratio(text):
    value = float(text)
    if not 0.0 <= value <= 1.0:
        raise argparse.ArgumentTypeError(f"must be between 0 and 1, got {text}")
    return value


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(prog="python3 -m eagl", description=__doc__,
                                formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--duration", type=_positive(float), default=20.0, help="seconds to produce events (default 20)")
    p.add_argument("--rate", type=_positive(float), default=10.0, help="events per second (default 10)")
    p.add_argument("--alarm-ratio", type=_ratio, default=0.1, help="fraction of alarms (default 0.1)")
    p.add_argument("--workers", type=_positive(int), default=8, help="alarm worker tasks (default 8)")
    p.add_argument("--inject-bad", type=_ratio, default=0.0, metavar="RATIO",
                   help="fraction of malformed messages to mix in (default 0)")
    p.add_argument("--seed", type=int, default=None, help="random seed for a reproducible stream")
    p.add_argument("--report-every", type=_positive(float), default=5.0, help="seconds between query reports")
    p.add_argument("-v", "--verbose", action="store_true", help="also log every heartbeat")
    args = p.parse_args(argv)

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s.%(msecs)03d %(levelname)-7s %(message)s",
        datefmt="%H:%M:%S",
    )
    try:
        asyncio.run(run(args))
    except KeyboardInterrupt:
        log.info("interrupted")


async def run(args: argparse.Namespace) -> None:
    dispatcher = AlarmDispatcher(workers=args.workers)
    consumer = Consumer(default_store, dispatcher)
    stop = asyncio.Event()
    events = generate_events(DEFAULT_TAGS, args.alarm_ratio, random.Random(args.seed),
                             bad_ratio=args.inject_bad)
    # Producer runs in the background, feeding the consumer like an MQTT client would.
    producer = asyncio.create_task(run_producer(consumer.receive, events, args.rate, stop))

    loop = asyncio.get_running_loop()
    started = loop.time()
    while (elapsed := loop.time() - started) < args.duration:
        await asyncio.sleep(min(args.report_every, args.duration - elapsed))
        report(consumer, dispatcher)
    stop.set()
    await producer

    log.info("producer stopped; waiting for in-flight alarms (%d still queued) ...", dispatcher.backlog)
    await dispatcher.shutdown(wait_for_pending=True)  # don't exit with alarms half-handled
    report(consumer, dispatcher)

    # Show the query rules on live data.
    log.info("get_alarms(tag_id=500) -> %d alarm(s)", len(get_alarms(tag_id=500)))
    try:
        get_heartbeats(tag_id=9999)
    except UnknownTagError as exc:
        log.info("get_heartbeats(tag_id=9999) -> UnknownTagError: %s", exc)


def report(consumer: Consumer, dispatcher: AlarmDispatcher) -> None:
    log.info(
        "REPORT heartbeats=%d alarms=%d alarms_queued=%d alarms_done=%d stats=%s",
        len(get_heartbeats()), len(get_alarms()), dispatcher.backlog, dispatcher.completed,
        consumer.stats(),
    )


if __name__ == "__main__":
    main()
