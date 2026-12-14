"""Alarm processing and notification fan-out, on one asyncio event loop.

``AlarmDispatcher`` owns a queue of alarms and a set of worker tasks. Each worker:

    1. awaits ``process_alarm`` (1 s)
    2. starts a notification task for the alarm and moves straight on to the next alarm

The notification task sends every channel at the same time (``asyncio.gather``), each
with its own timeout. A slow or failing channel never holds up a worker or the other
channels: waiting in asyncio costs nothing, and errors are caught per channel.
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass, field
from datetime import datetime
from typing import Awaitable, Callable, Mapping

from eagl.events import Event
from eagl.timeutil import to_utc, utc_now

log = logging.getLogger(__name__)

PROCESS_SECONDS = 1.0
VOIP_SECONDS = 2.0


# --- placeholders -------------------------------------------------------------------

async def process_alarm(alarm: Event) -> None:
    """Simulated alarm processing (enrichment, routing lookup, ...)."""
    log.info("process_alarm start tag=%s", alarm.tag_id)
    await asyncio.sleep(PROCESS_SECONDS)  # stand-in for real work; the loop is free meanwhile
    log.info("process_alarm done  tag=%s", alarm.tag_id)


async def send_email(alarm: Event) -> None:
    log.info("[email] -> on-call list: ALARM from tag %s at %s", alarm.tag_id, alarm.received_at.isoformat())


async def send_sms(alarm: Event) -> None:
    log.info("[sms]   -> on-call phones: ALARM tag %s", alarm.tag_id)


async def place_voip_call(alarm: Event) -> None:
    log.info("[voip]  dialling on-call for tag %s ...", alarm.tag_id)
    await asyncio.sleep(VOIP_SECONDS)  # a call takes a while; others keep going
    log.info("[voip]  call completed for tag %s", alarm.tag_id)


Channel = Callable[[Event], Awaitable[None]]

DEFAULT_CHANNELS: Mapping[str, Channel] = {
    "email": send_email,
    "sms": send_sms,
    "voip": place_voip_call,
}


# --- dispatcher ---------------------------------------------------------------------

@dataclass
class ChannelResult:
    ok: bool
    error: str | None = None


@dataclass
class AlarmResult:
    alarm: Event
    dequeued_at: datetime
    finished_at: datetime | None = None
    channels: dict[str, ChannelResult] = field(default_factory=dict)

    @property
    def all_failed(self) -> bool:
        # Nobody was told about this alarm -> it needs escalating.
        return bool(self.channels) and not any(r.ok for r in self.channels.values())


class AlarmDispatcher:
    """Create inside a running event loop (it starts its worker tasks immediately);
    ``await shutdown()`` when done."""

    def __init__(
        self,
        workers: int = 8,
        process: Callable[[Event], Awaitable[None]] = process_alarm,
        channels: Mapping[str, Channel] = DEFAULT_CHANNELS,
        channel_timeout: float = 10.0,
        on_done: Callable[[AlarmResult], None] | None = None,
    ) -> None:
        if workers < 1:
            raise ValueError("workers must be >= 1")
        self._queue: asyncio.Queue[Event] = asyncio.Queue()  # alarms waiting for a worker
        self._process = process
        self._channels = dict(channels)
        self._timeout = channel_timeout
        self._on_done = on_done
        self._notifying: set[asyncio.Task] = set()  # alarms whose channels are still sending
        self._closed = False
        self.completed = 0
        self.failed = 0
        # N workers = up to N alarms being processed at the same time.
        self._workers = [asyncio.create_task(self._run(i)) for i in range(workers)]

    def submit(self, alarm: Event) -> None:
        """Non-blocking hand-off from the ingest path."""
        if self._closed:
            log.error("dispatcher is shut down; alarm for tag=%s NOT handled", alarm.tag_id)
            return
        self._queue.put_nowait(alarm)  # never waits: the ingest path stays fast

    @property
    def backlog(self) -> int:
        return self._queue.qsize()

    async def join(self) -> None:
        """Wait until every submitted alarm has been fully handled, channels included."""
        await self._queue.join()  # every queued alarm picked up and processed
        while self._notifying:
            await asyncio.gather(*self._notifying, return_exceptions=True)

    async def shutdown(self, wait_for_pending: bool = True) -> None:
        """Stop accepting alarms and stop the workers. Safe to call more than once.

        With ``wait_for_pending=False``, queued alarms that have not started are dropped
        (and logged); alarms already being processed still finish.
        """
        if self._closed:
            return
        self._closed = True
        if not wait_for_pending:
            dropped = 0
            while not self._queue.empty():
                self._queue.get_nowait()
                self._queue.task_done()
                dropped += 1
            if dropped:
                log.warning("shutdown: dropped %d queued alarm(s) without handling", dropped)
        await self.join()
        for w in self._workers:
            w.cancel()  # workers loop forever, so stop them explicitly
        await asyncio.gather(*self._workers, return_exceptions=True)

    # -- internals --

    async def _run(self, worker_id: int) -> None:
        while True:
            alarm = await self._queue.get()  # sleeps until an alarm arrives
            try:
                await self._handle(worker_id, alarm)
            except Exception:  # a bug in one alarm must not kill the worker
                log.exception("unexpected error handling alarm %r", alarm)
            finally:
                self._queue.task_done()

    async def _handle(self, worker_id: int, alarm: Event) -> None:
        result = AlarmResult(alarm=alarm, dequeued_at=utc_now())
        log.info("worker-%d picked up alarm tag=%s (queued %.3fs)", worker_id, alarm.tag_id,
                 (result.dequeued_at - to_utc(alarm.received_at)).total_seconds())
        try:
            await self._process(alarm)
        except Exception:
            # Still notify: people must hear about the alarm even if processing fails.
            log.exception("process_alarm failed for tag=%s; notifying anyway", alarm.tag_id)

        # Hand off and return: this worker is free for the next alarm straight away.
        task = asyncio.create_task(self._notify(result))
        self._notifying.add(task)
        task.add_done_callback(self._notifying.discard)

    async def _notify(self, result: AlarmResult) -> None:
        names = list(self._channels)
        # All channels at once: total time = slowest channel, not the sum of all.
        outcomes = await asyncio.gather(*(self._send(n, result.alarm) for n in names))
        result.channels = dict(zip(names, outcomes))
        self._finish(result)

    async def _send(self, name: str, alarm: Event) -> ChannelResult:
        try:
            # A hung provider gives up after the timeout instead of waiting forever.
            await asyncio.wait_for(self._channels[name](alarm), self._timeout)
            return ChannelResult(ok=True)
        except asyncio.TimeoutError:
            log.warning("channel %s timed out after %.1fs for tag=%s", name, self._timeout, alarm.tag_id)
            return ChannelResult(ok=False, error=f"timed out after {self._timeout}s")
        except Exception as exc:  # one channel failing never affects the others
            log.warning("channel %s failed for tag=%s: %s", name, alarm.tag_id, exc)
            return ChannelResult(ok=False, error=repr(exc))

    def _finish(self, result: AlarmResult) -> None:
        result.finished_at = utc_now()
        self.completed += 1
        self.failed += result.all_failed
        if result.all_failed:
            log.error("ALL channels failed for alarm tag=%s - needs escalation", result.alarm.tag_id)
        log.info(
            "alarm tag=%s handled in %.3fs: %s",
            result.alarm.tag_id,
            (result.finished_at - result.dequeued_at).total_seconds(),
            ", ".join(f"{n}={'ok' if r.ok else 'FAILED'}" for n, r in result.channels.items()),
        )
        if self._on_done:
            try:
                self._on_done(result)
            except Exception:
                log.exception("on_done callback failed for tag=%s", result.alarm.tag_id)
