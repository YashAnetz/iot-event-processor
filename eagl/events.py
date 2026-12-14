"""Event wire format: decoding and validation.

Layout of one event (180 bytes, sent as 360 hex characters):

    byte 0      event type   0x01 heartbeat, 0x02 alarm
    bytes 1-2   tag_id       unsigned 16-bit, big-endian
    bytes 3-179 payload      ignored
"""

from __future__ import annotations

import enum
import string
from dataclasses import dataclass
from datetime import datetime

EVENT_SIZE_BYTES = 180
EVENT_SIZE_HEX = EVENT_SIZE_BYTES * 2
_HEX_DIGITS = frozenset(string.hexdigits)


class EventType(enum.IntEnum):
    HEARTBEAT = 0x01
    ALARM = 0x02


class InvalidEventError(ValueError):
    """Raised when a raw event cannot be decoded.

    ``reason`` is a short, stable machine-readable label used for counting rejects.
    """

    def __init__(self, reason: str, detail: str) -> None:
        super().__init__(f"{reason}: {detail}")
        self.reason = reason


@dataclass(frozen=True, slots=True)
class Event:
    event_type: EventType
    tag_id: int
    received_at: datetime


def decode(raw: str | bytes) -> tuple[EventType, int]:
    """Decode a raw hex event into ``(event_type, tag_id)``.

    Accepts ``str`` or ASCII ``bytes`` (what an MQTT client hands you). Surrounding
    whitespace is tolerated; anything else malformed raises ``InvalidEventError``.
    """
    if isinstance(raw, bytes):
        try:
            raw = raw.decode("ascii")
        except UnicodeDecodeError as exc:
            raise InvalidEventError("not_ascii", str(exc)) from None
    if not isinstance(raw, str):
        raise InvalidEventError("bad_type", f"expected str or bytes, got {type(raw).__name__}")

    text = raw.strip()  # tolerate a trailing newline from the transport
    if len(text) != EVENT_SIZE_HEX:
        raise InvalidEventError(
            "bad_length", f"expected {EVENT_SIZE_HEX} hex chars, got {len(text)}"
        )
    # Checked explicitly: bytes.fromhex would silently skip spaces between byte pairs.
    if not _HEX_DIGITS.issuperset(text):
        raise InvalidEventError("not_hex", "contains non-hexadecimal characters")
    data = bytes.fromhex(text)  # 360 hex chars -> 180 bytes

    type_byte = data[0]  # first byte says heartbeat or alarm
    try:
        event_type = EventType(type_byte)
    except ValueError:
        raise InvalidEventError("unknown_type", f"type byte 0x{type_byte:02X}") from None

    # Next two bytes are the tag, big-endian: 01 F4 -> 1*256 + 244 = 500
    tag_id = int.from_bytes(data[1:3], "big")
    return event_type, tag_id


def encode(event_type: EventType | int, tag_id: int, payload: bytes | None = None) -> str:
    """Build a raw hex event. Used by the producer and tests."""
    payload_size = EVENT_SIZE_BYTES - 3
    payload = payload if payload is not None else bytes(payload_size)
    if len(payload) != payload_size:
        raise ValueError(f"payload must be {payload_size} bytes")
    return (bytes([int(event_type)]) + tag_id.to_bytes(2, "big") + payload).hex().upper()
