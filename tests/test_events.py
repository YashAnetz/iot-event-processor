import unittest

from eagl.events import EVENT_SIZE_HEX, EventType, InvalidEventError, decode, encode
from eagl.samples import SAMPLE_EVENTS


class DecodeSamplesTest(unittest.TestCase):
    def test_all_brief_samples_decode_to_labelled_type_and_tag(self):
        self.assertEqual(len(SAMPLE_EVENTS), 10)
        for raw, expected_type, expected_tag in SAMPLE_EVENTS:
            with self.subTest(tag=expected_tag, type=expected_type):
                self.assertEqual(len(raw), EVENT_SIZE_HEX)
                self.assertEqual(decode(raw), (expected_type, expected_tag))

    def test_tag_is_big_endian(self):
        raw = "0201F4" + "00" * 177
        self.assertEqual(decode(raw), (EventType.ALARM, 500))  # not 0xF401 = 62465

    def test_lowercase_bytes_and_whitespace_accepted(self):
        raw = ("01002a" + "ab" * 177).encode()
        self.assertEqual(decode(raw + b"\n"), (EventType.HEARTBEAT, 42))

    def test_encode_roundtrip(self):
        for t in EventType:
            for tag in (0, 7, 500, 65535):
                self.assertEqual(decode(encode(t, tag)), (t, tag))


class DecodeRejectsBadInputTest(unittest.TestCase):
    def assertRejected(self, raw, reason):
        with self.assertRaises(InvalidEventError) as ctx:
            decode(raw)
        self.assertEqual(ctx.exception.reason, reason)

    def test_too_short(self):
        self.assertRejected("0201F4", "bad_length")

    def test_too_long(self):
        self.assertRejected("01002A" + "00" * 178, "bad_length")

    def test_empty(self):
        self.assertRejected("", "bad_length")

    def test_non_hex(self):
        self.assertRejected("01002A" + "ZZ" * 177, "not_hex")

    def test_odd_char_inside(self):
        self.assertRejected("01002A" + "0" * 353 + "G", "not_hex")

    def test_spaces_between_bytes(self):
        # 360 chars but only 179 bytes: bytes.fromhex alone would accept this.
        self.assertRejected("0201F4" + "0" * 100 + " " + "0" * 250 + " 00", "not_hex")

    def test_unknown_type_byte(self):
        self.assertRejected("07002A" + "00" * 177, "unknown_type")
        self.assertRejected("00002A" + "00" * 177, "unknown_type")

    def test_non_ascii_bytes(self):
        self.assertRejected(b"\xff" * 360, "not_ascii")

    def test_wrong_python_type(self):
        self.assertRejected(None, "bad_type")
        self.assertRejected(12345, "bad_type")


if __name__ == "__main__":
    unittest.main()
