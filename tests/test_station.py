import hashlib
import io
import random
import unittest

from basis_window_patch import (ApplySession, Limits, PatchError, apply,
                                encode)
from basis_window_patch.station import (STATION_COMMAND_BYTES,
                                        STATION_WINDOW_COMMANDS, convert,
                                        plan_window, station_limits)
from basis_window_patch.core import Deadline
from oracle import interpret
from station_fixtures import (Cursor, drive_pipe, feed_session,
                              literal_only_patch, nested_patch_artifact1,
                              seeded_streams, window_measurements)


def converted(basis, patch, block=65536):
    out = io.BytesIO()
    convert(io.BytesIO(basis), io.BytesIO(patch), out, Limits(block=block),
            station=station_limits(block=block))
    return out.getvalue()


class StationPlannerTests(unittest.TestCase):
    def test_fixed_samples_rebuild_byte_exact(self):
        basis, extra, art1, art2 = seeded_streams()
        station = station_limits()
        for target in (art1, art2):
            released = converted(basis, literal_only_patch(basis, target))
            restored, tags = interpret(basis, released)
            self.assertEqual(restored, target)
            self.assertNotIn(4, tags)
            sink = io.BytesIO()
            apply(io.BytesIO(basis), io.BytesIO(released), sink.write, station)
            self.assertEqual(sink.getvalue(), target)
            for count, span, has_group in window_measurements(released):
                self.assertLessEqual(count, STATION_WINDOW_COMMANDS)
                self.assertLessEqual(span, STATION_COMMAND_BYTES)
                self.assertFalse(has_group)

    def test_literal_only_and_nested_incoming(self):
        basis, extra, art1, _ = seeded_streams()
        literal_patch = literal_only_patch(basis, art1)
        nested_patch = nested_patch_artifact1(basis, extra, art1)
        # The nested incoming patch really nests two non-empty groups.
        self.assertIn(4, interpret(basis, nested_patch)[1])
        first = converted(basis, literal_patch)
        second = converted(basis, nested_patch)
        # Different legal incoming forms of the same artifact release equal
        # station-ready bytes.
        self.assertEqual(first, second)
        restored, tags = interpret(basis, first)
        self.assertEqual(restored, art1)
        self.assertEqual(tags, {1, 2})

    def test_conforming_patch_passes_through_unchanged(self):
        rng = random.Random(909)
        basis = rng.randbytes(70000)
        target = bytearray(basis)
        target[10:14] = b'wxyz'
        target = bytes(target)
        # A depth-0, few-command encoder output already fits the station.
        patch_bytes = io.BytesIO()
        encode(io.BytesIO(basis), io.BytesIO(target), patch_bytes,
               Limits(depth=0))
        patch_bytes = patch_bytes.getvalue()
        for count, span, has_group in window_measurements(patch_bytes):
            self.assertLessEqual(count, STATION_WINDOW_COMMANDS)
            self.assertLessEqual(span, STATION_COMMAND_BYTES)
            self.assertFalse(has_group)
        self.assertEqual(converted(basis, patch_bytes), patch_bytes)

    def test_empty_target_and_short_final_window(self):
        basis, _, _, _ = seeded_streams()
        station = station_limits()
        for target in (b'', basis, basis + b'tail-fragment'):
            patch = literal_only_patch(basis, target)
            released = converted(basis, patch)
            restored, _ = interpret(basis, released)
            self.assertEqual(restored, target)
            sink = io.BytesIO()
            apply(io.BytesIO(basis), io.BytesIO(released), sink.write, station)
            self.assertEqual(sink.getvalue(), target)

    def test_multi_window_roundtrip_and_basis_immutability(self):
        import hashlib
        rng = random.Random(2024)
        basis = rng.randbytes(200000)
        target = bytearray()
        target += basis[0:65536]
        edited = bytearray(basis[65536:131072])
        edited[10:14] = b'EDIT'
        target += edited
        target += basis[131072:131072 + 777]  # short final window
        target = bytes(target)
        self.assertEqual((len(target) + 65535) // 65536, 3)
        before = hashlib.sha256(basis).hexdigest()
        released = converted(basis, literal_only_patch(basis, target))
        restored, tags = interpret(basis, released)
        self.assertEqual(restored, target)
        self.assertNotIn(4, tags)
        for count, span, has_group in window_measurements(released):
            self.assertLessEqual(count, STATION_WINDOW_COMMANDS)
            self.assertLessEqual(span, STATION_COMMAND_BYTES)
            self.assertFalse(has_group)
        self.assertEqual(hashlib.sha256(basis).hexdigest(), before)

    def test_undeliverable_legal_patch_is_reported(self):
        rng = random.Random(31337)
        window_size = 65536
        basis = rng.randbytes(window_size)
        target = rng.randbytes(window_size)
        patch = literal_only_patch(basis, target)
        # The incoming patch is fully valid under default acceptance.
        sink = io.BytesIO()
        apply(io.BytesIO(basis), io.BytesIO(patch), sink.write, Limits())
        self.assertEqual(sink.getvalue(), target)
        with self.assertRaisesRegex(PatchError, 'station_limit'):
            converted(basis, patch)

    def test_plan_window_rejects_empty(self):
        with self.assertRaises(PatchError):
            plan_window(b'', b'', Deadline(Limits()))


class IncomingValidationTests(unittest.TestCase):
    def setUp(self):
        self.basis, self.extra, self.art1, _ = seeded_streams()
        self.good = literal_only_patch(self.basis, self.art1)

    def convert_expect_fault(self, blob, category, offset=None, *, basis=None):
        basis = self.basis if basis is None else basis
        for block in (1, 7, 4096, 65536):
            with self.subTest(block=block):
                out = io.BytesIO()
                with self.assertRaises(PatchError) as raised:
                    convert(io.BytesIO(basis), io.BytesIO(blob), out,
                            Limits(block=block),
                            station=station_limits(block=block))
                self.assertEqual(raised.exception.category, category)
                if offset is not None:
                    self.assertEqual(raised.exception.offset, offset)

    def test_trailing_data_reported_after_full_validation(self):
        self.convert_expect_fault(self.good + b'junk', 'trailing',
                                  len(self.good))

    def test_truncation_uses_input_length(self):
        for cut in (10, len(self.good) - 1):
            self.convert_expect_fault(self.good[:cut], 'truncated', cut)

    def test_corrupt_end_summary(self):
        corrupt = bytearray(self.good)
        corrupt[-1] ^= 1
        self.convert_expect_fault(bytes(corrupt), 'target_digest',
                                  len(self.good) - 1)

    def test_corrupt_window_crc(self):
        from station_fixtures import Cursor
        cur = Cursor(self.good, 5)
        cur.uleb()
        cur.take(32)
        cur.uleb()
        self.assertEqual(cur.byte(), 0x57)
        cur.uleb()
        cur.uleb()
        cur.uleb()
        span = cur.uleb()
        crc_offset = cur.pos + span
        corrupt = bytearray(self.good)
        corrupt[crc_offset] ^= 1
        self.convert_expect_fault(bytes(corrupt), 'crc', crc_offset)

    def test_validation_consumes_full_stream_before_station_work(self):
        # A window whose CRC is wrong late in the stream must surface the
        # incoming fault even though earlier windows were already delivered.
        from station_fixtures import Cursor
        rng = random.Random(77)
        basis = rng.randbytes(200000)
        target = bytearray(basis[:65536])
        target += bytearray(basis[65536:131072])
        patch = bytearray(literal_only_patch(basis, bytes(target)))
        cur = Cursor(patch, 5)
        cur.uleb()
        cur.take(32)
        cur.uleb()
        cur.byte()
        cur.uleb()
        cur.uleb()
        cur.uleb()
        first_span = cur.uleb()
        first_crc = cur.pos + first_span
        # Skip first record (area + 4 CRC bytes) into the second window.
        cur.pos = first_crc + 4
        self.assertEqual(cur.byte(), 0x57)
        cur.uleb()
        cur.uleb()
        cur.uleb()
        second_span = cur.uleb()
        second_crc = cur.pos + second_span
        patch[second_crc] ^= 1
        self.convert_expect_fault(bytes(patch), 'crc', second_crc, basis=basis)

    def test_wrong_basis_mismatch(self):
        other = bytes([self.basis[0] ^ 1]) + self.basis[1:]
        out = io.BytesIO()
        with self.assertRaises(PatchError) as raised:
            convert(io.BytesIO(other), io.BytesIO(self.good), out, Limits(),
                    station=station_limits())
        self.assertEqual(raised.exception.category, 'basis_mismatch')

    def test_recomputed_checksum_still_malformed_nested(self):
        # Build a structurally invalid command area, recompute the window CRC
        # and tail summaries, and confirm the command-level fault still fires.
        from oracle import fixture
        bad_commands = b'\x04\x04\x01\x01A'  # group whose body overruns
        patch, start = fixture(b'abc', b'A', bad_commands)
        self.convert_expect_fault(patch, 'boundary', start + 1, basis=b'abc')

    def test_real_incoming_error_takes_priority_over_station_limit(self):
        # A window that would never fit station limits, but whose later bytes
        # are structurally wrong, must surface the real incoming-patch error.
        rng = random.Random(555)
        basis = rng.randbytes(65536)
        target = rng.randbytes(65536)
        patch = bytearray(literal_only_patch(basis, target))
        # Corrupt the final target-digest byte: a genuine incoming fault even
        # though the window is also far beyond station capacity.
        patch[-1] ^= 1
        self.convert_expect_fault(bytes(patch), 'target_digest',
                                  len(patch) - 1, basis=basis)

    def test_single_byte_chunk_feeding(self):
        released = converted(self.basis, self.good, block=1)
        self.assertEqual(interpret(self.basis, released)[0], self.art1)

    def test_file_and_pipe_release_identical(self):
        file_release = converted(self.basis, self.good)
        for block in (1, 3, 4096):
            pipe_release = drive_pipe(
                lambda reader: _convert_reader(self.basis, reader, block),
                self.good, block)
            self.assertEqual(pipe_release, file_release)

    def test_short_patch_single_byte_chunks(self):
        basis = b''
        target = b'A'
        patch = literal_only_patch(basis, target)
        released = converted(basis, patch, block=1)
        self.assertEqual(interpret(basis, released)[0], target)

    def test_default_acceptance_matches_apply_categories(self):
        # Every malformed case here must report exactly what apply reports.
        cases = [
            (b'X' + self.good[1:], 'magic', 0),
        ]
        for blob, category, offset in cases:
            seen = []
            with ApplySession(io.BytesIO(self.basis), seen.append) as session:
                with self.assertRaises(PatchError) as apply_error:
                    feed_session(session, blob, 65536)
            self.convert_expect_fault(blob, category, offset)
            self.assertEqual(apply_error.exception.category, category)
            self.assertEqual(apply_error.exception.offset, offset)


def _convert_reader(basis, reader, block):
    out = io.BytesIO()
    convert(io.BytesIO(basis), reader, out, Limits(block=block),
            station=station_limits(block=block))
    return out.getvalue()


if __name__ == '__main__':
    unittest.main()
