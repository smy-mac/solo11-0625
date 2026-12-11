"""Deterministic fixtures for the offline station converter."""
import hashlib
import io
import zlib

from basis_window_patch.core import (END_TAG, HEADER, WINDOW, WINDOW_TAG, uint)

SEED = 69731
BASIS_BYTES = 65536
EXTRA_BYTES = 1024


def seeded_streams():
    import random
    rng = random.Random(SEED)
    basis = rng.randbytes(BASIS_BYTES)
    extra = rng.randbytes(EXTRA_BYTES)
    artifact1 = basis[1027:32000] + extra + basis[33539:65536]
    artifact2 = basis[1027:3075] * 32
    return basis, extra, artifact1, artifact2


def literal_only_patch(basis, target):
    """A valid v1 patch whose only data command tag is literal (1)."""
    raw = hashlib.sha256()
    goal = hashlib.sha256()
    blob = bytearray()
    blob += HEADER + uint(len(basis)) + hashlib.sha256(basis).digest()
    blob += uint(len(target))
    windows = (len(target) + WINDOW - 1) // WINDOW
    for index in range(windows):
        start = index * WINDOW
        chunk = target[start:start + WINDOW]
        area = bytes([1]) + uint(len(chunk)) + chunk
        basis_length = min(WINDOW, max(0, len(basis) - start))
        selection = index + 1 if basis_length else 0
        header = (bytes([WINDOW_TAG]) + uint(index) + uint(len(chunk))
                  + uint(selection) + uint(len(area)))
        crc = zlib.crc32(chunk, zlib.crc32(area, zlib.crc32(header)))
        blob += header + area + crc.to_bytes(4, 'little')
        goal.update(chunk)
    raw.update(blob)
    blob += (bytes([END_TAG]) + uint(windows) + raw.digest()
             + goal.digest())
    return bytes(blob)


def nested_patch_artifact1(basis, extra, artifact1):
    """One-window v1 patch with two non-empty nested groups for artifact1."""
    first = 32000 - 1027
    inner = bytes([1]) + uint(EXTRA_BYTES) + extra
    inner_group = bytes([4]) + uint(len(inner)) + inner
    outer_group = bytes([4]) + uint(len(inner_group)) + inner_group
    area = (bytes([2]) + uint(1027) + uint(first) + outer_group
            + bytes([2]) + uint(33539) + uint(len(artifact1) - first - EXTRA_BYTES))
    header = (bytes([WINDOW_TAG]) + uint(0) + uint(len(artifact1)) + uint(1)
              + uint(len(area)))
    crc = zlib.crc32(artifact1, zlib.crc32(area, zlib.crc32(header)))
    head = (HEADER + uint(len(basis)) + hashlib.sha256(basis).digest()
            + uint(len(artifact1)))
    record = header + area + crc.to_bytes(4, 'little')
    covered = head + record
    return (covered + bytes([END_TAG]) + uint(1)
            + hashlib.sha256(covered).digest()
            + hashlib.sha256(artifact1).digest())


class Cursor:
    """Minimal streaming LEB128/byte reader over an in-memory patch."""

    def __init__(self, patch, pos=0):
        self.patch = patch
        self.pos = pos

    def byte(self):
        value = self.patch[self.pos]
        self.pos += 1
        return value

    def uleb(self):
        value = shift = 0
        while True:
            octet = self.byte()
            value |= (octet & 127) << shift
            if octet < 128:
                return value
            shift += 7

    def take(self, size):
        piece = self.patch[self.pos:self.pos + size]
        self.pos += size
        return piece


def window_measurements(patch):
    """Return per-window (command_count, command_area_bytes, has_group).

    Counts include group commands exactly as the frozen apply accounts them.
    """
    cur = Cursor(patch, 5)
    cur.uleb()
    cur.take(32)
    total = cur.uleb()
    windows = (total + WINDOW - 1) // WINDOW
    report = []
    for _ in range(windows):
        assert cur.byte() == WINDOW_TAG
        cur.uleb()
        cur.uleb()
        cur.uleb()
        span = cur.uleb()
        area_end = cur.pos + span
        count = 0
        has_group = False

        def walk(stop):
            nonlocal count, has_group
            while cur.pos < stop:
                tag = cur.byte()
                count += 1
                if tag == 1:
                    length = cur.uleb()
                    cur.take(length)
                elif tag in (2, 3):
                    cur.uleb()
                    cur.uleb()
                elif tag == 4:
                    has_group = True
                    length = cur.uleb()
                    walk(cur.pos + length)
                else:
                    raise AssertionError(tag)
            assert cur.pos == stop

        walk(area_end)
        report.append((count, span, has_group))
        cur.pos = area_end + 4
    return report


def feed_session(session, blob, block):
    for start in range(0, len(blob), block):
        session.feed(blob[start:start + block])
    return session.finish()


def drive_pipe(convert_call, blob, block, delay=0.0):
    """Feed blob through an unseekable pipe-like reader one block at a time."""
    class Pipe(io.RawIOBase):
        def __init__(self):
            self._chunks = [blob[i:i + block]
                            for i in range(0, len(blob), block)]
            self._index = 0

        def readable(self):
            return True

        def readinto(self, buffer):
            if self._index >= len(self._chunks):
                return 0
            chunk = self._chunks[self._index]
            buffer[:len(chunk)] = chunk
            self._index += 1
            return len(chunk)

        def seekable(self):
            return False

    reader = io.BufferedReader(Pipe())
    return convert_call(reader)
