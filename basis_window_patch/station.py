"""Rebuild accepted v1 patches for frozen workstations.

The station profile keeps every default limit except::

* group depth 0 (no groups),
* at most three commands per target window,
* at most 4096 command-area bytes per target window.

An incoming patch is first accepted under the ordinary default rules.  Patches
that already satisfy the station profile pass through byte for byte; every
other accepted patch is rebuilt window by window with a depth-0 planner that
partitions each window into at most three literal or copy commands.
"""
import hashlib
import tempfile
import zlib
from collections import deque

from .core import (BASE, END_TAG, HEADER, LITERAL, TARGET, WINDOW, WINDOW_TAG,
                   ApplySession, Deadline, Limits, PatchError, Result, copy,
                   read_window, snapshot, uint, write)

STATION_DEPTH = 0
STATION_WINDOW_COMMANDS = 3
STATION_COMMAND_BYTES = 4096
ANCHOR = 4
# The station planner is format-driven rather than encoder-driven: the frozen
# apply only validates copy ranges, so hashing every four-byte anchor (not just
# four-aligned ones) lets a window collapse to at most three commands.
# Candidates remembered per anchor key, bounded like the production index.
KEY_CANDIDATES = 8
# (low, high) inclusive length ranges for one-, two- and three-byte LEB128.
BANDS = ((1, 127), (128, 16383), (16384, 2097151))
_PROFILE_REJECTIONS = frozenset(('depth', 'command_limit', 'command_size'))


def station_limits(block=WINDOW, seconds=60.0):
    """Limits object describing a frozen workstation."""
    return Limits(depth=STATION_DEPTH,
                  window_commands=STATION_WINDOW_COMMANDS,
                  command_bytes=STATION_COMMAND_BYTES,
                  block=block, seconds=seconds)


def uleb_size(value):
    return max(1, (value.bit_length() + 6) // 7)


def _anchor_index(data, cap):
    index = {}
    for pos in range(len(data) - ANCHOR + 1):
        slots = index.setdefault(bytes(data[pos:pos + ANCHOR]), [])
        if len(slots) < cap:
            slots.append(pos)
    return index


def _extend(source, start, data, pos, cap):
    """Compare two finalized byte spans in bounded chunks.

    Returns the matching length.  Slice equality runs in C, so each 256-byte
    block is one comparison regardless of how many bytes it covers.
    """
    length = 0
    while length < cap:
        step = min(256, cap - length)
        if source[start + length:start + length + step] != \
                data[pos + length:pos + length + step]:
            left = source[start + length:start + length + step]
            right = data[pos + length:pos + length + step]
            return length + next(i for i, pair in enumerate(zip(left, right))
                                 if pair[0] != pair[1])
        length += step
    return length


def _longest_matches(data, basis, deadline):
    """Best copy available at every position: (kind, reference, length).

    Every position is scanned so long matches later in a window are never
    missed.  Work stays bounded because each anchor index keeps only a few
    candidates per key and, as soon as one candidate reaches the window end,
    no other candidate at that position can be longer so evaluation stops.
    Ties prefer longer matches, then base copies, then the smaller local
    offset or distance.
    """
    n = len(data)
    kind = [0] * n
    reference = [0] * n
    length = [0] * n
    base_index = _anchor_index(basis, KEY_CANDIDATES)
    target_index = _anchor_index(data, KEY_CANDIDATES)
    for pos in range(n - ANCHOR + 1):
        if pos % 1024 == 0:
            deadline.check()
        key = bytes(data[pos:pos + ANCHOR])
        best = None
        full = n - pos
        for start in base_index.get(key, ()):
            cap = min(len(basis) - start, full)
            match = _extend(basis, start, data, pos, cap)
            if match >= ANCHOR and (best is None or (match, 0, -start) > best[0]):
                best = ((match, 0, -start), BASE, start, match)
            if match == full:
                break
        if best is None or best[3] < full:
            # Nearest target candidate first: a full-length match there already
            # wins the smallest-distance tie break, so evaluation can stop.
            for start in sorted(target_index.get(key, ()), reverse=True):
                if start >= pos:
                    continue
                distance = pos - start
                match = _extend(data, start, data, pos, full)
                rank = (match, 1, -distance)
                if match >= ANCHOR and (best is None or rank > best[0]):
                    best = (rank, TARGET, distance, match)
                if match == full:
                    break
        if best is not None:
            _, kind[pos], reference[pos], length[pos] = best
    return kind, reference, length


def plan_window(data, basis, deadline):
    """Return (command-area bytes, command count) for one station window.

    The window is partitioned into at most three segments, each a literal or
    the longest copy starting at that position.  A layered shortest-path scan
    picks the cheapest partition; only literal and copy tags are emitted.
    """
    n = len(data)
    if not n:
        raise PatchError('station_limit')
    kinds, references, lengths = _longest_matches(data, basis, deadline)
    inf = float('inf')
    previous = [inf] * (n + 1)
    previous[0] = 0
    back = {}
    best_cost = inf
    best_k = None
    for used in range(1, STATION_WINDOW_COMMANDS + 1):
        current = [inf] * (n + 1)
        pointers = [None] * (n + 1)
        # Per literal-length band b, a monotone deque of (start, g[start])
        # where g[s] = previous[s] - s.  At end j the feasible starts for
        # band b are [j-H_b, j-L_b]; start s=j-L_b enters exactly now.
        literal_queues = [deque() for _ in BANDS]
        # Cheapest copy ending exactly at each position, per kind and band.
        copy_best = [[[None] * (n + 1) for _ in BANDS] for _ in (BASE, TARGET)]
        for j in range(n + 1):
            if j < n and previous[j] < inf:
                match = lengths[j]
                if match >= ANCHOR:
                    end = j + match
                    reference_band = uleb_size(references[j]) - 1
                    cost = previous[j] + 1 + (reference_band + 1) + uleb_size(match)
                    slot = copy_best[kinds[j] - BASE][reference_band][end]
                    if slot is None or cost < slot[0]:
                        copy_best[kinds[j] - BASE][reference_band][end] = (cost, j)
            if j:
                for band, (low, high) in enumerate(BANDS):
                    entering = j - low
                    if entering >= 0 and previous[entering] < inf:
                        queue = literal_queues[band]
                        value = previous[entering] - entering
                        while queue and queue[-1][1] >= value:
                            queue.pop()
                        queue.append((entering, value))
                    queue = literal_queues[band]
                    left = j - high
                    while queue and queue[0][0] < left:
                        queue.popleft()
                    if queue:
                        chosen = queue[0][0]
                        cost = queue[0][1] + 1 + (band + 1) + j
                        if cost < current[j]:
                            current[j] = cost
                            pointers[j] = (LITERAL, chosen)
                for tag in (BASE, TARGET):
                    tag_index = tag - BASE
                    for band in range(len(BANDS)):
                        slot = copy_best[tag_index][band][j]
                        if slot is not None and slot[0] < current[j]:
                            _, chosen = slot
                            current[j] = slot[0]
                            pointers[j] = (tag, chosen, references[chosen],
                                           lengths[chosen])
            deadline.check()
        back[used] = pointers
        if current[n] < best_cost:
            best_cost = current[n]
            best_k = used
        previous = current
    if best_k is None or best_cost > STATION_COMMAND_BYTES:
        raise PatchError('station_limit')
    segments = []
    used, j = best_k, n
    while j:
        pointer = back[used][j]
        if pointer is None:
            raise PatchError('station_limit')
        if pointer[0] == LITERAL:
            start = pointer[1]
            segments.append((LITERAL, start, j - start))
            j = start
        else:
            tag, start, ref, match = pointer
            segments.append((tag, start, ref, match))
            j = start
        used -= 1
    if j or used:
        raise PatchError('station_limit')
    segments.reverse()
    encoded = bytearray()
    cursor = 0
    for segment in segments:
        if segment[0] == LITERAL:
            _, start, size = segment
            if start != cursor:
                raise PatchError('station_limit')
            encoded += bytes([LITERAL]) + uint(size) + data[start:start + size]
            cursor = start + size
        else:
            tag, start, ref, size = segment
            if start != cursor:
                raise PatchError('station_limit')
            encoded += bytes([tag]) + uint(ref) + uint(size)
            cursor = start + size
    if cursor != n or len(encoded) != best_cost:
        raise PatchError('station_limit')
    return bytes(encoded), len(segments)


def reencode(base_info, goal_info, destination, limits, deadline, station):
    """Rebuild a validated target stream under the station profile."""
    basis_file, basis_size, basis_hash = base_info
    target_file, target_size, target_hash = goal_info
    windows = (target_size + WINDOW - 1) // WINDOW
    if windows > station.windows or windows > station.commands:
        raise PatchError('station_limit')
    raw = hashlib.sha256()
    written = 0

    def emit(data):
        nonlocal written
        if len(data) > station.patch - written:
            raise PatchError('station_limit')
        write(destination, data, limits, deadline)
        written += len(data)
        raw.update(data)

    emit(HEADER + uint(basis_size) + basis_hash + uint(target_size))
    for index in range(windows):
        start = index * WINDOW
        size = min(WINDOW, target_size - start)
        data = read_window(target_file, start, size, limits, deadline)
        basis_length = min(WINDOW, max(0, basis_size - start))
        selected = (read_window(basis_file, start, basis_length, limits, deadline)
                    if basis_length else b'')
        encoded, count = plan_window(data, selected, deadline)
        if len(encoded) > station.command_bytes or count > station.window_commands:
            raise PatchError('station_limit')
        header = (bytes([WINDOW_TAG]) + uint(index) + uint(size)
                  + uint(index + 1 if basis_length else 0) + uint(len(encoded)))
        checksum = zlib.crc32(data, zlib.crc32(encoded, zlib.crc32(header)))
        emit(header)
        emit(encoded)
        emit(checksum.to_bytes(4, 'little'))
    emit(bytes([END_TAG]) + uint(windows) + raw.digest() + target_hash)
    return Result(target_size, target_hash.hex(), windows)


class _Tee:
    def __init__(self, sink, limits, deadline):
        self.sink = sink
        self.limits = limits
        self.deadline = deadline

    def write(self, data):
        write(self.sink, data, self.limits, self.deadline)
        return len(data)


def convert(basis, patch, destination, limits=Limits(), *, deadline=None,
            station=None):
    """Validate an incoming v1 patch and release a station-ready v1 patch.

    The incoming stream is fully accepted under ``limits`` (the ordinary
    defaults), including every window checksum and the real EOF, before any
    station planning runs.  Already-conforming patches are copied byte for
    byte; otherwise the rebuilt target is re-encoded under ``station``.  The
    released bytes are applied once more under the station profile before the
    call returns.
    """
    deadline = deadline if deadline is not None else Deadline(limits)
    station = station if station is not None else station_limits(
        limits.block, limits.seconds)
    try:
        with snapshot(basis, limits.basis, limits, deadline,
                      'basis_limit') as base_info:
            with tempfile.TemporaryFile() as incoming, \
                    tempfile.TemporaryFile() as goal, \
                    tempfile.TemporaryFile() as released:
                basis_file = base_info[0]
                basis_file.seek(0)

                def receive(window):
                    write(goal, window, limits, deadline)

                session = ApplySession(basis_file, receive, limits,
                                       deadline=deadline)
                tee = _Tee(incoming, limits, deadline)
                while True:
                    deadline.check()
                    data = patch.read(limits.block)
                    deadline.check()
                    if not isinstance(data, bytes) or len(data) > limits.block:
                        raise PatchError('io')
                    if not data:
                        break
                    session.feed(data)
                    tee.write(data)
                result = session.finish()
                incoming.flush()
                goal.flush()

                incoming.seek(0)
                basis_file.seek(0)
                try:
                    checked = _apply_station(basis_file, incoming, station,
                                             deadline)
                except PatchError as error:
                    if error.category not in _PROFILE_REJECTIONS:
                        raise
                    conforming = False
                else:
                    conforming = checked == result

                if conforming:
                    incoming.seek(0)
                    copy(incoming, released, limits.patch, limits, deadline,
                         'patch_limit')
                else:
                    goal.seek(0)
                    goal_info = (goal, result.size,
                                 bytes.fromhex(result.sha256))
                    reencode(base_info, goal_info, released, limits, deadline,
                             station)
                verify_release(base_info, released, result, limits, station,
                               deadline)
                released.seek(0)
                copy(released, destination, limits.patch, limits, deadline,
                     'patch_limit')
                return result
    except OSError as error:
        raise PatchError('io') from error


def _apply_station(basis_file, patch_file, station, deadline):
    from .core import apply as core_apply
    return core_apply(basis_file, patch_file, lambda _: None, station,
                      deadline=deadline)


def verify_release(base_info, released, result, limits, station, deadline):
    """Apply the staged release under station limits and re-read its bytes."""
    basis_file = base_info[0]
    basis_file.seek(0)
    released.seek(0)
    verified = _apply_station(basis_file, released, station, deadline)
    if verified != result:
        raise PatchError('verification')
    # Re-read the complete staged patch from disk before it is published.
    released.seek(0)
    copy(released, None, limits.patch, limits, deadline, 'patch_limit')
    released.seek(0)
