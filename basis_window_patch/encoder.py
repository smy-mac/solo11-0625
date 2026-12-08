"""Deterministic, bounded anchor search for v1 windows."""
import hashlib
import zlib

from .core import (BASE, END_TAG, GROUP, HEADER, LITERAL, TARGET, WINDOW,
                   WINDOW_TAG, Deadline, Limits, PatchError, Result,
                   read_window, snapshot, uint, write)

ANCHOR = 4
CANDIDATES = 4
QUERIES = 16384
COMPARISONS = 8 * WINDOW


def remember(index, data, pos):
    key = data[pos:pos + ANCHOR]
    slots = index.setdefault(key, [])
    if len(slots) < CANDIDATES:
        slots.append(pos)


def literal(data):
    return bytes([LITERAL]) + uint(len(data)) + data


def command_area(data, basis, budget, limits, deadline):
    # Reserve one data command for the rest of this window.
    data_budget = budget
    if limits.depth:
        while data_budget + data_budget // 8 > budget:
            data_budget -= max(1, (data_budget + data_budget // 8 - budget) // 2)
    base_index, target_index = {}, {}
    for pos in range(0, len(basis) - ANCHOR + 1, ANCHOR):
        if pos % 1024 == 0:
            deadline.check()
        remember(base_index, basis, pos)
    commands = []
    pos = pending = indexed = queries = 0
    remaining = COMPARISONS
    while pos + ANCHOR <= len(data) and len(commands) + 2 < data_budget:
        if queries == QUERIES or not remaining:
            break
        deadline.check()
        while indexed + ANCHOR <= pos:
            if indexed % 1024 == 0:
                deadline.check()
            remember(target_index, data, indexed)
            indexed += ANCHOR
        key = data[pos:pos + ANCHOR]
        queries += 1
        best = None
        for tag, source, index in ((BASE, basis, base_index), (TARGET, data, target_index)):
            for start in index.get(key, ()):
                cap = min(len(source) - start, len(data) - pos)
                length = 0
                # Probe in chunks on long matches, then locate the first mismatch.
                while length < cap and remaining:
                    deadline.check()
                    step = min(256, cap - length, remaining)
                    left = source[start + length:start + length + step]
                    right = data[pos + length:pos + length + step]
                    remaining -= step
                    if left != right:
                        length += next(i for i, pair in enumerate(zip(left, right))
                                       if pair[0] != pair[1])
                        break
                    length += step
                reference = start if tag == BASE else pos - start
                command = bytes([tag]) + uint(reference) + uint(length)
                savings = length - len(command)
                if length >= ANCHOR and savings > 0:
                    rank = (savings, length, -tag, -reference)
                    if best is None or rank > best[0]:
                        best = rank, length, command
        if not remaining:
            break
        if best is None:
            pos += 1
            continue
        if pending < pos:
            commands.append(literal(data[pending:pos]))
        _, length, command = best
        commands.append(command)
        pos += length
        pending = pos
    if pending < len(data):
        commands.append(literal(data[pending:]))
    count = len(commands)
    if limits.depth:
        grouped = []
        for start in range(0, count, 8):
            group = commands[start:start + 8]
            if len(group) == 8:
                payload = b''.join(group)
                grouped.append(bytes([GROUP]) + uint(len(payload)) + payload)
            else:
                grouped.extend(group)
        commands = grouped
    encoded = b''.join(commands)
    direct = literal(data)
    if len(encoded) >= len(direct) or len(encoded) > limits.command_bytes:
        encoded, count = direct, 1
    else:
        count += count // 8 if limits.depth else 0
    if len(encoded) > limits.command_bytes or count > budget:
        raise PatchError('command_limit')
    return encoded, count


def encode(basis, target, destination, limits=Limits(), *, deadline=None):
    """Encode from binary readers into a binary writer, returning target metadata."""
    deadline = deadline if deadline is not None else Deadline(limits)
    try:
        with snapshot(basis, limits.basis, limits, deadline, 'basis_limit') as base, \
             snapshot(target, limits.target, limits, deadline, 'target_limit') as goal:
            return _encode(base, goal, destination, limits, deadline)
    except OSError as error:
        raise PatchError('io') from error


def _encode(base, goal, destination, limits, deadline):
    basis, basis_size, basis_hash = base
    target, target_size, target_hash = goal
    windows = (target_size + WINDOW - 1) // WINDOW
    if windows > limits.windows:
        raise PatchError('window_limit')
    if windows > limits.commands or (windows and not limits.window_commands):
        raise PatchError('command_limit')
    raw = hashlib.sha256()
    written = 0

    def emit(data, covered=True):
        nonlocal written
        if len(data) > limits.patch - written:
            raise PatchError('patch_limit')
        write(destination, data, limits, deadline)
        written += len(data)
        if covered:
            raw.update(data)

    emit(HEADER + uint(basis_size) + basis_hash + uint(target_size))
    available = limits.commands
    for index in range(windows):
        start = index * WINDOW
        size = min(WINDOW, target_size - start)
        data = read_window(target, start, size, limits, deadline)
        basis_length = min(WINDOW, max(0, basis_size - start))
        selected = read_window(basis, start, basis_length, limits, deadline) if basis_length else b''
        budget = min(limits.window_commands, available - (windows - index - 1))
        encoded, used = command_area(data, selected, budget, limits, deadline)
        available -= used
        header = (bytes([WINDOW_TAG]) + uint(index) + uint(size)
                  + uint(index + 1 if basis_length else 0) + uint(len(encoded)))
        checksum = zlib.crc32(data, zlib.crc32(encoded, zlib.crc32(header)))
        emit(header)
        emit(encoded)
        emit(checksum.to_bytes(4, 'little'))
    emit(bytes([END_TAG]) + uint(windows) + raw.digest() + target_hash, covered=False)
    return Result(target_size, target_hash.hex(), windows)
