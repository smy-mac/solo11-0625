"""Bounded v1 encoding and incremental application."""
from contextlib import contextmanager
from dataclasses import dataclass, fields
import hashlib
import tempfile
import time
import zlib

WINDOW = 65536
HEADER = b'BWP\x01\x00'
WINDOW_TAG, END_TAG = 0x57, 0x45
LITERAL, BASE, TARGET, GROUP = 1, 2, 3, 4


@dataclass(frozen=True)
class Limits:
    basis: int = 32 << 20
    target: int = 32 << 20
    patch: int = 40 << 20
    windows: int = 512
    command_bytes: int = 128 << 10
    window_commands: int = 4096
    commands: int = 262144
    depth: int = 4
    block: int = WINDOW
    seconds: float = 60.0

    def __post_init__(self):
        for field in fields(self):
            value = getattr(self, field.name)
            maximum = field.default
            valid = type(value) is int and 0 <= value <= maximum
            if field.name == 'seconds':
                valid = type(value) in (float, int) and 0 < value <= maximum
            if not valid or (field.name == 'block' and not value):
                raise ValueError(f'invalid limit {field.name}')


class PatchError(Exception):
    def __init__(self, category, offset=None):
        self.category = category
        self.offset = offset
        super().__init__(category)


@dataclass(frozen=True)
class Result:
    size: int
    sha256: str
    windows: int


class Deadline:
    def __init__(self, limits):
        self.end = time.monotonic() + limits.seconds

    def check(self):
        if time.monotonic() >= self.end:
            raise PatchError('deadline')


def uint(value):
    encoded = bytearray()
    while value >= 128:
        encoded.append((value & 127) | 128)
        value >>= 7
    encoded.append(value)
    return bytes(encoded)


def blocks(source, limit, block, deadline, category):
    total = 0
    while True:
        deadline.check()
        requested = min(block, limit - total + 1)
        data = source.read(requested)
        deadline.check()
        if not isinstance(data, bytes) or len(data) > requested:
            raise PatchError('io')
        if not data:
            return
        total += len(data)
        if total > limit:
            raise PatchError(category)
        yield data


def copy(source, destination, limit, limits, deadline, category):
    digest = hashlib.sha256()
    size = 0
    for data in blocks(source, limit, limits.block, deadline, category):
        if destination is not None:
            write(destination, data, limits, deadline)
        size += len(data)
        digest.update(data)
    return size, digest.digest()


def write(destination, data, limits, deadline):
    view = memoryview(data)
    for start in range(0, len(view), limits.block):
        piece = view[start:start + limits.block]
        while piece:
            deadline.check()
            n = destination.write(piece)
            if type(n) is not int or not 0 < n <= len(piece):
                raise PatchError('io')
            piece = piece[n:]
    deadline.check()


@contextmanager
def snapshot(source, limit, limits, deadline, category):
    with tempfile.TemporaryFile() as file:
        size, digest = copy(source, file, limit, limits, deadline, category)
        yield file, size, digest


def read_window(file, start, size, limits, deadline):
    file.seek(start)
    data = bytearray()
    while len(data) < size:
        deadline.check()
        part = file.read(min(limits.block, size - len(data)))
        if not part:
            raise PatchError('io')
        data.extend(part)
    deadline.check()
    return bytes(data)


class ApplySession:
    """Single-threaded session. A sink receives one immutable verified window."""

    def __init__(self, basis, receiver, limits=Limits(), *, deadline=None,
                 direct=False, basis_size=None, basis_digest=None):
        self.state = 'closed'
        self.reset(basis, receiver, limits, deadline=deadline, direct=direct,
                   basis_size=basis_size, basis_digest=basis_digest)

    def reset(self, basis, receiver, limits=Limits(), *, deadline=None,
              direct=False, basis_size=None, basis_digest=None):
        if self.state in ('active', 'busy'):
            raise PatchError('state')
        self.limits = limits
        self.deadline = deadline if deadline is not None else Deadline(limits)
        self.offset = 0
        self.result = None
        self.receiver = receiver
        self.parser = None
        if direct:
            # The caller supplies a stable, seekable basis view (and its
            # precomputed size/SHA-256).  No private snapshot is taken, so
            # callers doing in-place work keep private staging bounded.
            if basis_size is None or basis_digest is None:
                raise PatchError('state')
            self.snapshot = None
            self.basis = basis
            self.basis_size = basis_size
            self.basis_hash = basis_digest
        else:
            self.snapshot = snapshot(basis, limits.basis, limits, self.deadline, 'basis_limit')
        self.state = 'busy'
        try:
            if not direct:
                self.basis, self.basis_size, self.basis_hash = self.snapshot.__enter__()
            self.parser = self._parse()
            self.need = next(self.parser)
        except OSError as error:
            self._close('failed')
            raise PatchError('io') from error
        except BaseException:
            self._close('failed')
            raise
        self.state = 'active'

    def _close(self, state):
        self.state = state
        parser, self.parser = self.parser, None
        snapshot_context, self.snapshot = self.snapshot, None
        self.receiver = None
        self.basis = None
        try:
            if parser is not None:
                parser.close()
        finally:
            if snapshot_context is not None:
                snapshot_context.__exit__(None, None, None)

    def close(self):
        if self.state == 'busy':
            raise PatchError('state')
        if self.state == 'active':
            self._close('closed')

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()

    def feed(self, data):
        if self.state != 'active':
            raise PatchError('state')
        self.state = 'busy'
        try:
            view = memoryview(data).cast('B')
            self.deadline.check()
            pos = 0
            while pos < len(view):
                self.deadline.check()
                if self.need is None:
                    raise PatchError('trailing', self.offset)
                take = min(self.need, len(view) - pos, self.limits.block,
                           self.limits.patch - self.offset)
                if not take:
                    raise PatchError('patch_limit', self.offset)
                self.offset += take
                self.need = self.parser.send(bytes(view[pos:pos + take]))
                pos += take
        except OSError as error:
            self._close('failed')
            raise PatchError('io') from error
        except BaseException:
            self._close('failed')
            raise
        self.state = 'active'

    def finish(self):
        if self.state != 'active':
            raise PatchError('state')
        try:
            self.deadline.check()
            if self.need is not None:
                raise PatchError('truncated', self.offset)
        except BaseException:
            self._close('failed')
            raise
        self._close('finished')
        return self.result

    def _fail(self, category):
        raise PatchError(category, self.offset - 1)

    def _read(self, size, update=None):
        remaining = size
        while remaining:
            part = yield remaining
            if update is not None:
                update(part)
            remaining -= len(part)

    def _byte(self, update=None):
        part = yield 1
        if update is not None:
            update(part)
        return part[0]

    def _expect(self, expected, category, update=None):
        for value in expected:
            if (yield from self._byte(update)) != value:
                self._fail(category)

    def _uint(self, update, end=None):
        value = 0
        for i in range(10):
            if end is not None and self.offset == end:
                self._fail('boundary')
            octet = yield from self._byte(update)
            if i == 9 and octet > 1:
                self._fail('integer')
            value |= (octet & 127) << (7 * i)
            if octet < 128:
                if i and not octet:
                    self._fail('integer')
                return value

    def _commands(self, end, size, basis, update, total):
        output = bytearray()
        ends = [end]
        count = 0
        while ends:
            boundary = ends[-1]
            if self.offset == boundary:
                ends.pop()
                continue
            tag = yield from self._byte(update)
            count += 1
            if count > self.limits.window_commands or total + count > self.limits.commands:
                self._fail('command_limit')
            if tag not in (LITERAL, BASE, TARGET, GROUP):
                self._fail('command')
            if tag == GROUP and len(ends) > self.limits.depth:
                self._fail('depth')
            if boundary - self.offset < (2 if tag in (BASE, TARGET) else 1):
                self._fail('boundary')
            origin = None
            if tag in (BASE, TARGET):
                origin = yield from self._uint(update, boundary)
                if tag == BASE and origin >= len(basis):
                    self._fail('base_range')
                if tag == TARGET and not 0 < origin <= len(output):
                    self._fail('target_range')
            length = yield from self._uint(update, boundary)
            if not length:
                self._fail('length')
            if tag in (LITERAL, GROUP) and length > boundary - self.offset:
                self._fail('boundary')
            if tag == GROUP:
                if length < 3:
                    self._fail('boundary')
                ends.append(self.offset + length)
                continue
            if length > size - len(output):
                self._fail('expansion')
            if tag == BASE:
                if length > len(basis) - origin:
                    self._fail('base_range')
                output.extend(basis[origin:origin + length])
            elif tag == TARGET:
                # A distance-sized prefix repeats even when the copy overlaps.
                start = len(output) - origin
                prefix = output[start:start + min(origin, length)]
                repeats, remainder = divmod(length, len(prefix))
                output.extend(prefix * repeats)
                output.extend(prefix[:remainder])
                self.deadline.check()
            else:
                def literal(part):
                    update(part)
                    output.extend(part)
                yield from self._read(length, literal)
        if len(output) != size:
            self._fail('window_length')
        return bytes(output), count

    def _parse(self):
        raw = hashlib.sha256()
        target = hashlib.sha256()
        yield from self._expect(HEADER[:3], 'magic', raw.update)
        yield from self._expect(HEADER[3:4], 'version', raw.update)
        yield from self._expect(HEADER[4:], 'reserved', raw.update)
        if (yield from self._uint(raw.update)) != self.basis_size:
            self._fail('basis_mismatch')
        yield from self._expect(self.basis_hash, 'basis_mismatch', raw.update)
        size = yield from self._uint(raw.update)
        if size > self.limits.target:
            self._fail('target_limit')
        windows = (size + WINDOW - 1) // WINDOW
        if windows > self.limits.windows:
            self._fail('window_limit')
        total = 0
        for index in range(windows):
            crc = 0

            def covered(part):
                nonlocal crc
                crc = zlib.crc32(part, crc)
                raw.update(part)

            yield from self._expect(bytes([WINDOW_TAG]), 'window_tag', covered)
            if (yield from self._uint(covered)) != index:
                self._fail('window_index')
            expected = min(WINDOW, size - index * WINDOW)
            if (yield from self._uint(covered)) != expected:
                self._fail('window_length')
            selection = yield from self._uint(covered)
            if selection > (self.basis_size + WINDOW - 1) // WINDOW:
                self._fail('base_window')
            command_size = yield from self._uint(covered)
            if not 3 <= command_size <= self.limits.command_bytes:
                self._fail('command_size')
            if command_size > self.limits.patch - self.offset - 4:
                self._fail('patch_limit')
            basis = b''
            if selection:
                start = (selection - 1) * WINDOW
                basis = read_window(self.basis, start, min(WINDOW, self.basis_size - start),
                                    self.limits, self.deadline)
            output, count = yield from self._commands(self.offset + command_size, expected,
                                                      basis, covered, total)
            total += count
            crc = zlib.crc32(output, crc)
            yield from self._expect(crc.to_bytes(4, 'little'), 'crc', raw.update)
            self.deadline.check()
            try:
                self.receiver(output)
            except PatchError:
                raise
            except Exception as error:
                raise PatchError('receiver') from error
            self.deadline.check()
            target.update(output)
            del output, basis
        yield from self._expect(bytes([END_TAG]), 'end_tag')
        if (yield from self._uint(None)) != windows:
            self._fail('end_count')
        yield from self._expect(raw.digest(), 'patch_digest')
        yield from self._expect(target.digest(), 'target_digest')
        self.result = Result(size, target.hexdigest(), windows)
        yield None


def apply(basis, patch, receiver, limits=Limits(), *, deadline=None):
    with ApplySession(basis, receiver, limits, deadline=deadline) as session:
        try:
            # feed accounts for the exact byte at which the patch limit is hit.
            while True:
                session.deadline.check()
                data = patch.read(limits.block)
                session.deadline.check()
                if not isinstance(data, bytes) or len(data) > limits.block:
                    raise PatchError('io')
                if not data:
                    return session.finish()
                session.feed(data)
        except OSError as error:
            raise PatchError('io') from error
