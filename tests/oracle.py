"""Independent, deliberately simple v1 interpreter for trusted test fixtures."""
import hashlib
import struct
import zlib


def interpret(basis, patch):
    p = 0
    tags = set()

    def take(n):
        nonlocal p
        value = patch[p:p + n]
        assert len(value) == n
        p += n
        return value

    def integer():
        n, factor = 0, 1
        while True:
            byte = take(1)[0]
            n += (byte % 128) * factor
            if byte < 128:
                assert factor == 1 or byte
                return n
            factor *= 128
            assert factor <= 128 ** 9

    assert take(5) == b'BWP\x01\x00'
    assert integer() == len(basis)
    assert take(32) == hashlib.sha256(basis).digest()
    total = integer()
    reconstructed = bytearray()
    for index, start in enumerate(range(0, total, 65536)):
        record = p
        assert take(1) == b'W'
        assert integer() == index
        size = integer()
        assert size == min(65536, total - start)
        selected = integer() - 1
        span = integer()
        base_window = basis[selected * 65536:(selected + 1) * 65536] if selected >= 0 else b''
        window = bytearray()

        def interpret_commands(stop):
            while p < stop:
                tag = take(1)[0]
                tags.add(tag)
                if tag == 1:
                    window.extend(take(integer()))
                elif tag == 2:
                    start, length = integer(), integer()
                    for i in range(length):
                        window.append(base_window[start + i])
                elif tag == 3:
                    distance, length = integer(), integer()
                    assert 0 < distance <= len(window)
                    for _ in range(length):
                        window.append(window[-distance])
                elif tag == 4:
                    length = integer()
                    assert length > 0
                    interpret_commands(p + length)
                else:
                    raise AssertionError(tag)
                assert len(window) <= size
            assert p == stop

        interpret_commands(p + span)
        assert len(window) == size
        checksum = zlib.crc32(patch[record:p] + window)
        assert struct.unpack('<I', take(4))[0] == checksum
        reconstructed.extend(window)
    digest = hashlib.sha256(patch[:p]).digest()
    assert take(1) == b'E'
    assert integer() == (total + 65535) // 65536
    assert take(32) == digest
    assert take(32) == hashlib.sha256(reconstructed).digest()
    assert p == len(patch)
    return bytes(reconstructed), tags


def pack_integer(n):
    result = []
    while n >= 128:
        n, digit = divmod(n, 128)
        result.append(digit + 128)
    return bytes(result + [n])


def fixture(basis, target, commands, *, length=None, select=0):
    """Build a one-window vector, recomputing both checksums even if malformed."""
    header = (b'BWP\x01\x00' + pack_integer(len(basis)) + hashlib.sha256(basis).digest()
              + pack_integer(len(target)))
    window = b'W\0' + pack_integer(len(target) if length is None else length)
    window += pack_integer(select) + pack_integer(len(commands))
    first_command = len(header) + len(window)
    record = window + commands
    record += struct.pack('<I', zlib.crc32(record + target))
    covered = header + record
    return (covered + b'E\x01' + hashlib.sha256(covered).digest()
            + hashlib.sha256(target).digest()), first_command
