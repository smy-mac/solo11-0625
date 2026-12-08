import hashlib
import io
import json
import os
from pathlib import Path
import random
import signal
import shutil
import subprocess
import sys
import tempfile
import time
import unittest

from basis_window_patch import ApplySession, Limits, PatchError, apply, encode
from oracle import fixture, interpret, pack_integer

GOLDEN = bytes.fromhex(
    '425750010000e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855'
    '015700010003010141654b2a404501dbebe844dbbb0bcbf9d704a72afd5533d5c7272cc6b9eb'
    '9e3f7de9d9cfb6e063559aead08264d5795d3909718cdd05abd49572e84fe55590eef31a88a08fdffd'
)


def encoded(base, target, limits=Limits()):
    destination = io.BytesIO()
    encode(io.BytesIO(base), io.BytesIO(target), destination, limits)
    return destination.getvalue()


class CodecTests(unittest.TestCase):
    def assert_fault(self, blob, category, offset, *, base=b'', delivered=0, limits=Limits()):
        for block in (1, 7, 65536):
            seen = []
            with ApplySession(io.BytesIO(base), seen.append, limits) as session:
                with self.assertRaises(PatchError) as raised:
                    for start in range(0, len(blob), block):
                        session.feed(blob[start:start + block])
                    session.finish()
                self.assertEqual((raised.exception.category, raised.exception.offset),
                                 (category, offset))
                self.assertEqual(len(seen), delivered)
                self.assertEqual(session.state, 'failed')

    def test_golden_and_every_cut(self):
        self.assertEqual(encoded(b'', b'A'), GOLDEN)
        self.assertEqual(interpret(b'', GOLDEN), (b'A', {1}))
        for cut in range(len(GOLDEN) + 1):
            pieces = []
            with ApplySession(io.BytesIO(), pieces.append) as session:
                session.feed(GOLDEN[:cut])
                session.feed(GOLDEN[cut:])
                self.assertEqual(session.finish().sha256, hashlib.sha256(b'A').hexdigest())
            self.assertEqual(pieces, [b'A'])
        for end in range(len(GOLDEN)):
            self.assert_fault(GOLDEN[:end], 'truncated', end, delivered=int(end >= 51))

    def test_independent_nested_and_overlap(self):
        commands = b'\x04\x08\x02\x01\x02\x04\x03\x03\x02\x07'
        patch, _ = fixture(b'xabz', b'ababababa', commands, select=1)
        self.assertEqual(interpret(b'xabz', patch), (b'ababababa', {2, 3, 4}))
        received = []
        with ApplySession(io.BytesIO(b'xabz'), received.append) as session:
            for value in patch:
                session.feed(bytes([value]))
            session.finish()
        self.assertEqual(received, [b'ababababa'])

    def test_matching_determinism_and_budget(self):
        rng = random.Random(802)
        base = rng.randbytes(65536) + b'last window data'
        # Alternate matching runs and edits to force groups, then include a long overlap.
        target = bytearray(base)
        for start in range(0, 3200, 100):
            target[start:start + 8] = b'changed!'
        target[3300:7000] = b'Z' * 3700
        patch = encoded(base, target)
        self.assertEqual(interpret(base, patch), (target, {1, 2, 3, 4}))
        self.assertEqual(patch, encoded(base, target, Limits(block=23)))
        for settings in (Limits(commands=2), Limits(window_commands=1), Limits(depth=0)):
            patch = encoded(base, target, settings)
            received = []
            apply(io.BytesIO(base), io.BytesIO(patch), received.append, settings)
            self.assertEqual(b''.join(received), target)
            self.assertEqual(interpret(base, patch)[0], target)
        for base, goal, tags in ((b'z', b'', set()), (b'', b'', set()),
                                 (b'', rng.randbytes(65536), {1}),
                                 (b'x' * 65536, b'x' * 65536, {2})):
            self.assertEqual(interpret(base, encoded(base, goal)), (goal, tags))
        # A long near-match exhausts a deliberately tightened comparison budget.
        basis = b'Z' * 65535 + b'X'
        goal = b'Z' * 65535 + b'Y'
        from basis_window_patch import encoder
        from unittest.mock import patch as override
        with override.object(encoder, 'COMPARISONS', 100):
            self.assertEqual(interpret(basis, encoded(basis, goal)), (goal, {1}))
        with self.assertRaisesRegex(PatchError, 'command_limit'):
            encoded(b'', b'A', Limits(command_bytes=2))

    def test_structure_offsets_with_recomputed_checksums(self):
        cases = [
            (b'\x09\x00\x00', 'command', 0, {}),
            (b'\x03\x00\x01', 'target_range', 1, {}),
            (b'\x03\x01\x01', 'target_range', 1, {}),
            (b'\x02\x00\x01', 'base_range', 1, {}),
            (b'\x02\x02\x02', 'expansion', 2, {'select': 1}),
            (b'\x01\x02AB', 'expansion', 1, {}),
            (b'\x01\x00A', 'length', 1, {}),
            (b'\x01\x04A', 'boundary', 1, {}),
            (b'\x01\x81', 'command_size', -1, {}),
            (b'\x01\x81\x81', 'boundary', 2, {}),
            (b'\x01\x81\x00A', 'integer', 2, {}),
            (b'\x01' + b'\x80' * 9 + b'\x02A', 'integer', 10, {}),
            (b'\x04\x00A', 'length', 1, {}),
            (b'\x04\x04\x01\x01A', 'boundary', 1, {}),
            (b'\x04\x03\x01\x02A', 'boundary', 3, {}),
            (b'\x01\x01A', 'window_length', -3, {'length': 2}),
            (b'\x01\x01A', 'base_window', -2, {'select': 2}),
        ]
        nested = b'\x01\x01A'
        for _ in range(5):
            nested = bytes((4, len(nested))) + nested
        cases.append((nested, 'depth', 8, {}))
        for commands, category, index, options in cases:
            with self.subTest(commands=commands.hex()):
                patch, start = fixture(b'abc', b'A', commands, **options)
                self.assert_fault(patch, category, start + index, base=b'abc')

    def test_global_errors_and_limits(self):
        self.assert_fault(b'X' + GOLDEN[1:], 'magic', 0)
        self.assert_fault(GOLDEN[:3] + b'\x02' + GOLDEN[4:], 'version', 3)
        self.assert_fault(GOLDEN[:4] + b'\x01' + GOLDEN[5:], 'reserved', 4)
        self.assert_fault(GOLDEN, 'basis_mismatch', 5, base=b'wrong')
        p, _ = fixture(b'abc', b'A', b'\x01\x01A')
        self.assert_fault(p, 'basis_mismatch', 6, base=b'def')
        self.assert_fault(GOLDEN[:47] + bytes([GOLDEN[47] ^ 1]) + GOLDEN[48:], 'crc', 47)
        for index, category in ((51, 'end_tag'), (52, 'end_count'),
                                (53, 'patch_digest'), (85, 'target_digest')):
            corrupt = bytearray(GOLDEN)
            corrupt[index] ^= 1
            self.assert_fault(corrupt, category, index, delivered=1)
        self.assert_fault(GOLDEN + b'junk', 'trailing', len(GOLDEN), delivered=1)
        self.assert_fault(GOLDEN, 'target_limit', 38, limits=Limits(target=0))
        self.assert_fault(GOLDEN, 'window_limit', 38, limits=Limits(windows=0))
        self.assert_fault(GOLDEN, 'command_limit', 44, limits=Limits(window_commands=0))
        self.assert_fault(GOLDEN, 'patch_limit', 110, delivered=1, limits=Limits(patch=110))

    def test_cross_window_target_source(self):
        basis = b'x' * 65536
        patch = encoded(basis, basis)
        # Keep the original first record, increase total target size and add a bad second record.
        target_field = 5 + len(pack_integer(len(basis))) + 32
        offset = target_field + len(pack_integer(65536))
        header = patch[:target_field] + pack_integer(65537)
        first = patch[offset:-66]
        second = b'W\x01\x01\x00\x03\x03\x01\x01'
        covered = header + first + second
        import zlib
        covered += zlib.crc32(second + b'x').to_bytes(4, 'little')
        bad = (covered + b'E\x02' + hashlib.sha256(covered).digest()
               + hashlib.sha256(basis + b'x').digest())
        self.assert_fault(bad, 'target_range', len(header + first) + 6, base=basis, delivered=1)

    def test_reset_receiver_and_independent_progress(self):
        received = []

        def fail(_):
            raise RuntimeError('sink')

        with ApplySession(io.BytesIO(), fail) as first, \
             ApplySession(io.BytesIO(), received.append) as other:
            other.feed(GOLDEN[:12])
            with self.assertRaisesRegex(PatchError, 'receiver'):
                first.feed(GOLDEN)
            with self.assertRaisesRegex(PatchError, 'state'):
                first.feed(GOLDEN)
            first.reset(io.BytesIO(), received.append)
            first.feed(GOLDEN)
            other.feed(GOLDEN[12:])
            self.assertEqual(first.finish(), other.finish())
            self.assertEqual(received, [b'A', b'A'])
            first.reset(io.BytesIO(), received.append, Limits(seconds=0.01))
            time.sleep(0.03)
            with self.assertRaisesRegex(PatchError, 'deadline'):
                first.finish()


    def test_active_codec_deadlines_and_partial_writes(self):
        from basis_window_patch.core import Deadline

        class ShortWriter(io.BytesIO):
            def write(self, data):
                return super().write(data[:2])

        writer = ShortWriter()
        encode(io.BytesIO(), io.BytesIO(b'A'), writer)
        self.assertEqual(writer.getvalue(), GOLDEN)
        deadline = Deadline(Limits())

        class ExpiringWriter(ShortWriter):
            def write(self, data):
                deadline.end = time.monotonic()
                return super().write(data)

        writer = ExpiringWriter()
        with self.assertRaisesRegex(PatchError, 'deadline'):
            encode(io.BytesIO(), io.BytesIO(b'A'), writer, deadline=deadline)
        self.assertEqual(writer.getvalue(), b'BW')
        deadline = Deadline(Limits())
        seen = []

        def receiver(data):
            seen.append(data)
            deadline.end = time.monotonic()

        with ApplySession(io.BytesIO(), receiver, deadline=deadline) as session:
            with self.assertRaisesRegex(PatchError, 'deadline'):
                session.feed(GOLDEN)
            self.assertEqual(session.state, 'failed')
            self.assertIsNone(session.basis)
        self.assertEqual(seen, [b'A'])


class FileTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.base = self.root / 'basis'
        self.goal = self.root / 'goal'
        self.delta = self.root / 'patch'
        self.output = self.root / 'output'
        self.base.write_bytes(random.Random(102).randbytes(90000))
        self.goal.write_bytes(self.base.read_bytes()[:52000] + b'xy' * 18000)
        self.clean_env = {k: v for k, v in os.environ.items() if not k.startswith('BWP_TEST_')}

    def argv(self, mode, source, output, *extra):
        return [sys.executable or shutil.which('python3') or os.readlink('/proc/self/exe'), '-B', '-m', 'basis_window_patch', mode, '--basis', str(self.base),
                '--target' if mode == 'encode' else '--patch', str(source), '--output',
                str(output), *extra]

    def invoke(self, mode, source, output, *extra, env=None):
        return subprocess.run(self.argv(mode, source, output, *extra), capture_output=True,
                              env=self.clean_env if env is None else env, timeout=15)

    def test_real_kill_and_restart_both_operations(self):
        for mode, source, output in (('encode', self.goal, self.delta),
                                     ('apply', self.delta, self.output)):
            with self.subTest(mode=mode):
                output.write_bytes(b'OLD ARTIFACT')
                marker = self.root / (mode + '.ready')
                env = dict(self.clean_env, BWP_TEST_MODE='1', BWP_TEST_READY=str(marker))
                with subprocess.Popen(self.argv(mode, source, output), stdout=subprocess.PIPE,
                                      stderr=subprocess.PIPE, env=env) as worker:
                    try:
                        end = time.monotonic() + 10
                        while not marker.exists() or not marker.stat().st_size:
                            self.assertIsNone(worker.poll())
                            self.assertLess(time.monotonic(), end)
                            time.sleep(0.01)
                        self.assertEqual(int(marker.read_text()), worker.pid)
                        self.assertEqual(output.read_bytes(), b'OLD ARTIFACT')
                        contender = self.invoke(mode, source, output)
                        self.assertEqual(contender.returncode, 1)
                        self.assertEqual(json.loads(contender.stderr)['error'], 'busy')
                        os.kill(worker.pid, signal.SIGKILL)
                        stdout, stderr = worker.communicate(timeout=5)
                        self.assertEqual(worker.returncode, -signal.SIGKILL, (stdout, stderr))
                    finally:
                        if worker.poll() is None:
                            worker.kill()
                            worker.communicate(timeout=5)
                self.assertEqual(output.read_bytes(), b'OLD ARTIFACT')
                restarted = self.invoke(mode, source, output)
                self.assertEqual(restarted.returncode, 0, restarted.stderr)
                self.assertEqual(json.loads(restarted.stdout)['size'], self.goal.stat().st_size)
                final = output.read_bytes()
                if mode == 'encode':
                    final, _ = interpret(self.base.read_bytes(), final)
                self.assertEqual(final, self.goal.read_bytes())
                self.assertFalse(list(self.root.glob('.bwp-state/*/stage')))
                print(json.dumps({'mode': mode, 'killed_pid': worker.pid,
                                  'signal_exit': worker.returncode, 'contender': 'busy',
                                  'original_sha256': hashlib.sha256(b'OLD ARTIFACT').hexdigest(),
                                  'recovered_target_sha256': hashlib.sha256(final).hexdigest()}))

    def test_stdin_short_reads_and_missing_eof_deadline(self):
        base = self.base.read_bytes()
        for mode in ('encode', 'apply'):
            data = self.goal.read_bytes() if mode == 'encode' else self.delta.read_bytes()
            output = self.delta if mode == 'encode' else self.output
            with subprocess.Popen(self.argv(mode, '-', output), stdin=subprocess.PIPE,
                                  stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                  env=self.clean_env, bufsize=0) as proc:
                try:
                    for value in data[:9]:
                        proc.stdin.write(bytes([value]))
                        time.sleep(0.005)
                    stdout, stderr = proc.communicate(input=data[9:], timeout=10)
                    self.assertEqual(proc.returncode, 0, stderr)
                    self.assertEqual(json.loads(stdout)['size'], self.goal.stat().st_size)
                finally:
                    if proc.poll() is None:
                        proc.kill()
                        proc.communicate(timeout=5)
            actual = output.read_bytes()
            if mode == 'encode':
                actual, _ = interpret(base, actual)
            self.assertEqual(actual, self.goal.read_bytes())
        self.output.write_bytes(b'old')
        with subprocess.Popen(self.argv('apply', '-', self.output, '--max-seconds', '1'),
                              stdin=subprocess.PIPE, stderr=subprocess.PIPE,
                              env=self.clean_env) as proc:
            try:
                proc.stdin.write(self.delta.read_bytes()[:20])
                proc.stdin.flush()
                self.assertEqual(proc.wait(timeout=4), 1)
                self.assertEqual(json.loads(proc.stderr.read())['error'], 'deadline')
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.communicate(timeout=5)
        self.assertEqual(self.output.read_bytes(), b'old')

    def test_bad_patch_alias_symlink_and_commit_state(self):
        self.output.write_bytes(b'old')
        patch, start = fixture(self.base.read_bytes(), b'A', b'\x03\x01\x01')
        self.delta.write_bytes(patch)
        malformed = self.invoke('apply', self.delta, self.output)
        self.assertEqual(malformed.returncode, 1)
        self.assertEqual(json.loads(malformed.stderr), {'error': 'target_range', 'offset': start + 1})
        self.assertEqual(self.output.read_bytes(), b'old')
        alias = self.root / 'alias'
        os.link(self.base, alias)
        self.assertEqual(json.loads(self.invoke('encode', self.goal, alias).stderr)['error'], 'output_alias')
        alias.unlink()
        alias.symlink_to(self.output)
        self.assertEqual(json.loads(self.invoke('encode', self.goal, alias).stderr)['error'], 'output_type')
        self.delta.write_bytes(encoded(self.base.read_bytes(), self.goal.read_bytes()))
        env = dict(self.clean_env, BWP_TEST_MODE='1', BWP_TEST_DIRSYNC_ERROR='1')
        result = self.invoke('apply', self.delta, self.output, env=env)
        self.assertEqual(result.returncode, 1)
        self.assertEqual(json.loads(result.stderr)['error'], 'commit_uncertain')
        self.assertEqual(self.output.read_bytes(), self.goal.read_bytes())
