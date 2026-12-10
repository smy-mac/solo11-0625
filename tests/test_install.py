"""Real-file, real-subprocess regression checks for in-place BWP install.

Covers: inode/device preservation, hard links and pre-opened descriptors,
every required rejection class with patch offsets, the late wrong-tail then
legal follow-up sequence, distinguishable ``busy`` contention for both
entries, double SIGKILL recovery (including a kill during recovery), the
committed-boundary promise, recovery without the patch, the 1 MiB staging
budget rejection, and a legal install after recovery.
"""
import hashlib
import io
import json
import os
from pathlib import Path
import random
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import unittest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / 'tests'))

from basis_window_patch import encode  # noqa: E402
from oracle import fixture, pack_integer  # noqa: E402

WINDOW = 65536
PY = sys.executable or shutil.which('python3') or '/usr/bin/python3'
MODULE = [PY, '-B', '-m', 'basis_window_patch']
BIN_INSTALL = str(ROOT / 'bin' / 'bwp-install')
BIN_RECOVER = str(ROOT / 'bin' / 'bwp-recover')


def sha(data):
    return hashlib.sha256(data).hexdigest()


def make_fixture(directory, seed=20240610, size=2 * WINDOW + 777):
    """Deterministic equal-length base/target with several edited windows."""
    rng = random.Random(seed)
    base = rng.randbytes(size)
    target = bytearray(base)
    # Full-window replacement at index 1 (random, incompressible).
    target[WINDOW:2 * WINDOW] = rng.randbytes(WINDOW)
    # Partial edit inside the short final window (index 2).
    tail = size - 2 * WINDOW
    target[2 * WINDOW:2 * WINDOW + min(64, tail)] = rng.randbytes(min(64, tail))
    # A repeated run that forces target-overlap commands in the encoder.
    target[1000:1000 + 4096] = b'R3p34t!!' * 512  # 8 bytes * 512 = 4096
    return bytes(base), bytes(target)


def encode_patch(base, target):
    out = io.BytesIO()
    meta = encode(io.BytesIO(base), io.BytesIO(target), out)
    return out.getvalue(), meta


def env_for(**extra):
    env = {k: v for k, v in os.environ.items() if not k.startswith('BWP_TEST_')}
    env['PYTHONPATH'] = str(ROOT)
    env.update(extra)
    return env


class Cli:
    def __init__(self, testcase, directory):
        self.tc = testcase
        self.dir = Path(directory)

    def run(self, args, *, env=None, timeout=30, executable=None):
        cmd = ([executable] if executable else MODULE) + list(args)
        return subprocess.run(cmd, cwd=str(ROOT), env=env or env_for(),
                              capture_output=True, timeout=timeout)

    def install(self, artifact, patch, *extra, env=None, executable=None):
        return self.run(['install', '--artifact', str(artifact),
                          '--patch', str(patch), *extra], env=env,
                         executable=executable)

    def recover(self, artifact, *extra, env=None, executable=None):
        return self.run(['recover', '--artifact', str(artifact), *extra],
                        env=env, executable=executable)

    def launch(self, args, env, *, executable=None):
        cmd = ([executable] if executable else MODULE) + list(args)
        proc = subprocess.Popen(cmd, cwd=str(ROOT), env=env,
                               stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        self.tc.addCleanup(self._kill_if_alive, proc)
        return proc

    @staticmethod
    def _kill_if_alive(proc):
        if proc.poll() is None:
            proc.kill()
            try:
                proc.communicate(timeout=5)
            except Exception:
                pass

    def wait_marker(self, path, proc=None, timeout=20):
        marker = Path(path)
        end = time.monotonic() + timeout
        while True:
            try:
                text = marker.read_text(encoding='ascii').strip()
            except OSError:
                text = ''
            if text:
                return text
            if proc is not None and proc.poll() is not None:
                out, err = proc.communicate(timeout=5)
                raise AssertionError(
                    f'worker exited {proc.returncode} before marker; '
                    f'stdout={out!r} stderr={err.decode(errors="replace")!r}')
            if time.monotonic() > end:
                raise AssertionError(f'marker timeout: {marker}')
            time.sleep(0.002)

    def kill(self, proc):
        proc.kill()
        out, err = proc.communicate(timeout=10)
        self.tc.assertEqual(proc.returncode, -signal.SIGKILL,
                            err.decode(errors='replace'))
        return out, err


def stderr_json(result):
    return json.loads(result.stderr.decode())


def stdout_json(result):
    return json.loads(result.stdout.decode())


class InstallBehaviorTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix='bwp-install-test-')
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.cli = Cli(self, self.root)
        self.base, self.target = make_fixture(self.root)
        self.artifact = self.root / 'artifact'
        self.artifact.write_bytes(self.base)
        self.patch_bytes, self.meta = encode_patch(self.base, self.target)
        self.patch = self.root / 'update.bwp'
        self.patch.write_bytes(self.patch_bytes)
        self.hardlink = self.root / 'hardlink'
        os.link(self.artifact, self.hardlink)
        self.reader_fd = os.open(self.artifact, os.O_RDONLY)
        self.addCleanup(lambda: os.close(self.reader_fd) if self.reader_fd >= 0 else None)
        self.before = os.stat(self.artifact)

    def reread_fd(self):
        os.lseek(self.reader_fd, 0, os.SEEK_SET)
        chunks = []
        while True:
            part = os.read(self.reader_fd, 1 << 20)
            if not part:
                break
            chunks.append(part)
        return b''.join(chunks)

    def test_success_preserves_identity_and_all_read_views(self):
        # Exercise the shipped executable wrapper (it already selects install).
        result = self.cli.run(['--artifact', str(self.artifact),
                               '--patch', str(self.patch)],
                              executable=BIN_INSTALL)
        self.assertEqual(result.returncode, 0, result.stderr.decode())
        report = stdout_json(result)
        self.assertEqual(report['version'], 'new')
        self.assertEqual(report['sha256'], sha(self.target))
        self.assertEqual(report['size'], len(self.target))
        after = os.stat(self.artifact)
        self.assertEqual((after.st_dev, after.st_ino),
                         (self.before.st_dev, self.before.st_ino))
        self.assertEqual(self.artifact.read_bytes(), self.target)
        self.assertEqual(self.hardlink.read_bytes(), self.target)
        self.assertEqual(self.reread_fd(), self.target)
        # A brand-new reader through the original path sees the same bytes.
        with open(self.artifact, 'rb') as handle:
            self.assertEqual(handle.read(), self.target)
        # Recovery is a no-op reporting the committed new version, twice.
        for _ in range(2):
            rec = self.cli.recover(self.artifact)
            self.assertEqual(rec.returncode, 0, rec.stderr.decode())
            body = stdout_json(rec)
            self.assertTrue(body['noop'])
            self.assertEqual(body['version'], 'new')
            self.assertEqual(body['sha256'], sha(self.target))
        self.assertEqual(self.artifact.read_bytes(), self.target)
        # Journal is gone; only the lock and state record remain.
        state_dir = self.root / '.bwp-state' / 'artifact'
        names = sorted(p.name for p in state_dir.iterdir())
        self.assertEqual(names, ['lock', 'state.json'])

    def test_positional_form_and_module_entry(self):
        result = self.cli.run(['install', str(self.artifact), str(self.patch)])
        self.assertEqual(result.returncode, 0, result.stderr.decode())
        self.assertEqual(self.artifact.read_bytes(), self.target)

    def test_rejection_classes_and_offsets_leave_artifact(self):
        def reject(blob, category, offset=None, artifact=None, patch_name='bad.bwp',
                   expected=None):
            path = self.root / patch_name
            path.write_bytes(blob)
            target_artifact = artifact or self.artifact
            expected_bytes = self.base if expected is None else expected
            result = self.cli.install(target_artifact, path)
            self.assertNotEqual(result.returncode, 0)
            body = stderr_json(result)
            self.assertEqual(body['error'], category, (blob[:8], body))
            if offset is not None:
                self.assertEqual(body['offset'], offset, body)
            self.assertEqual(target_artifact.read_bytes(), expected_bytes)
            self.assertEqual(sha(target_artifact.read_bytes()), sha(expected_bytes))

        # Bad magic at byte zero.
        reject(b'X' + self.patch_bytes[1:], 'magic', 0)
        # Wrong version byte.
        reject(self.patch_bytes[:3] + b'\x02' + self.patch_bytes[4:], 'version', 3)
        # Basis mismatch: patch built for a different same-length base.
        other = random.Random(7).randbytes(len(self.base))
        wrong_basis_patch, _ = encode_patch(other, self.target)
        wb_path = self.root / 'wrong-basis.bwp'
        wb_path.write_bytes(wrong_basis_patch)
        wb = self.cli.install(self.artifact, wb_path)
        self.assertEqual(wb.returncode, 1)
        body = stderr_json(wb)
        self.assertEqual(body['error'], 'basis_mismatch')
        self.assertIsInstance(body['offset'], int)
        self.assertEqual(self.artifact.read_bytes(), self.base)
        # Length mismatch: basis matches the artifact, target length differs.
        longer_target = self.base + b'X' * 16
        length_patch, _ = encode_patch(self.base, longer_target)
        from basis_window_patch.install import target_length_offset
        reject(length_patch, 'length_mismatch',
               target_length_offset(len(self.base)), patch_name='length.bwp')
        # Truncated stream: offset is the number of bytes received at EOF.
        cut = len(self.patch_bytes) // 3
        reject(self.patch_bytes[:cut], 'truncated', cut, patch_name='trunc.bwp')
        # Trailing data: offset is the first extra byte.
        reject(self.patch_bytes + b'junk', 'trailing', len(self.patch_bytes),
               patch_name='trail.bwp')
        # Wrong final target-digest byte (the "late wrong tail summary").
        bad_tail = bytearray(self.patch_bytes)
        bad_tail[-1] ^= 0x01
        reject(bytes(bad_tail), 'target_digest', len(self.patch_bytes) - 1,
               patch_name='badtail.bwp')
        # Corrupt a window CRC with a recomputed-structure fixture.
        tiny_artifact = self.root / 'tiny'
        tiny_artifact.write_bytes(b'abc')
        literal_cmd = b'\x01\x03ABD'
        crc_patch, first_command = fixture(b'abc', b'ABD', literal_cmd)
        crc_offset = first_command + len(literal_cmd)  # CRC field starts here
        corrupted = bytearray(crc_patch)
        corrupted[crc_offset] ^= 0xFF
        reject(bytes(corrupted), 'crc', crc_offset, artifact=tiny_artifact,
               patch_name='crc.bwp', expected=b'abc')
        # Illegal command tag at the tag byte (command area must be >= 3).
        bad_cmd_patch, cmd_start = fixture(self.base, b'X', b'\x09\x00\x00')
        reject(bad_cmd_patch, 'command', cmd_start, patch_name='cmd.bwp')
        # Non-regular patch input.
        directory_patch = self.root / 'patchdir'
        directory_patch.mkdir()
        result = self.cli.install(self.artifact, directory_patch)
        self.assertEqual(stderr_json(result)['error'], 'input_type')
        self.assertEqual(self.artifact.read_bytes(), self.base)

    def test_late_bad_tail_then_legal_followup(self):
        # First successful install of the prepared fixture (base -> target).
        ok = self.cli.install(self.artifact, self.patch)
        self.assertEqual(ok.returncode, 0, ok.stderr.decode())
        self.assertEqual(self.artifact.read_bytes(), self.target)
        # Build a follow-up bound to the installed version, then corrupt its
        # final target digest and deliver it late.
        rng = random.Random(99)
        follow = bytearray(self.target)
        follow[5000:5064] = rng.randbytes(64)
        follow[WINDOW + 12:WINDOW + 80] = rng.randbytes(68)
        follow_patch, _ = encode_patch(self.target, bytes(follow))
        bad = bytearray(follow_patch)
        bad[-32] ^= 0x80  # first byte of the final target SHA-256 field
        bad_path = self.root / 'follow-bad.bwp'
        bad_path.write_bytes(bytes(bad))
        rejected = self.cli.install(self.artifact, bad_path)
        self.assertEqual(rejected.returncode, 1)
        body = stderr_json(rejected)
        self.assertEqual(body['error'], 'target_digest')
        self.assertEqual(body['offset'], len(follow_patch) - 32)
        self.assertEqual(self.artifact.read_bytes(), self.target)
        state = json.loads((self.root / '.bwp-state' / 'artifact' / 'state.json').read_text())
        self.assertEqual(state['phase'], 'committed')
        self.assertEqual(state['new_sha256'], sha(self.target))
        # The legal follow-up then installs on top of the preserved version.
        good_path = self.root / 'follow-good.bwp'
        good_path.write_bytes(follow_patch)
        accepted = self.cli.install(self.artifact, good_path)
        self.assertEqual(accepted.returncode, 0, accepted.stderr.decode())
        self.assertEqual(stdout_json(accepted)['sha256'], sha(bytes(follow)))
        self.assertEqual(self.artifact.read_bytes(), bytes(follow))
        self.assertEqual(self.hardlink.read_bytes(), bytes(follow))

    def test_contention_returns_busy_for_both_entries(self):
        marker = self.root / 'install-ready'
        env = env_for(BWP_TEST_MODE='1', BWP_TEST_READY=str(marker))
        worker = self.cli.launch(['install', '--artifact', str(self.artifact),
                                  '--patch', str(self.patch)], env)
        try:
            pid_text = self.cli.wait_marker(marker, worker)
            self.assertEqual(int(pid_text), worker.pid)
            # Lock is held: competing install and recover both get busy.
            for args in (['install', '--artifact', str(self.artifact),
                          '--patch', str(self.patch)],
                         ['recover', '--artifact', str(self.artifact)]):
                contender = self.cli.run(args)
                self.assertEqual(contender.returncode, 1)
                self.assertEqual(stderr_json(contender)['error'], 'busy')
            # No artifact byte changed while the owner was active.
            self.assertEqual(self.artifact.read_bytes(), self.base)
        finally:
            if worker.poll() is None:
                self.cli.kill(worker)
        # Killed owner left an accepted (pre-journal) state; recover resolves.
        rec = self.cli.recover(self.artifact)
        self.assertEqual(rec.returncode, 0, rec.stderr.decode())
        body = stdout_json(rec)
        self.assertEqual(body['version'], 'old')
        self.assertEqual(self.artifact.read_bytes(), self.base)
        # A legal install now succeeds against the restored old version.
        again = self.cli.install(self.artifact, self.patch)
        self.assertEqual(again.returncode, 0, again.stderr.decode())
        self.assertEqual(self.artifact.read_bytes(), self.target)

    def test_recover_contention_while_recovery_active(self):
        hooks = self.root / 'hooks-rec-contention'
        hooks.mkdir()
        env = env_for(BWP_TEST_MODE='1', BWP_TEST_HOOKS_DIR=str(hooks),
                      BWP_TEST_HOOK_HOLD='install_first_write')
        worker = self.cli.launch(['install', '--artifact', str(self.artifact),
                                  '--patch', str(self.patch)], env)
        self.cli.wait_marker(hooks / 'install_first_write.ready', worker)
        self.cli.kill(worker)
        self.assertNotEqual(self.artifact.read_bytes(), self.base)
        # Now park a recovery at its start barrier via BWP_TEST_READY.
        marker = self.root / 'recover-ready'
        rec_env = env_for(BWP_TEST_MODE='1', BWP_TEST_READY=str(marker))
        rec_worker = self.cli.launch(['recover', '--artifact', str(self.artifact)],
                                     rec_env)
        try:
            self.cli.wait_marker(marker, rec_worker)
            busy_install = self.cli.install(self.artifact, self.patch)
            busy_recover = self.cli.recover(self.artifact)
            self.assertEqual(stderr_json(busy_install)['error'], 'busy')
            self.assertEqual(stderr_json(busy_recover)['error'], 'busy')
        finally:
            if rec_worker.poll() is None:
                self.cli.kill(rec_worker)
        final = self.cli.recover(self.artifact)
        self.assertEqual(final.returncode, 0, final.stderr.decode())
        self.assertEqual(stdout_json(final)['version'], 'old')
        self.assertEqual(self.artifact.read_bytes(), self.base)

    def test_double_interruption_recovery_and_next_install(self):
        hooks_i = self.root / 'hooks-install'
        hooks_r = self.root / 'hooks-recover'
        hooks_i.mkdir()
        hooks_r.mkdir()
        env_i = env_for(BWP_TEST_MODE='1', BWP_TEST_HOOKS_DIR=str(hooks_i),
                        BWP_TEST_HOOK_HOLD='install_first_write')
        worker = self.cli.launch(['install', '--artifact', str(self.artifact),
                                  '--patch', str(self.patch)], env_i)
        self.cli.wait_marker(hooks_i / 'install_first_write.ready', worker)
        self.cli.kill(worker)
        self.assertNotEqual(self.artifact.read_bytes(), self.base)
        state_dir = self.root / '.bwp-state' / 'artifact'
        self.assertTrue((state_dir / 'journal').exists())
        inode = self.before.st_ino
        # Recovery must not depend on the caller patch: remove it.
        self.patch.unlink()

        env_r = env_for(BWP_TEST_MODE='1', BWP_TEST_HOOKS_DIR=str(hooks_r),
                        BWP_TEST_HOOK_HOLD='recover_first_write')
        rec1 = self.cli.launch(['recover', '--artifact', str(self.artifact)], env_r)
        self.cli.wait_marker(hooks_r / 'recover_first_write.ready', rec1)
        self.cli.kill(rec1)
        self.assertTrue((state_dir / 'journal').exists())

        rec2 = self.cli.recover(self.artifact)
        self.assertEqual(rec2.returncode, 0, rec2.stderr.decode())
        body = stdout_json(rec2)
        self.assertEqual(body['status'], 'recovered')
        self.assertEqual(body['version'], 'old')
        self.assertFalse(body['noop'])
        self.assertEqual(body['sha256'], sha(self.base))
        self.assertEqual(self.artifact.read_bytes(), self.base)
        self.assertEqual(os.stat(self.artifact).st_ino, inode)
        # Repeated recovery is a no-op.
        rec3 = self.cli.recover(self.artifact)
        body3 = stdout_json(rec3)
        self.assertTrue(body3['noop'])
        self.assertEqual(body3['version'], 'old')
        self.assertEqual(self.artifact.read_bytes(), self.base)
        # The next legal incoming patch binds to the restored old version.
        next_patch = self.root / 'next.bwp'
        next_patch.write_bytes(self.patch_bytes)
        nxt = self.cli.install(self.artifact, next_patch)
        self.assertEqual(nxt.returncode, 0, nxt.stderr.decode())
        self.assertEqual(self.artifact.read_bytes(), self.target)
        self.assertEqual(os.stat(self.artifact).st_ino, inode)

    def test_kill_after_commit_boundary_honours_new_version(self):
        hooks = self.root / 'hooks-commit'
        hooks.mkdir()
        env = env_for(BWP_TEST_MODE='1', BWP_TEST_HOOKS_DIR=str(hooks),
                      BWP_TEST_HOOK_HOLD='install_committed')
        worker = self.cli.launch(['install', '--artifact', str(self.artifact),
                                  '--patch', str(self.patch)], env)
        self.cli.wait_marker(hooks / 'install_committed.ready', worker)
        self.cli.kill(worker)
        # The promise record is durable and the bytes are already the new one.
        self.assertEqual(self.artifact.read_bytes(), self.target)
        rec = self.cli.recover(self.artifact)
        self.assertEqual(rec.returncode, 0, rec.stderr.decode())
        body = stdout_json(rec)
        self.assertTrue(body['noop'])
        self.assertEqual(body['version'], 'new')
        self.assertEqual(body['sha256'], sha(self.target))
        again = self.cli.recover(self.artifact)
        self.assertTrue(stdout_json(again)['noop'])
        self.assertEqual(self.artifact.read_bytes(), self.target)

    def test_staging_budget_rejection_before_artifact_change(self):
        # 17 full random windows => undo journal ~1.11 MiB > 1 MiB budget.
        big_size = 17 * WINDOW
        rng = random.Random(31337)
        big_base = rng.randbytes(big_size)
        big_target = rng.randbytes(big_size)  # every window differs
        big_artifact = self.root / 'big-artifact'
        big_artifact.write_bytes(big_base)
        big_patch_bytes, _ = encode_patch(big_base, big_target)
        big_patch = self.root / 'big.bwp'
        big_patch.write_bytes(big_patch_bytes)
        before = os.stat(big_artifact)
        result = self.cli.install(big_artifact, big_patch)
        self.assertEqual(result.returncode, 1)
        body = stderr_json(result)
        self.assertEqual(body['error'], 'staging_limit')
        self.assertIsNone(body['offset'])
        self.assertEqual(big_artifact.read_bytes(), big_base)
        after = os.stat(big_artifact)
        self.assertEqual((after.st_dev, after.st_ino), (before.st_dev, before.st_ino))
        state_dir = self.root / '.bwp-state' / 'big-artifact'
        self.assertFalse((state_dir / 'state.json').exists())
        self.assertFalse((state_dir / 'journal').exists())

    def test_recover_on_unmanaged_artifact_is_noop(self):
        plain = self.root / 'plain'
        plain.write_bytes(b'unchanged')
        result = self.cli.recover(plain)
        self.assertEqual(result.returncode, 0, result.stderr.decode())
        body = stdout_json(result)
        self.assertTrue(body['noop'])
        self.assertEqual(plain.read_bytes(), b'unchanged')

    def test_identity_patch_installs_as_new_commit_without_journal(self):
        tiny = self.root / 'tiny-identity'
        tiny.write_bytes(b'abcdefgh')
        patch_bytes, _ = encode_patch(b'abcdefgh', b'abcdefgh')
        patch = self.root / 'identity.bwp'
        patch.write_bytes(patch_bytes)
        before = os.stat(tiny)
        result = self.cli.install(tiny, patch)
        self.assertEqual(result.returncode, 0, result.stderr.decode())
        report = stdout_json(result)
        self.assertEqual(report['version'], 'new')
        self.assertEqual(report['changed_windows'], [])
        self.assertEqual(tiny.read_bytes(), b'abcdefgh')
        after = os.stat(tiny)
        self.assertEqual((after.st_dev, after.st_ino), (before.st_dev, before.st_ino))
        state_dir = self.root / '.bwp-state' / 'tiny-identity'
        self.assertFalse((state_dir / 'journal').exists())
        rec = self.cli.recover(tiny)
        body = stdout_json(rec)
        self.assertTrue(body['noop'])
        self.assertEqual(body['version'], 'new')

    def test_recovery_wrapper_executable(self):
        # Create an interrupted install with the hold hook, then recover via
        # the shipped executable wrapper in a fresh process.
        hooks = self.root / 'hooks-api'
        hooks.mkdir()
        env = env_for(BWP_TEST_MODE='1', BWP_TEST_HOOKS_DIR=str(hooks),
                      BWP_TEST_HOOK_HOLD='install_first_write')
        worker = self.cli.launch(['install', '--artifact', str(self.artifact),
                                  '--patch', str(self.patch)], env)
        self.cli.wait_marker(hooks / 'install_first_write.ready', worker)
        self.cli.kill(worker)
        result = subprocess.run([BIN_RECOVER, str(self.artifact)],
                                capture_output=True, timeout=30,
                                env=env_for())
        self.assertEqual(result.returncode, 0, result.stderr.decode())
        body = stdout_json(result)
        self.assertEqual(body['version'], 'old')
        self.assertFalse(body['noop'])
        self.assertEqual(self.artifact.read_bytes(), self.base)


if __name__ == '__main__':
    unittest.main(verbosity=2)
