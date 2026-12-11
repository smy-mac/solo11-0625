import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time
import unittest

from oracle import interpret
from station_fixtures import (literal_only_patch, nested_patch_artifact1,
                              seeded_streams, window_measurements)

PYTHON = sys.executable or 'python3'


class StationCliTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        basis, extra, art1, art2 = seeded_streams()
        self.basis, self.extra, self.art1, self.art2 = basis, extra, art1, art2
        self.basis_path = self.root / 'basis.bin'
        self.basis_path.write_bytes(basis)
        self.art1_path = self.root / 'art1.bin'
        self.art1_path.write_bytes(art1)
        self.art2_path = self.root / 'art2.bin'
        self.art2_path.write_bytes(art2)
        self.lit_patch = self.root / 'lit.bwp'
        self.lit_patch.write_bytes(literal_only_patch(basis, art1))
        self.nested_patch = self.root / 'nested.bwp'
        self.nested_patch.write_bytes(
            nested_patch_artifact1(basis, extra, art1))
        self.b_patch = self.root / 'art2.bwp'
        self.b_patch.write_bytes(literal_only_patch(basis, art2))
        self.clean_env = {k: v for k, v in os.environ.items()
                          if not k.startswith('BWP_TEST_')}

    def argv(self, source, output, *extra):
        return [PYTHON, '-B', '-m', 'basis_window_patch', 'convert',
                '--basis', str(self.basis_path), '--patch', str(source),
                '--output', str(output), *extra]

    def invoke(self, source, output, *extra, env=None, stdin=None):
        return subprocess.run(self.argv(source, output, *extra),
                              capture_output=True,
                              env=self.clean_env if env is None else env,
                              input=stdin, timeout=30)

    def test_three_fixed_incoming_via_cli(self):
        cases = [(self.lit_patch, self.art1),
                 (self.nested_patch, self.art1),
                 (self.b_patch, self.art2)]
        for patch_path, target in cases:
            with self.subTest(patch=patch_path.name):
                output = self.root / (patch_path.stem + '.out')
                result = self.invoke(patch_path, output)
                self.assertEqual(result.returncode, 0, result.stderr)
                summary = json.loads(result.stdout)
                self.assertEqual(summary['size'], len(target))
                released = output.read_bytes()
                restored, tags = interpret(self.basis, released)
                self.assertEqual(restored, target)
                self.assertNotIn(4, tags)
                for count, span, has_group in window_measurements(released):
                    self.assertLessEqual(count, 3)
                    self.assertLessEqual(span, 4096)
                    self.assertFalse(has_group)

    def test_pipe_input_matches_file_input(self):
        file_out = self.root / 'from-file.bwp'
        pipe_out = self.root / 'from-pipe.bwp'
        first = self.invoke(self.lit_patch, file_out)
        self.assertEqual(first.returncode, 0, first.stderr)
        second = subprocess.run(
            [PYTHON, '-B', '-m', 'basis_window_patch', 'convert',
             '--basis', str(self.basis_path), '--patch', '-',
             '--output', str(pipe_out)],
            input=self.lit_patch.read_bytes(), capture_output=True,
            env=self.clean_env, timeout=30)
        self.assertEqual(second.returncode, 0, second.stderr)
        self.assertEqual(file_out.read_bytes(), pipe_out.read_bytes())

    def test_pipe_held_open_during_chunked_writes_succeeds(self):
        # The writer holds the pipe open while streaming single-byte chunks and
        # only closes after the whole stream tail has been delivered.  The
        # converter must accept that same unseekable input and release exactly
        # the file produced from a regular input file.
        output = self.root / 'held.bwp'
        proc = subprocess.Popen(
            [PYTHON, '-B', '-m', 'basis_window_patch', 'convert',
             '--basis', str(self.basis_path), '--patch', '-',
             '--output', str(output)],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            stderr=subprocess.PIPE, env=self.clean_env, bufsize=0)
        blob = self.lit_patch.read_bytes()
        try:
            for octet in blob[:64]:
                proc.stdin.write(bytes([octet]))
                time.sleep(0.002)
            proc.stdin.write(blob[64:])
            proc.stdin.flush()
        finally:
            proc.stdin.close()
        stderr = proc.stderr.read()
        proc.stderr.close()
        proc.stdout.close()
        self.assertEqual(proc.wait(timeout=15), 0, stderr)
        self.assertEqual(interpret(self.basis, output.read_bytes())[0],
                         self.art1)

    def test_published_file_survives_trailing_data_retry(self):
        output = self.root / 'release.bwp'
        first = self.invoke(self.lit_patch, output)
        self.assertEqual(first.returncode, 0, first.stderr)
        original = output.read_bytes()
        # A trailing-data incoming patch must fail and leave the release intact.
        bad = self.root / 'trailing.bwp'
        bad.write_bytes(self.lit_patch.read_bytes() + b'junk')
        rejected = self.invoke(bad, output)
        self.assertEqual(rejected.returncode, 1)
        self.assertEqual(json.loads(rejected.stderr)['error'], 'trailing')
        self.assertEqual(output.read_bytes(), original)
        # The previously published file still applies at the station.
        check = self.root / 'check.bin'
        applied = subprocess.run(
            [PYTHON, '-B', '-m', 'basis_window_patch', 'apply',
             '--basis', str(self.basis_path), '--patch', str(output),
             '--output', str(check), '--max-depth', '0',
             '--max-window-commands', '3', '--max-command-bytes', '4096'],
            capture_output=True, env=self.clean_env, timeout=30)
        self.assertEqual(applied.returncode, 0, applied.stderr)
        self.assertEqual(check.read_bytes(), self.art1)
        # Re-sending the complete legal incoming patch publishes again.
        resent = self.invoke(self.lit_patch, output)
        self.assertEqual(resent.returncode, 0, resent.stderr)
        self.assertEqual(output.read_bytes(), original)

    def test_kill_before_replace_preserves_old_output_and_restarts(self):
        output = self.root / 'kill.bwp'
        output.write_bytes(b'PREVIOUS RELEASE')
        marker = self.root / 'ready'
        env = dict(self.clean_env, BWP_TEST_MODE='1',
                   BWP_TEST_READY=str(marker))
        argv = self.argv(self.lit_patch, output)
        with subprocess.Popen(argv, stdout=subprocess.PIPE,
                              stderr=subprocess.PIPE, env=env) as worker:
            try:
                end = time.monotonic() + 12
                while not marker.exists() or not marker.stat().st_size:
                    self.assertIsNone(worker.poll())
                    self.assertLess(time.monotonic(), end)
                    time.sleep(0.01)
                self.assertEqual(output.read_bytes(), b'PREVIOUS RELEASE')
                os.kill(worker.pid, signal.SIGKILL)
                worker.communicate(timeout=5)
            finally:
                if worker.poll() is None:
                    worker.kill()
                    worker.communicate(timeout=5)
        self.assertEqual(output.read_bytes(), b'PREVIOUS RELEASE')
        restarted = self.invoke(self.lit_patch, output)
        self.assertEqual(restarted.returncode, 0, restarted.stderr)
        self.assertEqual(interpret(self.basis, output.read_bytes())[0],
                         self.art1)

    def test_same_file_rejection_and_target_mutex(self):
        # Output aliasing the basis (same inode) is rejected.
        alias = self.root / 'basis-alias'
        os.link(self.basis_path, alias)
        result = self.invoke(self.lit_patch, alias)
        self.assertEqual(result.returncode, 1)
        self.assertEqual(json.loads(result.stderr)['error'], 'output_alias')
        # A second convert to the same output path is busy while one is parked.
        output = self.root / 'mutex.bwp'
        marker = self.root / 'mutex.ready'
        env = dict(self.clean_env, BWP_TEST_MODE='1',
                   BWP_TEST_READY=str(marker))
        with subprocess.Popen(self.argv(self.lit_patch, output),
                              stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                              env=env) as holder:
            try:
                end = time.monotonic() + 12
                while not marker.exists():
                    self.assertIsNone(holder.poll())
                    self.assertLess(time.monotonic(), end)
                    time.sleep(0.01)
                contender = self.invoke(self.lit_patch, output)
                self.assertEqual(contender.returncode, 1)
                self.assertEqual(json.loads(contender.stderr)['error'],
                                 'busy')
                os.kill(holder.pid, signal.SIGKILL)
                holder.communicate(timeout=5)
            finally:
                if holder.poll() is None:
                    holder.kill()
                    holder.communicate(timeout=5)


if __name__ == '__main__':
    unittest.main()
