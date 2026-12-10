"""Offline acceptance for in-place BWP v1 install/recover.

Reproduces the station's fixed incoming workload exactly:

* seeds 69731 and 69732, each ``random.Random(seed)``;
* first draw 2 MiB of basis bytes;
* then four sequential 65536-byte draws replacing artifact windows
  zero-based 1, 7, 16 and 29;
* the patch is produced with the existing :func:`basis_window_patch.encode`.

Runs one warm-up round plus three measured rounds per seed, each in an
independent directory, serially (the same-artifact contention check is the
only concurrent case).  Every install, rejection and interrupted-recovery
subprocess is sampled for the sum of logical lengths of coexisting private
regular files (state directory plus open deleted/state fds of the child),
and the maximum peak across all measured runs must stay at or below
``STAGING_BUDGET`` (1 MiB).

Final stdout is one JSON report line; human progress goes to stderr.
"""
import argparse
import hashlib
import io
import json
import os
from pathlib import Path
import platform
import random
import shutil
import signal
import stat
import subprocess
import sys
import tempfile
import threading
import time
import traceback

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from basis_window_patch import encode  # noqa: E402
from basis_window_patch.state import STAGING_BUDGET  # noqa: E402

SEEDS = (69731, 69732)
BASE_BYTES = 2 * 1024 * 1024
WINDOW = 65536
EDIT_WINDOWS = (1, 7, 16, 29)
PY = sys.executable or shutil.which('python3') or '/usr/bin/python3'
MODULE_CMD = [PY, '-B', '-m', 'basis_window_patch']


def log(message):
    print(f'[verify-install] {message}', file=sys.stderr, flush=True)


def sha256_file(path):
    digest = hashlib.sha256()
    with open(path, 'rb') as handle:
        for block in iter(lambda: handle.read(1 << 20), b''):
            digest.update(block)
    return digest.hexdigest()


def cgroup_value(*names):
    for name in names:
        try:
            return Path('/sys/fs/cgroup', name).read_text().strip()
        except OSError:
            continue
    return 'unknown'


def environment_report():
    page = os.sysconf('SC_PAGE_SIZE') if hasattr(os, 'sysconf') else 4096
    pages = os.sysconf('SC_PHYS_PAGES') if hasattr(os, 'sysconf') else 0
    return {
        'python': platform.python_version(),
        'platform': platform.platform(),
        'cpu_count': os.cpu_count(),
        'memory_bytes_host': pages * page,
        'cgroup_cpu_max': cgroup_value('cpu.max', 'cpu/cpu.cfs_quota_us'),
        'cgroup_memory_max': cgroup_value('memory.max', 'memory/memory.limit_in_bytes'),
        'cgroup_pids_max': cgroup_value('pids.max', 'pids/pids.max'),
        'budget_bytes': STAGING_BUDGET,
    }


# ---------------------------------------------------------------------------
# Fixtures (exact specification sequence)
# ---------------------------------------------------------------------------

def build_seed_fixture(seed, directory):
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    rng = random.Random(seed)
    base = rng.randbytes(BASE_BYTES)
    target = bytearray(base)
    replacement_hashes = {}
    for window_index in EDIT_WINDOWS:
        chunk = rng.randbytes(WINDOW)  # same RNG instance, sequential draws
        target[window_index * WINDOW:(window_index + 1) * WINDOW] = chunk
        replacement_hashes[window_index] = hashlib.sha256(chunk).hexdigest()
    patch_path = directory / 'seed.bwp'
    with open(patch_path, 'wb') as handle:
        metadata = encode(io.BytesIO(base), io.BytesIO(bytes(target)), handle)
    base_path = directory / 'base.bin'
    target_path = directory / 'target.bin'
    base_path.write_bytes(base)
    target_path.write_bytes(bytes(target))
    return {
        'seed': seed,
        'base_path': base_path,
        'target_path': target_path,
        'patch_path': patch_path,
        'base_sha256': hashlib.sha256(base).hexdigest(),
        'target_sha256': metadata.sha256,
        'replacement_sha256': replacement_hashes,
        'patch_bytes': patch_path.stat().st_size,
    }


def build_followup(directory, current_artifact, current_bytes, seed, round_no):
    """Deterministic legal follow-up editing window 5 (untouched by the seed)."""
    rng = random.Random(seed * 1000003 + round_no + 17)
    new_window = rng.randbytes(WINDOW)
    updated = bytearray(current_bytes)
    updated[5 * WINDOW:(6 * WINDOW)] = new_window
    patch_path = directory / 'follow.bwp'
    with open(patch_path, 'wb') as handle:
        meta = encode(io.BytesIO(current_bytes), io.BytesIO(bytes(updated)), handle)
    bad_path = directory / 'follow-bad-tail.bwp'
    blob = bytearray(patch_path.read_bytes())
    blob[-1] ^= 0x01  # flip the final byte of the target SHA-256 summary
    bad_path.write_bytes(bytes(blob))
    return {
        'good_patch': patch_path,
        'bad_patch': bad_path,
        'target_sha256': meta.sha256,
        'bad_offset': len(blob) - 1,
    }


# ---------------------------------------------------------------------------
# Staging peak meter
# ---------------------------------------------------------------------------

class StagingMeter:
    """Union logical lengths of private regular files attributed to one child."""

    def __init__(self, state_dir):
        self.state_dir = Path(state_dir)
        self.pid = None
        self.peak = 0
        self._stop = threading.Event()
        self._thread = None

    def census(self):
        files = {}
        if self.state_dir.exists():
            for path in self.state_dir.rglob('*'):
                try:
                    info = path.lstat()
                except OSError:
                    continue
                if stat.S_ISREG(info.st_mode):
                    files[(info.st_dev, info.st_ino)] = info.st_size
        if self.pid is not None:
            fd_dir = Path(f'/proc/{self.pid}/fd')
            try:
                names = os.listdir(fd_dir)
            except OSError:
                names = []
            for name in names:
                fd_path = fd_dir / name
                try:
                    info = os.stat(fd_path)
                    link = os.readlink(fd_path)
                except OSError:
                    continue
                if not stat.S_ISREG(info.st_mode):
                    continue
                link_text = os.fsdecode(link)
                if '.bwp-state' in link_text or link_text.endswith('(deleted)'):
                    files[(info.st_dev, info.st_ino)] = info.st_size
        return sum(files.values())

    def sample(self):
        total = self.census()
        if total > self.peak:
            self.peak = total
        return total

    def _loop(self):
        while not self._stop.is_set():
            try:
                self.sample()
            except Exception:
                pass
            self._stop.wait(0.001)

    def start(self, pid):
        self.pid = pid
        self.sample()
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self._thread.start()

    def stop(self):
        self._stop.set()
        if self._thread is not None:
            self._thread.join(timeout=5)
        self.sample()  # final census (journal may already be cleaned up)
        return self.peak


def child_env(**overrides):
    env = {k: v for k, v in os.environ.items() if not k.startswith('BWP_TEST_')}
    env['PYTHONPATH'] = str(ROOT)
    env.update(overrides)
    return env


def wait_marker(marker, proc, timeout=30):
    marker = Path(marker)
    end = time.monotonic() + timeout
    while True:
        try:
            if marker.stat().st_size > 0:
                return
        except OSError:
            pass
        if proc.poll() is not None:
            out, err = proc.communicate(timeout=5)
            raise RuntimeError(f'worker exited {proc.returncode}; '
                               f'stderr={err.decode(errors="replace")[:500]}')
        if time.monotonic() > end:
            raise TimeoutError(f'marker timeout: {marker}')
        time.sleep(0.002)


def run_cli(args, state_dir, *, env=None, timeout=120, meter=True):
    """Run a CLI subprocess with staging metering; return a result dict."""
    meter_obj = StagingMeter(state_dir) if meter else None
    proc = subprocess.Popen(MODULE_CMD + list(args), cwd=str(ROOT),
                            env=env or child_env(),
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    if meter_obj is not None:
        meter_obj.start(proc.pid)
    try:
        stdout, stderr = proc.communicate(timeout=timeout)
    except subprocess.TimeoutExpired:
        proc.kill()
        stdout, stderr = proc.communicate()
        raise
    finally:
        peak = meter_obj.stop() if meter_obj is not None else 0
    record = {
        'argv': list(args),
        'returncode': proc.returncode,
        'stdout': stdout.decode(errors='replace'),
        'stderr': stderr.decode(errors='replace'),
        'peak_staging_bytes': peak,
    }
    try:
        record['json'] = json.loads(record['stdout'])
    except ValueError:
        record['json'] = None
    try:
        record['error_json'] = json.loads(record['stderr'])
    except ValueError:
        record['error_json'] = None
    return record


def run_killed_at_hook(args, state_dir, hooks_dir, hold_name, marker_name,
                       env_extra=None, timeout=60):
    """Launch with a hold hook, wait for the marker, census, then SIGKILL."""
    hooks_dir = Path(hooks_dir)
    hooks_dir.mkdir(parents=True, exist_ok=True)
    env = child_env(BWP_TEST_MODE='1', BWP_TEST_HOOKS_DIR=str(hooks_dir),
                    BWP_TEST_HOOK_HOLD=hold_name, **(env_extra or {}))
    meter_obj = StagingMeter(state_dir)
    proc = subprocess.Popen(MODULE_CMD + list(args), cwd=str(ROOT), env=env,
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    meter_obj.start(proc.pid)
    try:
        wait_marker(hooks_dir / f'{marker_name}.ready', proc, timeout=timeout)
        marker_peak = meter_obj.sample()
        os.kill(proc.pid, signal.SIGKILL)
        stdout, stderr = proc.communicate(timeout=10)
        kill_rc = proc.returncode
    finally:
        peak = meter_obj.stop()
    return {
        'returncode': kill_rc,
        'stderr': stderr.decode(errors='replace'),
        'peak_staging_bytes': max(peak, marker_peak),
        'marker_census_bytes': marker_peak,
    }


def check(condition, name, checks, detail=None):
    checks.append({'name': name, 'passed': bool(condition), 'detail': detail})
    if not condition:
        raise AssertionError(f'check failed: {name} {detail or ""}')


# ---------------------------------------------------------------------------
# Scenarios
# ---------------------------------------------------------------------------

def scenario_install(seed_info, scen_dir, checks, label):
    scen_dir = Path(scen_dir)
    scen_dir.mkdir(parents=True, exist_ok=True)
    artifact = scen_dir / 'artifact'
    shutil.copyfile(seed_info['base_path'], artifact)
    state_dir = scen_dir / '.bwp-state' / 'artifact'
    # Reader that keeps an fd open across the install; plus a hard link.
    reader_fd = os.open(artifact, os.O_RDONLY)
    link = scen_dir / 'hardlink'
    os.link(artifact, link)
    before = os.stat(artifact)
    try:
        result = run_cli(['install', '--artifact', str(artifact),
                          '--patch', str(seed_info['patch_path'])], state_dir)
        check(result['returncode'] == 0, f'{label}: install rc0', checks,
              result['stderr'][:300])
        report = result['json']
        check(report and report['version'] == 'new'
              and report['sha256'] == seed_info['target_sha256'],
              f'{label}: install report matches target', checks, report)
        after = os.stat(artifact)
        check((after.st_dev, after.st_ino) == (before.st_dev, before.st_ino),
              f'{label}: dev/inode unchanged', checks,
              {'before': (before.st_dev, before.st_ino),
               'after': (after.st_dev, after.st_ino)})
        check(sha256_file(artifact) == seed_info['target_sha256'],
              f'{label}: artifact bytes are new', checks)
        check(sha256_file(link) == seed_info['target_sha256'],
              f'{label}: hardlink sees new bytes', checks)
        os.lseek(reader_fd, 0, os.SEEK_SET)
        reader_hash = hashlib.sha256()
        while True:
            part = os.read(reader_fd, 1 << 20)
            if not part:
                break
            reader_hash.update(part)
        check(reader_hash.hexdigest() == seed_info['target_sha256'],
              f'{label}: pre-open fd re-reads new bytes', checks)
        return result['peak_staging_bytes']
    finally:
        os.close(reader_fd)


def scenario_reject(seed_info, scen_dir, seed, round_no, checks, label):
    scen_dir = Path(scen_dir)
    scen_dir.mkdir(parents=True, exist_ok=True)
    artifact = scen_dir / 'artifact'
    shutil.copyfile(seed_info['base_path'], artifact)
    state_dir = scen_dir / '.bwp-state' / 'artifact'
    peaks = []
    first = run_cli(['install', '--artifact', str(artifact),
                     '--patch', str(seed_info['patch_path'])], state_dir)
    check(first['returncode'] == 0, f'{label}: baseline install rc0', checks,
          first['stderr'][:300])
    peaks.append(first['peak_staging_bytes'])
    current = seed_info['target_path'].read_bytes()
    follow = build_followup(scen_dir, artifact, current, seed, round_no)
    bad = run_cli(['install', '--artifact', str(artifact),
                   '--patch', str(follow['bad_patch'])], state_dir)
    peaks.append(bad['peak_staging_bytes'])
    check(bad['returncode'] == 1, f'{label}: bad tail rejected', checks)
    err = bad['error_json']
    check(err and err['error'] == 'target_digest'
          and err['offset'] == follow['bad_offset'],
          f'{label}: wrong tail summary category/offset', checks, err)
    check(sha256_file(artifact) == seed_info['target_sha256'],
          f'{label}: rejected patch leaves installed artifact', checks)
    good = run_cli(['install', '--artifact', str(artifact),
                    '--patch', str(follow['good_patch'])], state_dir)
    peaks.append(good['peak_staging_bytes'])
    check(good['returncode'] == 0, f'{label}: legal follow-up installs', checks,
          good['stderr'][:300])
    check(good['json']['sha256'] == follow['target_sha256'],
          f'{label}: follow-up bytes verified', checks)
    return max(peaks)


def scenario_interrupt(seed_info, scen_dir, checks, label):
    scen_dir = Path(scen_dir)
    scen_dir.mkdir(parents=True, exist_ok=True)
    artifact = scen_dir / 'artifact'
    shutil.copyfile(seed_info['base_path'], artifact)
    state_dir = scen_dir / '.bwp-state' / 'artifact'
    before = os.stat(artifact)
    peaks = []
    # First interruption: kill immediately after the first artifact write.
    killed_install = run_killed_at_hook(
        ['install', '--artifact', str(artifact),
         '--patch', str(seed_info['patch_path'])],
        state_dir, scen_dir / 'hooks-install', 'install_first_write',
        'install_first_write')
    peaks.append(killed_install['peak_staging_bytes'])
    check(killed_install['returncode'] == -signal.SIGKILL,
          f'{label}: install SIGKILL after first write', checks,
          killed_install['stderr'][:200])
    check(sha256_file(artifact) != seed_info['base_sha256'],
          f'{label}: artifact was partially modified', checks)
    check((state_dir / 'journal').is_file(), f'{label}: undo journal present', checks)
    # Second interruption: kill recovery after it starts correcting bytes.
    killed_recover = run_killed_at_hook(
        ['recover', '--artifact', str(artifact)],
        state_dir, scen_dir / 'hooks-recover', 'recover_first_write',
        'recover_first_write')
    peaks.append(killed_recover['peak_staging_bytes'])
    check(killed_recover['returncode'] == -signal.SIGKILL,
          f'{label}: recovery SIGKILL after first restore write', checks,
          killed_recover['stderr'][:200])
    check((state_dir / 'journal').is_file(),
          f'{label}: journal survives second kill', checks)
    # Final recovery in a fresh process (patch is irrelevant to recovery).
    recovered = run_cli(['recover', '--artifact', str(artifact)], state_dir)
    peaks.append(recovered['peak_staging_bytes'])
    check(recovered['returncode'] == 0, f'{label}: final recovery rc0', checks,
          recovered['stderr'][:300])
    body = recovered['json']
    check(body and body['version'] == 'old' and body['noop'] is False
          and body['sha256'] == seed_info['base_sha256'],
          f'{label}: recovery reports complete old version', checks, body)
    check(sha256_file(artifact) == seed_info['base_sha256'],
          f'{label}: artifact restored to exact base', checks)
    after = os.stat(artifact)
    check((after.st_dev, after.st_ino) == (before.st_dev, before.st_ino),
          f'{label}: inode preserved through recovery', checks)
    # Repeated recovery is a no-op.
    again = run_cli(['recover', '--artifact', str(artifact)], state_dir)
    check(again['returncode'] == 0 and again['json']['noop'] is True
          and again['json']['version'] == 'old',
          f'{label}: repeated recovery is no-op old', checks, again['json'])
    peaks.append(again['peak_staging_bytes'])
    # The next legal patch binds to the restored old version and installs.
    next_install = run_cli(['install', '--artifact', str(artifact),
                            '--patch', str(seed_info['patch_path'])], state_dir)
    peaks.append(next_install['peak_staging_bytes'])
    check(next_install['returncode'] == 0,
          f'{label}: legal install after recovery', checks,
          next_install['stderr'][:300])
    check(sha256_file(artifact) == seed_info['target_sha256'],
          f'{label}: post-recovery install yields target', checks)
    return max(peaks)


def scenario_contention(seed_info, scen_dir, checks, label):
    scen_dir = Path(scen_dir)
    scen_dir.mkdir(parents=True, exist_ok=True)
    artifact = scen_dir / 'artifact'
    shutil.copyfile(seed_info['base_path'], artifact)
    state_dir = scen_dir / '.bwp-state' / 'artifact'
    marker = scen_dir / 'install-ready'
    meter = StagingMeter(state_dir)
    env = child_env(BWP_TEST_MODE='1', BWP_TEST_READY=str(marker))
    proc = subprocess.Popen(MODULE_CMD + ['install', '--artifact', str(artifact),
                                           '--patch', str(seed_info['patch_path'])],
                            cwd=str(ROOT), env=env,
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    meter.start(proc.pid)
    try:
        wait_marker(marker, proc)
        owner_peak = meter.sample()
        contender_install = run_cli(
            ['install', '--artifact', str(artifact),
             '--patch', str(seed_info['patch_path'])], state_dir)
        contender_recover = run_cli(['recover', '--artifact', str(artifact)],
                                    state_dir)
        check(contender_install['returncode'] == 1
              and contender_install['error_json']['error'] == 'busy',
              f'{label}: competing install busy', checks,
              contender_install['error_json'])
        check(contender_recover['returncode'] == 1
              and contender_recover['error_json']['error'] == 'busy',
              f'{label}: competing recover busy', checks,
              contender_recover['error_json'])
        check(sha256_file(artifact) == seed_info['base_sha256'],
              f'{label}: contenders modified nothing', checks)
        proc.kill()
        proc.communicate(timeout=10)
        owner_rc = proc.returncode
    finally:
        owner_peak = max(owner_peak, meter.stop())
    check(owner_rc == -signal.SIGKILL, f'{label}: parked owner killed', checks)
    recovered = run_cli(['recover', '--artifact', str(artifact)], state_dir)
    check(recovered['returncode'] == 0
          and recovered['json']['version'] == 'old',
          f'{label}: recover after contention kill', checks,
          recovered['stderr'][:200])
    return max(owner_peak, recovered['peak_staging_bytes'])


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--report-dir', type=Path)
    parser.add_argument('--work-dir', type=Path, default=None)
    parser.add_argument('--warmup', type=int, default=1)
    parser.add_argument('--measured', type=int, default=3)
    args = parser.parse_args()

    report = {
        'kind': 'bwp-install-acceptance-v1',
        'exit_status': 'unknown',
        'environment': environment_report(),
        'seeds': list(SEEDS),
        'warmup_rounds': args.warmup,
        'measured_rounds': args.measured,
        'budget_bytes': STAGING_BUDGET,
        'rounds': [],
        'checks': [],
        'scenario_peaks': [],
        'max_staging_peak_bytes': 0,
        'measured_max_staging_peak_bytes': 0,
        'warmup_max_staging_peak_bytes': 0,
        'failure': None,
    }
    checks = report['checks']
    work_root = args.work_dir or Path(tempfile.mkdtemp(prefix='bwp-install-accept-'))
    work_root.mkdir(parents=True, exist_ok=True)
    log(f'work root: {work_root}')
    overall_max = 0
    measured_max = 0
    warmup_max = 0
    try:
        rounds = [('warmup', i) for i in range(args.warmup)] + \
                 [('measured', i + 1) for i in range(args.measured)]
        for seed in SEEDS:
            for phase, round_no in rounds:
                rdir = work_root / f'seed{seed}' / f'{phase}-r{round_no}'
                rdir.mkdir(parents=True, exist_ok=True)
                log(f'seed={seed} {phase} round={round_no}')
                fixture = build_seed_fixture(seed, rdir / 'fixture')
                round_report = {'seed': seed, 'phase': phase, 'round': round_no,
                                'scenarios': {}}
                for scenario, fn in (
                        ('install', lambda d, l: scenario_install(
                            fixture, d, checks, l)),
                        ('reject', lambda d, l: scenario_reject(
                            fixture, d, seed, round_no, checks, l)),
                        ('interrupt_recovery', lambda d, l: scenario_interrupt(
                            fixture, d, checks, l)),
                        ('contention', lambda d, l: scenario_contention(
                            fixture, d, checks, l))):
                    sdir = rdir / scenario
                    label = f'seed{seed}/{phase}r{round_no}/{scenario}'
                    peak = fn(sdir, label)
                    round_report['scenarios'][scenario] = {'peak_staging_bytes': peak}
                    report['scenario_peaks'].append(
                        {'seed': seed, 'phase': phase, 'round': round_no,
                         'scenario': scenario, 'peak_staging_bytes': peak})
                    overall_max = max(overall_max, peak)
                    if phase == 'measured':
                        measured_max = max(measured_max, peak)
                    else:
                        warmup_max = max(warmup_max, peak)
                    log(f'  {scenario}: peak={peak} bytes '
                        f'({peak / STAGING_BUDGET * 100:.1f}% of budget)')
                report['rounds'].append(round_report)
        report['max_staging_peak_bytes'] = overall_max
        report['measured_max_staging_peak_bytes'] = measured_max
        report['warmup_max_staging_peak_bytes'] = warmup_max
        check(overall_max <= STAGING_BUDGET,
              'private staging peak within 1 MiB for every scenario', checks,
              {'peak': overall_max, 'budget': STAGING_BUDGET})
        check(measured_max <= STAGING_BUDGET,
              'measured-round staging peak within 1 MiB', checks,
              {'peak': measured_max, 'budget': STAGING_BUDGET})
        report['exit_status'] = 0
    except Exception:
        report['exit_status'] = 1
        report['failure'] = traceback.format_exc()
        log('ACCEPTANCE FAILED\n' + report['failure'])
    line = json.dumps(report, ensure_ascii=False, allow_nan=False,
                      separators=(',', ':'))
    if args.report_dir is not None:
        args.report_dir.mkdir(parents=True, exist_ok=True)
        (args.report_dir / 'install-acceptance.json').write_text(line + '\n')
        (args.report_dir / 'install-acceptance.sha256').write_text(
            hashlib.sha256(line.encode()).hexdigest() + '\n')
    print(line, flush=True)
    return report['exit_status']


if __name__ == '__main__':
    raise SystemExit(main())
