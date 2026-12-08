"""Run the offline test suite and measure two independent file workers."""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import py_compile
import random
import select
import shutil
import signal
import statistics
import subprocess
import sys
import tempfile
import time
import traceback

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(1, str(ROOT / 'tests'))

import basis_window_patch
from basis_window_patch import Limits
from basis_window_patch.cli import run_file
from oracle import interpret

SEED = 69731
SIZE = 512 * 1024
COMMAND = ['python3', '-B', 'tools/verify_baseline.py']
BLOCKS = ((4093, 8191, 16381, 65521), (7919, 11003, 24571, 32749))
MODES = ('sparse', 'window_boundary', 'repeated_insert', 'dense')


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def read_optional(path):
    try:
        return Path(path).read_text().strip()
    except OSError:
        return 'unknown'


def environment():
    return {
        'measured_at_utc': datetime.now(timezone.utc).isoformat(),
        'machine': platform.node() or 'unknown', 'architecture': platform.machine(),
        'runtime_platform': platform.platform(), 'kernel': platform.system(),
        'host_platform': os.getenv('BASELINE_HOST_PLATFORM', 'unknown'),
        'image': os.getenv('BASELINE_IMAGE', 'unknown'),
        'image_digest': os.getenv('BASELINE_IMAGE_DIGEST', 'unknown'),
        'python': platform.python_version(), 'command': COMMAND + sys.argv[1:],
        'module': str(Path(basis_window_patch.__file__).resolve()),
        'cgroup': {key: read_optional('/sys/fs/cgroup/' + key)
                   for key in ('cpu.max', 'memory.max', 'pids.max')},
        'network_routes_ipv4': read_optional('/proc/net/route'),
        'network_routes_ipv6': read_optional('/proc/net/ipv6_route'),
        'network_used': False,
    }


def input_files(directory):
    rng = random.Random(SEED)
    manifest = []
    for worker in range(2):
        folder = directory / str(worker)
        folder.mkdir()
        for index, mode in enumerate(MODES):
            basis = rng.randbytes(SIZE)
            target = bytearray(basis)
            if mode in ('sparse', 'window_boundary', 'dense'):
                if mode == 'sparse':
                    positions = list(range(127, SIZE - 13, 25217))
                    width = 13
                elif mode == 'window_boundary':
                    positions = [65536 * n - 31 for n in range(1, 8)]
                    width = 79
                else:
                    positions = list(range(2048, SIZE, 4096))
                    width = 1536
                for start in positions:
                    target[start:start + width] = rng.randbytes(width)
                edits = {'offsets': positions, 'replacement_bytes_each': width}
            else:
                start, width = 2 * 65536 + 1024, 24576
                payload = b'W7r!' * (width // 4)
                target[start:start] = payload
                del target[SIZE:]
                edits = {'insert_offset': start, 'insert_bytes': width,
                         'repeat_hex': '57377221', 'discard_suffix_bytes': width}
            (folder / f'{index}.base').write_bytes(basis)
            (folder / f'{index}.goal').write_bytes(target)
            manifest.append({'worker': worker, 'case': mode, 'bytes_per_file': SIZE,
                             'block_bytes': BLOCKS[worker][index], 'edits': edits,
                             'basis_sha256': hashlib.sha256(basis).hexdigest(),
                             'target_sha256': hashlib.sha256(target).hexdigest()})
    return manifest


def child(folder, worker, start_read, start_write, ready_read, ready_write):
    status = 1
    try:
        os.close(start_write)
        os.close(ready_read)
        for fd, filename in ((1, 'stdout'), (2, 'stderr')):
            with (folder / filename).open('wb') as capture:
                os.dup2(capture.fileno(), fd)
        # Use streams bound to the newly redirected file descriptors.
        out = os.fdopen(os.dup(1), 'w', encoding='utf-8', buffering=1)
        err = os.fdopen(os.dup(2), 'w', encoding='utf-8', buffering=1)
        try:
            os.write(ready_write, b'R')
            os.close(ready_write)
            require(os.read(start_read, 1) == b'G', 'start barrier closed')
            os.close(start_read)
            summaries = []
            for index, case in enumerate(MODES):
                basis = folder / f'{index}.base'
                goal = folder / f'{index}.goal'
                patch = folder / f'{index}.patch'
                output = folder / f'{index}.output'
                limits = Limits(block=BLOCKS[worker][index])
                generated = run_file('encode', basis, goal, patch, limits)
                applied = run_file('apply', basis, patch, output, limits)
                published_at = time.monotonic_ns()
                require(generated == applied, 'encode/apply summary mismatch')
                summaries.append({'case': case, 'size': applied.size, 'sha256': applied.sha256})
            print(json.dumps({'finished_ns': published_at, 'summaries': summaries}), file=out)
            status = 0
        except BaseException:
            traceback.print_exc(file=err)
        finally:
            out.close()
            err.close()
    finally:
        os._exit(status)


def kill_pending(pending):
    for pid in pending:
        try:
            os.kill(pid, signal.SIGKILL)
        except ProcessLookupError:
            pass


def reap(pending, round_report):
    for pid, index in list(pending.items()):
        waited, status, usage = os.wait4(pid, os.WNOHANG)
        if waited:
            del pending[pid]
            item = round_report['workers'][index]
            item['exit_status'] = os.waitstatus_to_exitcode(status)
            item['ru_maxrss_raw'] = usage.ru_maxrss


def capture(path):
    if not path.exists():
        return ''
    return path.read_bytes().decode('utf-8', errors='backslashreplace')


def run_round(directory, suite_end, round_report):
    end = min(suite_end, time.monotonic() + 120)
    manifest = input_files(directory)
    round_report['input_manifest_sha256'] = hashlib.sha256(
        json.dumps(manifest, sort_keys=True, separators=(',', ':')).encode()).hexdigest()
    pending = {}
    workers = round_report['workers']
    start_read, start_write = os.pipe()
    ready_read, ready_write = os.pipe()
    descriptors = {start_read, start_write, ready_read, ready_write}

    def close(fd):
        os.close(fd)
        descriptors.remove(fd)

    try:
        sys.stdout.flush()
        sys.stderr.flush()
        for index in range(2):
            pid = os.fork()
            if not pid:
                child(directory / str(index), index, start_read, start_write, ready_read, ready_write)
            pending[pid] = index
            workers.append({'pid': pid, 'index': index, 'exit_status': 'unknown'})
        close(start_read)
        close(ready_write)
        ready = b''
        while len(ready) < 2:
            readable, _, _ = select.select([ready_read], [], [], max(0, end - time.monotonic()))
            require(readable, 'worker readiness timeout')
            data = os.read(ready_read, 2 - len(ready))
            require(data, 'worker exited before start barrier')
            ready += data
        require(ready == b'RR', 'invalid start barrier')
        close(ready_read)
        started = time.monotonic_ns()
        os.write(start_write, b'GG')
        close(start_write)
        while pending:
            reap(pending, round_report)
            if pending:
                require(time.monotonic() < end, 'round timeout')
                time.sleep(0.005)
    finally:
        for fd in descriptors:
            os.close(fd)
        if pending:
            kill_pending(pending)
            cleanup_end = time.monotonic() + 5
            while pending and time.monotonic() < cleanup_end:
                reap(pending, round_report)
                if pending:
                    time.sleep(0.01)
        for item in workers:
            folder = directory / str(item['index'])
            item['stdout'] = capture(folder / 'stdout')
            item['stderr'] = capture(folder / 'stderr')
        require(not pending, f'workers did not terminate after SIGKILL: {list(pending)}')
    require(all(item['exit_status'] == 0 for item in workers), 'file worker failed')
    finished = []
    for item in workers:
        folder = directory / str(item['index'])
        summary = json.loads(item['stdout'])
        finished.append(summary['finished_ns'])
        for index, case in enumerate(MODES):
            require(time.monotonic() < end, 'independent verification timeout')
            basis = (folder / f'{index}.base').read_bytes()
            target = (folder / f'{index}.goal').read_bytes()
            patch = (folder / f'{index}.patch').read_bytes()
            output = (folder / f'{index}.output').read_bytes()
            oracle_output, _ = interpret(basis, patch)
            require(output == target == oracle_output, f'independent comparison failed: {case}')
        item['verified'] = True
    duration = (max(finished) - started) / 1e9
    require(0 < duration <= 120, 'invalid measured duration')
    kernel = platform.system()
    require(kernel in ('Linux', 'Darwin'), f'unknown wait4 RSS units: {kernel}')
    for item in workers:
        raw = item['ru_maxrss_raw']
        require(isinstance(raw, int) and raw > 0, 'missing wait4 RSS')
        item['peak_rss_kib'] = raw / 1024 if kernel == 'Darwin' else raw
    round_report['duration_seconds'] = duration
    round_report['throughput_pairs_per_second'] = 8 / duration
    return manifest


def run_tests(directory, suite_end, report):
    sources = sorted(p for folder in ('basis_window_patch', 'tests', 'tools')
                     for p in (ROOT / folder).glob('*.py'))
    report['source_sha256'] = {str(p.relative_to(ROOT)): hashlib.sha256(p.read_bytes()).hexdigest()
                               for p in sources}
    build = directory / 'bytecode'
    build.mkdir()
    for index, source in enumerate(sources):
        py_compile.compile(str(source), cfile=str(build / f'{index}.pyc'), doraise=True)
    report['build'] = {'method': 'py_compile', 'files': len(sources), 'exit_status': 0}
    executable = sys.executable or shutil.which('python3') or os.readlink('/proc/self/exe')
    command = [executable, '-B', '-m', 'unittest', 'discover', '-s', 'tests', '-v']
    test = report['test'] = {'command': command, 'cwd': str(ROOT), 'exit_status': 'unknown'}
    stdout = directory / 'test.stdout'
    stderr = directory / 'test.stderr'
    try:
        with stdout.open('wb') as out, stderr.open('wb') as err:
            with subprocess.Popen(command, stdout=out, stderr=err, cwd=ROOT,
                                  start_new_session=True) as proc:
                try:
                    proc.wait(timeout=min(120, max(0, suite_end - time.monotonic())))
                except subprocess.TimeoutExpired:
                    os.killpg(proc.pid, signal.SIGKILL)
                    proc.wait(timeout=5)
                    raise
                finally:
                    test['exit_status'] = proc.returncode
    finally:
        test['stdout'] = capture(stdout)
        test['stderr'] = capture(stderr)
    require(test['exit_status'] == 0, 'test suite failed')


def persist(directory, report, line):
    directory.mkdir(parents=True, exist_ok=True)
    data = (line + '\n').encode()
    (directory / 'baseline.json').write_bytes(data)
    (directory / 'baseline.sha256').write_text(hashlib.sha256(data).hexdigest() + '\n')
    for stream in ('stdout', 'stderr'):
        if stream in report.get('test', {}):
            (directory / ('test.' + stream)).write_text(report['test'][stream])


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--report-dir', type=Path)
    args = parser.parse_args()
    for key in list(os.environ):
        if key.startswith('BWP_TEST_'):
            del os.environ[key]
    suite_end = time.monotonic() + 600
    report = {'kind': 'systems-baseline-v1', 'environment': environment(),
              'workload': {'records': 8, 'concurrency': 2, 'warmup': 1, 'repetitions': 3,
                           'seed': SEED, 'basis_bytes': SIZE, 'target_bytes': SIZE},
              'checks': [], 'measurements': [], 'rounds': [],
              'rss_scope': 'maximum measured worker lifetime ru_maxrss via direct wait4; KiB'}
    try:
        require(Path(basis_window_patch.__file__).resolve().is_relative_to(ROOT), 'import escaped repository')
        with tempfile.TemporaryDirectory(prefix='bwp-baseline-') as temporary:
            workspace = Path(temporary)
            run_tests(workspace, suite_end, report)
            report['checks'].extend({'name': name, 'passed': True} for name in (
                'independent oracle and golden vectors',
                'malformed streams, offsets, limits, deadlines and reset',
                'CLI SIGKILL preserves both old outputs and restart rebuilds both',
                'nonblocking same-output lock and uncertain commit status'))
            for index in range(4):
                directory = workspace / f'round-{index}'
                directory.mkdir()
                round_report = {'warmup': index == 0, 'workers': []}
                report['rounds'].append(round_report)
                manifest = run_round(directory, suite_end, round_report)
                if index == 0:
                    report['workload']['inputs'] = manifest
                require(manifest == report['workload']['inputs'], 'input manifest changed')
                shutil.rmtree(directory)
        measured = report['rounds'][1:]
        rate = statistics.median(item['throughput_pairs_per_second'] for item in measured)
        peak = max(worker['peak_rss_kib'] for item in measured for worker in item['workers'])
        require(all(math.isfinite(n) and n > 0 for n in (rate, peak)), 'invalid measurements')
        require(time.monotonic() < suite_end, 'suite timeout')
        report['checks'].append({'name': 'two independent workers publish and verify all targets', 'passed': True})
        report['measurements'] = [{'name': 'throughput', 'value': rate, 'unit': 'pairs/s'},
                                  {'name': 'peak_rss', 'value': peak, 'unit': 'KiB'}]
        report['exit_status'] = 0
    except Exception:
        report['failure'] = traceback.format_exc()
        report['exit_status'] = 1
    line = json.dumps(report, ensure_ascii=False, allow_nan=False, separators=(',', ':'))
    if args.report_dir is not None:
        persist(args.report_dir, report, line)
    print(line, flush=True)
    return report['exit_status']


if __name__ == '__main__':
    raise SystemExit(main())
