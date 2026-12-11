"""Resource regression for the offline station converter.

Two independent worker processes run in separate fresh directories.  Each
worker converts and station-applies the three fixed incoming patches.  A
warm-up round is discarded, then three measured rounds are run.  Resource
limits are applied per process via POSIX rlimits (128 PIDs, bounded address
space, bounded CPU time); peak RSS is collected by the controller directly
through wait4.  The station limits are judged from the maximum per-window
command count and command-area size observed across every measured window.
"""
import argparse
import json
import os
from pathlib import Path
import platform
import resource
import shutil
import signal
import subprocess
import sys
import tempfile
import time

ROOT = Path(__file__).resolve().parents[1]
WORKER = ROOT / 'tools' / 'station_worker.py'
WARMUP = 1
ROUNDS = 3
WORKERS = 2
# Frozen workstation profile under test.
STATION_WINDOW_COMMANDS = 3
STATION_COMMAND_BYTES = 4096
# Offline resource envelope.
PID_LIMIT = 128
MEMORY_LIMIT_BYTES = 2048 * 1024 * 1024
CPU_SECONDS = 120


def apply_limits():
    # RLIMIT_NPROC counts processes for this real user; leave headroom for the
    # shell/controller by pinning the worker subtree to the documented budget.
    nproc_hard = resource.getrlimit(resource.RLIMIT_NPROC)[1]
    resource.setrlimit(resource.RLIMIT_NPROC,
                       (min(PID_LIMIT, nproc_hard),
                        min(PID_LIMIT, nproc_hard)))
    resource.setrlimit(resource.RLIMIT_AS,
                       (MEMORY_LIMIT_BYTES, MEMORY_LIMIT_BYTES))
    resource.setrlimit(resource.RLIMIT_CPU, (CPU_SECONDS, CPU_SECONDS))


def spawn(work_dir):
    executable = sys.executable or shutil.which('python3')
    return subprocess.Popen(
        [executable, '-B', '-I', str(WORKER), str(work_dir)],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        preexec_fn=apply_limits, start_new_session=True)


def wait_round(procs, round_dir, timeout):
    """procs: list of (index, Popen). Returns parsed worker payloads."""
    results = []
    pending = {proc.pid: (index, proc) for index, proc in procs}
    end = time.monotonic() + timeout
    while pending:
        for pid in list(pending):
            waited, status, usage = os.wait4(pid, os.WNOHANG)
            if waited == pid:
                index, proc = pending.pop(pid)
                stdout, stderr = proc.communicate()
                code = os.waitstatus_to_exitcode(status)
                if code != 0:
                    raise RuntimeError(
                        f'worker {index} exited {code}: '
                        f'{stderr.decode(errors="replace")}')
                results.append((index, json.loads(stdout), usage))
        if pending:
            if time.monotonic() >= end:
                for pid in pending:
                    os.kill(pid, signal.SIGKILL)
                raise RuntimeError('round timeout')
            time.sleep(0.02)
    return results


def run_round(round_dir):
    procs = []
    for index in range(WORKERS):
        work_dir = round_dir / f'worker-{index}'
        work_dir.mkdir(parents=True)
        procs.append((index, spawn(work_dir)))
    return wait_round(procs, round_dir, timeout=CPU_SECONDS)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--report-dir', type=Path)
    args = parser.parse_args()
    report = {
        'kind': 'station-resource-regression',
        'environment': {
            'machine': platform.node() or 'unknown',
            'kernel': platform.system(),
            'python': platform.python_version(),
            'cpu_count_logical': os.cpu_count(),
            'rlimits': {'pids': PID_LIMIT,
                        'address_space_bytes': MEMORY_LIMIT_BYTES,
                        'cpu_seconds': CPU_SECONDS},
            'cgroup_writable': os.access('/sys/fs/cgroup', os.W_OK),
        },
        'station_profile': {'depth': 0,
                            'window_commands': STATION_WINDOW_COMMANDS,
                            'command_bytes': STATION_COMMAND_BYTES},
        'workload': {'workers': WORKERS, 'warmup': WARMUP,
                     'measured_rounds': ROUNDS},
        'rounds': [],
    }
    with tempfile.TemporaryDirectory(prefix='bwp-station-') as temporary:
        base = Path(temporary)
        for round_index in range(WARMUP + ROUNDS):
            round_dir = base / f'round-{round_index}'
            round_dir.mkdir()
            start = time.monotonic_ns()
            results = run_round(round_dir)
            duration = (time.monotonic_ns() - start) / 1e9
            entry = {'round': round_index, 'warmup': round_index < WARMUP,
                     'duration_seconds': duration, 'workers': []}
            for index, payload, usage in sorted(results):
                entry['workers'].append({
                    'worker': index,
                    'pid': payload['worker'],
                    'peak_rss_kib_wait4': usage.ru_maxrss,
                    'max_window_commands': payload['max_window_commands'],
                    'max_command_bytes': payload['max_command_bytes'],
                    'any_group': payload['any_group'],
                    'cases': payload['cases'],
                })
            report['rounds'].append(entry)
            shutil.rmtree(round_dir)

    measured = report['rounds'][WARMUP:]
    max_commands = max(w['max_window_commands'] for r in measured
                       for w in r['workers'])
    max_bytes = max(w['max_command_bytes'] for r in measured
                    for w in r['workers'])
    any_group = any(w['any_group'] for r in measured for w in r['workers'])
    peak_rss = max(w['peak_rss_kib_wait4'] for r in measured
                   for w in r['workers'])
    report['aggregate'] = {
        'max_window_commands_observed': max_commands,
        'max_command_bytes_observed': max_bytes,
        'any_group_observed': any_group,
        'peak_rss_kib': peak_rss,
        'station_window_commands_ok': max_commands <= STATION_WINDOW_COMMANDS,
        'station_command_bytes_ok': max_bytes <= STATION_COMMAND_BYTES,
        'no_groups_ok': not any_group,
    }
    report['exit_status'] = 0
    line = json.dumps(report, ensure_ascii=False, allow_nan=False,
                      sort_keys=True, separators=(',', ':'))
    if args.report_dir is not None:
        args.report_dir.mkdir(parents=True, exist_ok=True)
        (args.report_dir / 'station-regression.json').write_text(line + '\n')
    print(line)
    checks = report['aggregate']
    if not (checks['station_window_commands_ok']
            and checks['station_command_bytes_ok']
            and checks['no_groups_ok']):
        return 1
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
