"""One resource-regression worker: convert and station-apply the fixed set.

Runs in a fresh working directory, exercises all three fixed incoming patches
(literal-only artifact 1, two-level nested artifact 1, all-literal artifact 2),
applies each released file under the frozen workstation limits, compares the
restored bytes against independently generated artifacts, and prints one JSON
line describing per-window command counts and command-area sizes.
"""
import hashlib
import io
import json
import os
import resource
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(1, str(ROOT / 'tests'))

from basis_window_patch import Limits, apply
from basis_window_patch.station import convert, station_limits
from station_fixtures import (literal_only_patch, nested_patch_artifact1,
                              seeded_streams, window_measurements)


def apply_restored(basis, released, station):
    sink = io.BytesIO()
    meta = apply(io.BytesIO(basis), io.BytesIO(released), sink.write, station)
    return sink.getvalue(), meta


def main():
    work = Path(sys.argv[1])
    work.mkdir(parents=True, exist_ok=True)
    basis, extra, art1, art2 = seeded_streams()
    incoming = {
        'artifact1-literal': literal_only_patch(basis, art1),
        'artifact1-nested': nested_patch_artifact1(basis, extra, art1),
        'artifact2-literal': literal_only_patch(basis, art2),
    }
    expected = {
        'artifact1-literal': art1,
        'artifact1-nested': art1,
        'artifact2-literal': art2,
    }
    station = station_limits()
    default_limits = Limits()
    report = {'worker': os.getpid(), 'cases': [],
              'max_window_commands': 0, 'max_command_bytes': 0,
              'any_group': False}
    basis_path = work / 'basis.bin'
    basis_path.write_bytes(basis)
    started = time.monotonic_ns()
    for name, patch in incoming.items():
        patch_path = work / f'{name}.incoming'
        release_path = work / f'{name}.release'
        target_path = work / f'{name}.restored'
        patch_path.write_bytes(patch)
        released = io.BytesIO()
        with open(basis_path, 'rb') as basis_reader, \
                open(patch_path, 'rb') as patch_reader:
            summary = convert(basis_reader, patch_reader, released,
                              default_limits, station=station)
        release_bytes = released.getvalue()
        release_path.write_bytes(release_bytes)
        restored, applied = apply_restored(basis, release_bytes, station)
        target_path.write_bytes(restored)
        if restored != expected[name]:
            raise AssertionError(f'{name} restored mismatch')
        if applied.sha256 != hashlib.sha256(expected[name]).hexdigest():
            raise AssertionError(f'{name} digest mismatch')
        measurements = window_measurements(release_bytes)
        counts = [item[0] for item in measurements]
        spans = [item[1] for item in measurements]
        groups = any(item[2] for item in measurements)
        report['cases'].append({
            'name': name,
            'incoming_sha256': hashlib.sha256(patch).hexdigest(),
            'release_sha256': hashlib.sha256(release_bytes).hexdigest(),
            'target_sha256': applied.sha256,
            'windows': len(measurements),
            'window_commands': counts,
            'command_bytes': spans,
            'has_group': groups,
            'summary': {'size': summary.size, 'sha256': summary.sha256,
                        'windows': summary.windows},
        })
        report['max_window_commands'] = max(report['max_window_commands'],
                                            max(counts))
        report['max_command_bytes'] = max(report['max_command_bytes'],
                                          max(spans))
        report['any_group'] = report['any_group'] or groups
    report['duration_ns'] = time.monotonic_ns() - started
    report['peak_rss_kib'] = resource.getrusage(
        resource.RUSAGE_SELF).ru_maxrss
    print(json.dumps(report, sort_keys=True))


if __name__ == '__main__':
    main()
