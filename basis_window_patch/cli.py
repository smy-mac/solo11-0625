"""POSIX file publication and the shared command-line entry point."""
import argparse
from contextlib import ExitStack, contextmanager
from dataclasses import asdict, fields
import fcntl
import json
import os
from pathlib import Path
import signal
import stat
import sys
import time

from . import Limits, PatchError, apply, encode
from .core import Deadline, copy, write
from .install import install_artifact, recover_artifact

PRIVATE_PREFIX = '.bwp-'


@contextmanager
def hard_deadline(deadline):
    def expired(*_):
        raise PatchError('deadline')

    previous = signal.signal(signal.SIGALRM, expired)
    try:
        signal.setitimer(signal.ITIMER_REAL, max(1e-6, deadline.end - time.monotonic()))
        yield
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)


def input_file(path):
    fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK)
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise PatchError('input_type')
        return os.fdopen(fd, 'rb')
    except BaseException:
        os.close(fd)
        raise


def check_output(output, inputs):
    try:
        current = output.lstat()
    except FileNotFoundError:
        return
    if not stat.S_ISREG(current.st_mode):
        raise PatchError('output_type')
    if any(os.path.samestat(current, source) for source in inputs):
        raise PatchError('output_alias')


def private_directory(path):
    path.mkdir(mode=0o700, exist_ok=True)
    info = path.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
        raise PatchError('output_state')


@contextmanager
def publication_lock(output):
    root = output.parent / (PRIVATE_PREFIX + 'state')
    private_directory(root)
    # Let the filesystem apply its own case and normalization rules to the key.
    private = root / output.name
    private_directory(private)
    fd = os.open(private / 'lock', os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise PatchError('output_state')
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise PatchError('busy') from error
        stage = private / 'stage'
        if stage.is_symlink():
            raise PatchError('output_state')
        stage.unlink(missing_ok=True)
        try:
            yield stage
        finally:
            stage.unlink(missing_ok=True)
    finally:
        os.close(fd)


def test_barrier(deadline):
    if os.environ.get('BWP_TEST_MODE') != '1':
        return
    marker = os.environ.get('BWP_TEST_READY')
    if marker:
        with open(marker, 'x', encoding='ascii') as ready:
            ready.write(str(os.getpid()))
        while True:
            deadline.check()
            time.sleep(0.02)


def build_stage(mode, basis, source, staged, limits, deadline):
    if mode == 'encode':
        result = encode(basis, source, staged, limits, deadline=deadline)
        staged.seek(0)
        basis.seek(0)
        verified = apply(basis, staged, lambda _: None, limits, deadline=deadline)
        if verified != result:
            raise PatchError('verification')
    else:
        def receive(data):
            write(staged, data, limits, deadline)

        result = apply(basis, source, receive, limits, deadline=deadline)
        staged.seek(0)
        size, digest = copy(staged, None, limits.target, limits, deadline, 'target_limit')
        if (size, digest.hex()) != (result.size, result.sha256):
            raise PatchError('verification')
    staged.flush()
    os.fsync(staged.fileno())
    return result


def run_file(mode, basis_path, source_path, output_path, limits=Limits(), *, stdin=None):
    """Run a complete CLI operation in the calling process (main thread)."""
    if mode not in ('encode', 'apply'):
        raise ValueError('invalid mode')
    deadline = Deadline(limits)
    output = Path(output_path)
    if output.name in ('', '..') or output.name.casefold().startswith(PRIVATE_PREFIX):
        raise PatchError('output_type')
    published = False
    try:
        with hard_deadline(deadline), ExitStack() as resources:
            try:
                output = output.parent.resolve() / output.name
            except RuntimeError as error:
                raise PatchError('io') from error
            basis = resources.enter_context(input_file(basis_path))
            if source_path == '-':
                source = stdin if stdin is not None else sys.stdin.buffer.raw
            else:
                source = resources.enter_context(input_file(source_path))
            inputs = [os.fstat(basis.fileno())]
            try:
                inputs.append(os.fstat(source.fileno()))
            except (AttributeError, OSError):
                pass
            check_output(output, inputs)
            with publication_lock(output) as stage:
                check_output(output, inputs)
                with open(stage, 'x+b', opener=private_open) as staged:
                    result = build_stage(mode, basis, source, staged, limits, deadline)
                test_barrier(deadline)
                check_output(output, inputs)
                directory = os.open(output.parent, os.O_RDONLY | os.O_DIRECTORY)
                try:
                    deadline.check()
                    # Keep an alarm from interrupting commit-state bookkeeping.
                    mask = signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGALRM})
                    try:
                        os.replace(stage, output)
                        published = True
                    finally:
                        signal.pthread_sigmask(signal.SIG_SETMASK, mask)
                    if (os.environ.get('BWP_TEST_MODE') == '1'
                            and os.environ.get('BWP_TEST_DIRSYNC_ERROR') == '1'):
                        raise OSError('test directory sync failure')
                    os.fsync(directory)
                    deadline.check()
                finally:
                    os.close(directory)
            return result
    except (PatchError, OSError) as error:
        if published:
            raise PatchError('commit_uncertain') from error
        if isinstance(error, OSError):
            raise PatchError('io') from error
        raise


def private_open(path, flags):
    return os.open(path, flags | os.O_NOFOLLOW, 0o600)


def add_limit_arguments(parser):
    for field in fields(Limits):
        parser.add_argument('--max-' + field.name.replace('_', '-'),
                            dest='limit_' + field.name, type=type(field.default),
                            default=field.default)


def limits_from_args(args):
    try:
        return Limits(**{field.name: getattr(args, 'limit_' + field.name)
                         for field in fields(Limits)})
    except ValueError as error:
        raise PatchError('limits') from error


def _resolve_named_or_positional(args, *names):
    for name in names:
        value = getattr(args, name, None)
        if value:
            return value
    return None


def main(argv=None):
    parser = argparse.ArgumentParser(prog='basis_window_patch')
    commands = parser.add_subparsers(dest='mode', required=True)
    for mode, source in (('encode', 'target'), ('apply', 'patch')):
        command = commands.add_parser(mode)
        command.add_argument('--basis', required=True)
        command.add_argument('--' + source, dest='source', required=True)
        command.add_argument('--output', required=True)
        add_limit_arguments(command)

    install = commands.add_parser(
        'install',
        help='validate a same-length BWP v1 patch and update the artifact in place')
    install.add_argument('artifact_pos', nargs='?', metavar='ARTIFACT')
    install.add_argument('patch_pos', nargs='?', metavar='PATCH')
    install.add_argument('--artifact', '--basis', '--path', '--output',
                         dest='artifact',
                         help='existing regular artifact (also the patch basis)')
    install.add_argument('--patch', dest='patch', help='stable BWP v1 patch file')
    add_limit_arguments(install)

    recover = commands.add_parser(
        'recover',
        help='resolve an interrupted install to the complete old or new version')
    recover.add_argument('artifact_pos', nargs='?', metavar='ARTIFACT')
    recover.add_argument('--artifact', '--basis', '--path', '--output',
                         dest='artifact', help='canonical artifact path')
    add_limit_arguments(recover)

    args = parser.parse_args(argv)
    try:
        if args.mode in ('encode', 'apply'):
            limits = limits_from_args(args)
            result = run_file(args.mode, args.basis, args.source, args.output, limits)
            print(json.dumps(asdict(result), allow_nan=False))
            return 0
        if args.mode == 'install':
            artifact = _resolve_named_or_positional(args, 'artifact', 'artifact_pos')
            patch = _resolve_named_or_positional(args, 'patch', 'patch_pos')
            if not artifact or not patch:
                raise PatchError('usage')
            limits = limits_from_args(args)
            deadline = Deadline(limits)
            with hard_deadline(deadline):
                result = install_artifact(artifact, patch, limits, deadline=deadline)
        else:  # recover
            artifact = _resolve_named_or_positional(args, 'artifact', 'artifact_pos')
            if not artifact:
                raise PatchError('usage')
            limits = limits_from_args(args)
            deadline = Deadline(limits)
            with hard_deadline(deadline):
                result = recover_artifact(artifact, limits, deadline=deadline)
        print(json.dumps(result, allow_nan=False))
        return 0
    except PatchError as error:
        print(json.dumps({'error': error.category, 'offset': error.offset},
                         allow_nan=False), file=sys.stderr)
        return 1
    except OSError:
        print(json.dumps({'error': 'io', 'offset': None}, allow_nan=False),
              file=sys.stderr)
        return 1
