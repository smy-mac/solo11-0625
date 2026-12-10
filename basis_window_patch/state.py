"""Per-canonical-artifact private state, locks and durable small records.

The in-place install/recover entry points share one state directory per
canonical artifact path::

    <artifact-parent>/.bwp-state/<artifact-name>/
        lock        - persistent flock file (zero logical bytes)
        state.json  - tiny atomic state record (accepted / committed / resolved)
        journal     - undo log of old window images (install only)
        state.tmp   - transient file used for atomic state.json replacement

Everything in this directory is private staging for one artifact and is
accounted against the station's 1 MiB private staging budget.  The artifact
itself and the caller-provided patch never live here.
"""
import fcntl
import json
import os
from pathlib import Path
import stat

STATE_ROOT_NAME = '.bwp-state'
STATE_NAME = 'state.json'
STATE_TMP_NAME = 'state.tmp'
JOURNAL_NAME = 'journal'
LOCK_NAME = 'lock'

#: Hard cap on the sum of coexisting private regular-file logical lengths.
STAGING_BUDGET = 1048576
#: Conservative reservation for state records, directory entries and framing.
STAGING_RESERVED = 8192


class StateError(Exception):
    pass


def state_directory(artifact):
    """Return the private state directory for a canonical artifact path."""
    artifact = Path(artifact)
    return artifact.parent / STATE_ROOT_NAME / artifact.name


def ensure_private_directory(path):
    path = Path(path)
    path.mkdir(mode=0o700, exist_ok=True)
    info = path.lstat()
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid() \
            or info.st_mode & 0o077:
        from .core import PatchError
        raise PatchError('output_state')
    return path


def open_lock(artifact):
    """Create the persistent lock file and take an exclusive non-blocking flock.

    Returns the open lock fd.  Closing it releases the lock; the file itself
    persists so concurrent paths never lock different inodes.
    """
    from .core import PatchError
    private_root = ensure_private_directory(artifact.parent / STATE_ROOT_NAME)
    private = ensure_private_directory(private_root / artifact.name)
    fd = os.open(private / LOCK_NAME,
                 os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise PatchError('output_state')
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            raise PatchError('busy') from error
        return fd
    except BaseException:
        os.close(fd)
        raise


def fsync_directory(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def read_state(state_dir):
    """Read state.json; return None when absent or unreadable."""
    path = Path(state_dir) / STATE_NAME
    try:
        with open(path, 'rb') as handle:
            return json.loads(handle.read().decode('utf-8'))
    except FileNotFoundError:
        return None
    except (OSError, ValueError):
        return None


def write_state(state_dir, record):
    """Atomically replace state.json and durably persist the rename."""
    state_dir = Path(state_dir)
    ensure_private_directory(state_dir)
    payload = json.dumps(record, sort_keys=True, separators=(',', ':')).encode('utf-8')
    tmp_path = state_dir / STATE_TMP_NAME
    fd = os.open(tmp_path, os.O_CREAT | os.O_WRONLY | os.O_TRUNC | os.O_NOFOLLOW, 0o600)
    try:
        view = memoryview(payload)
        while view:
            written = os.write(fd, view)
            if type(written) is not int or not 0 < written <= len(view):
                raise OSError('short state write')
            view = view[written:]
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(tmp_path, state_dir / STATE_NAME)
    fsync_directory(state_dir)


def remove_private(path):
    """Unlink a private file if it is a regular file (never follow symlinks)."""
    try:
        info = os.lstat(path)
    except FileNotFoundError:
        return
    if stat.S_ISREG(info.st_mode):
        os.unlink(path)


def pread_all(fd, offset, length):
    """Read exactly ``length`` bytes at ``offset`` via pread (bounded loop)."""
    chunks = []
    remaining = length
    position = offset
    while remaining:
        part = os.pread(fd, remaining, position)
        if not part:
            raise OSError('short pread')
        chunks.append(part)
        count = len(part)
        position += count
        remaining -= count
    return b''.join(chunks)


def pwrite_all(fd, data, offset):
    """Write all of ``data`` at ``offset`` via pwrite (bounded loop)."""
    view = memoryview(data)
    position = offset
    while view:
        written = os.pwrite(fd, view, position)
        if type(written) is not int or not 0 < written <= len(view):
            raise OSError('short pwrite')
        view = view[written:]
        position += written
