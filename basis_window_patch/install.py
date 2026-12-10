"""In-place BWP v1 installation and crash-safe recovery.

Commit protocol (same canonical artifact path for every writer)
---------------------------------------------------------------

The artifact itself is the patch basis and its inode/device must survive the
update, so publication is a sequence of bounded ``pwrite`` calls into the
existing file -- never a rename.

1. **Full acceptance.**  The whole patch is parsed to EOF with the stock
   ``ApplySession`` semantics (all window CRCs, the patch digest and the
   target digest).  Nothing is written to the artifact.  The reconstructed
   length must equal the current artifact length.  Each delivered window is
   compared with the current artifact window to find the actually changed
   indices.
2. **Budget and plan.**  The undo journal needs one old image (at most one
   64 KiB window) per changed window.  If the coexisting private files would
   exceed ``STAGING_BUDGET`` the operation is rejected with
   ``staging_limit`` before any artifact byte changes.  A tiny atomic
   ``state.json`` with phase ``accepted`` is persisted.
3. **Undo journal.**  Every changed window's old bytes are appended to
   ``journal`` with a framed, CRC-checked record and fsynced *before* the
   corresponding artifact window is overwritten.
4. **Commit pass.**  The patch is parsed a second time.  A seekable basis
   view serves the *old* bytes of journaled windows (so legal patches that
   select an already-updated base window still parse against the old
   artifact) and live bytes for unchanged windows.  Each verified new window
   is pwritten in place and read back.
5. **Commit boundary.**  After the artifact is fsynced and a full SHA--256
   pass matches the accepted target digest, ``state.json`` is atomically
   replaced with phase ``committed`` (plus directory fsync).  This rename is
   the observable point at which the station promises the new version.
   Recovery honours that promise: it verifies the new digest and reports
   ``new`` instead of rolling back.
6. The journal is removed and the committed state record is kept as the
   durable version label.

A kill at any point before step 5 leaves phase ``accepted`` plus the journal;
``recover`` restores every journaled old window (idempotently), verifies the
old digest and records phase ``resolved``/version ``old``.  A kill during
that rollback is simply retried by another ``recover``.  A kill after step 5
is resolved as ``new``.  Repeated recovery on a terminal record is a no-op.
Recovery never opens the caller's patch.
"""
import hashlib
import os
from pathlib import Path
import stat
import struct
import time
import zlib

from .core import (WINDOW, ApplySession, Deadline, Limits, PatchError)
from .state import (JOURNAL_NAME, STAGING_BUDGET, STAGING_RESERVED,
                   fsync_directory, open_lock, pread_all,
                   pwrite_all, read_state, remove_private, state_directory,
                   write_state)

JOURNAL_MAGIC = b'BWPJ1'
RECORD_HEADER = struct.Struct('<5sIII')
RECORD_HEADER_SIZE = RECORD_HEADER.size
STATE_FORMAT = 'bwp-install-state/1'


# ---------------------------------------------------------------------------
# Test hooks (inert unless BWP_TEST_HOOKS_DIR / BWP_TEST_READY are set)
# ---------------------------------------------------------------------------

def test_hook(name, deadline=None):
    """Signal a named point to the regression controller.

    When ``BWP_TEST_HOOK_HOLD`` lists ``name`` (or ``BWP_TEST_HOOK_HOLD_ALL=1``
    is set), the process parks at the hook until the controller creates
    ``<name>.go`` or kills it; this makes SIGKILL points deterministic.
    """
    directory = os.environ.get('BWP_TEST_HOOKS_DIR')
    if not directory:
        return
    marker = Path(directory) / f'{name}.ready'
    try:
        fd = os.open(marker, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o644)
        try:
            os.write(fd, str(os.getpid()).encode('ascii'))
        finally:
            os.close(fd)
    except FileExistsError:
        pass
    except OSError:
        return
    held = os.environ.get('BWP_TEST_HOOK_HOLD_ALL') == '1' or \
        name in {item for item in os.environ.get('BWP_TEST_HOOK_HOLD', '').split(',') if item}
    if not held:
        return
    go = Path(directory) / f'{name}.go'
    while not go.exists():
        if deadline is not None:
            deadline.check()
        time.sleep(0.01)


def test_barrier(deadline):
    """Block until killed when driven by the offline regression controller."""
    if os.environ.get('BWP_TEST_MODE') != '1':
        return
    marker = os.environ.get('BWP_TEST_READY')
    if not marker:
        return
    with open(marker, 'x', encoding='ascii') as ready:
        ready.write(str(os.getpid()))
    while True:
        deadline.check()
        time.sleep(0.02)


# ---------------------------------------------------------------------------
# Bounded helpers
# ---------------------------------------------------------------------------

def window_length(index, size):
    return min(WINDOW, size - index * WINDOW)


def hash_fd(fd, size, limits, deadline):
    digest = hashlib.sha256()
    remaining = size
    position = 0
    while remaining:
        deadline.check()
        wanted = min(limits.block, remaining)
        part = os.pread(fd, wanted, position)
        if not part:
            raise PatchError('io')
        digest.update(part)
        count = len(part)
        position += count
        remaining -= count
    deadline.check()
    return digest.digest()


def drive_session(session, patch_file, limits, deadline):
    """Feed a regular patch file into a session in bounded chunks."""
    while True:
        deadline.check()
        data = patch_file.read(limits.block)
        deadline.check()
        if not isinstance(data, bytes) or len(data) > limits.block:
            raise PatchError('io')
        if not data:
            return session.finish()
        session.feed(data)


def uleb_length(value):
    count = 1
    while value >= 128:
        value >>= 7
        count += 1
    return count


def target_length_offset(basis_size):
    # Header: magic(3) version(1) reserved(1) | basis LEB | basis SHA-256(32)
    return 5 + uleb_length(basis_size) + 32


class OldBasisView:
    """Seekable view of the artifact as it was before the install.

    Windows present in the journal map are served from the durable undo
    records; all other windows are read live from the artifact (they have not
    been modified yet, or are simply unchanged).  Reads are bounded by the
    caller's block size and never buffer a whole file.
    """

    def __init__(self, artifact_fd, journal_fd=None, journal_map=None):
        self._artifact = artifact_fd
        self._journal = journal_fd
        self._map = journal_map or {}
        self.pos = 0

    def seek(self, offset, whence=os.SEEK_SET):
        if whence != os.SEEK_SET:
            raise OSError('unsupported seek whence')
        self.pos = int(offset)
        return self.pos

    def tell(self):
        return self.pos

    def read(self, size=-1):
        if size is None or size < 0:
            raise PatchError('io')
        out = bytearray()
        while len(out) < size:
            position = self.pos + len(out)
            window = position // WINDOW
            window_start = window * WINDOW
            record = self._map.get(window)
            if record is not None:
                payload_offset, window_len = record
                window_end = window_start + window_len
                if position >= window_end:
                    break
                wanted = min(size - len(out), window_end - position)
                chunk = os.pread(self._journal, wanted,
                                 payload_offset + (position - window_start))
            else:
                chunk = os.pread(self._artifact, size - len(out), position)
            if not chunk:
                break
            out.extend(chunk)
        self.pos += len(out)
        return bytes(out)


# ---------------------------------------------------------------------------
# Journal framing
# ---------------------------------------------------------------------------

def append_journal_record(jfd, position, index, old_bytes):
    header = RECORD_HEADER.pack(JOURNAL_MAGIC, index, len(old_bytes),
                                zlib.crc32(old_bytes) & 0xFFFFFFFF)
    pwrite_all(jfd, header, position)
    pwrite_all(jfd, old_bytes, position + RECORD_HEADER_SIZE)
    return position + RECORD_HEADER_SIZE + len(old_bytes)


def _pread_exact(fd, offset, length):
    chunks = []
    remaining = length
    position = offset
    while remaining:
        part = os.pread(fd, remaining, position)
        if not part:
            break
        chunks.append(part)
        count = len(part)
        position += count
        remaining -= count
    data = b''.join(chunks)
    return data if len(data) == length else None


def iter_journal(jfd):
    """Yield (index, old_bytes) for every complete, CRC-valid record.

    A torn or corrupt trailing record stops the scan; per the write ordering
    such a record's own window was never overwritten.
    """
    position = 0
    while True:
        header = _pread_exact(jfd, position, RECORD_HEADER_SIZE)
        if header is None:
            return
        magic, index, length, crc = RECORD_HEADER.unpack(header)
        if magic != JOURNAL_MAGIC or length == 0 or length > WINDOW:
            return
        payload = _pread_exact(jfd, position + RECORD_HEADER_SIZE, length)
        if payload is None:
            return
        if (zlib.crc32(payload) & 0xFFFFFFFF) != crc:
            return
        yield index, payload
        position += RECORD_HEADER_SIZE + length


# ---------------------------------------------------------------------------
# Entry points
# ---------------------------------------------------------------------------

def _check_artifact(artifact):
    try:
        info = os.stat(artifact)
    except OSError as error:
        raise PatchError('io') from error
    if not stat.S_ISREG(info.st_mode):
        raise PatchError('artifact_type')
    return info


def install_artifact(artifact_path, patch_path, limits=Limits(), *, deadline=None):
    """Validate and install one same-length BWP v1 patch in place."""
    deadline = deadline if deadline is not None else Deadline(limits)
    artifact = Path(artifact_path).resolve()
    patch = Path(patch_path)
    info = _check_artifact(artifact)
    try:
        patch_info = os.stat(patch)
    except OSError as error:
        raise PatchError('io') from error
    if not stat.S_ISREG(patch_info.st_mode):
        raise PatchError('input_type')

    state_dir = state_directory(artifact)
    lock_fd = open_lock(artifact)
    art_ro = art_rw = jfd = None
    try:
        remove_private(state_dir / 'state.tmp')
        previous = read_state(state_dir)
        journal_path = state_dir / JOURNAL_NAME
        if previous is not None and previous.get('phase') == 'accepted':
            # An interrupted install owns the unresolved state; recover first.
            raise PatchError('recovery_required')
        if previous is None and journal_path.is_file():
            raise PatchError('recovery_required')

        art_ro = os.open(artifact, os.O_RDONLY)
        old_size = info.st_size
        old_digest = hash_fd(art_ro, old_size, limits, deadline)

        # ---- Pass 1: full acceptance against the live old artifact --------
        changed = []

        def receive_accepted(output):
            index = receive_accepted.index
            receive_accepted.index += 1
            deadline.check()
            start = index * WINDOW
            if start + len(output) > old_size:
                # Reconstructed stream is longer than the basis artifact.
                raise PatchError('length_mismatch', target_length_offset(old_size))
            current = pread_all(art_ro, start, len(output))
            if current != output:
                changed.append(index)

        receive_accepted.index = 0
        view = OldBasisView(art_ro)
        with open(patch, 'rb') as patch_file:
            session = ApplySession(view, receive_accepted, limits,
                                  deadline=deadline, direct=True,
                                  basis_size=old_size, basis_digest=old_digest)
            accepted = drive_session(session, patch_file, limits, deadline)

        if accepted.size != old_size:
            raise PatchError('length_mismatch', target_length_offset(old_size))
        new_sha = accepted.sha256
        changed_windows = sorted(set(changed))

        # ---- Private staging budget (checked before any artifact write) --
        journal_payload = sum(window_length(i, old_size) for i in changed_windows)
        journal_logical = journal_payload + RECORD_HEADER_SIZE * len(changed_windows)
        if journal_logical + STAGING_RESERVED > STAGING_BUDGET:
            raise PatchError('staging_limit')

        record = {
            'format': STATE_FORMAT,
            'artifact': str(artifact),
            'dev': info.st_dev,
            'ino': info.st_ino,
            'size': old_size,
            'old_sha256': old_digest.hex(),
            'new_sha256': new_sha,
            'phase': 'accepted',
            'changed_windows': changed_windows,
            'pid': os.getpid(),
        }
        write_state(state_dir, record)
        test_hook('install_accepted', deadline)
        test_barrier(deadline)

        # ---- Undo journal: old images first, durable before overwrite -----
        remove_private(journal_path)
        jfd = os.open(journal_path, os.O_CREAT | os.O_RDWR | os.O_TRUNC
                      | os.O_NOFOLLOW, 0o600)
        journal_map = {}
        journal_position = 0
        for index in changed_windows:
            length = window_length(index, old_size)
            old_bytes = pread_all(art_ro, index * WINDOW, length)
            record_start = journal_position
            journal_position = append_journal_record(
                jfd, journal_position, index, old_bytes)
            # The view must read the payload, which follows the 17-byte header.
            journal_map[index] = (record_start + RECORD_HEADER_SIZE, length)
        os.fsync(jfd)
        # Persist the journal directory entry as well as its contents.
        fsync_directory(state_dir)
        test_hook('install_journaled', deadline)

        # ---- Pass 2: replay the patch and write verified windows in place -
        art_rw = os.open(artifact, os.O_RDWR)
        first_write = {'done': False}

        def receive_commit(output):
            index = receive_commit.index
            receive_commit.index += 1
            if index not in journal_map:
                return
            offset = index * WINDOW
            pwrite_all(art_rw, output, offset)
            if not first_write['done']:
                first_write['done'] = True
                test_hook('install_first_write', deadline)
            read_back = pread_all(art_rw, offset, len(output))
            if read_back != output:
                raise PatchError('commit_verify')

        receive_commit.index = 0
        commit_view = OldBasisView(art_ro, jfd, journal_map)
        with open(patch, 'rb') as patch_file:
            session2 = ApplySession(commit_view, receive_commit, limits,
                                    deadline=deadline, direct=True,
                                    basis_size=old_size,
                                    basis_digest=old_digest)
            committed_result = drive_session(session2, patch_file, limits, deadline)
        if (committed_result.size, committed_result.sha256,
                committed_result.windows) != (accepted.size, accepted.sha256,
                                              accepted.windows):
            raise PatchError('verification')

        os.fsync(art_rw)
        final_digest = hash_fd(art_rw, old_size, limits, deadline)
        if final_digest.hex() != new_sha:
            raise PatchError('commit_verify')

        # ---- Commit boundary: durable promise of the new version ----------
        committed_record = dict(record)
        committed_record['phase'] = 'committed'
        committed_record['committed_pid'] = os.getpid()
        write_state(state_dir, committed_record)
        test_hook('install_committed', deadline)

        # Journal no longer needed; the committed state record is the label.
        os.close(jfd)
        jfd = None
        remove_private(journal_path)
        fsync_directory(state_dir)

        return {
            'status': 'installed',
            'mode': 'install',
            'version': 'new',
            'noop': False,
            'path': str(artifact),
            'size': old_size,
            'sha256': new_sha,
            'dev': info.st_dev,
            'ino': info.st_ino,
            'changed_windows': changed_windows,
            'private_journal_bytes': journal_logical,
            'state_phase': 'committed',
        }
    finally:
        for fd in (jfd, art_rw, art_ro, lock_fd):
            if fd is not None:
                try:
                    os.close(fd)
                except OSError:
                    pass


def recover_artifact(artifact_path, limits=Limits(), *, deadline=None):
    """Resolve an interrupted install to a complete old or new version."""
    deadline = deadline if deadline is not None else Deadline(limits)
    artifact = Path(artifact_path).resolve()
    info = _check_artifact(artifact)
    state_dir = state_directory(artifact)
    journal_path = state_dir / JOURNAL_NAME
    lock_fd = open_lock(artifact)
    art_rw = None
    jfd = None
    try:
        remove_private(state_dir / 'state.tmp')
        state = read_state(state_dir)
        phase = (state or {}).get('phase')

        # Nothing was ever installed/interrupted here: pure no-op.
        if state is None and not journal_path.is_file():
            info_now = _check_artifact(artifact)
            return {
                'status': 'noop',
                'mode': 'recover',
                'version': 'unknown',
                'noop': True,
                'path': str(artifact),
                'size': info_now.st_size,
                'sha256': None,
                'dev': info_now.st_dev,
                'ino': info_now.st_ino,
                'state_phase': None,
            }

        if phase in ('committed', 'resolved'):
            expected_sha = state.get('new_sha256') if phase == 'committed' \
                else state.get('old_sha256')
            expected_version = 'new' if phase == 'committed' else 'old'
            if state.get('size') not in (None, info.st_size):
                raise PatchError('recovery_failed')
            art_ro = os.open(artifact, os.O_RDONLY)
            try:
                actual_digest = hash_fd(art_ro, info.st_size, limits, deadline).hex()
            finally:
                os.close(art_ro)
            if expected_sha and actual_digest != expected_sha:
                raise PatchError('recovery_failed')
            if journal_path.is_file():
                remove_private(journal_path)
                fsync_directory(state_dir)
            return {
                'status': 'ok',
                'mode': 'recover',
                'version': expected_version,
                'noop': True,
                'path': str(artifact),
                'size': info.st_size,
                'sha256': expected_sha or actual_digest,
                'dev': info.st_dev,
                'ino': info.st_ino,
                'state_phase': phase,
            }

        # Unresolved accepted install (or orphan journal): undo to old.
        test_hook('recover_start', deadline)
        test_barrier(deadline)
        art_rw = os.open(artifact, os.O_RDWR)
        has_journal = journal_path.is_file()
        if has_journal:
            jfd = os.open(journal_path, os.O_RDONLY)
        first_write = {'done': False}
        restored_records = 0
        if jfd is not None:
            for index, old_bytes in iter_journal(jfd):
                deadline.check()
                pwrite_all(art_rw, old_bytes, index * WINDOW)
                restored_records += 1
                if not first_write['done']:
                    first_write['done'] = True
                    test_hook('recover_first_write', deadline)
        os.fsync(art_rw)
        final_digest = hash_fd(art_rw, info.st_size, limits, deadline).hex()
        expected_old = (state or {}).get('old_sha256')
        if expected_old and final_digest != expected_old:
            raise PatchError('recovery_failed')
        old_sha = expected_old or final_digest

        resolved = {
            'format': STATE_FORMAT,
            'artifact': str(artifact),
            'dev': info.st_dev,
            'ino': info.st_ino,
            'size': info.st_size,
            'old_sha256': old_sha,
            'new_sha256': (state or {}).get('new_sha256'),
            'phase': 'resolved',
            'restored_records': restored_records,
            'pid': os.getpid(),
        }
        write_state(state_dir, resolved)
        test_hook('recover_done', deadline)
        if jfd is not None:
            os.close(jfd)
            jfd = None
        remove_private(journal_path)
        fsync_directory(state_dir)
        return {
            'status': 'recovered',
            'mode': 'recover',
            'version': 'old',
            'noop': False,
            'path': str(artifact),
            'size': info.st_size,
            'sha256': old_sha,
            'dev': info.st_dev,
            'ino': info.st_ino,
            'restored_windows': restored_records,
            'state_phase': 'resolved',
        }
    finally:
        for fd in (jfd, art_rw, lock_fd):
            if fd is not None:
                try:
                    os.close(fd)
                except OSError:
                    pass
