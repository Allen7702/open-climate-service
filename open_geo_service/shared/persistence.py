"""Atomic JSON replacement protected by a stable sibling lock file."""

import json
import os
import stat
import tempfile
import time
from collections.abc import Generator
from contextlib import ExitStack, contextmanager
from pathlib import Path
from typing import Any

import portalocker

from open_geo_service import writer_lease

# Read once at import: os.umask can only be read by setting it, which is not thread-safe later.
_UMASK = os.umask(0)
os.umask(_UMASK)

LOCK_RETRY_SECONDS = 0.05


def lock_exclusive(handle: Any) -> None:
    """Lock the open file ``handle`` exclusively, waiting however long another holder keeps it.

    portalocker's blocking lock gives up after about 9 seconds on Windows, where the C runtime
    tries ``LK_LOCK`` ten times a second apart, so this retries the non-blocking lock instead.
    """
    while True:
        try:
            portalocker.lock(handle, portalocker.LOCK_EX | portalocker.LOCK_NB)
            return
        except portalocker.exceptions.AlreadyLocked:
            time.sleep(LOCK_RETRY_SECONDS)


@contextmanager
def index_lock(path: Path) -> Generator[None]:
    """Lock before opening the index; replacement must not replace the lock inode.

    For writes only. Raises `WriterLeaseHeld` before creating or waiting on the lock when this
    process may not write to the instance (`writer_lease.py`), and again once it holds the lock:
    a writer that stopped meanwhile has taken its records' digest under this lock, which a write
    landing after it would make wrong.
    """
    writer_lease.ensure_held()
    with exclusive_lock(path):
        writer_lease.ensure_held()
        yield


@contextmanager
def exclusive_lock(path: Path) -> Generator[None]:
    """The lock of the index at *path*, with no writer lease check, as for reading it whole."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path.with_suffix(path.suffix + ".lock"), "a", encoding="utf-8") as handle:
        lock_exclusive(handle)
        try:
            yield
        finally:
            portalocker.unlock(handle)


class AlreadyLocked(Exception):
    """Raised by :func:`try_index_lock` when the lock is already held."""


@contextmanager
def try_index_lock(path: Path) -> Generator[None]:
    """Acquire the index lock without blocking; raise ``AlreadyLocked`` if held.

    Checks the writer lease first, as :func:`index_lock` does.
    """
    writer_lease.ensure_held()
    path.parent.mkdir(parents=True, exist_ok=True)
    lock = portalocker.Lock(
        path.with_suffix(path.suffix + ".lock"),
        timeout=0,
        flags=portalocker.LOCK_EX | portalocker.LOCK_NB,
    )
    try:
        lock.acquire()
    except portalocker.exceptions.LockException as exc:
        raise AlreadyLocked(str(path)) from exc
    try:
        yield
    finally:
        lock.release()


@contextmanager
def execution_lease(path: Path) -> Generator[bool]:
    """Hold an exclusive execution lease for the block; yield whether it was won.

    A job may execute in at most one process at a time. The lease is a file lock, so the
    operating system releases it when its process exits, and a crash never leaves a job
    leased. A lost lease is reported by yielding False rather than raising, so the caller
    decides what not running the job means.
    """
    with ExitStack() as stack:
        try:
            stack.enter_context(try_index_lock(path))
        except AlreadyLocked:
            yield False
            return
        yield True


def atomic_json(path: Path, value: Any) -> None:
    """Flush contents and directory entries before returning to the caller."""
    # Keep parity with the previous store: a completed job whose result
    # carries NaN must still persist rather than failing the write.
    atomic_text(path, json.dumps(value, allow_nan=True))


def atomic_text(path: Path, text: str) -> None:
    """Replace *path* with *text* whole, so a reader sees the old file or the new one, never part of one.

    Flushes contents and directory entries before returning to the caller. Raises
    `WriterLeaseHeld` when this process may not write to the instance (`writer_lease.py`).
    """
    writer_lease.ensure_held()
    temporary: str | None = None
    try:
        with tempfile.NamedTemporaryFile(
            dir=path.parent, prefix=".index-", mode="w", encoding="utf-8", delete=False
        ) as handle:
            temporary = handle.name
            handle.write(text)
            handle.flush()
            os.fsync(handle.fileno())
        os.chmod(temporary, _file_mode(path))
        replace_file(temporary, path)
        temporary = None
        if os.name != "nt":
            descriptor = os.open(path.parent, os.O_RDONLY)
            try:
                os.fsync(descriptor)
            finally:
                os.close(descriptor)
    finally:
        if temporary is not None:
            Path(temporary).unlink(missing_ok=True)


def _file_mode(path: Path) -> int:
    """The mode *path* has, or the one a new file gets; the temporary file starts owner-only."""
    try:
        return stat.S_IMODE(path.stat().st_mode)
    except FileNotFoundError:
        return 0o666 & ~_UMASK


def replace_file(source: str | Path, target: Path, attempts: int = 20) -> None:
    """`os.replace`, retried briefly while Windows refuses to replace a file a reader has open.

    Readers of some indexes, such as the artifact records, do not take the lock, so they never wait
    on a writer. On Windows a replace can then land while one of them holds the file and fail with
    `PermissionError`; the read takes milliseconds, so the replace succeeds a moment later.
    Elsewhere it never fails this way.
    """
    for attempt in range(attempts):
        try:
            os.replace(source, target)
            return
        except PermissionError:
            if attempt == attempts - 1:
                raise
            time.sleep(0.01)
