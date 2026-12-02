"""The writer lease: one process per instance writes to its data folder.

The rule and what runs beside the writer are in the instance guide (`docs/instance_guide.md`,
"One writer per instance"). The lease is a file lock in the data folder, so the operating system
releases it when its process exits and a crashed writer never blocks the next one. With
`catalog/` in a bucket, the writer also holds a lease object there, which writers on other
machines see (`storage.s3_lease`); a writer takes it only with the records its last holder left,
or when :data:`TAKE_OVER_ENV` is set.

The writing server takes it at startup, and every write to a store or a record checks it
(:func:`ensure_held`), so a script or notebook that writes without taking it first still cannot
write beside the server. Both keep it until the process exits. A host command takes it for its
run (:func:`hold`). A read-only server refuses every write (:func:`refuse_writes`).
"""

from __future__ import annotations

import atexit
import json
import logging
import os
import socket
import threading
from collections.abc import Generator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING

import portalocker

from open_geo_service import config as api_config

if TYPE_CHECKING:
    from open_geo_service.storage.s3_lease import S3Lease

logger = logging.getLogger(__name__)

LOCK_NAME = "writer.lock"
# Beside the lock rather than in it: on Windows another process cannot read a locked file.
HOLDER_NAME = "writer.json"
TAKE_OVER_ENV = "GEOSERVICE_TAKE_OVER_WRITER_LEASE"
"""Set to 1 for one start, to take over a bucket's lease its holder did not release."""


@dataclass
class _Hold:
    """The writer lease this process holds on one data folder: its file lock, and its lease in the bucket."""

    lock: portalocker.Lock
    bucket: S3Lease | None = None


# The leases this process holds, by data folder. Several only in tests, which switch instances.
_held: dict[Path, _Hold] = {}
_held_mutex = threading.Lock()
# Set by a read-only server, which must never become the writer, not even when none is running.
_read_only = False
# One per feature collection or table dataset written in this process (`dataset_lock`).
_dataset_locks: dict[str, threading.Lock] = {}
_dataset_locks_mutex = threading.Lock()


class WriterLeaseHeld(RuntimeError):
    """This process may not write: another process holds the writer lease, or it is a read-only server."""


@contextmanager
def hold(role: str) -> Generator[None]:
    """Hold the writer lease of the configured data folder for the block.

    *role* says what this process is (``"server"``, ``"migrate_layout"``), so a process
    that is refused can name the holder. Raises :class:`WriterLeaseHeld` without waiting
    when another process holds it. If this process already holds it, the block runs under
    that lease and leaves it held.
    """
    data_root = api_config.get_data_root()
    taken = _acquire(data_root, role)
    try:
        yield
    finally:
        if taken:
            _release(data_root)


def ensure_held(role: str = "a script or notebook") -> None:
    """Take the writer lease for the rest of this process, unless it already holds it.

    Called by the writing server at startup and before every write to a store or a record.
    *role* is as for :func:`hold`. Raises :class:`WriterLeaseHeld` when another process holds
    it, or when this process is a read-only server.
    """
    data_root = api_config.get_data_root()
    if _read_only:
        raise WriterLeaseHeld(f"This server is read-only and does not write to {data_root}.")
    if _acquire(data_root, role):
        # A warning for a script or notebook, so it shows under the default logging: while it
        # runs, the server refuses to start.
        level = logging.INFO if role == "server" else logging.WARNING
        logger.log(level, "Took the writer lease of %s for this process, as %s", data_root, role)
    _check_bucket(data_root)  # also on taking it: a slow first write of the lease may have let it lapse


def dataset_lock(dataset_id: str) -> threading.Lock:
    """The lock that serializes writes to one feature collection or table dataset, in this process.

    A write puts a new file and then the record naming it, so two writes to one dataset take
    turns, or one could register a file the other's cleanup removes. Within one process is
    enough: the lease keeps every other process from writing. Raises :class:`WriterLeaseHeld`,
    as every write does, when this process may not write.
    """
    ensure_held()
    with _dataset_locks_mutex:
        return _dataset_locks.setdefault(dataset_id, threading.Lock())


def refuse_writes() -> None:
    """Make every later write in this process raise :class:`WriterLeaseHeld`; for a read-only server."""
    global _read_only
    _read_only = True


def release_all() -> None:
    """Release every lease this process holds and allow writes again; for tests.

    The tests run many instances in one process.
    """
    global _read_only
    _read_only = False
    for data_root in list(_held):
        _release(data_root)


def _acquire(data_root: Path, role: str) -> bool:
    """Take the lease of *data_root*; return False when this process already holds it."""
    with _held_mutex:
        if data_root in _held:
            return False
        data_root.mkdir(parents=True, exist_ok=True)
        lock = portalocker.Lock(
            data_root / LOCK_NAME, mode="a", timeout=0, flags=portalocker.LOCK_EX | portalocker.LOCK_NB
        )
        try:
            lock.acquire()
        except portalocker.exceptions.LockException as exc:
            raise WriterLeaseHeld(_refusal(data_root)) from exc
        holder = {
            "role": role,
            "pid": os.getpid(),
            "host": socket.gethostname(),
            "since": datetime.now(UTC).isoformat(timespec="seconds"),
        }
        try:
            # Not atomic: a refused process that reads it half-written names "another process".
            (data_root / HOLDER_NAME).write_text(json.dumps(holder), encoding="utf-8")
            bucket = _acquire_bucket(holder)
        except BaseException:
            (data_root / HOLDER_NAME).unlink(missing_ok=True)
            lock.release()
            raise
        _held[data_root] = _Hold(lock, bucket)
        return True


def _acquire_bucket(holder: Mapping[str, object]) -> S3Lease | None:
    """Take the lease in the bucket `catalog/` is in, or None when it is on the local disk."""
    from open_geo_service import storage
    from open_geo_service.storage import s3_lease

    settings = storage.backend_settings()
    if settings is None:
        return None
    lease = s3_lease.S3Lease(storage.s3.store(settings), holder)
    try:
        lease.acquire(_records_digest(), force=os.environ.get(TAKE_OVER_ENV) == "1")
    except s3_lease.LeaseRefusedError as exc:
        raise WriterLeaseHeld(
            f"{exc}, in bucket {settings.bucket}. One process per instance writes: to run a second server "
            "beside the writer, set read_only: true. To replace the writer, stop it and start this one with "
            f"its data_dir; once that is done, {TAKE_OVER_ENV}=1 takes over a lease it did not release."
        ) from exc
    return lease


def _records_digest() -> str:
    from open_geo_service.ingestions.services import records_digest

    return records_digest()


def _release_bucket(bucket: S3Lease) -> None:
    """Release *bucket* with the digest of the records as this writer leaves them.

    Writes are refused first, so none lands after the digest. Taken under the records lock, so a
    record write already holding it finishes first; one waiting for it is refused once it has it.
    """
    bucket.refuse_writes()
    if not bucket.drain():
        # Still renewed while the write runs; released at exit if it has finished by then.
        logger.warning("A bucket write is still in flight, so the writer lease is not released yet")
        return
    bucket.release(_records_digest())


@contextmanager
def bucket_write() -> Generator[None]:
    """A write to the bucket: refused unless this process holds the lease, and waited for by a release.

    Counted before the check, so a release that refuses writes either refuses this one or waits for it.
    """
    ensure_held()
    data_root = api_config.get_data_root()
    hold = _held.get(data_root)
    if hold is None or hold.bucket is None:
        yield
        return
    with hold.bucket.writing():
        _check_bucket(data_root)
        yield


def _check_bucket(data_root: Path) -> None:
    """Refuse a write once this process may have lost its lease in the bucket."""
    from open_geo_service.storage import s3_lease

    hold = _held.get(data_root)
    if hold is None or hold.bucket is None:
        return
    try:
        hold.bucket.check()
    except s3_lease.LeaseRefusedError as exc:
        raise WriterLeaseHeld(f"Refusing to write to {data_root}: {exc}.") from exc


def _release(data_root: Path) -> None:
    with _held_mutex:
        hold = _held.pop(data_root, None)
        if hold is not None:
            if hold.bucket is not None:
                _release_bucket(hold.bucket)
            (data_root / HOLDER_NAME).unlink(missing_ok=True)
            hold.lock.release()


def _forget_after_fork() -> None:
    """Start a forked child with no lease and no dataset locks, so it is refused while its parent holds one.

    The child inherits the parent's locked file and `_held`. Only the child's copy of the file
    is closed: unlocking it would release the lock the two share, and with it the parent's lease.
    The child also inherits the dataset locks, held for good if another thread held them at the fork.
    """
    global _held_mutex, _dataset_locks, _dataset_locks_mutex
    _held_mutex = threading.Lock()  # another thread may have held it at the fork
    for hold in _held.values():
        if hold.lock.fh is not None:
            hold.lock.fh.close()
        # The bucket lease stays its parent's: the child never renews nor removes it.
    _held.clear()
    _dataset_locks = {}
    _dataset_locks_mutex = threading.Lock()


def release_buckets() -> None:
    """Release the leases in buckets, so the next writer with these records takes them.

    Called when the server's services stop and again at exit, for a script. At exit it runs
    after Python has joined the threads that are not daemons, the job workers among them. A
    thread still running after a release is refused its next write. The file lock is kept:
    the operating system releases it when the process exits.
    """
    for hold in list(_held.values()):
        if hold.bucket is not None:
            _release_bucket(hold.bucket)


atexit.register(release_buckets)


if hasattr(os, "register_at_fork"):  # not on Windows, which has no fork
    os.register_at_fork(after_in_child=_forget_after_fork)


def _refusal(data_root: Path) -> str:
    try:
        holder = json.loads((data_root / HOLDER_NAME).read_text(encoding="utf-8"))
        who = f"{holder['role']} (pid {holder['pid']} on {holder['host']}, since {holder['since']})"
    except (OSError, ValueError, KeyError, TypeError):
        who = "another process"
    return (
        f"{who} is already writing to {data_root}. One process per instance writes: stop it first, "
        "or, to run a second server beside it, set read_only: true."
    )
