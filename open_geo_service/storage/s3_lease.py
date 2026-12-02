"""The writer lease in an S3 bucket, so one writer per instance holds across machines (CLIM-2062).

The lease is one object, `writer.json` beside `catalog/` under the bucket's prefix, which the
holder rewrites every :data:`RENEW_SECONDS` with a put that only succeeds while the object is
the one it last wrote (its ETag). A holder whose renewal is refused has lost the lease; one that
could not renew for :data:`STOP_SECONDS` may have. Either way it writes no more
(:meth:`S3Lease.check`).

The writer rewrites `catalog/` from the records in its own data folder, so the lease also hands
those records on: a writer that exits releases the lease with a digest of its records, and the
next writer takes it only with the same records, asked or not: other records are known to
differ. A lease never released, or a catalog with no lease, is taken over only when asked
(`force`): whether the old writer has stopped, and whether its last writes have landed, is known
to the operator, not to the bucket.

A writer that releases the lease first waits for its bucket writes in flight (:meth:`S3Lease.writing`),
and leaves the lease unreleased if they do not finish within :data:`DRAIN_SECONDS`. What this
cannot cover is a crash, or a lost lease, between :meth:`S3Lease.check` and the write after it. A
raster commit is still guarded there by Icechunk's conditional commit; a file write is not, which
the instance guide names.
"""

from __future__ import annotations

import json
import logging
import threading
import time
import uuid
from collections.abc import Generator, Mapping
from contextlib import contextmanager
from typing import Any

import obstore
import obstore.exceptions
from obstore.store import S3Store

logger = logging.getLogger(__name__)

KEY = "writer.json"
CATALOG_KEY = "catalog/catalog.json"
"""Written by every writer's start, so a prefix without it has no catalog to describe wrongly."""
RENEW_SECONDS = 20.0
STOP_SECONDS = 50.0
"""How long a holder that could not renew keeps writing; then another may have taken the lease."""
DRAIN_SECONDS = 5.0
"""How long a release waits for bucket writes in flight.

Short, as it comes after the stop has waited for open requests, and both must fit in the stop
grace period (docs/instance_guide.md, "Time to stop").
"""


class LeaseRefusedError(RuntimeError):
    """The lease is held by another writer, or this one lost it."""


class S3Lease:
    """This process's hold on the writer lease in one bucket prefix."""

    def __init__(self, store: S3Store, holder: Mapping[str, object]) -> None:
        self._store = store
        self._holder = dict(holder)
        self._etag: str | None = None
        self._renewed = (0.0, 0.0)
        self._lost = False
        self._released = False
        self._refusing = False
        self._writes = 0
        self._writes_changed = threading.Condition()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def acquire(self, records: str, *, force: bool = False) -> None:
        """Take the lease if its last holder released it with *records*, the digest of this writer's records.

        Also taken in a prefix with neither a lease nor a catalog. Otherwise, and when another
        writer takes it first, raises :class:`LeaseRefusedError` naming the holder. *force* takes
        a lease never released, or a prefix with a catalog but no lease; never one released
        with other records.
        """
        etag, holder, released, left = self._read()
        if etag is not None and released and left != records:
            raise LeaseRefusedError(
                f"this data_dir's records are not those {holder} left when it released the writer lease; "
                "the takeover setting does not override this"
            )
        if not force:
            if etag is None and self._catalog_exists():
                raise LeaseRefusedError(
                    "the bucket holds a catalog but no writer lease, so no records are known to match it"
                )
            if etag is not None and not released:
                raise LeaseRefusedError(f"{holder} holds the writer lease and has not released it")
        try:
            self._put("create" if etag is None else {"e_tag": etag})
        except (obstore.exceptions.AlreadyExistsError, obstore.exceptions.PreconditionError) as exc:
            raise LeaseRefusedError("another writer took the writer lease first") from exc
        if force:
            logger.warning("Took over the writer lease of %s, as asked", holder)
        self._thread = threading.Thread(target=self._renew_until_stopped, name="writer-lease", daemon=True)
        self._thread.start()

    def check(self) -> None:
        """Raise :class:`LeaseRefusedError` unless this process still holds the lease, and renewed it in time."""
        if self._lost:
            raise LeaseRefusedError("this process lost the writer lease to another writer")
        if self._released or self._refusing:
            raise LeaseRefusedError("this process is releasing the writer lease")
        if self._since_renewed() > STOP_SECONDS:
            raise LeaseRefusedError(
                f"this process could not renew the writer lease for {STOP_SECONDS:.0f} s, "
                "so another writer may have taken it"
            )

    def refuse_writes(self) -> None:
        """Refuse every write from now on, before the records' digest is taken for :meth:`release`."""
        self._refusing = True

    @contextmanager
    def writing(self) -> Generator[None]:
        """Count a bucket write in flight, from before its :meth:`check` until it has landed or failed."""
        with self._writes_changed:
            self._writes += 1
        try:
            yield
        finally:
            with self._writes_changed:
                self._writes -= 1
                self._writes_changed.notify_all()

    def drain(self) -> bool:
        """Wait up to :data:`DRAIN_SECONDS` for the writes in flight; whether they all finished."""
        with self._writes_changed:
            return self._writes_changed.wait_for(lambda: self._writes == 0, DRAIN_SECONDS)

    def release(self, records: str) -> None:
        """Stop renewing and release the lease with *records*, the digest of the records this writer leaves.

        Released with a write that succeeds only while the lease is still this process's: an
        unconditional one could overwrite the lease of a writer that took it over meanwhile.
        Released once; a later call does nothing.
        """
        if self._released:
            return
        self._stop.set()
        self._released = True  # a thread still running writes no more
        if self._thread is not None:
            # Unbounded: a renewal in flight sets the ETag the release needs, and S3's timeouts bound it.
            self._thread.join()
        if self._lost or self._since_renewed() > STOP_SECONDS:
            return  # another writer may hold it now
        try:
            self._put({"e_tag": self._etag}, released=records)
        except obstore.exceptions.PreconditionError:
            pass  # taken over meanwhile: it is the other writer's
        except obstore.exceptions.BaseError:
            logger.warning("Could not release the writer lease; the next writer has to take it over")

    def _since_renewed(self) -> float:
        """Seconds since the last renewal was sent, by whichever clock says longer.

        The monotonic clock stops while a laptop sleeps, on Linux and macOS; the wall clock does
        not, so a writer that slept through a takeover stops writing when it wakes. The wall clock
        set back cannot hide it either, as the larger of the two counts.
        """
        monotonic, wall = self._renewed
        return max(time.monotonic() - monotonic, time.time() - wall)

    def _catalog_exists(self) -> bool:
        try:
            obstore.head(self._store, CATALOG_KEY)
        except FileNotFoundError:
            return False
        return True

    def _read(self) -> tuple[str | None, str, bool, str | None]:
        """The lease's ETag, who holds it, whether its holder released it, and the records it left then."""
        try:
            result = obstore.get(self._store, KEY)
        except FileNotFoundError:
            return None, "nobody", False, None
        etag = result.meta.get("e_tag")
        try:
            held = json.loads(bytes(result.bytes()))
            holder = f"{held['role']} (pid {held['pid']} on {held['host']}, since {held['since']})"
            left = held.get("released_records")
        except (ValueError, KeyError, TypeError, AttributeError):
            holder, left = "another process", None
        return (str(etag) if etag else None), holder, left is not None, (str(left) if left is not None else None)

    def _put(self, mode: Any, *, released: str | None = None) -> None:
        # A new nonce on every write: an ETag may be the content's hash, and a renewal must change it.
        body = json.dumps({**self._holder, "renewal": uuid.uuid4().hex, "released_records": released}).encode()
        # Timed from before the request: a slow reply must not stretch the window past a contender's.
        sent = (time.monotonic(), time.time())
        result = obstore.put(self._store, KEY, body, mode=mode)
        self._etag = result.get("e_tag")
        self._renewed = sent

    def _renew_until_stopped(self) -> None:
        while not self._stop.wait(RENEW_SECONDS):
            try:
                self._put({"e_tag": self._etag})
            except obstore.exceptions.PreconditionError:
                self._lost = True
                logger.error("Lost the writer lease to another writer; this process writes no more")
                return
            except Exception:
                # Kept trying: `check` refuses writes once the lease could have expired.
                logger.warning("Could not renew the writer lease; trying again", exc_info=True)
