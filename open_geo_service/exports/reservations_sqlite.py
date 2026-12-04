"""Delivery reservations in the state database, one row per idempotency key.

The same functions, with the same semantics, as `exports/reservations.py`, which keeps them in
`exports/delivery_reservations.json`. Nothing calls this module until the switch to the state
database.
"""

from __future__ import annotations

import json
import sqlite3
import threading
from collections.abc import Generator
from contextlib import contextmanager
from typing import cast

from open_geo_service.state import db

# Within one process is enough: the writer lease keeps every other process from writing.
_submission = threading.Lock()


@contextmanager
def submission_lock() -> Generator[None]:
    """Serialize reservation, job creation and enqueue in the writer.

    A lock rather than one transaction: the job is created in a transaction of its own.
    """
    with _submission:
        yield


def find_delivery(idempotency_key: str) -> dict[str, object] | None:
    """Return the reservation for one idempotency key, or None."""
    row = (
        db.connection()
        .execute("SELECT record FROM delivery_reservations WHERE idempotency_key = ?", (idempotency_key,))
        .fetchone()
    )
    return None if row is None else cast(dict[str, object], json.loads(row[0]))


def reserve_delivery(
    idempotency_key: str,
    *,
    delivery_job_id: str,
    export_id: str,
    source_job_id: str,
    dry_run: bool,
    fingerprint: str,
) -> None:
    """Persist one delivery reservation, refusing a duplicate key."""
    record = {
        "delivery_job_id": delivery_job_id,
        "export_id": export_id,
        "source_job_id": source_job_id,
        "dry_run": dry_run,
        "fingerprint": fingerprint,
    }
    try:
        with db.store_write() as connection:
            connection.execute(
                "INSERT INTO delivery_reservations VALUES (?, ?, ?)",
                (idempotency_key, delivery_job_id, json.dumps(record)),
            )
    except sqlite3.IntegrityError as exc:
        raise ValueError("Delivery reservation already exists") from exc
