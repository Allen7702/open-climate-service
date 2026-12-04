"""openEO job records in the state database, one row each (docs/sqlite_for_operational_storage.md).

The same functions, with the same semantics, as the store in `openeo/jobs.py`, which keeps the
records in `openeo_jobs/jobs.json`. Nothing calls this module until the switch to the state database.
"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Callable

from open_geo_service.openeo.schemas import OpenEOJobRecord
from open_geo_service.state import db

# A new job goes last, as it was appended to the file.
_INSERT = (
    "INSERT INTO openeo_jobs (job_id, seq, owner, status, created_at, record) "
    "VALUES (?, (SELECT coalesce(max(seq) + 1, 0) FROM openeo_jobs), ?, ?, ?, ?)"
)


def serialize(record: OpenEOJobRecord) -> dict[str, object]:
    """The record as stored, with the fields HTTP responses leave out, so they survive a restart."""
    data: dict[str, object] = record.model_dump(mode="json", exclude_none=False)
    data["error_message"] = record.error_message
    data["cancel_requested"] = record.cancel_requested
    data["owner"] = record.owner
    data["trigger_id"] = record.trigger_id
    data["source_event_id"] = record.source_event_id
    data["attempt"] = record.attempt
    data["max_attempts"] = record.max_attempts
    data["retry_at"] = record.retry_at.isoformat() if record.retry_at is not None else None
    data["publishing"] = record.publishing
    data["publication"] = record.publication.model_dump(mode="json") if record.publication is not None else None
    data["events"] = [event.model_dump(mode="json", by_alias=True) for event in record.events]
    data["inputs"] = record.inputs
    return data


def store_list_jobs() -> list[OpenEOJobRecord]:
    """Return all persisted openEO job records, in the order they were created."""
    rows = db.connection().execute("SELECT record FROM openeo_jobs ORDER BY seq")
    return [_decode(row[0]) for row in rows]


def read_job_records() -> list[OpenEOJobRecord]:
    """Every persisted job. The same as `store_list_jobs`, as reading creates nothing here."""
    return store_list_jobs()


def store_get_job(job_id: str) -> OpenEOJobRecord | None:
    """Return one job record, or None if not found."""
    row = db.connection().execute("SELECT record FROM openeo_jobs WHERE job_id = ?", (job_id,)).fetchone()
    return None if row is None else _decode(row[0])


def store_create_job(record: OpenEOJobRecord) -> OpenEOJobRecord:
    """Persist a newly created job; raises ValueError if id already exists."""
    try:
        with db.store_write() as connection:
            connection.execute(_INSERT, _values(record))
    except sqlite3.IntegrityError as exc:
        raise ValueError(f"Job '{record.id}' already exists") from exc
    return record


def store_update_job(job_id: str, mutation: Callable[[OpenEOJobRecord], OpenEOJobRecord]) -> OpenEOJobRecord:
    """Load, mutate, and persist one existing job record; raises KeyError for an unknown id.

    *mutation* runs inside the write transaction, so it must not wait on the network or compute.
    """
    with db.store_write() as connection:
        row = connection.execute("SELECT record FROM openeo_jobs WHERE job_id = ?", (job_id,)).fetchone()
        if row is None:
            raise KeyError(job_id)
        updated = mutation(_decode(row[0]))
        _, owner, status, created_at, record = _values(updated)
        connection.execute(
            "UPDATE openeo_jobs SET owner = ?, status = ?, created_at = ?, record = ? WHERE job_id = ?",
            (owner, status, created_at, record, job_id),
        )
    return updated


def store_delete_job(job_id: str) -> bool:
    """Delete a job; returns True if it existed."""
    with db.store_write() as connection:
        deleted = connection.execute("DELETE FROM openeo_jobs WHERE job_id = ?", (job_id,)).rowcount
    return deleted > 0


def _values(record: OpenEOJobRecord) -> tuple[str, str | None, str, str, str]:
    """The row's columns, from the record as the JSON store writes it."""
    return (
        record.id,
        record.owner,
        record.status.value,
        db.utc_text(record.created),
        json.dumps(serialize(record)),
    )


def _decode(text: str) -> OpenEOJobRecord:
    return OpenEOJobRecord.model_validate(json.loads(text))
