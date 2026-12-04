"""Native job records in the state database, one row each (docs/sqlite_for_operational_storage.md).

The same functions, with the same semantics, as `jobs/store.py`, which keeps the records in
`jobs/jobs.json`. A write changes one row in one short transaction, so its cost does not grow with
the number of jobs. Nothing calls this module until the switch to the state database.
"""

from __future__ import annotations

import json
import sqlite3
from collections.abc import Callable

from open_geo_service.jobs.models import JobRecord
from open_geo_service.state import db

# A new job goes last, as it was appended to the file; an upsert keeps a job's place.
_INSERT = (
    "INSERT INTO jobs (job_id, seq, status, created_at, record) "
    "VALUES (?, (SELECT coalesce(max(seq) + 1, 0) FROM jobs), ?, ?, ?)"
)


def list_job_records() -> list[JobRecord]:
    """Return all persisted job records, in the order they were created."""
    rows = db.connection().execute("SELECT record FROM jobs ORDER BY seq")
    return [_decode(row[0]) for row in rows]


def get_job_record(job_id: str) -> JobRecord | None:
    """Return one job record if present."""
    row = db.connection().execute("SELECT record FROM jobs WHERE job_id = ?", (job_id,)).fetchone()
    return None if row is None else _decode(row[0])


def create_job_record(record: JobRecord) -> JobRecord:
    """Persist a newly created job record; raises ValueError when its id is taken."""
    try:
        with db.store_write() as connection:
            connection.execute(_INSERT, _values(record))
    except sqlite3.IntegrityError as exc:
        raise ValueError(f"Job '{record.job_id}' already exists") from exc
    return record


def upsert_job_record(record: JobRecord) -> JobRecord:
    """Persist the full replacement state for one job."""
    with db.store_write() as connection:
        connection.execute(
            f"{_INSERT} ON CONFLICT (job_id) DO UPDATE SET "
            "status = excluded.status, created_at = excluded.created_at, record = excluded.record",
            _values(record),
        )
    return record


def mutate_job_record(job_id: str, mutation: Callable[[JobRecord], JobRecord]) -> JobRecord:
    """Load, mutate, and persist one existing job record; raises KeyError for an unknown id.

    *mutation* runs inside the write transaction, so it must not wait on the network or compute.
    """
    with db.store_write() as connection:
        row = connection.execute("SELECT record FROM jobs WHERE job_id = ?", (job_id,)).fetchone()
        if row is None:
            raise KeyError(job_id)
        updated = mutation(_decode(row[0]))
        _, status, created_at, record = _values(updated)
        connection.execute(
            "UPDATE jobs SET status = ?, created_at = ?, record = ? WHERE job_id = ?",
            (status, created_at, record, job_id),
        )
    return updated


def _values(record: JobRecord) -> tuple[str, str, str, str]:
    """The row's columns, from the record as the JSON store writes it."""
    return (
        record.job_id,
        record.status.value,
        db.utc_text(record.created_at),
        json.dumps(record.model_dump(mode="json")),
    )


def _decode(text: str) -> JobRecord:
    return JobRecord.model_validate(json.loads(text))
