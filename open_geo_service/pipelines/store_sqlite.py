"""Pipelines in the state database, one row each (docs/sqlite_for_operational_storage.md).

The same functions, with the same semantics, as `pipelines/store.py`, which keeps one JSON file
per pipeline. Nothing calls this module until the switch to the state database.
"""

from __future__ import annotations

import sqlite3
from collections.abc import Callable
from typing import TypeVar

from open_geo_service.pipelines.schemas import PipelineRecord, PipelineSpec, ValidationResult
from open_geo_service.pipelines.store import new_record
from open_geo_service.shared.time import utc_now
from open_geo_service.state import db

_T = TypeVar("_T")


def list_records() -> list[PipelineRecord]:
    """Every stored pipeline, by id."""
    rows = db.connection().execute("SELECT record FROM pipelines ORDER BY pipeline_id")
    return [PipelineRecord.model_validate_json(row[0]) for row in rows]


def get_record(pipeline_id: str) -> PipelineRecord | None:
    """One stored pipeline, or None."""
    return _read(db.connection(), pipeline_id)


def update_record(pipeline_id: str, mutation: Callable[[PipelineRecord], _T]) -> tuple[PipelineRecord, _T]:
    """Apply *mutation* to the current record and store the result, in one write transaction.

    The mutation edits the record in place and may raise to abort without writing; it must not
    wait on the network. Raises LookupError when the pipeline does not exist.
    """
    with db.store_write() as connection:
        record = _read(connection, pipeline_id)
        if record is None:
            raise LookupError(f"Unknown pipeline '{pipeline_id}'")
        result = mutation(record)
        record.updated_at = utc_now().isoformat()
        connection.execute(
            "UPDATE pipelines SET record = ? WHERE pipeline_id = ?", (record.model_dump_json(), pipeline_id)
        )
    return record, result


def create_record(spec: PipelineSpec, validation: ValidationResult | None = None) -> PipelineRecord:
    """Store a new pipeline with the validation it was saved on; an existing id is refused."""
    record = new_record(spec, validation)
    try:
        with db.store_write() as connection:
            connection.execute("INSERT INTO pipelines VALUES (?, ?)", (spec.id, record.model_dump_json()))
    except sqlite3.IntegrityError as exc:
        raise ValueError(f"A pipeline with id '{spec.id}' already exists") from exc
    return record


def save_record(record: PipelineRecord) -> PipelineRecord:
    """Overwrite a record as a whole. Only for tests and migrations; requests use `update_record`."""
    with db.store_write() as connection:
        connection.execute(
            "INSERT INTO pipelines VALUES (?, ?) ON CONFLICT (pipeline_id) DO UPDATE SET record = excluded.record",
            (record.spec.id, record.model_dump_json()),
        )
    return record


def delete_record(pipeline_id: str) -> bool:
    """Remove a stored pipeline; True when something was removed."""
    with db.store_write() as connection:
        return connection.execute("DELETE FROM pipelines WHERE pipeline_id = ?", (pipeline_id,)).rowcount > 0


def _read(connection: sqlite3.Connection, pipeline_id: str) -> PipelineRecord | None:
    row = connection.execute("SELECT record FROM pipelines WHERE pipeline_id = ?", (pipeline_id,)).fetchone()
    return None if row is None else PipelineRecord.model_validate_json(row[0])
