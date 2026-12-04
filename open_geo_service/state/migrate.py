"""Set up the state database when the writer starts, importing the files it replaces once.

What the writer does depends on what it finds (docs/sqlite_for_operational_storage.md, "Moving an
existing instance"): a database at version 1 or later is opened, upgraded to this release's schema
and never imports again. Without one, the `state.initialized` marker decides: it is written once
an instance has a database, created or imported, so a database missing beside it was lost, and
starting would silently begin with no state. Otherwise the files present are imported in one
transaction, which also sets the version, the receipt that the import happened. A database left
at version 0 is an import that was interrupted and rolled back, and is tried again.
"""

from __future__ import annotations

import hashlib
import json
import logging
import sqlite3
from collections.abc import Generator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Literal

from open_geo_service.state import db

logger = logging.getLogger(__name__)

Startup = Literal["opened", "imported", "created"]

RECORDS = "artifacts/records.json"
# The files and folders the database replaces, relative to the data folder.
LEGACY_SOURCES = (
    RECORDS,
    "artifacts/access.json",
    "jobs/jobs.json",
    "openeo_jobs/jobs.json",
    "pipelines",
    "process_graphs/process_graphs.json",
    "schedules.json",
    "schedule_results.json",
    "notifications.json",
    "exports/delivery_reservations.json",
    "gc-pending",
)
IMPORTED_SUFFIX = ".imported"
MARKER = "state.initialized"
"""Written beside the database once the instance has one. Not named `state.sqlite3*`, so removing
the database's files together leaves it."""


class StateDatabaseMissing(RuntimeError):
    """The instance was set up on the database, which is now missing; starting would begin with no state."""


class LegacyStateUnreadable(ValueError):
    """A file being imported is not what its store writes; nothing was imported."""


def prepare(data_root: Path) -> Startup:
    """Open, create or import the state database of the instance at *data_root*; say which.

    Run by the writer at startup, before it serves requests or recovers jobs. Raises
    :class:`StateDatabaseMissing` when the instance had a database that is gone,
    :class:`db.StateDatabaseTooNew` for one a newer release wrote, and
    :class:`LegacyStateUnreadable` naming a file that cannot be imported.
    """
    path = db.database_path(data_root)
    marker = data_root / MARKER
    present: list[str] = []
    connection = db.connect(path) if path.exists() else None
    try:
        version = db.schema_version(connection) if connection is not None else 0
        if connection is not None and version >= 1:
            if version != db.SCHEMA_VERSION:
                with db.write_transaction(connection):
                    db.upgrade(connection)
            # Either is left undone when a crash follows the commit that set the database up.
            _mark_initialized(marker)
            if _meta(connection, "imported_at") is not None:
                _rename_imported(data_root)
            return "opened"
        if marker.exists():
            raise StateDatabaseMissing(
                f"{path} is missing or empty, but this instance was set up on it ({marker} exists), so "
                "starting would begin with no state: restore the database from a backup. An instance moved "
                f"from JSON files can instead run the previous release with its {IMPORTED_SUFFIX} files renamed "
                f"back. To start again with no state on purpose, remove {marker}"
            )
        present = [source for source in LEGACY_SOURCES if (data_root / source).exists()]
        connection = connection or db.connect(path)
        with db.write_transaction(connection):
            db.upgrade(connection)
            if present:
                _import(connection, data_root)
    finally:
        if connection is not None:
            connection.close()
    _mark_initialized(marker)
    if not present:
        return "created"
    _rename_imported(data_root)
    logger.info("Imported %s into %s", ", ".join(present), path)
    return "imported"


def _meta(connection: sqlite3.Connection, key: str) -> str | None:
    row = connection.execute("SELECT value FROM state_meta WHERE key = ?", (key,)).fetchone()
    return None if row is None else str(row[0])


def _mark_initialized(marker: Path) -> None:
    if not marker.exists():
        marker.write_text(f"{db.utc_text(datetime.now(UTC))}\n", encoding="utf-8")


def _imported(path: Path) -> Path:
    return path.with_name(path.name + IMPORTED_SUFFIX)


def _rename_imported(data_root: Path) -> None:
    """Rename each imported file or folder with `.imported`, the mark that the instance has moved."""
    for source in LEGACY_SOURCES:
        path = data_root / source
        if path.exists() and not _imported(path).exists():
            path.rename(_imported(path))


def _import(connection: sqlite3.Connection, data_root: Path) -> None:
    """Copy every store into its table, validated by the model its store reads it with.

    Each row keeps the entry as the file held it, so the stores read back what they wrote.
    """
    from open_geo_service.ingestions.access import DatasetAccess
    from open_geo_service.ingestions.schemas import PublicationStatus
    from open_geo_service.ingestions.services import _decode_record
    from open_geo_service.jobs.models import JobRecord
    from open_geo_service.notifications.webhook import _State as NotificationState
    from open_geo_service.openeo.schemas import OpenEOJobRecord, WorkflowRecord
    from open_geo_service.pipelines.schemas import PipelineRecord
    from open_geo_service.publications.services import managed_dataset_id_for
    from open_geo_service.scheduler.results import SharedResults
    from open_geo_service.scheduler.store import StoredSchedule

    path = data_root / RECORDS
    with _reading(path):
        for seq, item in enumerate(_objects(_load(path, []), path)):
            stored = json.dumps(item)  # before decoding, which makes the paths in *item* absolute
            record = _decode_record(item)
            published = record.publication.status == PublicationStatus.PUBLISHED
            connection.execute(
                "INSERT INTO records VALUES (?, ?, ?, ?, ?, ?)",
                (
                    record.artifact_id,
                    seq,
                    managed_dataset_id_for(record),
                    int(published),
                    db.utc_text(record.created_at),
                    stored,
                ),
            )

    path = data_root / "artifacts/access.json"
    with _reading(path):
        for dataset_id, item in _mapping(_load(path, {}), path).items():
            DatasetAccess.model_validate(item)
            connection.execute("INSERT INTO dataset_access VALUES (?, ?)", (dataset_id, json.dumps(item)))

    path = data_root / "jobs/jobs.json"
    with _reading(path):
        for seq, item in enumerate(_objects(_load(path, []), path)):
            job = JobRecord.model_validate(item)
            connection.execute(
                "INSERT INTO jobs VALUES (?, ?, ?, ?, ?)",
                (job.job_id, seq, job.status.value, db.utc_text(job.created_at), json.dumps(item)),
            )

    path = data_root / "openeo_jobs/jobs.json"
    with _reading(path):
        for seq, item in enumerate(_objects(_load(path, []), path)):
            openeo_job = OpenEOJobRecord.model_validate(item)
            connection.execute(
                "INSERT INTO openeo_jobs VALUES (?, ?, ?, ?, ?, ?)",
                (
                    openeo_job.id,
                    seq,
                    openeo_job.owner,
                    openeo_job.status.value,
                    db.utc_text(openeo_job.created),
                    json.dumps(item),
                ),
            )

    folder = data_root / "pipelines"
    for path in sorted(folder.glob("*.json")) if folder.is_dir() else []:
        with _reading(path):
            item = _load(path, None)
            pipeline = PipelineRecord.model_validate(item)
            if pipeline.spec.id != path.stem:
                raise ValueError(f"the file of pipeline {path.stem!r} holds pipeline {pipeline.spec.id!r}")
            connection.execute("INSERT INTO pipelines VALUES (?, ?)", (pipeline.spec.id, json.dumps(item)))

    path = data_root / "process_graphs/process_graphs.json"
    with _reading(path):
        for seq, item in enumerate(_objects(_load(path, []), path)):
            graph = WorkflowRecord.model_validate(item)
            owner = item.get("owner")
            connection.execute(
                "INSERT INTO process_graphs VALUES (?, ?, ?, ?)",
                (graph.id, seq, owner if isinstance(owner, str) else None, json.dumps(item)),
            )

    path = data_root / "schedules.json"
    with _reading(path):
        for dataset_id, item in _mapping(_load(path, {}), path).items():
            if StoredSchedule.model_validate(item).dataset_id != dataset_id:
                raise ValueError(f"the schedule stored under {dataset_id!r} names another dataset")
            connection.execute("INSERT INTO schedules VALUES (?, ?)", (dataset_id, json.dumps(item)))

    path = data_root / "schedule_results.json"
    with _reading(path):
        shared = _mapping(_load(path, {}), path)
        scheduled = {row[0] for row in connection.execute("SELECT dataset_id FROM schedules")}
        for schedule_id, result in SharedResults.model_validate(shared).results.items():
            if result.dataset_id not in scheduled:
                # Left behind when its schedule was deleted, which the table no longer allows.
                logger.info("Not importing the last result of %s, whose schedule is gone", schedule_id)
                continue
            raw = json.dumps(shared["results"][schedule_id])
            connection.execute("INSERT INTO schedule_results VALUES (?, ?)", (result.dataset_id, raw))
        if shared.get("clock") is not None:
            connection.execute("INSERT INTO schedule_clock VALUES (1, ?)", (json.dumps(shared["clock"]),))

    path = data_root / "notifications.json"
    with _reading(path):
        state = _load(path, None)
        if state is not None:
            NotificationState.model_validate(state)
            connection.execute("INSERT INTO notification_state VALUES (1, ?)", (json.dumps(state),))

    path = data_root / "exports/delivery_reservations.json"
    with _reading(path):
        for key, item in _mapping(_load(path, {}), path).items():
            job_id = _mapping(item, path).get("delivery_job_id")
            if not isinstance(job_id, str):
                raise ValueError(f"the reservation {key!r} names no delivery job")
            connection.execute("INSERT INTO delivery_reservations VALUES (?, ?, ?)", (key, job_id, json.dumps(item)))

    folder = data_root / "gc-pending"
    for marker in sorted(folder.iterdir()) if folder.is_dir() else []:
        if not marker.is_file():
            continue
        try:
            marked = datetime.fromisoformat(marker.read_text(encoding="utf-8").strip())
        except ValueError:
            # As the collection sweep reads an unreadable marker: collect at once.
            logger.warning("Unreadable pending-collection marker %s; importing it as due now", marker)
            marked = datetime.min.replace(tzinfo=UTC)
        connection.execute("INSERT INTO gc_pending VALUES (?, ?)", (marker.name, db.utc_text(marked)))

    try:
        digest = hashlib.sha256((data_root / RECORDS).read_bytes()).hexdigest()
    except FileNotFoundError:
        digest = "none"  # as `records_digest` says for an instance with no records
    connection.executemany(
        "INSERT INTO state_meta VALUES (?, ?)",
        [("imported_at", db.utc_text(datetime.now(UTC))), ("imported_records_digest", digest)],
    )


@contextmanager
def _reading(path: Path) -> Generator[None]:
    """Name *path* in any failure to read or import it."""
    try:
        yield
    except (ValueError, TypeError, sqlite3.IntegrityError) as exc:
        raise LegacyStateUnreadable(f"Cannot import {path}: {exc}") from exc


def _load(path: Path, absent: Any) -> Any:
    """The JSON in *path*, or *absent* when there is no file; an empty file is *absent* too."""
    try:
        text = path.read_text(encoding="utf-8")
    except FileNotFoundError:
        return absent
    return json.loads(text) if text.strip() else absent


def _objects(value: Any, path: Path) -> list[dict[str, Any]]:
    if not isinstance(value, list) or not all(isinstance(item, dict) for item in value):
        raise ValueError(f"{path.name} must hold a list of objects")
    return value


def _mapping(value: Any, path: Path) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise ValueError(f"{path.name} must hold an object")
    return value
