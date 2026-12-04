"""The state database: what the writer does at its start, and how readers open it (CLIM-927)."""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import sys
from datetime import UTC, datetime
from pathlib import Path

import pytest

from open_geo_service.ingestions import services as ingestion_services
from open_geo_service.ingestions.schemas import (
    ArtifactCoverage,
    ArtifactFormat,
    ArtifactPublication,
    ArtifactRecord,
    ArtifactRequestScope,
    CoverageSpatial,
    CoverageTemporal,
    PublicationStatus,
)
from open_geo_service.jobs.models import JobRecord, JobStatus
from open_geo_service.notifications import state as notification_state
from open_geo_service.openeo import jobs as openeo_jobs
from open_geo_service.openeo.schemas import OpenEOJobRecord, OpenEOJobStatus
from open_geo_service.pipelines.schemas import PipelineRecord, PipelineSpec
from open_geo_service.scheduler.dispatcher import CheckOutcome, CheckResult
from open_geo_service.scheduler.results import ClockBeat, SharedResults
from open_geo_service.scheduler.store import StoredSchedule
from open_geo_service.state import db, migrate

CREATED = datetime(2026, 11, 1, 6, 0, tzinfo=UTC)


def _record(artifact_id: str, dataset_id: str, status: PublicationStatus) -> ArtifactRecord:
    return ArtifactRecord(
        artifact_id=artifact_id,
        dataset_id=dataset_id,
        dataset_name=dataset_id,
        variable="precip",
        variables=["precip"],
        format=ArtifactFormat.ICECHUNK,
        path=f"catalog/rasters/{dataset_id}/{dataset_id}.icechunk",
        request_scope=ArtifactRequestScope(start="2026-01-01", end="2026-01-10", bbox=(1.0, 2.0, 3.0, 4.0)),
        coverage=ArtifactCoverage(
            temporal=CoverageTemporal(start="2026-01-01", end="2026-01-10"),
            spatial=CoverageSpatial(xmin=1.0, ymin=2.0, xmax=3.0, ymax=4.0),
        ),
        created_at=CREATED,
        publication=ArtifactPublication(status=status, collection_id=dataset_id),
    )


def _write(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")


def _legacy_instance(root: Path) -> None:
    """A data folder as the JSON stores leave it, written by their own serializers where they have one."""
    records = [
        _record("b-2", "rain", PublicationStatus.PUBLISHED),
        _record("a-1", "facilities", PublicationStatus.UNPUBLISHED),
    ]
    _write(root / "artifacts/records.json", ingestion_services._encode_records(records))
    _write(
        root / "artifacts/access.json", json.dumps({"facilities": {"mode": "restricted", "readers": ["token:caps"]}})
    )
    jobs = [
        JobRecord(job_id=f"job-{n}", process_id="ingestion", status=JobStatus.SUCCESSFUL, created_at=CREATED, attempt=1)
        for n in (2, 1)
    ]
    _write(root / "jobs/jobs.json", json.dumps([job.model_dump(mode="json") for job in jobs]))
    openeo_job = OpenEOJobRecord(id="batch-1", status=OpenEOJobStatus.QUEUED, created=CREATED, owner="token:caps")
    openeo_job.retry_at = CREATED  # one of the fields HTTP responses leave out
    _write(root / "openeo_jobs/jobs.json", json.dumps([openeo_jobs._serialize(openeo_job)]))
    spec = PipelineSpec.model_validate(
        {
            "id": "rain-to-dhis2",
            "name": "Rain to DHIS2",
            "workflow": {"id": "aggregate_by_features", "arguments": {"dataset_id": "rain"}},
            "destination": {"plugin": "dhis2", "settings": {}},
        }
    )
    _write(
        root / "pipelines/rain-to-dhis2.json",
        PipelineRecord(spec=spec, created_at=CREATED.isoformat()).model_dump_json(),
    )
    graphs = [{"id": "rain_mean", "process_graph": {}, "owner": "token:caps"}]
    _write(root / "process_graphs/process_graphs.json", json.dumps(graphs))
    schedule = StoredSchedule(dataset_id="rain", cron="0 6 * * *")
    _write(root / "schedules.json", json.dumps({"rain": schedule.model_dump(mode="json")}))
    # The second result's schedule was deleted, which left the result behind.
    results = {
        f"dataset-sync:{dataset_id}": CheckResult(
            schedule_id=f"dataset-sync:{dataset_id}",
            dataset_id=dataset_id,
            outcome=CheckOutcome.SUBMITTED,
            message="ok",
        )
        for dataset_id in ("rain", "gone")
    }
    shared = SharedResults(results=results, clock=ClockBeat(pid=1, host="writer"))
    _write(root / "schedule_results.json", shared.model_dump_json())
    _write(root / "notifications.json", notification_state.State(since=CREATED).model_dump_json())
    reservation = {
        "delivery_job_id": "job-3",
        "export_id": "x",
        "source_job_id": "job-1",
        "dry_run": False,
        "fingerprint": "f",
    }
    _write(root / "exports/delivery_reservations.json", json.dumps({"key-1": reservation}))
    _write(root / "gc-pending/rain", CREATED.isoformat())
    _write(root / "gc-pending/facilities", "not a time")


def _rows(root: Path, sql: str) -> list[tuple[object, ...]]:
    connection = db.connect_read_only(db.database_path(root))
    try:
        return connection.execute(sql).fetchall()
    finally:
        connection.close()


def _set_version(root: Path, version: int) -> None:
    connection = db.connect(db.database_path(root))
    connection.execute(f"PRAGMA user_version = {version}")
    connection.close()


def _remove_database(root: Path) -> None:
    for suffix in ("", "-wal", "-shm"):
        Path(f"{db.database_path(root)}{suffix}").unlink(missing_ok=True)


def test_a_new_instance_gets_a_database_and_keeps_needing_it(tmp_path: Path) -> None:
    assert migrate.prepare(tmp_path) == "created"
    assert (tmp_path / migrate.MARKER).exists()
    assert _rows(tmp_path, "PRAGMA user_version") == [(db.SCHEMA_VERSION,)]
    assert _rows(tmp_path, "SELECT count(*) FROM state_meta") == [(0,)]

    # A database a newer release wrote is refused by writer and reader, and its version left as it is.
    _set_version(tmp_path, db.SCHEMA_VERSION + 1)
    with pytest.raises(db.StateDatabaseTooNew, match="newer release"):
        migrate.prepare(tmp_path)
    with pytest.raises(db.StateDatabaseUnavailable, match=f"schema version {db.SCHEMA_VERSION + 1}"):
        db.connect_read_only(db.database_path(tmp_path))
    _set_version(tmp_path, db.SCHEMA_VERSION)
    assert migrate.prepare(tmp_path) == "opened"

    # Losing the database is refused rather than started empty, though nothing was ever imported.
    _remove_database(tmp_path)
    with pytest.raises(migrate.StateDatabaseMissing, match=migrate.MARKER):
        migrate.prepare(tmp_path)


def test_an_existing_instance_is_imported_once(tmp_path: Path) -> None:
    _legacy_instance(tmp_path)
    digest = hashlib.sha256((tmp_path / "artifacts/records.json").read_bytes()).hexdigest()
    stored = json.loads((tmp_path / "artifacts/records.json").read_text(encoding="utf-8"))

    assert migrate.prepare(tmp_path) == "imported"

    # Each row keeps the entry as its file held it, in the file's order, with the queried columns copied out.
    rows = _rows(tmp_path, "SELECT artifact_id, dataset_id, published, created_at, record FROM records ORDER BY seq")
    assert [row[:4] for row in rows] == [
        ("b-2", "rain", 1, "2026-11-01T06:00:00.000000Z"),
        ("a-1", "facilities", 0, "2026-11-01T06:00:00.000000Z"),
    ]
    assert [json.loads(str(row[4])) for row in rows] == stored
    assert _rows(tmp_path, "SELECT job_id FROM jobs ORDER BY seq") == [("job-2",), ("job-1",)]
    [(owner, record)] = _rows(tmp_path, "SELECT owner, record FROM openeo_jobs")
    assert owner == "token:caps"
    assert json.loads(str(record))["retry_at"] == CREATED.isoformat()
    assert _rows(tmp_path, "SELECT process_graph_id, owner FROM process_graphs") == [("rain_mean", "token:caps")]
    assert _rows(tmp_path, "SELECT dataset_id FROM dataset_access") == [("facilities",)]
    assert _rows(tmp_path, "SELECT pipeline_id FROM pipelines") == [("rain-to-dhis2",)]
    assert _rows(tmp_path, "SELECT dataset_id FROM schedules") == [("rain",)]
    assert _rows(tmp_path, "SELECT dataset_id FROM schedule_results") == [("rain",)]
    assert len(_rows(tmp_path, "SELECT beat FROM schedule_clock")) == 1
    assert len(_rows(tmp_path, "SELECT state FROM notification_state")) == 1
    assert _rows(tmp_path, "SELECT idempotency_key, delivery_job_id FROM delivery_reservations") == [("key-1", "job-3")]
    # An unreadable marker is due at once, as the collection sweep reads one today.
    assert _rows(tmp_path, "SELECT * FROM gc_pending ORDER BY dataset_id") == [
        ("facilities", "0001-01-01T00:00:00.000000Z"),
        ("rain", "2026-11-01T06:00:00.000000Z"),
    ]
    assert _rows(tmp_path, "SELECT value FROM state_meta WHERE key = 'imported_records_digest'") == [(digest,)]
    for source in migrate.LEGACY_SOURCES:
        assert not (tmp_path / source).exists()
        assert (tmp_path / (source + migrate.IMPORTED_SUFFIX)).exists()

    # Imported once: an emptied table brings nothing back, and a file a crash left unrenamed is renamed now.
    # Deleting a schedule takes its last result with it.
    connection = db.connect(db.database_path(tmp_path))
    with db.write_transaction(connection):
        connection.execute("DELETE FROM jobs")
        connection.execute("DELETE FROM schedules")
    connection.close()
    assert _rows(tmp_path, "SELECT count(*) FROM schedule_results") == [(0,)]
    (tmp_path / "jobs/jobs.json.imported").rename(tmp_path / "jobs/jobs.json")
    assert migrate.prepare(tmp_path) == "opened"
    assert _rows(tmp_path, "SELECT count(*) FROM jobs") == [(0,)]
    assert (tmp_path / "jobs/jobs.json.imported").exists()

    # The database lost after the move is refused, not started empty, nor imported from the renamed files.
    _remove_database(tmp_path)
    with pytest.raises(migrate.StateDatabaseMissing, match="renamed back"):
        migrate.prepare(tmp_path)


def test_a_file_that_cannot_be_imported_is_named_and_nothing_is_imported(tmp_path: Path) -> None:
    _legacy_instance(tmp_path)
    (tmp_path / "schedules.json").write_text('{"rain": {"dataset_id": "other", "cron": "0 6 * * *"}}', encoding="utf-8")

    with pytest.raises(migrate.LegacyStateUnreadable, match="schedules.json"):
        migrate.prepare(tmp_path)
    # Left at version 0, which a reader refuses, with no marker and nothing renamed.
    with pytest.raises(db.StateDatabaseUnavailable, match="not set up yet"):
        db.connect_read_only(db.database_path(tmp_path))
    assert not (tmp_path / migrate.MARKER).exists()
    assert (tmp_path / "jobs/jobs.json").exists()

    # Version 0 is an import rolled back: once the file is put right, the next start imports.
    (tmp_path / "schedules.json").write_text("{}", encoding="utf-8")
    assert migrate.prepare(tmp_path) == "imported"
    assert _rows(tmp_path, "SELECT count(*) FROM jobs") == [(2,)]


def test_a_reader_reads_while_the_writer_writes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(db.StateDatabaseUnavailable, match="does not exist yet"):
        db.connect_read_only(db.database_path(tmp_path))
    migrate.prepare(tmp_path)

    # A relative data folder, as `data_dir: ./data` in geoservice.yaml gives.
    monkeypatch.chdir(tmp_path.parent)
    writer = db.connect(db.database_path(Path(tmp_path.name)))
    reader = db.connect_read_only(db.database_path(Path(tmp_path.name)))
    try:
        with db.write_transaction(writer):
            writer.execute("INSERT INTO gc_pending VALUES ('rain', '2026-11-01T06:00:00.000000Z')")
            # Not blocked by the open write, and not shown it before the commit.
            assert reader.execute("SELECT count(*) FROM gc_pending").fetchone() == (0,)
        assert reader.execute("SELECT count(*) FROM gc_pending").fetchone() == (1,)
        with pytest.raises(sqlite3.OperationalError, match="readonly"):
            reader.execute("DELETE FROM gc_pending")
    finally:
        reader.close()
        writer.close()


@pytest.mark.skipif(sys.platform == "win32" or os.geteuid() == 0, reason="needs a folder this user cannot write")
def test_a_reader_on_a_read_only_mount_needs_the_writer_running(tmp_path: Path) -> None:
    migrate.prepare(tmp_path)  # the writer has closed: SQLite removed its -wal and -shm files
    tmp_path.chmod(0o555)
    try:
        with pytest.raises(db.StateDatabaseUnavailable, match="needs the writer running"):
            db.connect_read_only(db.database_path(tmp_path))
    finally:
        tmp_path.chmod(0o755)
