"""Concurrent writers and interrupted replacement must retain committed job state."""

import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

import pytest

from open_geo_service import config, writer_lease
from open_geo_service.jobs import store, store_sqlite
from open_geo_service.jobs.models import JobRecord, JobStatus
from open_geo_service.openeo import jobs as openeo_jobs
from open_geo_service.openeo import store_sqlite as openeo_store_sqlite
from open_geo_service.openeo.schemas import OpenEOJobRecord, OpenEOJobStatus
from open_geo_service.shared.time import utc_now
from open_geo_service.state import migrate


@pytest.fixture(params=["json", "sqlite"])
def job_store(request: pytest.FixtureRequest, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Any:
    """The native job store, in `jobs.json` and in the state database that replaces it (CLIM-927)."""
    if request.param == "json":
        monkeypatch.setattr(store, "JOBS_DIR", tmp_path)
        monkeypatch.setattr(store, "JOBS_INDEX_PATH", tmp_path / "jobs.json")
        return store
    monkeypatch.setattr(config, "get_data_root", lambda: tmp_path)
    migrate.prepare(tmp_path)
    return store_sqlite


@pytest.fixture(params=["json", "sqlite"])
def openeo_store(request: pytest.FixtureRequest, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Any:
    """The openEO job store, in `openeo_jobs/jobs.json` and in the state database (CLIM-927)."""
    if request.param == "json":
        monkeypatch.setattr(openeo_jobs, "_JOBS_DIR", tmp_path / "openeo_jobs")
        return openeo_jobs
    monkeypatch.setattr(config, "get_data_root", lambda: tmp_path)
    migrate.prepare(tmp_path)
    return openeo_store_sqlite


def _job(job_id: str, count: int = 0) -> JobRecord:
    return JobRecord(
        job_id=job_id, process_id="test", status=JobStatus.ACCEPTED, created_at=utc_now(), request={"count": count}
    )


def _stopping_the_writer(monkeypatch: pytest.MonkeyPatch) -> None:
    """Make the writer lease refuse from now on, as when the writer stops part way through a write."""

    def refuse(*args: Any) -> None:
        raise writer_lease.WriterLeaseHeld("the writer has stopped")

    monkeypatch.setattr(writer_lease, "ensure_held", refuse)


def _increment(job_store: Any, start: threading.Barrier, errors: list[BaseException]):
    try:
        start.wait(10)
        for _ in range(10):

            def mutate(record: JobRecord):
                time.sleep(0.002)
                return record.model_copy(update={"request": {"count": record.request["count"] + 1}})

            job_store.mutate_job_record("counter", mutate)
    except BaseException as error:
        errors.append(error)


def test_both_job_stores_keep_the_same_semantics(job_store: Any, monkeypatch: pytest.MonkeyPatch):
    """Create refuses a duplicate id, upsert replaces in place, mutate raises for an unknown id, and a
    write is not kept when the writer stops holding the lease before it lands."""
    for job_id in ("b", "a"):
        job_store.create_job_record(_job(job_id))
    with pytest.raises(ValueError, match="already exists"):
        job_store.create_job_record(_job("a"))
    job_store.upsert_job_record(_job("b", count=5))
    job_store.upsert_job_record(_job("c"))
    assert [(job.job_id, job.request["count"]) for job in job_store.list_job_records()] == [
        ("b", 5),
        ("a", 0),
        ("c", 0),
    ]
    with pytest.raises(KeyError):
        job_store.mutate_job_record("missing", lambda record: record)
    assert job_store.get_job_record("missing") is None

    def stop_then_change(record: JobRecord) -> JobRecord:
        _stopping_the_writer(monkeypatch)
        return record.model_copy(update={"request": {"count": 9}})

    with pytest.raises(writer_lease.WriterLeaseHeld):
        job_store.mutate_job_record("a", stop_then_change)
    kept = job_store.get_job_record("a")
    assert kept is not None and kept.request["count"] == 0


def test_writers_do_not_lose_updates_across_atomic_replacement(job_store: Any):
    # Threads of the one writing process: a second process is refused by the writer lease.
    job_store.create_job_record(_job("counter"))
    start = threading.Barrier(4)
    errors: list[BaseException] = []
    # Daemon threads, so one that deadlocks fails the test rather than keeping pytest alive.
    workers = [threading.Thread(target=_increment, args=(job_store, start, errors), daemon=True) for _ in range(4)]
    for worker in workers:
        worker.start()
    for worker in workers:
        worker.join(20)
    assert not any(worker.is_alive() for worker in workers), "a writer hung"
    assert errors == []
    record = job_store.get_job_record("counter")
    assert record is not None and record.request["count"] == 40


def test_both_openeo_stores_keep_the_same_semantics(openeo_store: Any, monkeypatch: pytest.MonkeyPatch):
    """Create refuses a duplicate id, update keeps the fields responses leave out and raises for an
    unknown id, delete says whether the job existed, and a write is not kept when the writer stops
    holding the lease before it lands."""
    for job_id in ("b", "a"):
        openeo_store.store_create_job(
            OpenEOJobRecord(id=job_id, status=OpenEOJobStatus.QUEUED, created=utc_now(), owner="ana")
        )
    with pytest.raises(ValueError, match="already exists"):
        openeo_store.store_create_job(OpenEOJobRecord(id="a", status=OpenEOJobStatus.QUEUED, created=utc_now()))
    openeo_store.store_update_job("b", lambda job: job.model_copy(update={"cancel_requested": True}))
    updated = openeo_store.store_get_job("b")
    assert updated is not None and updated.cancel_requested and updated.owner == "ana"
    assert [job.id for job in openeo_store.store_list_jobs()] == ["b", "a"]
    with pytest.raises(KeyError):
        openeo_store.store_update_job("missing", lambda job: job)
    assert openeo_store.store_delete_job("b") and not openeo_store.store_delete_job("b")
    assert openeo_store.store_get_job("b") is None

    def stop_then_cancel(job: OpenEOJobRecord) -> OpenEOJobRecord:
        _stopping_the_writer(monkeypatch)
        return job.model_copy(update={"cancel_requested": True})

    with pytest.raises(writer_lease.WriterLeaseHeld):
        openeo_store.store_update_job("a", stop_then_cancel)
    kept = openeo_store.store_get_job("a")
    assert kept is not None and not kept.cancel_requested


def test_first_openeo_jobs_written_at_once_are_all_kept(openeo_store: Any):
    # Each finds no index; none may create it over another's record.
    start = threading.Barrier(8)

    def create(index: int) -> None:
        start.wait(10)
        openeo_store.store_create_job(
            OpenEOJobRecord(id=f"job-{index}", status=OpenEOJobStatus.QUEUED, created=utc_now())
        )

    with ThreadPoolExecutor(8) as pool:
        list(pool.map(create, range(8)))
    assert sorted(job.id for job in openeo_store.read_job_records()) == [f"job-{index}" for index in range(8)]


def test_failed_replace_preserves_reservations(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    from open_geo_service import config
    from open_geo_service.exports.reservations import find_delivery, reserve_delivery, submission_lock
    from open_geo_service.shared import persistence

    monkeypatch.setattr(config, "get_data_root", lambda: tmp_path)
    arguments: dict[str, Any] = dict(
        delivery_job_id="job", export_id="rain", source_job_id="source", dry_run=False, fingerprint="a"
    )
    with submission_lock():
        reserve_delivery("first", **arguments)

    def fail(*args: Any):
        raise OSError("simulated disk failure")

    monkeypatch.setattr(persistence.os, "replace", fail)
    with submission_lock(), pytest.raises(OSError):
        reserve_delivery("second", **arguments)
    assert find_delivery("first") is not None
    assert find_delivery("second") is None
