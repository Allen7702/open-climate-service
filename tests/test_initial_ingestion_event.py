"""CLIM-1217: a successful initial ingestion emits `dataset.updated` for derived datasets and pipelines."""

from __future__ import annotations

import threading
import time
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import numpy as np
import pytest
import xarray as xr
from fastapi.testclient import TestClient

from open_geo_service import config, storage
from open_geo_service.data_registry.services import datasets as registry_datasets
from open_geo_service.extents import services as extent_services
from open_geo_service.ingestions import processes, services
from open_geo_service.jobs import service as job_service_module
from open_geo_service.jobs import store as native_store
from open_geo_service.jobs.models import DATASET_UPDATED_EVENT_TYPE, JobEvent, JobRecord, JobStatus
from open_geo_service.shared.time import utc_now
from open_geo_service.streaming import BaseDatasetPlugin, normalize_period
from open_geo_service.streaming.store import read_committed_period_ids_ordered

from .conftest import WebhookReceiver

_DATASET_ID = "rolling_precip"


class _Plugin(BaseDatasetPlugin):
    def __init__(self, units: str = "mm") -> None:
        self.units = units
        self.available = ["2026-01-01", "2026-01-02"]
        self.fail = False
        self.on_fetch: Any = None
        # Periods the source lists before it has values for them.
        self.empty: set[str] = set()

    async def periods(self, start: str, end: str) -> list[str]:
        return [period for period in self.available if start <= period <= end]

    def fetch_period(self, period_id: str, bbox: list[float], **params: object) -> xr.Dataset:
        if self.on_fetch is not None:
            self.on_fetch()
        if self.fail:
            raise RuntimeError("source unavailable")
        data = xr.DataArray(
            np.full((2, 2), np.nan if period_id in self.empty else int(period_id[-2:]), dtype="float32"),
            dims=("y", "x"),
            coords={"y": [3.5, 2.5], "x": [1.5, 2.5]},
            attrs={"units": self.units},
        )
        return normalize_period(data, variable="precip", period=period_id)


@pytest.fixture
def instance(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Iterator[dict[str, Any]]:
    """Real ingestion into a local store, and a real native job service whose events are recorded."""
    plugin = _Plugin()
    dataset: dict[str, object] = {
        "id": _DATASET_ID,
        "name": "Rolling precipitation",
        "variable": "precip",
        "period_type": "daily",
        "ingestion": {"plugin": "open_geo_service.plugins.rasters.chirps3.CHIRPS3DailyPlugin"},
    }
    monkeypatch.setattr(services, "_load_streaming_plugin", lambda *args, **kwargs: plugin)
    monkeypatch.setattr(services.downloader, "get_icechunk_path", lambda _: tmp_path / "rolling.icechunk")
    monkeypatch.setattr(
        registry_datasets, "get_dataset", lambda dataset_id: dataset if dataset_id == _DATASET_ID else None
    )
    monkeypatch.setattr(extent_services, "get_extent_or_404", lambda: {"bbox": [1.0, 2.0, 3.0, 4.0]})
    monkeypatch.setattr(config, "get_data_dir", lambda: tmp_path / "data")
    monkeypatch.setattr(config, "get_data_root", lambda: tmp_path / "data")
    job_service_module.reset_job_service()
    jobs = job_service_module.get_job_service()
    received: list[JobEvent] = []
    jobs.set_event_consumer(received.extend)
    try:
        yield {"plugin": plugin, "dataset": dataset, "jobs": jobs, "received": received}
    finally:
        jobs.set_event_consumer(None)
        job_service_module.reset_job_service()


def _ingest(instance: dict[str, Any], **request: Any) -> JobRecord:
    job = instance["jobs"].submit_callable_job(
        func=processes.execute_ingestion,
        label="ingestion",
        request={"dataset_id": _DATASET_ID, "start": "2026-01-01", "end": "2026-01-02", "publish": False, **request},
    )
    return _await_terminal(instance, job.job_id)


def _await_terminal(instance: dict[str, Any], job_id: str, timeout: float = 20.0) -> JobRecord:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        record = instance["jobs"].get_job_or_404(job_id)
        if record.status in {JobStatus.SUCCESSFUL, JobStatus.FAILED, JobStatus.CANCELLED}:
            return record
        time.sleep(0.05)
    pytest.fail(f"Ingestion job {job_id} did not finish within {timeout}s")


def _handed_on(instance: dict[str, Any], expected: int = 1, timeout: float = 10.0) -> list[JobEvent]:
    """The dataset updates handed to the event consumer, once there are `expected` of them.

    The job service persists a job as successful first and hands its events on after, so a
    test that saw the ingestion finish can look before the consumer has them. Waiting for the
    expected count, and returning whatever is there at the deadline, keeps the assertion on the
    count rather than on timing.
    """
    deadline = time.monotonic() + timeout
    while True:
        updates = [event for event in instance["received"] if event.type == DATASET_UPDATED_EVENT_TYPE]
        if len(updates) >= expected or time.monotonic() > deadline:
            return updates
        time.sleep(0.05)


def test_initial_ingestion_emits_one_event_and_hands_it_on_once(instance: dict[str, Any]) -> None:
    record = _ingest(instance)

    assert record.status == JobStatus.SUCCESSFUL, record.error
    [event] = record.events
    assert event.type == DATASET_UPDATED_EVENT_TYPE
    assert event.source == f"/datasets/{_DATASET_ID}"
    assert isinstance(record.result, dict)
    assert event.data == {
        "dataset_id": _DATASET_ID,
        "artifact_id": record.result["ingestion_id"],
        "action": "ingest",
        "changes": [{"start": "2026-01-01", "end": "2026-01-02"}],  # nothing was stored before: every period is new
        "coverage_start": "2026-01-01",
        "coverage_end": "2026-01-02",
    }
    assert _handed_on(instance) == [event]


def test_reingesting_a_current_dataset_emits_nothing(instance: dict[str, Any]) -> None:
    _ingest(instance)
    again = _ingest(instance)

    assert again.status == JobStatus.SUCCESSFUL, again.error
    assert again.events == []
    assert len(_handed_on(instance)) == 1


def test_extending_ingestion_reports_what_was_stored_before(instance: dict[str, Any]) -> None:
    _ingest(instance)
    instance["plugin"].available.append("2026-01-03")
    extended = _ingest(instance, end="2026-01-03")

    [event] = extended.events
    assert event.data["changes"] == [{"start": "2026-01-03", "end": "2026-01-03"}]  # the added period alone
    assert event.data["coverage_end"] == "2026-01-03"
    assert len(_handed_on(instance, expected=2)) == 2

    # A new day listed before the source has values for it is held back: nothing was stored,
    # so nothing is announced.
    instance["plugin"].available.append("2026-01-04")
    instance["plugin"].empty.add("2026-01-04")
    held = _ingest(instance, end="2026-01-04")
    assert held.status == JobStatus.SUCCESSFUL, held.error
    assert held.events == []


def test_failed_ingestion_emits_nothing(instance: dict[str, Any]) -> None:
    instance["plugin"].fail = True
    record = _ingest(instance)

    assert record.status == JobStatus.FAILED
    assert record.events == []
    assert _handed_on(instance, expected=0) == []


def test_a_scheduled_sync_reports_its_failure_and_its_recovery(
    instance: dict[str, Any], webhook: WebhookReceiver, monkeypatch: pytest.MonkeyPatch
) -> None:
    from open_geo_service.ingestions import sync_engine
    from open_geo_service.notifications import webhook as notifications
    from open_geo_service.scheduler.config import DatasetSyncSchedule
    from open_geo_service.scheduler.dispatcher import enqueue_sync

    instance["dataset"]["sync"] = {"kind": "temporal"}
    monkeypatch.setattr(sync_engine, "_query_available_periods", lambda *_: instance["plugin"].available)
    _ingest(instance)
    instance["jobs"].set_event_consumer(notifications.consume)
    schedule = DatasetSyncSchedule(dataset_id=_DATASET_ID, cron="0 6 * * *", max_attempts=1)
    instance["plugin"].available.append("2026-01-03")
    instance["plugin"].fail = True
    failed = _await_terminal(instance, str(enqueue_sync(schedule).job_id))
    instance["plugin"].fail = False
    synced = _await_terminal(instance, str(enqueue_sync(schedule).job_id))
    deadline = time.monotonic() + 10  # events reach the consumer just after the job is persisted
    while len(webhook.posts) < 2 and time.monotonic() < deadline:
        time.sleep(0.05)

    assert failed.status == JobStatus.FAILED
    [failure] = failed.events
    assert (failure.type, failure.source) == ("automation.failed", f"/schedules/sync/{_DATASET_ID}")
    assert failure.data["stage"] == "job" and "source unavailable" in failure.data["message"]
    assert [event.type for event in synced.events] == [DATASET_UPDATED_EVENT_TYPE, "automation.succeeded"]
    assert [body["text"].split(":")[0] for _, _, body in webhook.posts] == [
        f"Scheduled sync of '{_DATASET_ID}' failed",
        f"Scheduled sync of '{_DATASET_ID}' succeeded again /schedules/sync/{_DATASET_ID}",
    ]


def test_cancelled_ingestion_emits_nothing(instance: dict[str, Any]) -> None:
    submitted = threading.Event()
    holder: dict[str, str] = {}

    def cancel_on_first_fetch() -> None:
        submitted.wait(5)
        instance["jobs"].request_cancellation(holder["job_id"])
        instance["plugin"].on_fetch = None

    instance["plugin"].on_fetch = cancel_on_first_fetch
    job = instance["jobs"].submit_callable_job(
        func=processes.execute_ingestion,
        label="ingestion",
        request={"dataset_id": _DATASET_ID, "start": "2026-01-01", "end": "2026-01-02", "publish": False},
    )
    holder["job_id"] = job.job_id
    submitted.set()
    record = _await_terminal(instance, job.job_id)

    assert record.status == JobStatus.CANCELLED
    assert record.events == []
    assert _handed_on(instance, expected=0) == []


def test_a_streaming_ingest_commits_once_per_batch_and_resumes_after_the_last_batch(
    instance: dict[str, Any], tmp_path: Path
) -> None:
    """CLIM-2284: periods are committed in batches of `commit_batch_size`, so a long backfill writes
    one manifest per batch rather than per period, and a cancelled run loses at most one batch."""
    plugin = instance["plugin"]
    plugin.commit_batch_size = 3
    plugin.available = [f"2026-01-0{day}" for day in range(1, 8)]
    fetched: list[int] = []

    def cancel_on_fifth_fetch() -> None:
        fetched.append(1)
        if len(fetched) == 5:
            instance["jobs"].request_cancellation(holder["job_id"])

    def ingest_updates() -> list[str]:
        repo = storage.open_or_create_repository(tmp_path / "rolling.icechunk")
        kinds = [type(update.kind).__name__ for update in repo.ops_log() if getattr(update.kind, "branch", None)]
        return list(reversed(kinds))

    holder: dict[str, str] = {}
    plugin.on_fetch = cancel_on_fifth_fetch
    job = instance["jobs"].submit_callable_job(
        func=processes.execute_ingestion,
        label="ingestion",
        request={"dataset_id": _DATASET_ID, "start": "2026-01-01", "end": "2026-01-07", "publish": False},
    )
    holder["job_id"] = job.job_id
    assert _await_terminal(instance, job.job_id).status == JobStatus.CANCELLED
    # The first batch is kept; the fourth period, written but not committed, is not.
    assert read_committed_period_ids_ordered(tmp_path / "rolling.icechunk", "daily") == plugin.available[:3]
    assert ingest_updates() == ["NewCommit"]

    fetched.clear()
    plugin.on_fetch = lambda: fetched.append(1)
    record = _ingest(instance, end="2026-01-07")

    assert record.status == JobStatus.SUCCESSFUL, record.error
    assert len(fetched) == 4  # the run resumed after the committed batch
    assert read_committed_period_ids_ordered(tmp_path / "rolling.icechunk", "daily") == plugin.available
    # The resumed run's two batches are one commit and one amend; its normalization and the mark of
    # a complete version amend that commit once each, whatever the number of periods.
    assert ingest_updates() == ["NewCommit", "NewCommit", "CommitAmended", "CommitAmended", "CommitAmended"]


@pytest.mark.parametrize("marker", [True, False])
def test_recovered_ingestion_emits_the_event_its_committed_attempt_owed(instance: dict[str, Any], marker: bool) -> None:
    # An attempt that committed its data and died before completing: the data is stored,
    # and the job is left RUNNING with the marker it wrote before fetching.
    services.create_artifact(
        dataset=instance["dataset"],
        start="2026-01-01",
        end="2026-01-02",
        bbox=[1.0, 2.0, 3.0, 4.0],
        country_code=None,
        overwrite=False,
        publish=False,
    )
    native_store.create_job_record(
        JobRecord(
            job_id="interrupted",
            process_id="ingestion",
            status=JobStatus.RUNNING,
            created_at=utc_now(),
            attempt=1,
            request={
                "__fn_path__": "open_geo_service.ingestions.processes.execute_ingestion",
                "dataset_id": _DATASET_ID,
                "start": "2026-01-01",
                "end": "2026-01-02",
                "publish": False,
            },
            cursor={"last_committed": "2026-01-02", "dataset_update_planned": {"previous_end": None}}
            if marker
            else {"last_committed": "2026-01-02"},
        )
    )

    instance["jobs"].recover_pending_jobs()
    record = _await_terminal(instance, "interrupted")

    assert record.status == JobStatus.SUCCESSFUL, record.error
    if not marker:
        # Without the marker the re-run finds current data and owes nothing: the case
        # the marker exists for.
        assert record.events == []
        return
    [event] = record.events
    assert event.event_id == "interrupted:0"
    assert event.data["changes"] == [{"start": "2026-01-01", "end": "2026-01-02"}]
    assert len(_handed_on(instance)) == 1


def test_streaming_checkpoints_keep_the_marker(instance: dict[str, Any], monkeypatch: pytest.MonkeyPatch) -> None:
    saved: list[dict[str, Any]] = []
    original = instance["jobs"].save_cursor

    def record_cursor(job_id: str, cursor: dict[str, Any]) -> Any:
        saved.append(dict(cursor))
        return original(job_id, cursor)

    monkeypatch.setattr(instance["jobs"], "save_cursor", record_cursor)
    _ingest(instance)

    assert saved, "the ingestion saved no checkpoints"
    assert all(cursor.get("dataset_update_planned") == {"previous_end": None} for cursor in saved)
    assert any("last_committed" in cursor for cursor in saved)


def test_inline_ingestion_is_recorded_as_a_completed_job_with_its_event(
    instance: dict[str, Any], client: TestClient
) -> None:
    response = client.post(
        "/ingestions", json={"dataset_id": _DATASET_ID, "start": "2026-01-01", "end": "2026-01-02", "publish": False}
    )

    assert response.status_code == 200, response.text
    [record] = [job for job in native_store.list_job_records() if job.process_id == "ingestion"]
    assert (record.status, record.executor_kind) == (JobStatus.SUCCESSFUL, "inline")
    [event] = record.events
    assert event.data["artifact_id"] == response.json()["ingestion_id"]
    assert len(_handed_on(instance)) == 1
    # A recorded job is terminal: recovery never re-runs it.
    instance["jobs"].recover_pending_jobs()
    assert native_store.get_job_record(record.job_id).status == JobStatus.SUCCESSFUL  # type: ignore[union-attr]


def test_inline_sync_is_recorded_as_a_completed_job_with_its_event(
    instance: dict[str, Any], client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Before this change only queued and scheduled syncs reached the event consumers.
    instance["dataset"]["sync"] = {"kind": "temporal"}
    monkeypatch.setattr(
        "open_geo_service.shared.plugin_loader.instantiate_plugin", lambda *args, **kwargs: instance["plugin"]
    )
    _ingest(instance)
    instance["plugin"].available.append("2026-01-03")

    response = client.post(f"/sync/{_DATASET_ID}", json={"end": "2026-01-03", "publish": False})

    assert response.status_code == 200, response.text
    assert response.json()["status"] == "completed"
    [record] = [job for job in native_store.list_job_records() if job.process_id == "sync"]
    assert record.executor_kind == "inline"
    [event] = record.events
    # The action is the sync planner's own choice; the event reports it as planned.
    assert event.data["action"] in {"append", "rematerialize"}
    expected_start = "2026-01-03" if event.data["action"] == "append" else "2026-01-01"
    assert event.data["changes"] == [{"start": expected_start, "end": "2026-01-03"}]
    assert len(_handed_on(instance, expected=2)) == 2
