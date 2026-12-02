"""Readers always see a whole version of a raster store, across a failed or killed update (CLIM-1328).

An overwrite is built on a temporary branch of the same Icechunk repository and the write branch
moves to it in one step; a pyramid rebuild is one commit. Publishing moves `main`. The tests update
a real store through ``create_artifact`` and read it the way a reader does.
"""

from __future__ import annotations

import json
import subprocess
import sys
import time
from datetime import timedelta
from pathlib import Path
from typing import Any

import numpy as np
import pytest

xr = pytest.importorskip("xarray")
icechunk = pytest.importorskip("icechunk")
pytest.importorskip("topozarr")
zarr = pytest.importorskip("zarr")

from fastapi import HTTPException  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402

from open_geo_service import config as api_config  # noqa: E402
from open_geo_service import migrate_layout, storage, writer_lease  # noqa: E402
from open_geo_service.data_accessor.services.accessor import open_icechunk_dataset  # noqa: E402
from open_geo_service.data_manager.services import downloader  # noqa: E402
from open_geo_service.ingestions import services, sync_engine  # noqa: E402
from open_geo_service.ingestions.schemas import PublicationStatus  # noqa: E402
from open_geo_service.main import app  # noqa: E402
from open_geo_service.publications.services import managed_dataset_id_for  # noqa: E402
from open_geo_service.streaming import BaseDatasetPlugin, normalize_period  # noqa: E402
from open_geo_service.streaming.store import published_snapshot  # noqa: E402

NY, NX = 101, 75
DAYS = ["2026-01-01", "2026-01-02", "2026-01-03"]


class _ValuePlugin(BaseDatasetPlugin):
    """Every cell of every period holds *value*; *fail_at* raises on that period."""

    def __init__(self, value: float, fail_at: str | None = None) -> None:
        self.value = value
        self.fail_at = fail_at

    async def periods(self, start: str, end: str) -> list[str]:
        return [day for day in DAYS if start <= day <= end]

    def fetch_period(self, period_id: str, bbox: list[float], **params: object) -> Any:
        if period_id == self.fail_at:
            raise RuntimeError("upstream fetch failed")
        data = xr.DataArray(
            np.full((NY, NX), self.value, dtype="float32"),
            dims=("y", "x"),
            coords={"y": np.linspace(4.0, 2.0, NY), "x": np.linspace(1.0, 3.0, NX)},
        )
        return normalize_period(data, variable="tg", period=period_id)


def _use_pyramids(monkeypatch: pytest.MonkeyPatch) -> None:
    """Small enough that the 101x75 grid gets a pyramid, which a first ingest builds by a rewrite."""
    monkeypatch.setattr(downloader, "_PYRAMID_PIXEL_THRESHOLD", 64 * 64)
    monkeypatch.setattr(downloader, "_PYRAMID_TARGET_TILE_SIZE", 24)


@pytest.fixture
def store(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, storage_backend: str) -> dict[str, Any]:
    """A raster dataset's store, on the local disk and again in an S3 bucket."""
    monkeypatch.setattr(api_config, "get_data_root", lambda: tmp_path)
    monkeypatch.setattr(services, "ARTIFACTS_DIR", tmp_path / "artifacts")
    monkeypatch.setattr(services, "ARTIFACTS_INDEX_PATH", tmp_path / "artifacts" / "records.json")
    state: dict[str, Any] = {
        "plugin": _ValuePlugin(1.0),
        "path": tmp_path / "catalog" / "rasters" / "tg" / "tg.icechunk",
    }
    monkeypatch.setattr(services, "_load_streaming_plugin", lambda *args, **kwargs: state["plugin"])
    monkeypatch.setattr(downloader, "get_icechunk_path", lambda _: state["path"])
    return state


DATASET: dict[str, object] = {
    "id": "tg_daily",
    "name": "Daily temperature",
    "variable": "tg",
    "period_type": "daily",
    "sync": {"kind": "temporal"},
    "ingestion": {"plugin": "example.ValuePlugin"},
}


def _ingest(
    state: dict[str, Any], *, overwrite: bool, end: str = DAYS[-1], publish: bool = False
) -> services.ArtifactRecord:
    return services.create_artifact(
        dataset=DATASET,
        start=DAYS[0],
        end=end,
        bbox=[1.0, 2.0, 3.0, 4.0],
        country_code=None,
        overwrite=overwrite,
        publish=publish,
    )


def _sync(monkeypatch: pytest.MonkeyPatch, record: services.ArtifactRecord) -> str:
    """Sync *record*'s dataset to the last day, the way a schedule does; returns the sync status."""
    monkeypatch.setattr(services.registry_datasets, "get_dataset", lambda _: DATASET)
    monkeypatch.setattr(services, "get_dataset_or_404", lambda _: None)
    monkeypatch.setattr(sync_engine, "_query_available_periods", lambda _, start, end: DAYS)
    dataset_id = managed_dataset_id_for(record)
    return services.sync_dataset(dataset_id=dataset_id, end=DAYS[-1], publish=False).status


def _read(path: Path) -> tuple[int, float]:
    """What a reader sees: the number of periods and the value they hold."""
    with open_icechunk_dataset(path) as ds:
        return int(ds.sizes["t"]), float(ds["tg"].mean())


def _repo(path: Path) -> Any:
    return storage.open_repository(path)


def _beside(path: Path) -> list[str]:
    """The names of the files and folders in the folder holding *path*, on either backend."""
    folder = path.parent
    return sorted(found.name for found in [*storage.files(folder, ""), *storage.folders(folder)])


def _branches(path: Path) -> set[str]:
    return set(_repo(path).list_branches())


def _published(path: Path) -> str | None:
    return published_snapshot(_repo(path))


@pytest.mark.parametrize("pyramid", [False, True])
def test_an_overwrite_moves_readers_to_the_new_version_in_one_step(
    store: dict[str, Any], monkeypatch: pytest.MonkeyPatch, pyramid: bool
) -> None:
    if pyramid:
        _use_pyramids(monkeypatch)
    published = _ingest(store, overwrite=False, publish=True)
    before = _published(store["path"])
    reader = open_icechunk_dataset(store["path"])
    # Served over HTTP from either backend: the store as Zarr, and its own files with ranges.
    client, dataset_id = TestClient(app), managed_dataset_id_for(published)
    assert client.get(f"/zarr/{dataset_id}/zarr.json").status_code == 200
    repo = client.get(f"/icechunk/{dataset_id}/repo")
    ranged = client.get(f"/icechunk/{dataset_id}/repo", headers={"Range": "bytes=0-3"})
    assert (repo.status_code, ranged.status_code, ranged.content) == (200, 206, repo.content[:4])

    store["plugin"] = _ValuePlugin(2.0)
    replaced = _ingest(store, overwrite=True)

    assert _read(store["path"]) == (3, 2.0)
    assert float(reader["tg"].mean()) == 1.0, "a reader keeps the version it opened"
    reader.close()
    assert _branches(store["path"]) == {"main", "ingest"}
    # Nothing beside the store but the note that unreachable data is due for collection.
    assert _beside(store["path"]) == ["tg.icechunk"]
    assert services._collection_marker(store["path"]).exists()

    # The replaced version is kept for the retention period, so the dataset can be rolled back.
    services.publish_artifact_record(replaced.artifact_id, snapshot_id=before)
    assert _read(store["path"]) == (3, 1.0)

    # The startup backfill measures the version readers are served, not the write branch.
    def unmeasured(records: list[services.ArtifactRecord]) -> None:
        records[0] = records[0].model_copy(update={"statistics": None})

    services._mutate_records(unmeasured)
    assert services.measure_missing_statistics() == 1
    measured = services.list_artifacts().items[0].statistics
    assert measured is not None and measured.max == 1.0

    # The next sync publishes the write branch again though nothing new is due, and the record follows.
    assert _sync(monkeypatch, replaced) == "up_to_date"
    assert _read(store["path"]) == (3, 2.0)
    assert services.list_artifacts().items[0].statistics == replaced.statistics

    # So does publishing again without a snapshot id.
    services.publish_artifact_record(replaced.artifact_id, snapshot_id=before)
    republished = services.publish_artifact_record(replaced.artifact_id)
    assert _read(store["path"]) == (3, 2.0)
    assert republished.statistics == replaced.statistics


def test_a_sync_that_fails_part_way_is_not_a_version_to_roll_back_to(
    store: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    record = _ingest(store, overwrite=False, end=DAYS[0], publish=True)
    store["plugin"] = _ValuePlugin(1.0, fail_at=DAYS[2])
    with pytest.raises(Exception, match="upstream fetch failed"):
        _ingest(store, overwrite=False)

    partial = str(_repo(store["path"]).lookup_branch("ingest"))  # holds DAYS[1], kept for the retry
    assert partial != _published(store["path"])
    # A reader outside GeoService opens `main` with no branch named, and sees the published day only.
    outside = xr.open_zarr(_repo(store["path"]).readonly_session("main").store, zarr_format=3)
    assert outside.sizes["t"] == 1
    with pytest.raises(HTTPException) as refused:
        services.publish_artifact_record(record.artifact_id, snapshot_id=partial)
    assert refused.value.status_code == 404
    # Nor one the next sync publishes before it resumes.
    published = _published(store["path"])
    with pytest.raises(Exception, match="upstream fetch failed"):
        _sync(monkeypatch, record)
    assert _published(store["path"]) == published


def test_retention_zero_keeps_only_the_current_version(store: dict[str, Any], monkeypatch: pytest.MonkeyPatch) -> None:
    # A setting that is not a whole number of days refuses startup rather than stopping cleanup.
    for bad in ("14", 7.5, -1):
        with monkeypatch.context() as patched:
            patched.setattr(api_config, "get_config", lambda bad=bad: {"snapshot_retention_days": bad})
            with pytest.raises(ValueError, match="snapshot_retention_days"):
                api_config.get_snapshot_retention()

    monkeypatch.setattr(services, "_GC_RETENTION", timedelta(0))
    monkeypatch.setattr(api_config, "get_snapshot_retention", lambda: timedelta(0))
    _ingest(store, overwrite=False, publish=True)
    before = _published(store["path"])
    store["plugin"] = _ValuePlugin(2.0)
    replaced = _ingest(store, overwrite=True)

    with pytest.raises(HTTPException) as refused:
        services.publish_artifact_record(replaced.artifact_id, snapshot_id=before)
    assert refused.value.status_code == 404
    # Freed by the pending collection, and the recorded size follows.
    assert services.collect_pending_garbage(store["path"])
    (collected,) = services.list_artifacts().items
    assert collected.size_bytes is not None and replaced.size_bytes is not None
    assert collected.size_bytes < replaced.size_bytes
    assert _read(store["path"]) == (3, 2.0)
    writes = services._records_write_count
    services._refresh_recorded_size(store["path"])
    assert services._records_write_count == writes, "an unchanged size leaves the index, and its caches, alone"

    # A version older than the window is freed by the overwrite itself, and the size counts it gone.
    store["plugin"] = _ValuePlugin(3.0)
    _ingest(store, overwrite=True)
    (overwritten,) = services.list_artifacts().items
    assert overwritten.size_bytes == services.stored_bytes(store["path"])


@pytest.mark.local_storage_only  # migrate_layout moves a local data folder once
def test_main_decides_what_readers_see(store: dict[str, Any], monkeypatch: pytest.MonkeyPatch) -> None:
    _use_pyramids(monkeypatch)  # so a sync's normalization is a step of its own to fold in
    unpublished = _ingest(store, overwrite=False, end=DAYS[1])
    assert _published(store["path"]) is None, "an unpublished raster has nothing on main"
    assert unpublished.publication.status == PublicationStatus.UNPUBLISHED
    # Written before the write branch existed, its data moves off `main` in the migration, even
    # with no record, as a first ingestion that stopped part way leaves it. Until then no reader
    # takes `main`, its old write tip, for the published version, and no writer starts.
    _old_layout(store["path"], published=None)
    services._mutate_records(lambda records: records.clear())
    with pytest.raises(icechunk.IcechunkError):
        _read(store["path"])
    assert migrate_layout.pending_migration() is not None
    assert migrate_layout.main([]) == 0
    assert migrate_layout.pending_migration() is None
    assert _branches(store["path"]) == {"main", "ingest"}
    assert _published(store["path"]) is None
    assert _read(store["path"]) == (2, 1.0)

    published = _ingest(store, overwrite=False, end=DAYS[1], publish=True)
    assert published.publication.status == PublicationStatus.PUBLISHED
    first = _published(store["path"])
    assert first == str(_repo(store["path"]).lookup_branch("ingest"))

    synced = _ingest(store, overwrite=False)  # a sync of a published raster moves its branch
    assert synced.publication.status == PublicationStatus.PUBLISHED
    assert _published(store["path"]) == str(_repo(store["path"]).lookup_branch("ingest")) != first
    assert _read(store["path"]) == (3, 1.0)
    # One whole snapshot per sync, its pyramid levels extended in the same one, above the empty
    # first; the earlier sync's is kept.
    history = list(_repo(store["path"]).ancestry(branch="ingest"))
    assert len(history) == 3

    # A rollback, which the record follows: it describes the version readers now see.
    rolled_back = services.publish_artifact_record(synced.artifact_id, snapshot_id=first)
    assert _read(store["path"]) == (2, 1.0)
    assert rolled_back.coverage.temporal.end == DAYS[1]
    for refused in ("0" * 20, str(history[-1].id)):  # unknown, and the empty first snapshot
        with pytest.raises(HTTPException) as unknown:
            services.publish_artifact_record(synced.artifact_id, snapshot_id=refused)
        assert unknown.value.status_code == 404

    # A sync that finds the record behind the store re-registers it and publishes it again;
    # if its record write fails, readers stay on the version the record describes.
    with monkeypatch.context() as patched:
        patched.setattr(services, "_upsert_artifact_record", _raise)
        with pytest.raises(OSError, match="write failed"):
            _ingest(store, overwrite=False)
    assert _published(store["path"]) == first

    # A writer that registers a rewrite of a published store, as openEO does, publishes it too.
    services.register_artifact_record(rolled_back, publish=False, replace_store=True)
    assert _published(store["path"]) == str(_repo(store["path"]).lookup_branch("ingest"))
    assert _read(store["path"]) == (3, 1.0)


def _old_layout(path: Path, published: str | None) -> None:
    """Lay the store out as it was before `main` was the published version.

    Writers committed to `main`, and readers opened `published`, which a store not yet published lacked.
    """
    repo = _repo(path)
    if published is not None:
        repo.create_branch("published", published)
    repo.reset_branch("main", repo.lookup_branch("ingest"))
    repo.delete_branch("ingest")


@pytest.mark.local_storage_only  # migrate_layout moves a local data folder once
def test_a_store_published_before_either_branch_stays_a_rollback_target(store: dict[str, Any]) -> None:
    _ingest(store, overwrite=False, end=DAYS[1], publish=True)
    _repo(store["path"]).writable_session("ingest").commit("not marked complete", allow_empty=True)
    _old_layout(store["path"], published=None)
    assert migrate_layout.main([]) == 0
    served = _published(store["path"])
    assert served == str(_repo(store["path"]).lookup_branch("ingest"))

    synced = _ingest(store, overwrite=False)
    assert _published(store["path"]) != served
    services.publish_artifact_record(synced.artifact_id, snapshot_id=served)
    assert _published(store["path"]) == served


@pytest.mark.local_storage_only  # migrate_layout moves a local data folder once
@pytest.mark.parametrize("was_published", [False, True], ids=["never published", "published"])
def test_a_move_to_the_current_layout_that_stopped_part_way_is_finished_by_the_next_run(
    store: dict[str, Any], monkeypatch: pytest.MonkeyPatch, was_published: bool
) -> None:
    _ingest(store, overwrite=False, end=DAYS[1], publish=was_published)
    published = _published(store["path"])
    _repo(store["path"]).writable_session("ingest").commit("unmarked", allow_empty=True)
    _old_layout(store["path"], published=published)

    class Stopped(Exception):
        pass

    class StopsBeforeMovingMain:
        def __init__(self, repo: Any) -> None:
            self._repo = repo

        def __getattr__(self, name: str) -> Any:
            return getattr(self._repo, name)

        def reset_branch(self, *_args: Any) -> None:
            raise Stopped

    with monkeypatch.context() as patched:
        opened = storage.open_or_create_repository
        patched.setattr(storage, "open_or_create_repository", lambda path: StopsBeforeMovingMain(opened(path)))
        assert migrate_layout.main([]) == 1  # as a process killed here leaves it

    assert migrate_layout.main([]) == 0
    assert _branches(store["path"]) == {"main", "ingest"}
    assert _published(store["path"]) == published, "readers see only what was published"
    assert next(iter(_repo(store["path"]).ancestry(branch="ingest"))).message == "unmarked"
    (record,) = services.list_artifacts().items
    assert (record.publication.status == PublicationStatus.PUBLISHED) == was_published


@pytest.mark.local_storage_only  # migrate_layout moves a local data folder once
def test_startup_brings_branch_and_record_into_step(store: dict[str, Any]) -> None:
    # A store from before the write branch, published, with a sync that failed part way on top:
    # the migration gives the write branch what `main` held, and `main` what `published` held.
    record = _ingest(store, overwrite=False, end=DAYS[1], publish=True)
    published = _published(store["path"])
    _repo(store["path"]).writable_session("ingest").commit("unmarked", allow_empty=True)
    _old_layout(store["path"], published=published)
    assert services.reconcile_published_branches() == 0, "left to the migration"
    # Until then a native Icechunk reader is refused too, as it would open `main`.
    client = TestClient(app)
    assert client.get(f"/icechunk/{record.dataset_id}/repo").status_code == 404
    assert migrate_layout.main([]) == 0
    assert client.get(f"/icechunk/{record.dataset_id}/repo").status_code == 200
    assert _branches(store["path"]) == {"main", "ingest"}
    assert _published(store["path"]) == published
    assert next(iter(_repo(store["path"]).ancestry(branch="ingest"))).message == "unmarked"
    assert services.reconcile_published_branches() == 0

    # A published record with nothing on `main`, and a write tip not marked complete, which
    # publishing marks, so a rollback may return to what readers are served. Its record is behind
    # the write branch, as a sync that failed part way left it.
    repo = _repo(store["path"])
    *_, initial = repo.ancestry(branch="main")
    repo.reset_branch("main", initial.id)

    def behind(records: list[services.ArtifactRecord]) -> None:
        temporal = records[0].coverage.temporal.model_copy(update={"end": DAYS[0]})
        records[0] = records[0].model_copy(
            update={"coverage": records[0].coverage.model_copy(update={"temporal": temporal})}
        )

    services._mutate_records(behind)
    assert services.reconcile_published_branches() == 1
    tip = next(iter(_repo(store["path"]).ancestry(branch="ingest")))
    assert _published(store["path"]) == str(tip.id) and tip.metadata.get("ogs_complete")
    record = services.list_artifacts().items[0]
    assert record.coverage.temporal.end == DAYS[1], "the record describes what readers are served"

    # A crash between moving the branch and writing the record: the record follows the branch.
    def unpublish(records: list[services.ArtifactRecord]) -> None:
        records[0] = record.model_copy(update={"publication": services.ArtifactPublication()})

    services._mutate_records(unpublish)
    assert services.reconcile_published_branches() == 1
    (followed,) = services.list_artifacts().items
    assert followed.publication.status == PublicationStatus.PUBLISHED
    assert services.reconcile_published_branches() == 0

    # A crash after a sync moved the branch, before its record: the record describes the branch.
    synced = _ingest(store, overwrite=False)
    assert synced.publication.snapshot_id == _published(store["path"])

    def crash(records: list[services.ArtifactRecord]) -> None:
        records[:] = [stored for stored in records if stored.artifact_id != synced.artifact_id]

    services._mutate_records(crash)
    assert services.reconcile_published_branches() == 1
    (described,) = services.list_artifacts().items
    assert described.coverage.temporal.end == DAYS[-1]
    assert described.publication.snapshot_id == _published(store["path"])
    assert services.reconcile_published_branches() == 0


@pytest.mark.parametrize("failure", ["fetch", "normalization", "record"])
def test_a_failed_overwrite_leaves_readers_on_the_version_they_had(
    store: dict[str, Any], monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    _use_pyramids(monkeypatch)
    _ingest(store, overwrite=False, publish=True)
    published = _published(store["path"])

    store["plugin"] = _ValuePlugin(2.0, fail_at=DAYS[1] if failure == "fetch" else None)
    if failure == "normalization":
        monkeypatch.setattr(downloader, "write_to_icechunk_store", _raise)
    if failure == "record":
        monkeypatch.setattr(services, "_upsert_artifact_record", _raise)
    with pytest.raises(Exception, match="failed|rolled back"):
        _ingest(store, overwrite=True)

    assert _read(store["path"]) == (3, 1.0)
    assert _published(store["path"]) == published
    assert _branches(store["path"]) == {"main", "ingest"}
    lock = services._acquire_store_lock(store["path"])
    assert lock.acquire(blocking=False), "the next ingest is not refused"
    lock.release()


def test_a_failed_sync_that_rebuilt_the_store_resets_the_write_branch(
    store: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """A sync whose store outgrew a flat layout rebuilds it as a pyramid; a failure after undoes both."""
    _ingest(store, overwrite=False, end=DAYS[1])
    _use_pyramids(monkeypatch)
    monkeypatch.setattr(services, "_upsert_artifact_record", _raise)

    with pytest.raises(OSError, match="failed"):
        _ingest(store, overwrite=False)

    assert _read(store["path"]) == (2, 1.0)
    repo = storage.open_repository(store["path"])
    assert "multiscales" not in zarr.open_group(repo.readonly_session("ingest").store, mode="r").attrs, "still flat"
    assert _branches(store["path"]) == {"main", "ingest"}


def test_cleanup_removes_a_branch_left_undeleted_but_keeps_the_one_a_failed_rollback_names(
    store: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    _ingest(store, overwrite=False)
    store["plugin"] = _ValuePlugin(2.0)
    delete_branch = icechunk.Repository.delete_branch
    monkeypatch.setattr(icechunk.Repository, "delete_branch", _raise)

    artifact = _ingest(store, overwrite=True)  # after the record is written: the new version stays
    assert artifact.coverage.temporal.end == DAYS[-1]
    assert _read(store["path"]) == (3, 2.0)

    # During a rollback it is not a failed rollback: the update's own error is raised, the write
    # branch is restored, and the branches wait for the next cleanup.
    store["plugin"] = _ValuePlugin(3.0)
    monkeypatch.setattr(services, "_upsert_artifact_record", lambda *args, **kwargs: _raise())
    with pytest.raises(OSError, match="write failed"):
        _ingest(store, overwrite=True)
    assert _read(store["path"]) == (3, 2.0)
    monkeypatch.setattr(icechunk.Repository, "delete_branch", delete_branch)
    assert services.clean_up_interrupted_ingest(store["path"])
    assert _branches(store["path"]) == {"main", "ingest"}

    # A rollback that cannot reset the write branch leaves the version before it on a branch the operator
    # restores from, which no cleanup removes.
    reset = icechunk.Repository.reset_branch
    resets: list[str] = []

    def reset_once(repo: Any, branch: str, snapshot: str) -> None:
        resets.append(snapshot)
        if len(resets) > 1:
            raise OSError("reset failed")
        reset(repo, branch, snapshot)

    monkeypatch.setattr(icechunk.Repository, "reset_branch", reset_once)
    with pytest.raises(RuntimeError, match="rollback could not complete") as failed:
        _ingest(store, overwrite=True)
    (kept,) = _branches(store["path"]) - {"main", "ingest"}
    assert kept.startswith("ogs-restore-") and kept in str(failed.value)
    assert _read(store["path"]) == (3, 3.0), "the write branch stayed on the attempt"
    services.clean_up_interrupted_ingest(store["path"])
    services.clean_up_interrupted_ingests()
    repo = storage.open_repository(store["path"])
    reset(repo, "ingest", repo.lookup_branch(kept))
    assert _read(store["path"]) == (3, 2.0)


_KILLED_OVERWRITE = """
import sys, time
from pathlib import Path

import numpy as np
import xarray as xr

import json

from open_geo_service import config
from open_geo_service.data_manager.services import downloader
from open_geo_service.ingestions import services
from open_geo_service.streaming import BaseDatasetPlugin, normalize_period

store, artifacts, marker, data_root = (Path(arg) for arg in sys.argv[1:5])
config.get_data_root = lambda: data_root
config.get_storage = lambda: json.loads(sys.argv[5])


class Plugin(BaseDatasetPlugin):
    async def periods(self, start, end):
        return ["2026-01-01", "2026-01-02", "2026-01-03"]

    def fetch_period(self, period_id, bbox, **params):
        if period_id == "2026-01-03":
            marker.write_text("committed two periods of the replacement")
            time.sleep(60)
        data = xr.DataArray(
            np.full((101, 75), 2.0, dtype="float32"),
            dims=("y", "x"),
            coords={"y": np.linspace(4.0, 2.0, 101), "x": np.linspace(1.0, 3.0, 75)},
        )
        return normalize_period(data, variable="tg", period=period_id)


services.ARTIFACTS_DIR = artifacts
services.ARTIFACTS_INDEX_PATH = artifacts / "records.json"
services._load_streaming_plugin = lambda *args, **kwargs: Plugin()
downloader.get_icechunk_path = lambda _: store
services.create_artifact(
    dataset={"id": "tg_daily", "name": "Daily temperature", "variable": "tg", "period_type": "daily",
             "ingestion": {"plugin": "example.Plugin"}},
    start="2026-01-01", end="2026-01-03", bbox=[1.0, 2.0, 3.0, 4.0], country_code=None,
    overwrite=True, publish=False,
)
"""


def test_a_killed_overwrite_leaves_the_store_readable(
    store: dict[str, Any], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A process killed part way runs none of its cleanup; readers still open a whole version."""
    _ingest(store, overwrite=False)
    marker = tmp_path / "fetching"
    writer_lease.release_all()  # the overwrite runs in another process, which must be the writer
    process = subprocess.Popen(
        [
            sys.executable,
            "-c",
            _KILLED_OVERWRITE,
            *(str(path) for path in (store["path"], tmp_path / "artifacts", marker, tmp_path)),
            json.dumps(api_config.get_storage()),
        ]
    )
    try:
        deadline = time.monotonic() + 60
        while not marker.exists():
            assert process.poll() is None, "the overwrite ended before it could be killed"
            assert time.monotonic() < deadline, "the overwrite never reached its third period"
            time.sleep(0.05)
    finally:
        process.kill()
        process.wait()
    # In a bucket, the killed writer's lease was never released: the next one takes it over when asked.
    monkeypatch.setenv(writer_lease.TAKE_OVER_ENV, "1")

    assert _read(store["path"]) == (3, 1.0)
    assert any(branch.startswith("ogs-ingest-replacement-") for branch in _branches(store["path"]))

    # The next writer's startup cleans up, also for a store that is never ingested again, and
    # moves the collection to start then, after everything the killed process wrote.
    marker = services._collection_marker(store["path"])
    marker.parent.mkdir(parents=True, exist_ok=True)
    marker.write_text("2000-01-01T00:00:00+00:00")
    assert services.clean_up_interrupted_ingests() == 1
    assert _branches(store["path"]) == {"main", "ingest"}
    assert marker.read_text() > "2026", "the pending collection starts after what the killed process wrote"
    moved = marker.read_text()
    services.clean_up_interrupted_ingests()
    assert marker.read_text() == moved, "a restart that finds nothing new written leaves it"

    store["plugin"] = _ValuePlugin(2.0)
    _ingest(store, overwrite=True)
    assert _read(store["path"]) == (3, 2.0)
    # The collection marker and staging files live outside the dataset's folder.
    assert _beside(store["path"]) == ["tg.icechunk"]


def _raise(*args: object, **kwargs: object) -> Any:
    raise OSError("write failed")
