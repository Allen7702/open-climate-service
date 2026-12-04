"""The state database's stores keep the semantics of the JSON files they replace (CLIM-927).

Each store runs on both its JSON file and its SQLite table where the two share their functions;
the stores whose file code is part of its caller run on SQLite alone.
"""

from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from open_geo_service import config
from open_geo_service.exports import reservations, reservations_sqlite
from open_geo_service.ingestions import collection_markers_sqlite as markers
from open_geo_service.notifications import state_sqlite as notifications
from open_geo_service.openeo import workflows_sqlite
from open_geo_service.pipelines import store as pipelines
from open_geo_service.pipelines import store_sqlite as pipelines_sqlite
from open_geo_service.pipelines.schemas import PipelineSpec
from open_geo_service.scheduler import results
from open_geo_service.scheduler import store as schedules
from open_geo_service.scheduler import store_sqlite as schedules_sqlite
from open_geo_service.scheduler.dispatcher import CheckOutcome, CheckResult
from open_geo_service.scheduler.store import StoredSchedule
from open_geo_service.state import migrate


@pytest.fixture
def data_root(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setattr(config, "get_data_root", lambda: tmp_path)
    return tmp_path


@pytest.fixture(params=["json", "sqlite"])
def stores(request: pytest.FixtureRequest, data_root: Path) -> SimpleNamespace:
    if request.param == "json":
        return SimpleNamespace(
            sqlite=False, pipelines=pipelines, schedules=schedules, results=results.SharedResultsStore(),
            reservations=reservations,
        )  # fmt: skip
    migrate.prepare(data_root)
    return SimpleNamespace(
        sqlite=True, pipelines=pipelines_sqlite, schedules=schedules_sqlite,
        results=schedules_sqlite.SharedResultsStore(), reservations=reservations_sqlite,
    )  # fmt: skip


@pytest.fixture
def database(data_root: Path) -> Path:
    migrate.prepare(data_root)
    return data_root


def _spec(pipeline_id: str) -> PipelineSpec:
    return PipelineSpec.model_validate(
        {
            "id": pipeline_id,
            "name": pipeline_id,
            "workflow": {"id": "aggregate_by_features", "arguments": {}},
            "destination": {"plugin": "table", "settings": {"dataset_id": f"{pipeline_id}_rows"}},
        }
    )


def test_pipeline_stores_keep_the_same_semantics(stores: SimpleNamespace):
    """Create refuses a taken id, update applies a mutation and stamps it, and both refuse an unknown id."""
    store = stores.pipelines
    for pipeline_id in ("rain", "heat"):
        store.create_record(_spec(pipeline_id))
    with pytest.raises(ValueError, match="already exists"):
        store.create_record(_spec("rain"))

    def rename(record: Any) -> str:
        record.spec = record.spec.model_copy(update={"name": "Rainfall"})
        return "renamed"

    before = store.get_record("rain")
    record, result = store.update_record("rain", rename)
    assert result == "renamed" and record.updated_at > before.updated_at
    assert store.get_record("rain").spec.name == "Rainfall"
    with pytest.raises(LookupError):
        store.update_record("missing", rename)
    assert [record.spec.id for record in store.list_records()] == ["heat", "rain"]
    store.save_record(record.model_copy(update={"revision": 7}))
    assert store.get_record("rain").revision == 7
    assert store.delete_record("rain") and not store.delete_record("rain")
    assert store.get_record("rain") is None


def test_schedule_stores_keep_the_same_semantics(
    stores: SimpleNamespace, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
):
    """Create refuses a taken dataset, an update or pause a missing one; results and the beat are kept."""
    store, shared = stores.schedules, stores.results
    assert store.store_stamp() is None
    created = store.save_schedule(StoredSchedule(dataset_id="chirps", cron="0 6 * * *"), create=True)
    with pytest.raises(ValueError, match="already exists"):
        store.save_schedule(StoredSchedule(dataset_id="chirps", cron="0 7 * * *"), create=True)
    with pytest.raises(ValueError, match="No stored schedule"):
        store.save_schedule(StoredSchedule(dataset_id="era5", cron="0 7 * * *"), create=False)
    stamp = store.store_stamp()
    updated = store.save_schedule(StoredSchedule(dataset_id="chirps", cron="0 7 * * *"), create=False)
    assert updated.created_at == created.created_at and store.store_stamp() != stamp
    assert not store.set_enabled("chirps", False).enabled
    with pytest.raises(ValueError, match="No stored schedule"):
        store.set_enabled("era5", True)
    assert [schedule.cron for schedule in store.list_schedules()] == ["0 7 * * *"]

    for dataset_id in ("chirps", "era5"):
        shared.record(
            CheckResult(
                schedule_id=f"dataset-sync:{dataset_id}",
                dataset_id=dataset_id,
                outcome=CheckOutcome.SUBMITTED,
                message="",
            )
        )
    shared.beat("Africa/Freetown")
    kept = shared.read()
    assert kept.clock is not None and kept.clock.timezone == "Africa/Freetown"
    # The file keeps a result of a schedule that is gone until `keep_only`; the table drops it.
    expected = ["dataset-sync:chirps"] if stores.sqlite else ["dataset-sync:chirps", "dataset-sync:era5"]
    assert sorted(kept.results) == expected
    shared.keep_only({"dataset-sync:chirps"})
    assert sorted(shared.read().results) == ["dataset-sync:chirps"]
    shared.stop_beating()
    assert shared.read().clock is None

    stamp = store.store_stamp()
    assert store.delete_schedule("chirps") and not store.delete_schedule("chirps")
    assert store.get_schedule("chirps") is None and store.store_stamp() != stamp
    if stores.sqlite:
        assert shared.read().results == {}  # deleted with its schedule

    # The results are advisory: a store that cannot be opened, as one not set up, reports none.
    monkeypatch.setattr(config, "get_data_root", lambda: tmp_path / "elsewhere")
    assert shared.read() == results.SharedResults()


def test_reservation_stores_keep_the_same_semantics(stores: SimpleNamespace):
    store = stores.reservations
    arguments: dict[str, Any] = dict(export_id="rain", source_job_id="source", dry_run=False, fingerprint="a")
    with store.submission_lock():
        store.reserve_delivery("first", delivery_job_id="job-1", **arguments)
        with pytest.raises(ValueError, match="already exists"):
            store.reserve_delivery("first", delivery_job_id="job-2", **arguments)
    assert store.find_delivery("first") == {"delivery_job_id": "job-1", **arguments}
    assert store.find_delivery("second") is None


def test_process_graphs_keep_their_order_and_owner(database: Path):
    def store(records: list[dict[str, object]]) -> None:
        records.extend([{"id": "b", "owner": "ana"}, {"id": "a", "owner": None}])

    workflows_sqlite.mutate_records(store)
    workflows_sqlite.mutate_records(lambda records: records.__setitem__(0, {**records[0], "summary": "edited"}))
    assert workflows_sqlite.load_records() == [
        {"id": "b", "owner": "ana", "summary": "edited"},
        {"id": "a", "owner": None},
    ]

    def fail(records: list[dict[str, object]]) -> None:
        records.clear()
        raise RuntimeError("refused")

    with pytest.raises(RuntimeError):
        workflows_sqlite.mutate_records(fail)
    assert [record["id"] for record in workflows_sqlite.load_records()] == ["b", "a"]


def test_notification_state_is_written_only_when_it_changes(database: Path):
    since = datetime(2026, 1, 1, tzinfo=UTC)
    assert not notifications.exists() and notifications.read(since).since == since
    with notifications.editing(since):
        pass  # a new state is written even unchanged, as the file is
    assert notifications.exists()
    with pytest.raises(RuntimeError), notifications.editing(since) as state:
        state.decided.add("lost")
        raise RuntimeError("refused")
    with notifications.editing(since + timedelta(days=1)) as state:
        state.decided.add("kept")
    assert notifications.read(since).decided == {"kept"} and notifications.read(since).since == since


def test_collection_markers_keep_the_latest_time(database: Path):
    earlier, later = datetime(2026, 1, 1, tzinfo=UTC), datetime(2026, 1, 2, tzinfo=UTC)
    markers.mark("rain", earlier)
    markers.mark("heat")
    markers.mark("rain", later)
    assert markers.marked_at("rain") == later and markers.pending() == ["heat", "rain"]
    markers.clear("rain")
    assert markers.marked_at("rain") is None and markers.pending() == ["heat"]
