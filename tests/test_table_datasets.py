"""Table datasets: current values in one Parquet file, listed under /datasets and served as JSON and CSV (CLIM-1553)."""

from __future__ import annotations

import csv
import errno
import io
import math
import os
import time
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
import pytest
from fastapi.testclient import TestClient

from open_geo_service import config as api_config
from open_geo_service import storage
from open_geo_service.features import store as feature_store
from open_geo_service.ingestions import services as ingestion_services
from open_geo_service.shared import layout, versions
from open_geo_service.storage import local as storage_local
from open_geo_service.tables import store

FIRST = datetime(2026, 3, 1, tzinfo=UTC)
LATER = datetime(2026, 4, 1, tzinfo=UTC)


def _box(code: str, west: float, south: float) -> dict[str, Any]:
    east, north = west + 1, south + 1
    return {
        "type": "Feature",
        "properties": {"orgUnitCode": code},
        "geometry": {
            "type": "Polygon",
            "coordinates": [[[west, south], [east, south], [east, north], [west, north], [west, south]]],
        },
    }


def _files() -> list[Path]:
    """The table's files, on either backend, sorted."""
    return storage.files(layout.dataset_dir(layout.Kind.TABLE, "precip_districts"), ".parquet")


def _parquet(path: Path) -> pq.ParquetFile:
    return pq.ParquetFile(storage.key(path), filesystem=storage.parquet_filesystem())


@pytest.fixture(autouse=True)
def stores(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, storage_backend: str) -> Path:
    """Temporary feature, table and record stores, with a registered 'districts' collection."""
    monkeypatch.setattr(api_config, "get_data_root", lambda: tmp_path)
    artifacts_dir = tmp_path / "artifacts"
    monkeypatch.setattr(ingestion_services, "ARTIFACTS_DIR", artifacts_dir)
    monkeypatch.setattr(ingestion_services, "ARTIFACTS_INDEX_PATH", artifacts_dir / "records.json")
    _register_districts(_box("D1", 30, -2), _box("D2", 31, -1))
    return layout.kind_root(layout.Kind.TABLE)


def _register_districts(*features: dict[str, Any]) -> str:
    """Register a version of the 'districts' collection, and return the version."""
    collection = {"type": "FeatureCollection", "features": list(features)}
    path, _count, geometry = feature_store.write_feature_collection(
        dataset_id="districts", features=collection, id_property="orgUnitCode"
    )
    record = ingestion_services.create_feature_artifact(
        template={"id": "districts", "name": "Districts", "id_property": "orgUnitCode"},
        features=collection,
        store_path=path,
        crs=feature_store.WGS84,
        primary_geometry=geometry,
    )
    return record.created_at.isoformat()


def _row(feature_id: str, value: float | None, **extra: Any) -> dict[str, Any]:
    return {"feature_id": feature_id, "period_start": "2026-01-01", "value": value, "reducer": "mean", **extra}


def _write(rows: list[dict[str, Any]], written_at: datetime = FIRST, computed_at: datetime | None = None) -> Any:
    return store.write_rows(
        dataset_id="precip_districts",
        collection_id="districts",
        rows=rows,
        dataset_name="Precipitation by district",
        period_type="monthly",
        written_at=written_at,
        computed_at=computed_at,
    )


def test_written_rows_are_listed_as_a_table_dataset_and_served_as_json_and_csv(client: TestClient) -> None:
    record = _write([_row("D1", 12.5, coverage=1.0, unit="mm"), _row("D2", None, coverage=0.0, unit="mm")])
    # As a table written before the id rule changed: its record keeps a schema id the rule refuses.
    assert record.table_schema is not None
    old_rule = record.model_copy(update={"table_schema": {**record.table_schema, "id": "monthly.v1"}})
    ingestion_services._save_records(
        [old_rule if r.artifact_id == record.artifact_id else r for r in ingestion_services._load_records()]
    )

    listed = {item["dataset_id"]: item for item in client.get("/datasets").json()["items"]}
    table = listed["precip_districts"]
    assert table["itemType"] == "table"
    assert table["period_type"] == "monthly"
    # Named as raster datasets name their periods; the rows themselves keep the date.
    assert table["extent"]["temporal"] == {"start": "2026-01", "end": "2026-01"}
    assert table["extent"]["spatial"] == {"xmin": 30.0, "ymin": -2.0, "xmax": 32.0, "ymax": 0.0}
    assert {"rel": "rows", "href": "/tables/precip_districts/rows", "title": "Table rows"} in table["links"]

    rows = client.get("/tables/precip_districts/rows").json()["items"]
    assert [
        (row["feature_id"], row["value"], row["period"], row["period_start"], row["period_end"]) for row in rows
    ] == [
        ("D1", 12.5, "2026-01", "2026-01-01", "2026-01-31"),
        ("D2", None, "2026-01", "2026-01-01", "2026-01-31"),
    ]
    assert list(rows[0])[4:7] == ["period", "period_start", "period_end"]
    assert rows[0]["collection_id"] == "districts"
    assert rows[0]["dataset_id"] == "precip_districts"

    response = client.get("/tables/precip_districts/rows", params={"format": "csv"})
    assert response.headers["content-type"].startswith("text/csv")
    parsed = list(csv.DictReader(io.StringIO(response.text)))
    assert [(row["feature_id"], row["value"], row["period"], row["period_end"]) for row in parsed] == [
        ("D1", "12.5", "2026-01", "2026-01-31"),
        ("D2", "", "2026-01", "2026-01-31"),
    ]


def test_a_revised_value_replaces_the_previous_one(
    client: TestClient, stores: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(versions, "SUPERSEDED_FILE_GRACE_SECONDS", 0)
    _write([_row("D1", 10.0), _row("D2", 20.0)], written_at=FIRST)
    _write([_row("D1", 11.0)], written_at=LATER)

    current = client.get("/tables/precip_districts/rows").json()["items"]
    assert [(row["feature_id"], row["value"], row["written_at"]) for row in current] == [
        ("D1", 11.0, "2026-04-01T00:00:00+00:00"),
        ("D2", 20.0, "2026-03-01T00:00:00+00:00"),
    ]
    # No history is kept: the file the record names, and the one it replaced for a reader that
    # resolved the previous record.
    assert len(_files()) == 2

    # Still one record, however many writes.
    assert (
        len([item for item in client.get("/datasets").json()["items"] if item["dataset_id"] == "precip_districts"]) == 1
    )


def test_the_same_value_written_again_keeps_its_row_and_written_at() -> None:
    """So `written_at` says when a value last changed, which an export of changes reads, while
    `computed_at` moves to the later computation, so an earlier one changing it back cannot win."""
    _write([_row("D1", 10.0), _row("D2", 20.0)], written_at=FIRST, computed_at=FIRST)
    record = _write([_row("D1", 10.0), _row("D2", 21.0)], written_at=LATER, computed_at=LATER)

    rows = {row["feature_id"]: row for row in store.read_rows(record).to_pylist()}
    assert rows["D1"]["value"] == 10.0 and (rows["D1"]["written_at"], rows["D1"]["computed_at"]) == (FIRST, LATER)
    assert rows["D2"]["value"] == 21.0 and (rows["D2"]["written_at"], rows["D2"]["computed_at"]) == (LATER, LATER)

    # The same rows again change nothing, but a new name for them is still taken.
    same = [_row("D1", 10.0), _row("D2", 21.0)]
    assert _write(same, written_at=LATER, computed_at=LATER).artifact_id == record.artifact_id
    renamed = store.write_rows(
        dataset_id="precip_districts", collection_id="districts", rows=same, dataset_name="Rain", computed_at=LATER
    )
    assert (
        renamed.dataset_name == "Rain" and store.read_rows(renamed).to_pylist() == store.read_rows(record).to_pylist()
    )


def test_a_new_collection_version_replaces_the_collections_rows_and_refuses_rows_for_the_old_one() -> None:
    """Values for two boundary versions never mix: a feature the new version dropped goes too."""
    from open_geo_service.exports.delivery import JobDeliveryContext
    from open_geo_service.exports.table import plugin

    first = store.read_rows(_write([_row("D1", 1.0), _row("D2", 2.0)])).to_pylist()
    old = plugin.render(_cube([3.0, 4.0]), plugin.validate_mapping(dict(_MAPPING)))
    read_old = JobDeliveryContext(
        source_job_id="job-1",
        source_provenance={"sources": [{"collection_id": "districts", "created_at": first[0]["collection_version"]}]},
    )
    new_version = _register_districts(_box("D1", 30, -2.5))

    # Computed against the earlier version: refused, by the job's evidence or the payload alone.
    for context in (read_old, None):
        report = plugin.send(old.content, "tables", context=context)
        assert report.outcome == "rejected" and "run the workflow again" in str(report.message)
    record = ingestion_services.published_table_artifacts_by_dataset()["precip_districts"]
    assert store.read_rows(record).to_pylist() == first

    record = _write([_row("D1", 1.5)], written_at=LATER)
    rows = store.read_rows(record).to_pylist()
    assert [(row["feature_id"], row["value"], row["collection_version"]) for row in rows] == [("D1", 1.5, new_version)]


def test_null_key_columns_still_identify_one_value() -> None:
    """`weights` and the forecast columns are NULL for most rows; NULL keys must still match."""
    _write([_row("D1", 1.0)], written_at=FIRST)
    record = _write([_row("D1", 2.0)], written_at=LATER)
    assert store.read_rows(record).column("value").to_pylist() == [2.0]


def test_rows_are_filtered_by_collection_period_reducer_and_weights() -> None:
    _write(
        [
            _row("D1", 1.0),
            _row("D1", 2.0, period_start="2026-02-01"),
            _row("D1", 3.0, reducer="max"),
            _row("D1", 4.0, weights="population"),
        ]
    )
    record = ingestion_services.published_table_artifacts_by_dataset()["precip_districts"]
    values = lambda **kwargs: sorted(store.read_rows(record, **kwargs).column("value").to_pylist())  # noqa: E731
    assert values(start=date(2026, 2, 1)) == [2.0]
    assert values(end=date(2026, 1, 31)) == [1.0, 3.0, 4.0]
    assert values(equals={"reducer": "max"}) == [3.0]
    assert values(equals={"weights": "population"}) == [4.0]
    assert values(collection_id="districts") == [1.0, 2.0, 3.0, 4.0]
    assert values(collection_id="other") == []


@pytest.mark.local_storage_only  # stops the local disk's rename; on S3 a put appears whole
@pytest.mark.parametrize("own_filesystem", [False, True], ids=["one filesystem", "tables mounted separately"])
def test_a_reader_during_a_write_sees_the_files_before_it(
    monkeypatch: pytest.MonkeyPatch, stores: Path, own_filesystem: bool
) -> None:
    record = _write([_row("D1", 10.0)], written_at=FIRST)
    seen: list[list[float | None]] = []
    rename = storage_local.os.replace

    def read_then_rename(source: Any, target: Any) -> None:
        # The record index is replaced the same way; only the table's file is under test here.
        if Path(target).suffix == ".parquet":
            if own_filesystem and Path(source).parent == layout.staging_dir():
                raise OSError(errno.EXDEV, "Invalid cross-device link")
            # The new file is fully written under its temporary name, and not yet visible.
            assert Path(source).stat().st_size > 0
            seen.append(store.read_rows(record).column("value").to_pylist())
        rename(source, target)

    monkeypatch.setattr(storage_local.os, "replace", read_then_rename)
    updated = _write([_row("D1", 11.0)], written_at=LATER)

    assert seen == [[10.0]]
    # Nothing is left behind in the staging folder, nor hidden beside the dataset's files.
    assert list(layout.staging_dir().iterdir()) == []
    assert all(path.suffix == ".parquet" for path in (stores / "precip_districts").iterdir())
    # The new record names the new file only.
    assert store.read_rows(updated).column("value").to_pylist() == [11.0]
    assert updated.asset_paths != record.asset_paths
    # A reader that resolved the previous record before the write still reads its file.
    assert store.read_rows(record).column("value").to_pylist() == [10.0]


def test_a_replaced_file_is_removed_once_the_grace_period_has_passed(
    stores: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # In reverse `written_at` order, as a late delivery of an older export. Files are named by
    # when they are written, so the replaced first one does not look newer and the third goes ahead.
    first = _write([_row("D1", 1.0)], written_at=LATER)
    second = _write([_row("D1", 2.0)], written_at=FIRST)
    # File times are not read: the replaced file looking newest changes nothing.
    if storage.backend_settings() is None:  # a bucket sets its own times
        os.utime(first.asset_paths[0], (time.time() + 1000, time.time() + 1000))
    # The second write replaced the first longer ago than the grace period; the third removes the first only.
    monkeypatch.setattr(versions, "SUPERSEDED_FILE_GRACE_SECONDS", 0)
    third = _write([_row("D1", 3.0)], written_at=datetime(2026, 5, 1, tzinfo=UTC))

    files = _files()
    assert files == sorted(Path(path) for path in second.asset_paths + third.asset_paths)
    assert not storage.exists(first.asset_paths[0])


def test_a_write_whose_record_fails_is_never_read(
    monkeypatch: pytest.MonkeyPatch, client: TestClient, stores: Path
) -> None:
    """Readers follow the record, not the folder: an unrecorded file is not part of the dataset."""
    _write([_row("D1", 1.0)])
    files = _files()
    seen: list[list[float]] = []

    def fail(*_args: Any, **_kwargs: Any) -> None:
        # The new file is on disk now; the published record must still serve the old rows only.
        rows = client.get("/tables/precip_districts/rows").json()["items"]
        seen.append([row["value"] for row in rows])
        raise OSError("index unwritable")

    monkeypatch.setattr(ingestion_services, "register_artifact_record", fail)
    with pytest.raises(OSError):
        _write([_row("D1", 2.0)], written_at=LATER)
    assert seen == [[1.0]]
    assert [row["value"] for row in client.get("/tables/precip_districts/rows").json()["items"]] == [1.0]
    assert _files() == files


def test_a_first_write_that_fails_to_publish_leaves_no_record_and_no_file(
    monkeypatch: pytest.MonkeyPatch, client: TestClient, stores: Path
) -> None:
    publish = ingestion_services.publish_artifact_record

    def fail(_artifact_id: str) -> None:
        raise OSError("catalog unwritable")

    monkeypatch.setattr(ingestion_services, "publish_artifact_record", fail)
    with pytest.raises(OSError):
        _write([_row("D1", 1.0)])
    assert [item for item in client.get("/datasets").json()["items"] if item["dataset_id"] == "precip_districts"] == []
    assert _files() == []

    # Written again once publishing works, it is a first write: published.
    monkeypatch.setattr(ingestion_services, "publish_artifact_record", publish)
    _write([_row("D1", 1.0)])
    assert [row["value"] for row in client.get("/tables/precip_districts/rows").json()["items"]] == [1.0]


def test_a_failed_write_leaves_no_file(monkeypatch: pytest.MonkeyPatch, stores: Path) -> None:
    def fail(*_args: Any, **_kwargs: Any) -> None:
        raise OSError("disk full")

    monkeypatch.setattr(storage_local.os, "replace", fail)
    with pytest.raises(OSError):
        _write([_row("D1", 10.0)])
    assert list((stores / "precip_districts").rglob("*")) == []


def test_a_write_waits_for_another_write_to_the_same_dataset() -> None:
    """Writes to one table take turns in the writer, and leave no lock file: the writer lease
    keeps other processes out (`test_writer_lease.py`), so the lock is in-process (CLIM-1985)."""
    import threading

    from open_geo_service import writer_lease

    with writer_lease.dataset_lock("precip_districts"):
        writer = threading.Thread(target=_write, args=([_row("D1", 1.0)],))
        writer.start()
        writer.join(timeout=0.5)
        assert writer.is_alive()
    writer.join(timeout=10)
    assert len(store.read_rows(ingestion_services.published_table_artifacts_by_dataset()["precip_districts"])) == 1
    assert not (Path(ingestion_services.ARTIFACTS_DIR) / "locks").exists()


@pytest.mark.parametrize(
    ("row", "message"),
    [
        (_row("D9", 1.0), "feature 'D9' is not in feature collection 'districts'"),
        (_row("D1", 0.0, coverage=0.0), "has coverage 0"),
        ({"feature_id": "D1", "period_start": "2026-01-01"}, "missing required columns ['value']"),
        (_row("D1", 1.0, colour="red"), "unknown columns ['colour']"),
        (_row("D1", 1.0, period_start="2026-01"), "period_start must be a date"),
        (_row("D1", math.inf), "value must be finite"),
        (_row("D1", 1.0, coverage=1.5), "coverage must be between 0 and 1"),
        (_row("D1", 1.0, dataset_id="other"), "does not match"),
    ],
)
def test_a_refused_row_writes_nothing(row: dict[str, Any], message: str, stores: Path) -> None:
    pattern = message.replace("[", r"\[").replace("]", r"\]")
    with pytest.raises(ValueError, match=pattern):
        _write([_row("D2", 5.0), row])
    # A dry run gets the same verdict.
    with pytest.raises(ValueError, match=pattern):
        store.check_rows(dataset_id="precip_districts", collection_id="districts", rows=[_row("D2", 5.0), row])
    assert not (stores / "precip_districts").exists()
    assert "precip_districts" not in ingestion_services.group_datasets()


def test_checking_rows_returns_the_table_a_write_would_append_and_writes_nothing(stores: Path) -> None:
    from open_geo_service.features.services import registered_collections

    table = store.check_rows(
        dataset_id="precip_districts",
        collection_id="districts",
        rows=[_row("D1", 12.5, coverage=1.0)],
        written_at=FIRST,
    )
    assert table.schema == store.schema_of(None).arrow
    assert table.to_pylist()[0] | {"written_at": None} == {
        **dict.fromkeys(store.schema_of(None).names),
        "collection_id": "districts",
        "collection_version": registered_collections()["districts"].created_at.isoformat(),
        "dataset_id": "precip_districts",
        "feature_id": "D1",
        "period_start": date(2026, 1, 1),
        "value": 12.5,
        "coverage": 1.0,
        "reducer": "mean",
    }
    assert table.column("written_at").to_pylist() == [FIRST]
    assert not stores.exists()
    assert "precip_districts" not in ingestion_services.group_datasets()


def test_an_unknown_collection_and_a_repeated_key_are_refused() -> None:
    with pytest.raises(ValueError, match="feature collection 'regions' is not registered"):
        store.write_rows(dataset_id="t", collection_id="regions", rows=[_row("D1", 1.0)])
    with pytest.raises(ValueError, match="same key"):
        _write([_row("D1", 1.0), _row("D1", 2.0)])


def test_nan_is_stored_as_null() -> None:
    record = _write([_row("D1", math.nan)])
    assert store.read_rows(record).column("value").to_pylist() == [None]


def test_an_unknown_or_unpublished_table_is_not_served(client: TestClient) -> None:
    assert client.get("/tables/nothing/rows").status_code == 404
    store.write_rows(dataset_id="draft", collection_id="districts", rows=[_row("D1", 1.0)], publish=False)
    assert client.get("/tables/draft/rows").status_code == 404
    assert client.get("/tables/districts/rows").status_code == 404


def test_the_dataset_pages_render_a_table_dataset(client: TestClient) -> None:
    _write([_row("D1", 1.0)])
    listing = client.get("/datasets", params={"f": "html"})
    assert listing.status_code == 200
    assert 'data-kind="table"' in listing.text
    assert client.get("/datasets/precip_districts").json()["itemType"] == "table"
    assert client.get("/datasets/precip_districts", params={"f": "html"}).status_code == 200
    assert client.get("/", headers={"Accept": "text/html"}).status_code == 200


# --- the `table` pipeline destination (CLIM-1554) -------------------------------------------


def _cube(values: list[float], reducer: str | None = "mean") -> Any:
    import numpy as np
    import xarray as xr

    from open_geo_service.shared.vectors import SPATIAL_REDUCER_ATTR

    cube = xr.DataArray(
        np.array(values, dtype="float64").reshape(1, 2),
        dims=("t", "geometry"),
        coords={"t": np.array(["2026-01-01"], dtype="datetime64[ns]"), "feature_id": ("geometry", ["D1", "D2"])},
        name="tp",
    )
    if reducer:
        cube.attrs[SPATIAL_REDUCER_ATTR] = reducer
    return cube


_MAPPING = {"dataset_id": "precip_districts", "collection_id": "districts", "name": "Precipitation", "unit": "mm"}


def test_the_destination_renders_rows_and_delivers_them_through_the_writer() -> None:
    from open_geo_service.exports.table import plugin

    rendered = plugin.render(_cube([1.5, math.nan]), plugin.validate_mapping(dict(_MAPPING)))
    assert rendered.record_count == 2 and rendered.periods == ("2026-01-01",)
    metadata = pq.ParquetFile(io.BytesIO(rendered.content)).metadata
    assert {metadata.row_group(0).column(i).compression for i in range(metadata.num_columns)} == {"ZSTD"}

    report = plugin.send(rendered.content, "tables")
    assert report.outcome == "success" and report.imported == 2
    record = ingestion_services.published_table_artifacts_by_dataset()["precip_districts"]
    assert record.dataset_name == "Precipitation"
    rows = store.read_rows(record).to_pylist()
    assert [(row["feature_id"], row["value"], row["reducer"], row["unit"]) for row in rows] == [
        ("D1", 1.5, "mean", "mm"),
        ("D2", None, "mean", "mm"),
    ]

    # Sent again, as an operator may after an unconfirmed delivery: the same two values, unchanged.
    assert plugin.send(rendered.content, "tables").outcome == "success"
    again = ingestion_services.published_table_artifacts_by_dataset()["precip_districts"]
    assert store.read_rows(again).to_pylist() == rows

    # Sent again by a recovered delivery. An earlier attempt that committed the rows and stopped
    # before its update was kept owes its periods: a record names the file it wrote. One that
    # stopped before committing owes nothing, though the table has been written since.
    from open_geo_service.exports.delivery import JobDeliveryContext

    period = store.period_label(date(2026, 1, 1), again.period_type)
    committed = again.asset_paths[0]
    uncommitted = str(Path(committed).with_name("never-registered.parquet"))
    for file, owed in ((committed, [[{"start": period, "end": period}]]), (uncommitted, [])):
        writes = [{"file": file, "periods": ["2026-01-01"]}]
        cursor = {"delivery_checkpoints": {"table_update_planned": {"writes": writes}}}
        recovered = JobDeliveryContext(source_job_id="job-1", load_cursor=lambda cursor=cursor: cursor)
        assert plugin.send(rendered.content, "tables", context=recovered).outcome == "success"
        assert [event.data["changes"] for event in recovered.events] == owed
        # Named for the delivered job, not whichever wrote the table last.
        assert all(event.data["producer_job_id"] == "job-1" for event in recovered.events)


def test_a_dry_run_send_checks_without_writing_and_a_refusal_is_a_rejected_report(
    stores: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from open_geo_service.exports.table import plugin

    rendered = plugin.render(_cube([1.0, 2.0]), plugin.validate_mapping(dict(_MAPPING)))
    assert plugin.send(rendered.content, "tables", dry_run=True).outcome == "dry_run"
    assert not stores.exists()

    # The collection loses a feature between render and delivery: the writer refuses, and says why.
    monkeypatch.setattr(store, "_collection_feature_ids", lambda collection_id: {"D1"})
    report = plugin.send(rendered.content, "tables")
    assert report.outcome == "rejected" and report.imported == 0 and report.ignored == 2
    assert report.message is not None and "feature 'D2' is not in feature collection" in report.message
    assert not stores.exists()


def test_the_destination_refuses_a_result_with_more_than_one_value_per_feature_and_period() -> None:
    from open_geo_service.exports.table import plugin

    cube = _cube([1.0, 2.0]).to_dataset()
    cube["other"] = cube["tp"] * 2
    with pytest.raises(ValueError, match="one value per feature and period"):
        plugin.render(cube, plugin.validate_mapping(dict(_MAPPING)))


def test_a_per_class_result_is_one_row_per_feature_period_and_class() -> None:
    """A real aggregate_spatial_classes result: the class codes go to the `class` column."""
    import numpy as np
    import xarray as xr

    from open_geo_service.exports.table import plugin
    from open_geo_service.plugins.processes.aggregate_spatial_classes import aggregate_spatial_classes
    from open_geo_service.shared.classes import cf_flag_attrs, classification_from_template

    classes = classification_from_template(
        {"id": "heat", "classes": [{"value": 0, "label": "None"}, {"value": 1, "label": "Danger"}]}
    )
    assert classes is not None
    # West column class 0, east column class 1, on both days.
    levels = xr.DataArray(
        np.array([[[0, 1], [0, 1]]] * 2, dtype="float64"),
        dims=("t", "y", "x"),
        coords={
            "t": np.array(["2026-01-01", "2026-01-02"], dtype="datetime64[ns]"),
            "y": [-0.5, -1.5],
            "x": [30.5, 31.5],
        },
        name="level",
        attrs=cf_flag_attrs(classes),
    ).rio.write_crs("EPSG:4326")
    collection = {
        "type": "FeatureCollection",
        "features": [{**_box("D1", 30, -2), "id": "D1"}, {**_box("D2", 31, -1), "id": "D2"}],
    }
    result = aggregate_spatial_classes(levels, collection, "share")

    rendered = plugin.render(result, plugin.validate_mapping({**_MAPPING, "period_type": "daily"}))
    plugin.send(rendered.content, "tables")
    record = ingestion_services.published_table_artifacts_by_dataset()["precip_districts"]
    rows = store.read_rows(record).to_pylist()
    assert len(rows) == 2 * 2 * 2
    first_day = [row for row in rows if row["period_start"] == date(2026, 1, 1)]
    shares = {(row["feature_id"], row["class"]): row["value"] for row in first_day}
    assert shares[("D1", "0")] == pytest.approx(1.0) and shares[("D1", "1")] == pytest.approx(0.0)
    # A share is a fraction, not in the unit the mapping took from the source.
    assert {(row["reducer"], row["unit"]) for row in rows} == {("share", None)}
    # Read back as a cube, a value per class does not fit one value per feature and period.
    from open_geo_service.plugins.processes.load_table import load_table

    with pytest.raises(ValueError, match=r"varies by \['class'"):
        load_table("precip_districts", collection)


def test_load_table_reads_the_current_values_as_a_cube() -> None:
    """As a pipeline run calls it: the interval as the openEO parser passes it, or as periods."""
    from types import SimpleNamespace

    from open_geo_service.plugins.processes.load_table import load_table

    _write([_row("D1", 1.0, unit="mm"), _row("D2", 2.0, unit="mm")])
    collection = {
        "type": "FeatureCollection",
        "features": [{**_box(code, 30, -2), "id": code} for code in ("D1", "D2")],
    }
    cube = load_table("precip_districts", collection, SimpleNamespace(root=["2026-01-01", "2026-12-31"]))
    assert cube.values.tolist() == [[1.0, 2.0]] and cube.attrs["units"] == "mm"
    assert load_table("precip_districts", collection, ["2026-Q1", "2026-Q1"]).sizes["t"] == 1
    # Two registered collections with the same feature ids, both read in one execution: the
    # geometries handed to load_table must be the districts', whose shapes the values were computed
    # for. The other collection's are refused though the districts were read too.
    from open_geo_service.features.services import registered_collections
    from open_geo_service.plugins.processes.load_features import load_feature_record
    from open_geo_service.shared.provenance import capture_execution

    path, _count, geometry = feature_store.write_feature_collection(
        dataset_id="regions", features=collection, id_property="orgUnitCode"
    )
    ingestion_services.create_feature_artifact(
        template={"id": "regions", "name": "Regions", "id_property": "orgUnitCode"},
        features=collection,
        store_path=path,
        crs=feature_store.WGS84,
        primary_geometry=geometry,
    )
    with capture_execution({}):
        districts, regions = (
            load_feature_record(key, registered_collections()[key]) for key in ("districts", "regions")
        )
        assert load_table("precip_districts", districts).sizes["t"] == 1
        with pytest.raises(ValueError, match=r"reports on \['districts'\], but the geometries are from 'regions'"):
            load_table("precip_districts", regions)

    # New boundaries: the values for the earlier ones are out of date until the table is written again.
    _register_districts(_box("D1", 30, -2.5), _box("D2", 31, -1))
    assert load_table("precip_districts", collection).sizes["t"] == 0
    assert (
        load_table("precip_districts", load_feature_record("districts", registered_collections()["districts"])).sizes[
            "t"
        ]
        == 0
    )
    # The earlier read's geometries are the boundaries the values were computed for.
    assert load_table("precip_districts", districts).sizes["t"] == 1


def test_destination_checks_name_a_held_dataset_id_and_a_missing_collection() -> None:
    from open_geo_service.exports.base import DestinationContext
    from open_geo_service.exports.table import plugin

    context = DestinationContext(export_id="p", datasets=(), feature_collections=("regions",))
    checks = {check.id: check for check in plugin.check_destination({"dataset_id": "districts"}, context)}
    assert (
        checks["table_dataset"].status == "fail" and "held by a geoparquet dataset" in checks["table_dataset"].message
    )
    assert checks["feature_collection"].status == "fail" and "'regions'" in checks["feature_collection"].message

    context = DestinationContext(export_id="p", datasets=(), feature_collections=("districts",))
    checks = {check.id: check for check in plugin.check_destination({"dataset_id": "precip_districts"}, context)}
    assert {check.status for check in checks.values()} == {"pass"}
    bad = plugin.check_destination({"dataset_id": "no spaces"}, context)
    assert [check.status for check in bad] == ["fail"]


def test_a_dataset_keeps_one_period_type_and_its_zstd_files_carry_it(stores: Path) -> None:

    _write([_row("D1", 1.0)], written_at=FIRST)  # monthly
    # Rows with another cadence are refused, by the writer and by a dry run alike.
    for attempt in (
        lambda: store.write_rows(
            dataset_id="precip_districts", collection_id="districts", rows=[_row("D2", 2.0)], period_type="daily"
        ),
        lambda: store.check_rows(
            dataset_id="precip_districts", collection_id="districts", rows=[_row("D2", 2.0)], period_type="daily"
        ),
    ):
        with pytest.raises(ValueError, match="'precip_districts' is monthly; it cannot take daily rows"):
            attempt()
    # A write that names no period type keeps the dataset's.
    store.write_rows(dataset_id="precip_districts", collection_id="districts", rows=[_row("D2", 2.0)], written_at=LATER)

    files = _files()
    assert {_parquet(path).schema_arrow.metadata[store.PERIOD_TYPE_KEY] for path in files} == {b"monthly"}
    assert {_parquet(path).metadata.row_group(0).column(0).compression for path in files} == {"ZSTD"}
    assert ingestion_services.published_table_artifacts_by_dataset()["precip_districts"].period_type == "monthly"


def test_an_untyped_dataset_takes_no_typed_rows(stores: Path) -> None:
    """Its periods were stored as given, so typed rows would sit beside them under other keys."""
    store.write_rows(
        dataset_id="precip_districts", collection_id="districts", rows=[_row("D1", 1.0, period_start="2026-01-31")]
    )
    january = [_row("D1", 2.0)]
    for attempt in (store.write_rows, store.check_rows):
        with pytest.raises(ValueError, match="has no period type"):
            attempt(dataset_id="precip_districts", collection_id="districts", rows=january, period_type="monthly")


def test_a_dataset_keeps_one_unit() -> None:
    _write([_row("D1", 1.0, unit="mm")])
    for rows in ([_row("D2", 0.002, unit="m")], [_row("D1", 1.0), _row("D2", 2.0, unit="m")]):
        for attempt in (store.write_rows, store.check_rows):
            with pytest.raises(ValueError, match="'precip_districts' is in mm; it cannot take rows in m"):
                attempt(dataset_id="precip_districts", collection_id="districts", rows=rows)
    # Rows that name no unit are in the dataset's.
    record = _write([_row("D2", 2.0)], written_at=LATER)
    assert record.units == "mm"


def test_a_later_write_keeps_an_unpublished_dataset_unpublished(client: TestClient) -> None:
    store.write_rows(dataset_id="draft", collection_id="districts", rows=[_row("D1", 1.0)], publish=False)
    store.write_rows(dataset_id="draft", collection_id="districts", rows=[_row("D2", 2.0)])
    assert client.get("/tables/draft/rows").status_code == 404


def test_a_destination_payload_for_another_period_type_is_rejected(stores: Path) -> None:
    from open_geo_service.exports.table import plugin

    _write([_row("D1", 1.0)])  # monthly
    with pytest.raises(ValueError, match="is monthly; it cannot take daily rows"):
        plugin.render(_cube([1.0, 2.0]), plugin.validate_mapping({**_MAPPING, "period_type": "daily"}))


@pytest.mark.parametrize(
    ("period_type", "day", "start"),
    [
        ("daily", date(2025, 1, 31), date(2025, 1, 31)),
        ("weekly", date(2025, 1, 5), date(2024, 12, 30)),  # a Sunday label is the ISO week from Monday
        ("dekadal", date(2025, 1, 20), date(2025, 1, 11)),
        ("monthly", date(2025, 1, 31), date(2025, 1, 1)),
        ("quarterly", date(2025, 6, 30), date(2025, 4, 1)),
        ("yearly", date(2025, 12, 31), date(2025, 1, 1)),
        (None, date(2025, 1, 31), date(2025, 1, 31)),
    ],
)
def test_a_period_is_stored_as_its_start(period_type: str | None, day: date, start: date) -> None:
    assert store.start_of_period(day, period_type) == start


def test_a_month_labelled_by_its_last_day_is_the_same_value_as_its_first() -> None:
    _write([_row("D1", 10.0, period_start="2026-01-31")], written_at=FIRST)
    record = _write([_row("D1", 11.0, period_start="2026-01-01")], written_at=LATER)
    current = store.read_rows(record).to_pylist()
    assert [(row["period_start"], row["value"]) for row in current] == [(date(2026, 1, 1), 11.0)]


def _render_daily_as_months(monkeypatch: pytest.MonkeyPatch, last_day: str) -> Any:
    """Aggregate daily data from January 1 to *last_day* to months, and render it as a pipeline would.

    The real temporal and spatial aggregation. The export is compiled from the daily source, as a
    pipeline compiles it, while the result is monthly.
    """
    import numpy as np
    import pandas as pd
    import xarray as xr
    from openeo_pg_parser_networkx.process_registry import Process

    from open_geo_service.exports.base import DestinationContext, PipelineDataset
    from open_geo_service.exports.service import render_resolved_export, resolve_export_definition
    from open_geo_service.exports.table import plugin
    from open_geo_service.openeo import execution
    from open_geo_service.shared.provenance import record_source
    from open_geo_service.shared.time import stamp_cadence

    days = pd.date_range("2026-01-01", last_day, freq="D")

    def load_collection(id: str | None = None, **_: Any) -> xr.DataArray:
        record_source(str(id), type("Artifact", (), {"artifact_id": "a", "source_dataset_id": id, "path": None})())
        cube = xr.DataArray(
            np.ones((len(days), 2, 2)),
            dims=("t", "y", "x"),
            coords={"t": days.values, "y": [-0.5, -1.5], "x": [30.5, 31.5]},
            name="precip",
        ).rio.write_crs("EPSG:4326")
        return stamp_cadence(cube, "daily")

    mocked = execution._RegistryOverlay(
        execution._build_process_registry(), {"load_collection": Process(spec={}, implementation=load_collection)}
    )
    monkeypatch.setattr(execution, "_build_process_registry", lambda: mocked)
    collection = {
        "type": "FeatureCollection",
        "features": [{**_box("D1", 30, -2), "id": "D1"}, {**_box("D2", 31, -1), "id": "D2"}],
    }
    graph = {
        "process_graph": {
            "load": {"process_id": "load_collection", "arguments": {"id": "rain_daily"}},
            "monthly": {
                "process_id": "aggregate_temporal_period",
                "arguments": {
                    "data": {"from_node": "load"},
                    "period": "month",
                    "reducer": {
                        "process_graph": {
                            "r": {
                                "process_id": "sum",
                                "arguments": {"data": {"from_parameter": "data"}},
                                "result": True,
                            }
                        }
                    },
                },
            },
            "zonal": {
                "process_id": "aggregate_spatial_weighted",
                "arguments": {"data": {"from_node": "monthly"}, "geometries": collection, "reducer": "mean"},
            },
            "save": {
                "process_id": "save_result",
                "arguments": {"data": {"from_node": "zonal"}, "format": plugin.format},
                "result": True,
            },
        }
    }
    envelope = execution.run_process_graph(graph)
    context = DestinationContext(
        export_id="p", datasets=(PipelineDataset("rain_daily", "precip", "daily"),), feature_collections=("districts",)
    )
    definition = plugin.export_definition({"dataset_id": "precip_districts", "name": "Precipitation"}, context)
    resolved = resolve_export_definition({"id": "p", "plugin": plugin.id, **definition})
    return render_resolved_export(envelope.data, resolved, provenance=envelope.provenance)


def test_a_graph_that_aggregates_daily_data_to_months_writes_monthly_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    """pandas labels each month by its last day; the rows are stored at its first."""
    from open_geo_service.exports.table import plugin

    rendered = _render_daily_as_months(monkeypatch, "2026-02-28")
    assert rendered.periods == ("2026-01", "2026-02")
    plugin.send(rendered.content, "tables")
    record = ingestion_services.published_table_artifacts_by_dataset()["precip_districts"]
    assert record.period_type == "monthly"
    rows = store.read_rows(record).to_pylist()
    assert {(row["period_start"], row["value"]) for row in rows if row["feature_id"] == "D1"} == {
        (date(2026, 1, 1), 31.0),
        (date(2026, 2, 1), 28.0),
    }


def test_a_month_the_source_does_not_fully_cover_is_refused(monkeypatch: pytest.MonkeyPatch) -> None:
    """The result's cadence is the export's period, so the completeness check holds it to whole months."""
    with pytest.raises(ValueError, match="does not fully cover: 202602") as refused:
        _render_daily_as_months(monkeypatch, "2026-02-20")
    # A table refuses incomplete_periods, so the error does not suggest it.
    assert "incomplete_periods" not in str(refused.value)


def test_a_result_without_a_cadence_takes_the_period_of_its_axis() -> None:
    import numpy as np

    from open_geo_service.exports.service import render_resolved_export, resolve_export_definition

    resolved = resolve_export_definition({"id": "p", "plugin": "table", **_MAPPING})
    months = _cube([1.0, 2.0]).isel(t=[0, 0]).assign_coords(t=np.array(["2026-01-01", "2026-02-01"], "datetime64[ns]"))
    assert render_resolved_export(months, resolved).periods == ("2026-01", "2026-02")

    # One period has no spacing to read: refused, rather than a dataset with no period type.
    with pytest.raises(ValueError, match="cannot tell the period of its result"):
        render_resolved_export(_cube([1.0, 2.0]), resolved)


@pytest.mark.parametrize(
    ("period_type", "start", "label"),
    [
        ("daily", date(2026, 1, 15), "2026-01-15"),
        ("weekly", date(2025, 12, 29), "2026-W01"),
        ("dekadal", date(2026, 1, 11), "2026-01-11"),
        ("monthly", date(2026, 1, 1), "2026-01"),
        ("quarterly", date(2026, 4, 1), "2026-Q2"),
        ("yearly", date(2026, 1, 1), "2026"),
        (None, date(2026, 1, 1), "2026-01-01"),
    ],
)
def test_a_period_is_labelled_the_way_raster_datasets_name_theirs(
    period_type: str | None, start: date, label: str
) -> None:
    assert store.period_label(start, period_type) == label


def test_an_empty_csv_still_names_every_column(client: TestClient) -> None:
    _write([_row("D1", 1.0)])
    response = client.get("/tables/precip_districts/rows", params={"format": "csv", "start": "2030-01-01"})
    header = response.text.splitlines()[0].split(",")
    assert (
        header[4:7] == ["period", "period_start", "period_end"] and len(header) == len(store.schema_of(None).names) + 2
    )


def test_a_filter_that_matches_nothing_returns_no_rows(client: TestClient) -> None:
    _write([_row("D1", 1.0)])
    response = client.get("/tables/precip_districts/rows", params={"start": "2030-01-01"})
    assert response.status_code == 200 and response.json()["items"] == []


@pytest.mark.parametrize(
    ("period_type", "start", "end"),
    [
        ("daily", date(2026, 1, 15), date(2026, 1, 15)),
        ("weekly", date(2025, 12, 29), date(2026, 1, 4)),
        ("dekadal", date(2026, 2, 21), date(2026, 2, 28)),
        ("monthly", date(2024, 2, 1), date(2024, 2, 29)),
        ("quarterly", date(2026, 10, 1), date(2026, 12, 31)),
        ("yearly", date(2026, 1, 1), date(2026, 12, 31)),
        (None, date(2026, 1, 1), None),
    ],
)
def test_a_period_ends_on_its_last_day(period_type: str | None, start: date, end: date | None) -> None:
    assert store.end_of_period(start, period_type) == end
    # So an update event lists a period and the one after it as one range, quarters included.
    if end is not None:
        following = end + timedelta(days=1)
        labels = (store.period_label(start, period_type), store.period_label(following, period_type))
        assert store.period_ranges([following, start], period_type) == [labels]


@pytest.mark.parametrize(
    ("column", "message"),
    [
        (
            {"name": "day", "type": "string", "represents": "period_start"},
            "'day' represents period_start, so it must be a date",
        ),
        ({"name": "day", "type": "date", "represents": "day"}, "'day' represents unknown 'day'"),
        (
            {"name": "feature_id", "type": "string"},
            "representing feature_id needs one representing collection_id",
        ),
        ({"name": "written_at", "type": "timestamp"}, "declares 'written_at'"),
        ({"name": "lead", "type": "duration"}, "column 'lead' has type 'duration'"),
        ({"name": "ratio", "type": "double", "unit": 1}, "column 'ratio' has unit 1, which is not text; quote it"),
        ({"name": "ratio", "type": "double", "required": "false"}, "column 'ratio' has a 'required' or 'nullable'"),
        ({"name": "ratio", "type": "double", "nullable": "false"}, "column 'ratio' has a 'required' or 'nullable'"),
        (
            {"name": "day", "type": "date", "represents": "period_start"},
            "'day' represents period_start, so it must be required and not nullable",
        ),
        (
            {"name": "period", "type": "date", "required": True, "nullable": False, "represents": "period_start"},
            r"declares \['period'\], which readers add beside the period column",
        ),
        (
            {"name": "day", "type": "date", "required": True, "nullable": False, "represents": "period_start"},
            r"\['day'\] identify a row, so they must be in the key",
        ),
        ({"name": "day", "type": "date", "key": ["station", "station"]}, "names a key column more than once"),
    ],
)
def test_a_schema_that_cannot_hold_its_rules_is_refused_naming_its_file(column: dict[str, Any], message: str) -> None:
    from open_geo_service.tables.schemas import parse_schema

    column = dict(column)  # the parameter is shared by every run of the test
    key = column.pop("key", ["station"])
    declared = {"id": "stations", "columns": [{"name": "station", "type": "string"}, column], "key": key}
    with pytest.raises(ValueError, match=f"table schema 'stations' in stations.yaml.*{message}"):
        parse_schema(declared, source="stations.yaml")


# --- table templates and their plugins (CLIM-1556) ------------------------------------------

RAINFALL_TEMPLATE = """\
- id: district_rainfall
  name: Rainfall by district
  description: Monthly rainfall per district, from the met office's stations.
  source: Met Office
  source_url: https://met.example.org/rainfall
  license: CC-BY-4.0
  providers:
    - {name: Met Office, url: https://met.example.org, roles: [producer, licensor]}
  period_type: monthly
  collection: districts
  ingestion:
    plugin: open_geo_service.plugins.tables.csv_file.CsvTablePlugin
    params:
      path: rainfall.csv
      columns: {feature_id: district, period_start: month, value: rainfall_mm}
      constants: {unit: mm}
"""

VISITS_SCHEMA = """\
- id: district_visits
  name: Clinic visits per district and month
  columns:
    - {name: collection_id, type: string, nullable: false}
    - {name: district, type: string, required: true, nullable: false, represents: feature_id}
    - {name: month, type: date, required: true, nullable: false, represents: period_start}
    - {name: visits, type: int32, unit: visits, represents: value}
  key: [collection_id, district, month]
"""

VISITS_TEMPLATE = """\
- id: district_visits
  name: Clinic visits by district
  period_type: monthly
  schema: district_visits
  collection: districts
  ingestion:
    plugin: open_geo_service.plugins.tables.csv_file.CsvTablePlugin
    params: {path: visits.csv}
"""


@pytest.fixture
def plugins_dir(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    """An instance whose plugins_dir holds the rainfall table template, reading rainfall.csv beside its config,
    and a visits template with a schema of its own."""
    root = tmp_path / "plugins"
    (root / "tables" / "schemas").mkdir(parents=True)
    (root / "tables" / "rainfall.yaml").write_text(RAINFALL_TEMPLATE, encoding="utf-8")
    (root / "tables" / "visits.yaml").write_text(VISITS_TEMPLATE, encoding="utf-8")
    (root / "tables" / "schemas" / "visits.yaml").write_text(VISITS_SCHEMA, encoding="utf-8")
    (tmp_path / "rainfall.csv").write_text(
        "district,month,rainfall_mm,station_count\nD1,2026-01,120.5,3\nD2,2026-01,98,2\nD1,2026-02,,0\nD2,2026-02,80,2\n",
        encoding="utf-8",
    )
    (tmp_path / "visits.csv").write_text("district,month,visits\nD1,2026-01,12\nD2,2026-01,7\n", encoding="utf-8")
    config = api_config.get_config()
    monkeypatch.setattr(api_config, "get_config", lambda: {**config, "plugins_dir": str(root)})
    monkeypatch.setattr(api_config, "get_config_path", lambda: tmp_path / "geoservice.yaml")
    return tmp_path


def test_a_table_template_is_listed_ingested_synced_and_described_by_its_template(
    client: TestClient, plugins_dir: Path, caplog: pytest.LogCaptureFixture
) -> None:
    listed = {source["id"]: source for source in client.get("/data-sources").json()}
    assert listed["district_rainfall"]["itemType"] == "table"
    assert listed["district_rainfall"]["schema"] == "aggregation"
    assert "Rainfall by district" in client.get("/data-sources", params={"f": "html"}).text
    page = client.get("/data-sources/district_rainfall", params={"f": "html"}).text
    assert "Feature collection" in page
    assert 'name="overwrite"' not in page  # rows of a fetched period replace the stored ones; others stay
    assert client.get("/data-sources/district_rainfall").json()["has_data"] is False

    assert client.post("/ingestions", json={"dataset_id": "district_rainfall"}).status_code == 200
    rows = client.get("/tables/district_rainfall/rows").json()["items"]
    assert [(row["feature_id"], row["period"], row["value"], row["unit"]) for row in rows] == [
        ("D1", "2026-01", 120.5, "mm"),
        ("D1", "2026-02", None, "mm"),
        ("D2", "2026-01", 98.0, "mm"),
        ("D2", "2026-02", 80.0, "mm"),
    ]
    # The source withdraws D2's February value: ingesting February again removes it and keeps January.
    source = plugins_dir / "rainfall.csv"
    source.write_text(source.read_text(encoding="utf-8").replace("D2,2026-02,80,2\n", ""), encoding="utf-8")
    assert client.post("/ingestions", json={"dataset_id": "district_rainfall", "start": "2026-02"}).status_code == 200
    rows = client.get("/tables/district_rainfall/rows").json()["items"]
    kept = [("D1", "2026-01"), ("D1", "2026-02"), ("D2", "2026-01")]
    assert [(row["feature_id"], row["period"]) for row in rows] == kept

    dataset = client.get("/datasets/district_rainfall").json()
    assert dataset["description"] == "Monthly rainfall per district, from the met office's stations."
    assert (dataset["license"], dataset["source"]) == ("CC-BY-4.0", "Met Office")
    assert [provider["name"] for provider in dataset["providers"]] == ["Met Office"]
    stac = client.get("/stac/tables/district_rainfall/collection.json").json()
    assert stac["license"] == "CC-BY-4.0"
    assert stac["providers"][0] == {
        "name": "Met Office",
        "url": "https://met.example.org",
        "roles": ["producer", "licensor"],
    }
    assert [link["href"] for link in stac["links"] if link["rel"] == "via"] == ["https://met.example.org/rainfall"]
    assert "Monthly rainfall per district" in client.get("/stac/tables/district_rainfall/README.md").text
    assert "its data source" in client.get("/datasets/district_rainfall", params={"f": "html"}).text

    # A table a template writes takes no pipeline's rows.
    from open_geo_service.exports.delivery import JobDeliveryContext
    from open_geo_service.exports.table import plugin

    mapping = plugin.validate_mapping({**_MAPPING, "dataset_id": "district_rainfall"})
    rendered = plugin.render(_cube([1.0, 2.0]), mapping)
    report = plugin.send(rendered.content, "tables", context=JobDeliveryContext(source_job_id="j", export_id="p"))
    assert report.outcome == "rejected" and "written by its data source" in str(report.message)
    # Nor can a pipeline naming it be saved.
    spec = {
        "id": "rain-to-template",
        "name": "Rain to a template's table",
        "workflow": {
            "id": "aggregate_by_features",
            "arguments": {"dataset_id": "rain_monthly", "geometries": {"from_features": "districts"}, "method": "mean"},
        },
        "destination": {"plugin": "table", "settings": {"dataset_id": "district_rainfall"}},
    }
    refused = client.post("/pipelines", json=spec)
    assert refused.status_code == 422, refused.text
    (check,) = [item for item in refused.json()["detail"]["checks"]["checks"] if item["id"] == "table_dataset"]
    assert check["status"] == "fail" and "written by its data source" in check["message"]

    assert client.post("/sync/district_rainfall", json={}).json()["status"] == "up_to_date"
    with (plugins_dir / "rainfall.csv").open("a", encoding="utf-8") as csv_file:
        csv_file.write("D1,2026-03-31,40,3\n")
    assert client.get("/sync/district_rainfall/plan").json()["delta_start"] == "2026-03"
    plan = client.get("/sync/district_rainfall/plan", params={"end": "2026-12"}).json()
    assert (plan["target_end"], plan["target_end_source"]) == ("2026-03", "source")
    synced = client.post("/sync/district_rainfall", json={}).json()
    assert (synced["status"], synced["dataset"]["extent"]["temporal"]["end"]) == ("completed", "2026-03")

    with (plugins_dir / "rainfall.csv").open("a", encoding="utf-8") as csv_file:
        csv_file.write("D3,2026-04,lots,1\n")
    refused = client.post("/ingestions", json={"dataset_id": "district_rainfall", "start": "2026-04"})
    assert refused.status_code == 400
    assert "CSV line 6: value 'lots' is not a double" in refused.json()["detail"]
    assert client.post("/ingestions", json={"dataset_id": "district_rainfall", "end": "2026-03"}).status_code == 200

    # A template whose schema is the instance's own, with columns named as the source's fields.
    assert client.post("/ingestions", json={"dataset_id": "district_visits"}).status_code == 200
    rows = client.get("/tables/district_visits/rows").json()["items"]
    assert [(row["district"], row["month"], row["visits"]) for row in rows] == [
        ("D1", "2026-01-01", 12),
        ("D2", "2026-01-01", 7),
    ]
    columns = client.get("/stac/tables/district_visits/collection.json").json()["table:columns"]
    assert [(column["name"], column.get("unit")) for column in columns][1:4] == [
        ("district", None),
        ("month", None),
        ("visits", "visits"),
    ]

    _write([_row("D1", 1.0)])
    assert client.post("/sync/precip_districts", json={}).status_code == 409

    # A header that misspells a required column is named, with the line.
    (plugins_dir / "visits.csv").write_text("distrct,month,visits\nD1,2026-02,12\n", encoding="utf-8")
    misspelt = client.post("/ingestions", json={"dataset_id": "district_visits"})
    assert misspelt.status_code == 400
    assert "CSV line 2: no fields ['district']" in misspelt.json()["detail"]

    # A vector template declaring the table's id keeps it: everything resolves it to the vector.
    from open_geo_service.features import templates as feature_templates

    (plugins_dir / "plugins" / "vectors").mkdir()
    (plugins_dir / "plugins" / "vectors" / "visits.yaml").write_text(
        "- id: district_visits\n  name: Clinics\n  id_property: code\n  provider: fake\n"
        "  source_url: https://example.org/clinics\n",
        encoding="utf-8",
    )
    feature_templates.reset_feature_template_caches()
    listed = [source for source in client.get("/data-sources").json() if source["id"] == "district_visits"]
    assert [source["itemType"] for source in listed] == ["feature"]
    assert any("district_visits" in record.getMessage() for record in caplog.records)
    assert client.post("/ingestions", json={"dataset_id": "district_visits"}).status_code == 409
    assert client.get("/data-sources/district_visits").json()["itemType"] == "feature"
    assert "Clinic visits by district" not in client.get("/data-sources", params={"f": "html"}).text

    # A schema file that cannot be read refuses startup, naming the file, rather than failing every listing.
    from open_geo_service.main import app
    from open_geo_service.tables.schemas import reset_schema_caches
    from open_geo_service.tables.templates import reset_table_template_caches

    schema_file = plugins_dir / "plugins" / "tables" / "schemas" / "visits.yaml"
    schema_file.write_text(VISITS_SCHEMA.replace("unit: visits", "units: visits"), encoding="utf-8")
    reset_schema_caches()
    reset_table_template_caches()
    with pytest.raises(ValueError, match=r"table schema 'district_visits' in .*\(visits.yaml\)"), TestClient(app):
        pass


def test_a_table_template_in_an_installed_plugin_package_is_discovered(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    from open_geo_service import plugin_discovery
    from open_geo_service.tables.templates import get_table_template, reset_table_template_caches

    (tmp_path / "tables").mkdir()
    (tmp_path / "tables" / "rainfall.yaml").write_text(RAINFALL_TEMPLATE, encoding="utf-8")
    monkeypatch.setattr(
        plugin_discovery, "iter_plugin_subdirs", lambda _sub: iter([("met", "met", tmp_path / "tables")])
    )
    reset_table_template_caches()
    try:
        template = get_table_template("district_rainfall")
    finally:
        reset_table_template_caches()
    assert template is not None and template["collection"] == "districts"


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"collection": None}, "reports on features; name their feature collection"),
        ({"schema": "stations"}, "no table schema 'stations'"),
        ({"period_type": "hourly"}, "must define a period_type"),
        ({"ingestion": None}, "must define 'ingestion.plugin'"),
    ],
)
def test_a_table_template_that_cannot_be_ingested_is_refused_naming_its_file(
    change: dict[str, Any], message: str
) -> None:
    import yaml

    from open_geo_service.tables.templates import _validated

    template = {**yaml.safe_load(RAINFALL_TEMPLATE)[0], **change}
    with pytest.raises(ValueError, match=f"Table template 'district_rainfall' in rainfall.yaml.*{message}"):
        _validated({key: value for key, value in template.items() if value is not None}, source="rainfall.yaml")
