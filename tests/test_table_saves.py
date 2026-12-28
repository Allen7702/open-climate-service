"""A workflow's values saved to a table once, without a pipeline, through `POST /tables` (CLIM-2287).

Real stores throughout: an elevation raster with no time axis and a monthly one, ingested through
`POST /ingestions`, and a collection of stations sampled by `aggregate_by_features`.
"""

from __future__ import annotations

import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import numpy as np
import pytest
import xarray as xr
from fastapi.testclient import TestClient

from open_geo_service import config as api_config
from open_geo_service.data_registry.services import datasets as registry
from open_geo_service.exports.table import plugin as table_plugin
from open_geo_service.features import store as feature_store
from open_geo_service.features import templates as feature_templates
from open_geo_service.ingestions import access
from open_geo_service.ingestions import services as ingestion_services
from open_geo_service.ingestions.schemas import ArtifactProvenance
from open_geo_service.jobs.models import JobCancelledError
from open_geo_service.streaming import BaseDatasetPlugin, normalize_period
from open_geo_service.tables import saves, store

_BBOX = [30.0, -2.0, 30.4, -1.6]
# One station in each of the first three columns of the 0.1 degree grid.
_STATIONS = {"S1": (30.05, -1.65), "S2": (30.15, -1.75), "S3": (30.25, -1.85)}


def _grid(value_of_column: Any) -> xr.DataArray:
    x = np.arange(_BBOX[0] + 0.05, _BBOX[2], 0.1)
    y = np.arange(_BBOX[3] - 0.05, _BBOX[1], -0.1)
    data = np.array([[value_of_column(column) for column in range(x.size)] for _ in y], dtype="float32")
    return xr.DataArray(data, dims=("y", "x"), coords={"y": y, "x": x})


class ElevationPlugin(BaseDatasetPlugin):
    """A source with no periods: 1000 m in the first column, 100 m higher in each one east."""

    def fetch(self, bbox: list[float], **params: Any) -> xr.Dataset:
        return _grid(lambda column: 1000 + 100 * column).assign_attrs(units="m").to_dataset(name="elevation")


class MonthlyRainPlugin(BaseDatasetPlugin):
    """Three months of rain, ten times the month's number everywhere, plus the column in the first month."""

    async def periods(self, start: str, end: str) -> list[str]:
        return [period for period in ("2026-01", "2026-02", "2026-03") if start <= period <= end]

    def fetch_period(self, period_id: str, bbox: list[float], **params: object) -> xr.Dataset:
        month = int(period_id[-2:])
        data = _grid(lambda column: 10 * month + (column if month == 1 else 0))
        return normalize_period(data.assign_attrs(units="mm"), variable="precip", period=period_id)


_TEMPLATES = """
- id: {prefix}_elevation
  name: Elevation
  variable: elevation
  sync:
    kind: static
  extents:
    spatial:
      bbox: [-180, -90, 180, 90]
  source_url: https://example.org/elevation
  ingestion:
    plugin: tests.test_table_saves.ElevationPlugin
  units: m
- id: {prefix}_rain
  name: Rain
  variable: precip
  period_type: monthly
  sync:
    kind: temporal
  extents:
    spatial:
      bbox: [-180, -90, 180, 90]
  source_url: https://example.org/rain
  ingestion:
    plugin: tests.test_table_saves.MonthlyRainPlugin
  units: mm
"""


@pytest.fixture
def sources(monkeypatch: pytest.MonkeyPatch, tmp_path: Path, request: pytest.FixtureRequest, client: TestClient) -> str:
    """Both rasters ingested and published, and the stations registered, with ids unique to the test.

    Records persist across the session, so every id carries the test's prefix.
    """
    prefix = "save_" + request.node.name.replace("test_", "")[:24]
    monkeypatch.setattr(api_config, "get_data_root", lambda: tmp_path)
    templates = tmp_path / "templates"
    templates.mkdir()
    (templates / "sources.yaml").write_text(_TEMPLATES.format(prefix=prefix), encoding="utf-8")
    monkeypatch.setattr(registry, "CONFIGS_DIR", templates)
    vectors = tmp_path / "vectors"
    vectors.mkdir()
    (vectors / "stations.yaml").write_text(
        f"- id: {prefix}_stations\n  name: Stations\n  id_property: code\n  source_url: https://example.org/stations\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(feature_templates, "CONFIGS_DIR", vectors)
    feature_templates.reset_feature_template_caches()
    for dataset_id, extra in ((f"{prefix}_elevation", {}), (f"{prefix}_rain", {"start": "2026-01", "end": "2026-03"})):
        response = client.post("/ingestions", json={"dataset_id": dataset_id, "bbox": _BBOX, "publish": True, **extra})
        assert response.status_code == 200, response.text
    _register_stations(prefix, *_STATIONS)
    return prefix


def _register_stations(prefix: str, *codes: str) -> None:
    """Register a version of the test's stations collection, holding the stations *codes*."""
    collection = {
        "type": "FeatureCollection",
        "features": [
            {
                "type": "Feature",
                "properties": {"code": code, "name": f"Station {code}"},
                "geometry": {"type": "Point", "coordinates": _STATIONS[code]},
            }
            for code in codes
        ],
    }
    path, _count, geometry, _checksum = feature_store.write_feature_collection(
        dataset_id=f"{prefix}_stations", features=collection, id_property="code"
    )
    ingestion_services.create_feature_artifact(
        template={"id": f"{prefix}_stations", "name": "Stations", "id_property": "code"},
        features=collection,
        store_path=path,
        crs=feature_store.WGS84,
        primary_geometry=geometry,
    )


def _body(prefix: str, source: str, table: str, method: str = "mean", **interval: str) -> dict[str, Any]:
    return {
        "dataset_id": f"{prefix}_{table}",
        "name": "Station values",
        "workflow": {
            "id": "aggregate_by_features",
            "arguments": {
                "dataset_id": f"{prefix}_{source}",
                "geometries": {"from_features": f"{prefix}_stations"},
                "method": method,
            },
        },
        **interval,
    }


def _rows(client: TestClient, dataset_id: str) -> list[dict[str, Any]]:
    response = client.get(f"/tables/{dataset_id}/rows")
    assert response.status_code == 200, response.text
    return response.json()["items"]


def _stations_input(client: TestClient, dataset_id: str, prefix: str) -> dict[str, Any]:
    provenance = client.get(f"/datasets/{dataset_id}").json()["provenance"]
    return next(found for found in provenance["inputs"] if found["dataset_id"] == f"{prefix}_stations")


def test_a_static_raster_is_saved_as_one_row_per_feature_and_a_save_again_replaces_the_table(
    client: TestClient, sources: str
) -> None:
    prefix, table = sources, f"{sources}_heights"

    response = client.post("/tables", json=_body(prefix, "elevation", "heights"))

    assert response.status_code == 200, response.text
    assert response.json()["dataset_id"] == table
    rows = _rows(client, table)
    assert {row["feature_id"]: row["value"] for row in rows} == {"S1": 1000.0, "S2": 1100.0, "S3": 1200.0}
    assert {row["feature_name"] for row in rows} == {"Station S1", "Station S2", "Station S3"}
    assert all("period_start" not in row and row["unit"] == "m" for row in rows)
    record = store.latest_record(table)
    assert record is not None and store.schema_of(record).id == "static_aggregation"
    assert record.provenance is not None and record.provenance.producer_kind == "workflow_run"
    collection = client.get(f"/stac/tables/{table}/collection.json")
    assert collection.status_code == 200
    # The licence and providers come from the raster the run read.
    assert f"{prefix}_elevation" in collection.text
    # With no period, it is drawn over the stations as one period: colours, and its values drawn.
    assert "renders" in collection.json() and "thumbnail" in collection.json()["assets"]
    assert client.get(f"/datasets/{table}/thumbnail.png").headers["content-type"] == "image/png"
    provenance = client.get(f"/datasets/{table}").json()["provenance"]
    assert provenance["producer_kind"] == "workflow_run" and provenance["producer_job_id"] is None
    assert _stations_input(client, table, prefix)["changed"] is False

    # Station S3 is removed: the table, computed for the older version, says so until saved again.
    _register_stations(prefix, "S1", "S2")
    assert _stations_input(client, table, prefix)["changed"] is True
    assert client.post("/tables", json=_body(prefix, "elevation", "heights")).status_code == 200
    assert {row["feature_id"] for row in _rows(client, table)} == {"S1", "S2"}
    assert _stations_input(client, table, prefix)["changed"] is False

    # A save with another method replaces the whole table, not only the rows with its keys. An
    # interval given as null, as its schema allows, is the interval left out. A save without a
    # name keeps the table's.
    again = _body(prefix, "elevation", "heights", method="max")
    again["workflow"]["arguments"]["temporal_extent"] = None
    again["name"] = None
    response = client.post("/tables", json=again)
    assert response.status_code == 200, response.text
    assert {(row["feature_id"], row["reducer"]) for row in _rows(client, table)} == {("S1", "max"), ("S2", "max")}
    assert response.json()["dataset_name"] == "Station values"

    # A table without periods is held in full by any save, one with an interval too.
    response = client.post("/tables", json=_body(prefix, "elevation", "heights", start="2026-01", end="2026-01"))
    assert response.status_code == 200, response.text
    assert {(row["feature_id"], row["reducer"]) for row in _rows(client, table)} == {("S1", "mean"), ("S2", "mean")}


def test_a_periodic_save_adds_later_periods_and_replaces_the_same_interval(
    client: TestClient, sources: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    prefix, table = sources, f"{sources}_rain_table"

    # A queued save is checked as an inline one before it is queued: an end that names no period
    # is refused at once, not as a failed job.
    unparseable = client.post(
        "/tables",
        json=_body(prefix, "rain", "rain_table", start="2026-01", end="soon"),
        headers={"Prefer": "respond-async"},
    )
    assert unparseable.status_code == 400, unparseable.text
    queued = client.post(
        "/tables",
        json=_body(prefix, "rain", "rain_table", start="2026-01", end="2026-02"),
        headers={"Prefer": "respond-async"},
    )
    assert queued.status_code == 202, queued.text
    assert queued.headers["Location"].startswith("/ingestions/jobs/")
    job = _finished(client, queued.headers["Location"])
    assert job["status"] == "successful", job
    assert job["request"]["dataset_id"] == table
    rows = _rows(client, table)
    assert {(row["feature_id"], row["period"], row["value"]) for row in rows} == {
        ("S1", "2026-01", 10.0),
        ("S2", "2026-01", 11.0),
        ("S3", "2026-01", 12.0),
        ("S1", "2026-02", 20.0),
        ("S2", "2026-02", 20.0),
        ("S3", "2026-02", 20.0),
    }
    record = store.latest_record(table)
    assert record is not None and store.schema_of(record).id == "aggregation" and record.period_type == "monthly"

    # A later interval adds its periods.
    assert (
        client.post("/tables", json=_body(prefix, "rain", "rain_table", start="2026-03", end="2026-03")).status_code
        == 200
    )
    assert {row["period"] for row in _rows(client, table)} == {"2026-01", "2026-02", "2026-03"}

    # The same interval again replaces its periods, rows of other keys too, and leaves the others.
    again = _body(prefix, "rain", "rain_table", method="max", start="2026-01", end="2026-02")
    assert client.post("/tables", json=again).status_code == 200
    by_period = {(row["period"], row["reducer"]) for row in _rows(client, table)}
    assert by_period == {("2026-01", "max"), ("2026-02", "max"), ("2026-03", "mean")}

    # An interval that covers a period in part loads only the steps inside it, so the save keeps
    # that period's rows: January, whose step falls before the 15th, is not removed.
    partial = _body(prefix, "rain", "rain_table", method="max", start="2026-01-15", end="2026-02-15")
    assert client.post("/tables", json=partial).status_code == 200
    assert {(row["period"], row["reducer"]) for row in _rows(client, table)} == by_period
    # So does one starting at noon on 1 January, after January's step: February, wholly inside,
    # is replaced.
    timed = _body(prefix, "rain", "rain_table", method="min", start="2026-01-01T12:00:00", end="2026-02-28")
    response = client.post("/tables", json=timed)
    assert response.status_code == 200, response.text
    by_period = {("2026-01", "max"), ("2026-02", "min"), ("2026-03", "mean")}
    assert {(row["period"], row["reducer"]) for row in _rows(client, table)} == by_period

    # An interval bound in the workflow's arguments is the save's: March alone is replaced. Given
    # with start and end as well, it is refused.
    bound = _body(prefix, "rain", "rain_table", method="max")
    bound["workflow"]["arguments"]["temporal_extent"] = ["2026-03-01", "2026-03-31"]
    response = client.post("/tables", json=bound)
    assert response.status_code == 200, response.text
    by_period = {("2026-01", "max"), ("2026-02", "min"), ("2026-03", "max")}
    assert {(row["period"], row["reducer"]) for row in _rows(client, table)} == by_period
    assert client.post("/tables", json={**bound, "start": "2026-03", "end": "2026-03"}).status_code == 400

    # A timestamp with an offset bounds the run and the save at the same UTC instant: February
    # alone is replaced, and January and March gain no rows.
    offset = _body(prefix, "rain", "rain_table", method="mean", start="2026-02-01T01:00:00+01:00", end="2026-02-28")
    response = client.post("/tables", json=offset)
    assert response.status_code == 200, response.text
    by_period = {("2026-01", "max"), ("2026-02", "mean"), ("2026-03", "max")}
    assert {(row["period"], row["reducer"]) for row in _rows(client, table)} == by_period
    # So does the interval a workflow declares by default, when the save gives none.
    workflow = client.get("/process_graphs/aggregate_by_features").json()
    for parameter in workflow["parameters"]:
        if parameter["name"] == "temporal_extent":
            parameter["default"] = ["2026-02-01", "2026-02-28"]
    february = {key: workflow[key] for key in ("parameters", "process_graph")}
    assert client.put(f"/process_graphs/{prefix}_february", json=february).status_code == 200
    defaulted = _body(prefix, "rain", "rain_table", method="min")
    defaulted["workflow"]["id"] = f"{prefix}_february"
    response = client.post("/tables", json=defaulted)
    assert response.status_code == 200, response.text
    by_period = {("2026-01", "max"), ("2026-02", "min"), ("2026-03", "max")}
    assert {(row["period"], row["reducer"]) for row in _rows(client, table)} == by_period

    # A save job that stopped after its rows committed runs nothing when run again: it returns the
    # event it owes and leaves a later save's rows in place.
    cursor: dict[str, Any] = {}
    stops = iter([RuntimeError("stopped after the commit")])
    detail = ingestion_services.get_dataset_or_404

    def stopping(dataset_id: str) -> Any:
        if (stop := next(stops, None)) is not None:
            raise stop
        return detail(dataset_id)

    monkeypatch.setattr(ingestion_services, "get_dataset_or_404", stopping)
    job = {
        **_body(prefix, "rain", "rain_table", method="min", start="2026-03", end="2026-03"),
        "load_cursor": lambda: dict(cursor) or None,
        "save_cursor": cursor.update,
    }
    with pytest.raises(RuntimeError):
        saves.execute_save(**job)
    later = _body(prefix, "rain", "rain_table", method="max", start="2026-03", end="2026-03")
    assert client.post("/tables", json=later).status_code == 200
    events = saves.execute_save(**job).events
    assert len(events) == 1 and "2026-03" in events[0].model_dump_json()
    assert {row["reducer"] for row in _rows(client, table) if row["period"] == "2026-03"} == {"max"}

    # A save job cancelled while it runs writes nothing and ends cancelled.
    before = _rows(client, table)
    with pytest.raises(JobCancelledError):
        saves.execute_save(**{**job, "load_cursor": lambda: None, "is_cancel_requested": lambda: True})
    assert _rows(client, table) == before

    # A save of a period a later computation wrote since its run started is refused, and writes
    # nothing; one of other periods is saved.
    store.write_rows(
        dataset_id=table,
        collection_id=f"{prefix}_stations",
        rows=[{"feature_id": "S1", "period_start": "2026-03-01", "value": 1.0, "reducer": "max"}],
        computed_at=datetime(2100, 1, 1, tzinfo=UTC),
        once=True,
    )
    before = _rows(client, table)
    stale = client.post("/tables", json=_body(prefix, "rain", "rain_table", start="2026-02", end="2026-03"))
    assert stale.status_code == 409, stale.text
    assert "2026-03" in stale.json()["detail"]
    assert _rows(client, table) == before
    other = client.post("/tables", json=_body(prefix, "rain", "rain_table", start="2026-02", end="2026-02"))
    assert other.status_code == 200, other.text


def test_a_table_keeps_one_writer_and_a_run_of_restricted_data_is_not_saved(
    client: TestClient, sources: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    prefix = sources
    # A table a pipeline writes refuses a save, before anything runs.
    store.write_rows(
        dataset_id=f"{prefix}_piped",
        collection_id=f"{prefix}_stations",
        rows=[{"feature_id": "S1", "period_start": "2026-01-01", "value": 1.0, "reducer": "mean"}],
        period_type="monthly",
        provenance=ArtifactProvenance(producer_job_id="job-1", pipeline_id="rain-pipeline"),
        pipeline_id="rain-pipeline",
    )
    refused = client.post("/tables", json=_body(prefix, "rain", "piped", start="2026-01", end="2026-01"))
    assert refused.status_code == 409
    assert "pipeline 'rain-pipeline'" in refused.json()["detail"]

    # A table saved once is not taken over by a pipeline.
    assert client.post("/tables", json=_body(prefix, "elevation", "saved")).status_code == 200
    from open_geo_service.exports.base import DestinationContext

    checks = table_plugin.check_destination(
        {"dataset_id": f"{prefix}_saved"},
        DestinationContext(export_id="heights-pipeline", datasets=(), feature_collections=(f"{prefix}_stations",)),
    )
    table_check = next(check for check in checks if check.id == "table_dataset")
    assert table_check.status == "fail" and "POST /tables" in table_check.message

    # An id a raster holds, and a workflow that needs an interval it was not given, are refused.
    assert client.post("/tables", json=_body(prefix, "elevation", "elevation")).status_code == 409
    no_interval = client.post(
        "/tables",
        json={**_body(prefix, "elevation", "other"), "workflow": {"id": "values_from_table", "arguments": {}}},
    )
    assert no_interval.status_code == 400

    # Values computed from a restricted dataset are not saved where others read them.
    monkeypatch.setattr(
        access, "restricted_datasets", lambda: {f"{prefix}_elevation": access.DatasetAccess(mode="restricted")}
    )
    restricted = client.post("/tables", json=_body(prefix, "elevation", "restricted"))
    assert restricted.status_code == 409
    assert "restricted datasets" in restricted.json()["detail"]
    assert store.latest_record(f"{prefix}_restricted") is None


def _finished(client: TestClient, location: str) -> dict[str, Any]:
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        job = client.get(location).json()
        if job["status"] not in ("accepted", "queued", "running"):
            return job
        time.sleep(0.05)
    raise AssertionError(f"job {location} did not finish")
