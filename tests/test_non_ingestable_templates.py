"""A template with no ingestion plugin says so, and refuses politely (CLIM-912).

Half the shipped catalogue is *produced* rather than fetched: anomalies, normals and change
rasters are written by a workflow through `save_result` and registered as static templates.
They appeared in `GET /data-sources` beside ingestable ones with nothing to tell them
apart, so an operator found out by picking one and getting

    500: Dataset 'worldpop_population_change' does not define ingestion.plugin

A 500 says the server broke and invites a retry. Nothing was broken: the template is valid and
the request was well formed, it just named a dataset with no upstream.
"""

import re
import sys
import types
from typing import Any

import pytest
from fastapi.testclient import TestClient

from open_geo_service.data_registry.recipes import producing_workflow
from open_geo_service.data_registry.services import datasets as registry
from open_geo_service.ingestions import services as ingestion_services
from open_geo_service.jobs.models import JobRecord, JobStatus
from open_geo_service.shared.time import utc_now


def _template(**overrides: Any) -> dict[str, Any]:
    return {"id": "t", "period_type": "daily", **overrides}


# -- which templates can be ingested --------------------------------------------------------


@pytest.mark.parametrize(
    ("template", "expected"),
    [
        pytest.param(_template(ingestion={"plugin": "pkg.mod"}), True, id="declares-a-plugin"),
        pytest.param(_template(), False, id="no-ingestion-block"),
        pytest.param(_template(ingestion={}), False, id="empty-ingestion-block"),
        pytest.param(_template(ingestion={"plugin": ""}), False, id="blank-plugin"),
        pytest.param(_template(ingestion={"plugin": "   "}), False, id="whitespace-plugin"),
        pytest.param(_template(ingestion="pkg.mod"), False, id="ingestion-not-a-mapping"),
    ],
)
def test_ingestability_is_the_presence_of_a_plugin(template: dict[str, Any], expected: bool) -> None:
    assert registry.is_ingestable(template) is expected


def test_a_static_template_with_a_plugin_is_still_ingestable() -> None:
    """`sync.kind` looks like the same question and is not. Keying on it would refuse
    `era5land_temperature_daily_normal_1991_2020`, which is static and ingests perfectly well —
    so the flag has to follow the plugin, which is what `create_artifact` requires."""
    assert registry.is_ingestable(_template(sync={"kind": "static"}, ingestion={"plugin": "pkg.mod"})) is True
    assert registry.is_ingestable(_template(sync={"kind": "temporal"})) is False


def test_the_shipped_catalogue_splits_both_ways() -> None:
    """Guards the guard: if every built-in became ingestable the tests above would still pass
    while the listing had nothing left to distinguish."""
    flags = {registry.is_ingestable(t) for t in registry.list_datasets()}
    assert flags == {True, False}


# -- the listing says so --------------------------------------------------------------------


def test_every_listed_template_reports_ingestability(client: TestClient) -> None:
    payload = client.get("/data-sources").json()
    assert payload, "no templates listed"
    assert all("ingestable" in t for t in payload)
    # For a raster template the flag is the registry's rule; a feature template's means its
    # provider is available, and is covered with the feature templates.
    assert all(t["ingestable"] == registry.is_ingestable(t) for t in payload if t["itemType"] == "coverage")


def test_a_single_template_reports_it_too(client: TestClient) -> None:
    """The detail route is where an operator looks before ingesting one."""
    listed = client.get("/data-sources").json()
    derived = next(t["id"] for t in listed if not t["ingestable"])
    assert client.get(f"/data-sources/{derived}").json()["ingestable"] is False


# -- and asking anyway is a 4xx, on both request shapes ---------------------------------------


def test_the_async_ingest_refuses_before_it_enqueues(client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
    """`Prefer: respond-async` returns 202 and reports everything afterwards through the job
    record. A check that lived only in `create_artifact` therefore accepted the request, ran in
    the worker, and failed the job — logging a traceback for a client mistake and putting the
    400 somewhere the caller was not looking."""
    from open_geo_service.extents import services as extent_services
    from open_geo_service.jobs import service as job_service

    monkeypatch.setattr(
        extent_services, "get_extent_or_404", lambda: {"bbox": [-13.5, 6.9, -10.1, 10.0], "country_code": "SLE"}
    )
    submitted: list[dict[str, object]] = []

    # Recorded, not run: a real job would fetch from the data source and outlive the test.
    def submit(self: object, **kw: object) -> JobRecord:
        submitted.append(kw)
        return JobRecord(job_id="accepted", process_id="ingestion", status=JobStatus.ACCEPTED, created_at=utc_now())

    monkeypatch.setattr(job_service.JobService, "submit_callable_job", submit)

    response = client.post(
        "/ingestions",
        json={"dataset_id": "worldpop_population_change"},
        headers={"Prefer": "respond-async"},
    )

    assert response.status_code == 400, response.text
    assert "cannot be ingested" in response.json()["detail"]
    assert submitted == [], "the job was enqueued before the template was checked"

    # The guard must not close the door on the ordinary case.
    accepted = client.post(
        "/ingestions",
        json={"dataset_id": "chirps3_precipitation_daily", "start": "2024-01-01"},
        headers={"Prefer": "respond-async"},
    )
    assert accepted.status_code == 202, accepted.text
    assert len(submitted) == 1


# -- and asking anyway is a 4xx --------------------------------------------------------------


def test_ingesting_a_derived_template_is_a_client_error_not_a_server_error() -> None:
    """The whole point: nothing here is a fault, so it must not be reported as one."""
    from fastapi import HTTPException

    with pytest.raises(HTTPException) as exc_info:
        ingestion_services.create_artifact(
            dataset=_template(id="worldpop_population_change", sync={"kind": "static"}),
            start=None,
            end=None,
            bbox=None,
            country_code=None,
            overwrite=False,
            publish=False,
        )

    assert exc_info.value.status_code == 400
    detail = str(exc_info.value.detail)
    assert "worldpop_population_change" in detail
    assert "ingestion.plugin" in detail
    assert "save_result" in detail, "the message should say what does produce it"


# -- and it names what produces it ------------------------------------------------------------


def test_every_built_in_derived_template_names_a_built_in_workflow() -> None:
    """The shipped catalogue records where each produced dataset comes from.

    Read through the built-in loader, not `list_datasets()`: that merges installed plugins and
    the instance's own `plugins_dir`, so a checkout with plugins configured would test someone
    else's templates — which may legitimately name a workflow this repo does not ship.
    """
    from open_geo_service.openeo.workflows import _load_builtin_workflows

    workflow_ids = {workflow["id"] for workflow in _load_builtin_workflows()}
    derived = [t for t in registry._load_builtin_datasets() if not registry.is_ingestable(t)]

    assert derived, "the built-in catalogue has derived templates"
    unlinked = {t["id"]: t.get("produced_by") for t in derived if producing_workflow(t) not in workflow_ids}
    assert unlinked == {}


_ANOMALY = {"observed_dataset_id": "rain", "normal_dataset_id": "rain_normal", "variable": "tp"}


@pytest.mark.parametrize(
    ("value", "problem"),
    [
        *((value, "invalid produced_by") for value in ("", "  ", " climate_normal", 3, ["climate_normal"])),
        ({"workflow": "climate_anomaly", "inputs": {}}, "unknown keys"),
        ({"arguments": _ANOMALY}, "produced_by.workflow"),
        ({"workflow": "climate_anomaly", "arguments": ["tp"]}, "mapping of parameter names"),
        ({"workflow": "climate_anomaly", "arguments": {"output_dataset_id": "x"}}, "always the template's own id"),
        ({"workflow": "climate_anomaly", "arguments": _ANOMALY, "refresh_on": "rain"}, "name one of its"),
        ({"workflow": "climate_anomaly", "arguments": {"o": 3}, "refresh_on": "o"}, "hold a dataset id"),
        ({"workflow": "climate_anomaly", "arguments": {"o": " rain"}, "refresh_on": "o"}, "hold a dataset id"),
        ({"workflow": "climate_anomaly", "arguments": {"o": "t"}, "refresh_on": "o"}, "refresh itself"),
    ],
)
def test_a_malformed_produced_by_is_refused(value: object, problem: str) -> None:
    with pytest.raises(ValueError, match=re.escape(problem)):
        registry._validate_dataset_template(
            _template(sync={"kind": "static"}, produced_by=value, license="CC-BY-4.0"),
            source="derived.yaml",
        )


def test_produced_by_beside_an_ingestion_plugin_is_refused() -> None:
    """A dataset is either fetched or produced, never both."""
    template = _template(
        sync={"kind": "static"},
        produced_by="climate_normal",
        ingestion={"plugin": "some.Plugin"},
        license="CC-BY-4.0",
    )

    with pytest.raises(ValueError, match="either ingested or produced"):
        registry._validate_dataset_template(template, source="both.yaml")


def test_produced_by_is_listed_by_the_template_api(client: TestClient) -> None:
    templates = {t["id"]: t for t in client.get("/data-sources").json()}

    assert templates["worldpop_population_change"]["produced_by"] == "temporal_change"
    assert "produced_by" not in templates["worldpop_population_global2_100m"]


# -- every template says what it holds --------------------------------------------------------


def test_every_built_in_template_has_a_description() -> None:
    """The description reaches the STAC collection, where it is all a consumer has to go on."""
    missing = [t["id"] for t in registry._load_builtin_datasets() if not str(t.get("description") or "").strip()]

    assert missing == []


def test_a_template_that_fetches_data_must_name_its_source_page() -> None:
    """Its STAC collection is a Portolan mirror, which must link the original source (`via`)."""
    template = _template(sync={"kind": "temporal"}, ingestion={"plugin": "some.Plugin"}, license="CC-BY-4.0")

    with pytest.raises(ValueError, match="must define 'source_url'"):
        registry._validate_dataset_template(template, source="fetched.yaml")

    registry._validate_dataset_template({**template, "source_url": "https://example.org"}, source="fetched.yaml")


def test_a_derived_template_needs_no_source_page() -> None:
    """A normal or anomaly fetches nothing; its collection links its inputs' sources instead."""
    template = _template(sync={"kind": "static"}, produced_by="climate_normal", license="CC-BY-4.0")

    registry._validate_dataset_template(template, source="derived.yaml")  # does not raise


# -- a declared plugin that cannot be loaded (CLIM-2043) --------------------------------------

_BROKEN_RASTER = """\
- id: typo_rainfall
  name: Rainfall with a typo in its plugin
  description: A raster template whose plugin path does not import.
  variable: precip
  units: mm
  period_type: monthly
  license: CC-BY-4.0
  source_url: https://example.org
  sync: {kind: temporal}
  ingestion: {plugin: open_geo_service.plugins.rasters.chirps3.CHIRPS3MonthlyPlugn}
- id: monthly_elevation
  name: A static plugin copied into a monthly template
  description: A raster template with a time axis whose plugin implements only fetch().
  variable: elevation
  units: m
  period_type: monthly
  license: CC-BY-4.0
  source_url: https://example.org
  sync: {kind: temporal}
  ingestion: {plugin: open_geo_service.plugins.rasters.copdem.CopDEMPlugin}
- id: lazy_rainfall
  name: A plugin exported lazily by a module that fails to load it
  description: A raster template whose module raises ImportError from its __getattr__.
  variable: precip
  units: mm
  period_type: monthly
  license: CC-BY-4.0
  source_url: https://example.org
  sync: {kind: temporal}
  ingestion: {plugin: lazy_plugins.LazyPlugin}
"""

_BROKEN_TABLE = """\
- id: wrong_class_table
  name: A table whose plugin is not a table plugin
  description: A table template naming a raster plugin.
  source_url: https://example.org
  license: CC-BY-4.0
  period_type: monthly
  collection: districts
  ingestion: {plugin: open_geo_service.plugins.rasters.chirps3.CHIRPS3MonthlyPlugin}
"""


def test_a_plugin_that_cannot_be_loaded_is_reported_and_refused(
    client: TestClient, monkeypatch: pytest.MonkeyPatch, tmp_path: Any, caplog: pytest.LogCaptureFixture
) -> None:
    """Listed as not ingestable with the reason, refused before a job starts, and the page
    says why instead of offering a form that fails. Each plugin is checked, and logged, once."""
    from open_geo_service import config as api_config
    from open_geo_service.extents import services as extent_services
    from open_geo_service.shared import plugin_loader

    plugin_loader._plugin_error.cache_clear()  # pyright: ignore[reportPrivateUsage]

    def missing_dependency(name: str) -> Any:
        raise ImportError(f"an optional dependency of {name} is not installed")

    lazy = types.ModuleType("lazy_plugins")
    lazy.__getattr__ = missing_dependency  # type: ignore[method-assign]
    monkeypatch.setitem(sys.modules, "lazy_plugins", lazy)

    (tmp_path / "rasters").mkdir()
    (tmp_path / "rasters" / "typo.yaml").write_text(_BROKEN_RASTER, encoding="utf-8")
    (tmp_path / "tables").mkdir()
    (tmp_path / "tables" / "wrong.yaml").write_text(_BROKEN_TABLE, encoding="utf-8")
    config = api_config.get_config()
    monkeypatch.setattr(api_config, "get_config", lambda: {**config, "plugins_dir": str(tmp_path)})
    monkeypatch.setattr(
        extent_services, "get_extent_or_404", lambda: {"bbox": [-13.5, 6.9, -10.1, 10.0], "country_code": "SLE"}
    )

    listed = {t["id"]: t for t in client.get("/data-sources").json()}
    broken = [
        ("typo_rainfall", "cannot be imported"),
        ("monthly_elevation", "does not implement periods() and fetch_period()"),
        ("wrong_class_table", "is not a BaseTablePlugin"),
        ("lazy_rainfall", "raised an error looking it up"),
    ]
    for dataset_id, reason in broken:
        assert listed[dataset_id]["ingestable"] is False
        assert reason in listed[dataset_id]["ingestion_error"]
        for headers in ({}, {"Prefer": "respond-async"}):
            response = client.post("/ingestions", json={"dataset_id": dataset_id}, headers=headers)
            assert response.status_code == 400, response.text
            assert reason in response.json()["detail"]
        form = client.post("/manage/ingest", data={"dataset_id": dataset_id, "start": "2025-01"})
        assert form.status_code == 400, form.text
        assert reason in form.json()["error"]
        page = client.get(f"/data-sources/{dataset_id}", params={"f": "html"}).text
        assert reason in page
        assert 'name="start"' not in page
    # The listing can be public: it names the kind of failure, not the exception.
    assert "AttributeError" not in listed["typo_rainfall"]["ingestion_error"]
    assert listed["chirps3_precipitation_daily"]["ingestable"] is True
    assert "ingestion_error" not in listed["chirps3_precipitation_daily"]
    logged = [r.getMessage() for r in caplog.records if "cannot be ingested" in r.getMessage()]
    for plugin in ("CHIRPS3MonthlyPlugn", "copdem.CopDEMPlugin", "chirps3.CHIRPS3MonthlyPlugin", "LazyPlugin"):
        assert sum(f"{plugin}'" in message for message in logged) == 1, logged
