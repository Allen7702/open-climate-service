"""The Automation section: the graph of schedules, derived dataset recipes and pipelines, and its diagrams."""

from __future__ import annotations

from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

import pytest
from fastapi.testclient import TestClient

from open_geo_service.automation.graph import AutomationGraph
from open_geo_service.data_registry.recipes import Recipe
from open_geo_service.data_registry.services import datasets as registry_datasets
from open_geo_service.derivations import service as derivations
from open_geo_service.features import services as feature_services
from open_geo_service.ingestions import services as ingestion_services
from open_geo_service.main import service
from open_geo_service.openeo import job_store
from open_geo_service.pipelines import store as pipeline_store
from open_geo_service.pipelines.schemas import PipelineRecord, PipelineRun, PipelineSpec
from open_geo_service.scheduler import service as scheduler_service
from open_geo_service.scheduler.dispatcher import CheckOutcome
from open_geo_service.scheduler.schemas import ScheduleListResponse, ScheduleStatus

CHECKED = datetime(2026, 10, 21, 6, 0, tzinfo=UTC)
NEXT = datetime(2026, 10, 22, 6, 0, tzinfo=UTC)


def _dataset(dataset_id: str, name: str, source: str, start: str, end: str) -> Any:
    return SimpleNamespace(
        dataset_id=dataset_id,
        dataset_name=name,
        source=source,
        source_dataset_id=dataset_id,
        extent=SimpleNamespace(temporal=SimpleNamespace(start=start, end=end)),
    )


DATASETS = [
    _dataset("era5_daily", "ERA5-Land 2m temperature, daily", "ERA5-Land Reanalysis", "2026-01-01", "2026-10-15"),
    _dataset("chirps_monthly", "CHIRPS3 precipitation, monthly", "CHIRPS v3 (monthly)", "1990-01", "2026-09"),
    _dataset("chirps_normal", "CHIRPS3 precipitation normal", "Derived", "", ""),
    _dataset("chirps_anomaly", "CHIRPS3 precipitation anomaly", "Derived", "1990-01-01", "2026-09-01"),
]

SCHEDULES = [
    ScheduleStatus(
        schedule_id="dataset-sync:era5_daily",
        dataset_id="era5_daily",
        cron="0 6 * * *",
        timezone="UTC",
        publish=True,
        max_attempts=3,
        registered=True,
        next_check=NEXT,
        last_check=CHECKED,
        last_outcome=CheckOutcome.SUBMITTED,
    ),
    ScheduleStatus(
        schedule_id="dataset-sync:chirps_monthly",
        dataset_id="chirps_monthly",
        cron="0 6 * * *",
        timezone="UTC",
        publish=True,
        max_attempts=3,
        registered=True,
        next_check=NEXT,
    ),
]

RECIPES = [
    Recipe(
        output="chirps_anomaly",
        workflow="climate_anomaly",
        arguments={"observed_dataset_id": "chirps_monthly", "normal_dataset_id": "chirps_normal", "variable": "precip"},
        refresh_on="observed_dataset_id",
    ),
]

PIPELINE = PipelineRecord(
    spec=PipelineSpec.model_validate(
        {
            "id": "daily-temperature-to-dhis2",
            "name": "Daily temperature to DHIS2",
            "workflow": {
                "id": "aggregate_by_features",
                "arguments": {"dataset_id": "era5_daily", "geometries": {"from_features": "districts"}},
            },
            "destination": {"plugin": "dhis2", "settings": {"connection": "national-hmis"}},
            "delivery": {"mode": "dry_run", "policy": "on_update"},
        }
    ),
    created_at="2026-10-20T10:00:00Z",
    runs=[
        PipelineRun(
            run_id="r1",
            job_id="j1",
            mode="dry_run",
            start="2026-10-15",
            end="2026-10-15",
            submitted_at="2026-10-21T06:03:00Z",
            idempotency_key="k1",
            delivery="submitted",
            delivery_result="validated",
        )
    ],
)


# Fetched from a data source; the normal and the anomaly are workflow outputs, whose generated
# templates have no ingestion block.
INGESTED = {"era5_daily", "era5_precip_monthly", "chirps_monthly"}


def _template(dataset_id: str) -> dict[str, Any]:
    template: dict[str, Any] = {"id": dataset_id, "source": "copied from the input for a derived one"}
    if dataset_id in INGESTED:
        template["ingestion"] = {"plugin": "example.Plugin"}
    return template


@pytest.fixture
def instance(monkeypatch: pytest.MonkeyPatch) -> None:
    """A Nepal-like instance: two schedules, a recipe that derives an anomaly, a pipeline."""
    monkeypatch.setattr(ingestion_services, "list_datasets", lambda: SimpleNamespace(items=DATASETS))
    templates = [_template(d.dataset_id) for d in DATASETS] + [_template("era5_precip_monthly")]
    monkeypatch.setattr(registry_datasets, "list_datasets", lambda: templates)
    monkeypatch.setattr(
        feature_services,
        "list_feature_collections",
        lambda: SimpleNamespace(items=[SimpleNamespace(id="districts", name="Districts (Overture Maps)")]),
    )
    status = ScheduleListResponse(enabled=True, running=True, timezone="UTC", schedules=SCHEDULES)
    monkeypatch.setattr(scheduler_service, "get_scheduler_service", lambda: SimpleNamespace(status=lambda: status))
    monkeypatch.setattr(derivations, "list_recipes", lambda templates=None: RECIPES)
    finished = SimpleNamespace(
        trigger_id="derive:chirps_anomaly",
        status="finished",
        created=CHECKED,
        updated=datetime(2026, 10, 21, 6, 2, tzinfo=UTC),
    )
    monkeypatch.setattr(job_store, "store_list_jobs", lambda: [finished])
    monkeypatch.setattr(pipeline_store, "list_records", lambda: [PIPELINE])


@pytest.fixture
def client(instance: None) -> TestClient:
    return TestClient(service)


def _graph(client: TestClient) -> AutomationGraph:
    response = client.get("/automation/graph")
    assert response.status_code == 200
    return AutomationGraph.model_validate(response.json())


def _edges(graph: AutomationGraph) -> set[tuple[str, str, str]]:
    return {(e.source, e.target, e.kind) for e in graph.edges}


def test_the_graph_connects_schedules_recipes_and_pipelines(client: TestClient) -> None:
    graph = _graph(client)

    assert _edges(graph) == {
        ("source:era5_daily", "dataset:era5_daily", "updates"),
        ("source:chirps_monthly", "dataset:chirps_monthly", "updates"),
        ("dataset:chirps_monthly", "workflow:recipe:chirps_anomaly", "updates"),
        ("dataset:chirps_normal", "workflow:recipe:chirps_anomaly", "input"),
        ("workflow:recipe:chirps_anomaly", "dataset:chirps_anomaly", "updates"),
        ("dataset:era5_daily", "workflow:pipeline:daily-temperature-to-dhis2", "updates"),
        ("features:districts", "workflow:pipeline:daily-temperature-to-dhis2", "input"),
        ("workflow:pipeline:daily-temperature-to-dhis2", "destination:pipeline:daily-temperature-to-dhis2", "delivers"),
    }


def test_arrows_say_when_they_fire(client: TestClient) -> None:
    labels = {(e.source, e.target): e.label for e in _graph(client).edges}

    assert labels[("source:era5_daily", "dataset:era5_daily")] == "daily 06:00 UTC"
    assert labels[("dataset:chirps_monthly", "workflow:recipe:chirps_anomaly")] == "on update"
    assert labels[("dataset:era5_daily", "workflow:pipeline:daily-temperature-to-dhis2")] == "on update"
    # Inputs and deliveries carry no label: they read or send, they do not start anything.
    assert labels[("dataset:chirps_normal", "workflow:recipe:chirps_anomaly")] is None
    assert (
        labels[("workflow:pipeline:daily-temperature-to-dhis2", "destination:pipeline:daily-temperature-to-dhis2")]
        is None
    )

    fires = {(e.source, e.target): e.fires for e in _graph(client).edges}
    assert fires[("source:era5_daily", "dataset:era5_daily")] == "schedule"
    assert fires[("dataset:chirps_monthly", "workflow:recipe:chirps_anomaly")] == "update"
    assert fires[("dataset:chirps_normal", "workflow:recipe:chirps_anomaly")] is None


def test_each_step_carries_its_latest_run(client: TestClient) -> None:
    nodes = {node.id: node for node in _graph(client).nodes}

    assert nodes["dataset:era5_daily"].status.state == "ok"  # type: ignore[union-attr]
    assert nodes["dataset:era5_daily"].status.label == "Checked 21 Oct 06:00 UTC"  # type: ignore[union-attr]
    assert "2026-01-01 to 2026-10-15" in nodes["dataset:era5_daily"].meta
    assert nodes["dataset:chirps_monthly"].status.state == "waiting"  # type: ignore[union-attr]
    assert nodes["workflow:recipe:chirps_anomaly"].status.state == "ok"  # type: ignore[union-attr]
    assert nodes["workflow:pipeline:daily-temperature-to-dhis2"].status.state == "dry_run"  # type: ignore[union-attr]
    # An input-only dataset has no schedule, so no status.
    assert nodes["dataset:chirps_normal"].status is None


def test_automation_opens_on_pipelines(client: TestClient) -> None:
    response = client.get("/automation", follow_redirects=False)
    assert response.status_code == 307 and response.headers["location"] == "/app/pipelines"
    assert client.get("/automation/triggers").status_code == 404


def test_an_unscheduled_ingested_dataset_still_shows_its_data_source(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    status = ScheduleListResponse(enabled=True, running=True, timezone="UTC", schedules=[])
    monkeypatch.setattr(scheduler_service, "get_scheduler_service", lambda: SimpleNamespace(status=lambda: status))

    graph = _graph(client)

    # Its source comes by origin, without a clock.
    assert ("source:era5_daily", "dataset:era5_daily", "origin") in _edges(graph)
    assert all(edge.fires != "schedule" for edge in graph.edges)


def test_two_templates_with_one_provider_name_keep_their_own_data_source_box(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """ERA5-Land templates share the name "ERA5-Land Reanalysis"; each box links to its own template."""
    precipitation = _dataset(
        "era5_precip_monthly", "ERA5-Land precipitation, monthly", "ERA5-Land Reanalysis", "2025-01", "2026-09"
    )
    monkeypatch.setattr(ingestion_services, "list_datasets", lambda: SimpleNamespace(items=[*DATASETS, precipitation]))
    workflow = PIPELINE.spec.workflow.model_copy(
        update={"arguments": {"dataset_id": "era5_precip_monthly", "geometries": {"from_features": "districts"}}}
    )
    reads_precipitation = PIPELINE.model_copy(update={"spec": PIPELINE.spec.model_copy(update={"workflow": workflow})})
    monkeypatch.setattr(pipeline_store, "list_records", lambda: [reads_precipitation])

    nodes = {node.id: node for node in _graph(client).nodes}

    # The scheduled temperature template is read first; the precipitation box must not borrow its link.
    assert nodes["source:era5_precip_monthly"].label == "ERA5-Land Reanalysis"
    assert nodes["source:era5_precip_monthly"].href == "/app/data-sources/era5_precip_monthly"


def test_a_pipeline_that_reads_nothing_still_draws_its_workflow_and_destination(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    workflow = PIPELINE.spec.workflow.model_copy(update={"arguments": {}})
    reads_nothing = PIPELINE.model_copy(update={"spec": PIPELINE.spec.model_copy(update={"workflow": workflow})})
    monkeypatch.setattr(pipeline_store, "list_records", lambda: [reads_nothing])

    graph = _graph(client)
    assert (
        "workflow:pipeline:daily-temperature-to-dhis2",
        "destination:pipeline:daily-temperature-to-dhis2",
        "delivers",
    ) in _edges(graph)
    assert not [e for e in graph.edges if e.target == "workflow:pipeline:daily-temperature-to-dhis2"]

    # A pipeline whose workflow is gone reads what the API says it reads: the collection it references,
    # never a dataset guessed from an argument that happens to name one.
    gone = PIPELINE.spec.workflow.model_copy(update={"id": "retired_workflow"})
    orphaned = PIPELINE.model_copy(update={"spec": PIPELINE.spec.model_copy(update={"workflow": gone})})
    monkeypatch.setattr(pipeline_store, "list_records", lambda: [orphaned])
    monkeypatch.setattr(pipeline_store, "get_record", lambda pipeline_id: orphaned)
    into_pipeline = {
        e.source for e in _graph(client).edges if e.target == "workflow:pipeline:daily-temperature-to-dhis2"
    }
    assert into_pipeline == {"features:districts"}
    inputs = client.get("/pipelines/daily-temperature-to-dhis2", headers={"Accept": "application/json"}).json()[
        "inputs"
    ]
    assert {
        f"{'dataset' if item['kind'] == 'dataset' else 'features'}:{item['id']}" for item in inputs
    } == into_pipeline


def test_an_unscheduled_dataset_upstream_of_a_recipe_keeps_its_data_source(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A pipeline reads a derived dataset whose input nobody schedules: the chain still starts at its source."""
    only_era5 = ScheduleListResponse(enabled=True, running=True, timezone="UTC", schedules=SCHEDULES[:1])
    monkeypatch.setattr(scheduler_service, "get_scheduler_service", lambda: SimpleNamespace(status=lambda: only_era5))
    workflow = PIPELINE.spec.workflow.model_copy(
        update={"arguments": {"dataset_id": "chirps_anomaly", "geometries": {"from_features": "districts"}}}
    )
    reads_anomaly = PIPELINE.model_copy(update={"spec": PIPELINE.spec.model_copy(update={"workflow": workflow})})
    monkeypatch.setattr(pipeline_store, "list_records", lambda: [reads_anomaly])

    graph = _graph(client)
    edges = _edges(graph)

    # chirps_monthly is read only by the recipe, and has no schedule: its source comes by origin.
    assert ("source:chirps_monthly", "dataset:chirps_monthly", "origin") in edges
    # The upstream workflow that publishes the pipeline's input is part of its chain.
    assert ("workflow:recipe:chirps_anomaly", "dataset:chirps_anomaly", "updates") in edges
    assert ("dataset:chirps_anomaly", "workflow:pipeline:daily-temperature-to-dhis2", "updates") in edges
    # Workflow outputs have no data source of their own, though their templates copy a source name.
    ids = {node.id for node in graph.nodes}
    assert "source:chirps_anomaly" not in ids and "source:chirps_normal" not in ids


def test_a_pipeline_that_writes_a_table_ends_in_that_table_which_further_steps_read(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    table = SimpleNamespace(
        **vars(_dataset("district_temperature", "District temperature", "Derived", "2026-01-01", "2026-10-15")),
        item_type="table",
    )
    monkeypatch.setattr(ingestion_services, "list_datasets", lambda: SimpleNamespace(items=[*DATASETS, table]))

    def pipeline(pipeline_id: str, reads: str, destination: dict[str, Any]) -> PipelineRecord:
        spec = PIPELINE.spec.model_copy(
            update={
                "id": pipeline_id,
                "workflow": PIPELINE.spec.workflow.model_copy(
                    update={"arguments": {"dataset_id": reads, "geometries": {"from_features": "districts"}}}
                ),
                "destination": PIPELINE.spec.destination.model_copy(update=destination),
            }
        )
        return PIPELINE.model_copy(update={"spec": spec})

    pipelines = [
        pipeline("to-table", "era5_daily", {"plugin": "table", "settings": {"dataset_id": "district_temperature"}}),
        pipeline("table-to-dhis2", "district_temperature", {}),
        # Read before the pipeline that writes it is met, and not delivered yet: its table is still
        # named from that pipeline's settings, with no page to link to.
        pipeline("station-rain-to-dhis2", "station_rain", {}),
        pipeline(
            "rain-to-table",
            "chirps_monthly",
            {"plugin": "table", "settings": {"dataset_id": "station_rain", "name": "Station rain"}},
        ),
    ]
    monkeypatch.setattr(pipeline_store, "list_records", lambda: pipelines)

    graph = _graph(client)
    nodes = {node.id: node for node in graph.nodes}
    edges = _edges(graph)

    # One box for the table, between the pipeline that writes it and the one that reads it.
    assert ("workflow:pipeline:to-table", "dataset:district_temperature", "delivers") in edges
    assert ("dataset:district_temperature", "workflow:pipeline:table-to-dhis2", "updates") in edges
    assert nodes["dataset:district_temperature"].label == "District temperature"
    assert nodes["dataset:district_temperature"].href == "/app/datasets/district_temperature"
    assert "destination:pipeline:to-table" not in nodes
    # Another destination is drawn as before.
    assert ("workflow:pipeline:table-to-dhis2", "destination:pipeline:table-to-dhis2", "delivers") in edges
    assert (nodes["dataset:station_rain"].label, nodes["dataset:station_rain"].href) == ("Station rain", None)

    # Each dataset box says what it holds, as the datasets page does.
    held = ("dataset:district_temperature", "features:districts", "dataset:station_rain")
    assert [nodes[node].item_type for node in held] == ["table", "feature", None]
