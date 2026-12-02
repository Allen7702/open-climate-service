"""A dataset restricted to named readers, read through every route that serves it (CLIM-1482).

One public feature collection and one raster, the raster restricted to Alice (`token:notebook`).
Bob (`token:other`) is signed in but no reader; the operator (`token:caps`) reads everything.
Anyone else sees its id and title, in the catalog and the listings, and is refused everything
else: 401 before signing in, 403 after.
"""

import json
from pathlib import Path
from typing import Any

import icechunk
import pytest
import rioxarray  # noqa: F401  # pyright: ignore[reportUnusedImport]  (registers .rio)
from fastapi.testclient import TestClient

from open_geo_service import config as api_config
from open_geo_service.ingestions import access
from open_geo_service.ingestions import services as ingestion_services
from open_geo_service.ingestions.schemas import ArtifactRecord
from open_geo_service.jobs import store as jobs_store
from open_geo_service.jobs.models import JobRecord, JobStatus
from open_geo_service.openeo import execution
from open_geo_service.openeo.jobs import get_openeo_job_service, store_update_job
from open_geo_service.openeo.schemas import OpenEOJobStatus
from open_geo_service.shared import layout
from tests.test_authentication import (
    CLIENT_SECRET,
    OPERATOR_SECRET,
    OTHER_SECRET,
    _bearer,  # pyright: ignore[reportPrivateUsage]
    _configure,  # pyright: ignore[reportPrivateUsage]
    _finished,  # pyright: ignore[reportPrivateUsage]
    _turn_on,  # pyright: ignore[reportPrivateUsage]
)
from tests.test_openeo_vector_collections import (
    _rain_cube,  # pyright: ignore[reportPrivateUsage]
    _raster_record,  # pyright: ignore[reportPrivateUsage]
    isolated_store,  # noqa: F401  # pyright: ignore[reportUnusedImport]
    regions,  # noqa: F401  # pyright: ignore[reportUnusedImport]
)

ALICE, BOB, OPERATOR = _bearer(CLIENT_SECRET), _bearer(OTHER_SECRET), _bearer(OPERATOR_SECRET)
JSON = {"Accept": "application/json"}


@pytest.fixture
def rain(monkeypatch: pytest.MonkeyPatch, regions: ArtifactRecord) -> ArtifactRecord:  # noqa: F811
    """A published raster in a real Icechunk store beside the published regions; compute opens a synthetic cube."""
    _turn_on(monkeypatch)
    store = layout.raster_store("rain")
    store.parent.mkdir(parents=True)
    repo = icechunk.Repository.create(icechunk.local_filesystem_storage(str(store)))
    session = repo.writable_session("main")
    _rain_cube(None).to_zarr(session.store, mode="w", zarr_format=3)
    session.commit("seed")
    repo.create_branch("ingest", repo.lookup_branch("main"))
    record = _raster_record().model_copy(update={"path": str(store), "asset_paths": [str(store)]})
    ingestion_services._save_records([*ingestion_services._load_records(), record])  # pyright: ignore[reportPrivateUsage]
    monkeypatch.setattr(execution, "_open_artifact", _rain_cube)
    return record


def _restrict(client: TestClient, dataset_id: str, readers: list[str]) -> None:
    body = {"mode": "restricted", "readers": readers}
    response = client.put(f"/datasets/{dataset_id}/access", json=body, headers=OPERATOR)
    assert response.status_code == 200, response.text


def _zonal_mean(dataset_id: str) -> dict[str, Any]:
    box = {"type": "Polygon", "coordinates": [[[0, 0], [4, 0], [4, 4], [0, 4], [0, 0]]]}
    return {
        "load": {"process_id": "load_collection", "arguments": {"id": dataset_id}},
        "mean": {
            "process_id": "aggregate_spatial_weighted",
            "arguments": {
                "data": {"from_node": "load"},
                "geometries": {
                    "type": "FeatureCollection",
                    "features": [{"type": "Feature", "properties": {}, "geometry": box}],
                },
                "reducer": "mean",
            },
        },
        "save": {
            "process_id": "save_result",
            "arguments": {"data": {"from_node": "mean"}, "format": "CSV"},
            "result": True,
        },
    }


@pytest.mark.parametrize("require_for_read", [False, True])
def test_a_restricted_dataset_is_named_to_everyone_and_read_by_its_readers(
    rain: ArtifactRecord,
    client: TestClient,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    require_for_read: bool,
) -> None:
    if require_for_read:
        _turn_on(monkeypatch, require_for_read=True)
    _restrict(client, "rain", ["token:notebook"])
    assert client.put("/datasets/rain/access", json={"mode": "unrestricted"}, headers=ALICE).status_code == 403
    assert client.get("/datasets/rain/access", headers=OPERATOR).json() == {
        "mode": "restricted",
        "readers": ["token:notebook"],
    }

    reads = [
        "/datasets/rain",
        "/zarr/rain/zarr.json",
        "/icechunk/rain/repo",
        "/stac/rasters/rain/collection.json",
        "/collections/rain",
    ]
    for caller in (ALICE, OPERATOR):
        assert "rain" in {
            item["dataset_id"] for item in client.get("/datasets", headers={**caller, **JSON}).json()["items"]
        }
        assert "rain" in {item["id"] for item in client.get("/collections", headers=caller).json()["collections"]}
        for path in reads:
            assert client.get(path, headers={**caller, **JSON}).status_code == 200, path
        computed = client.post("/result", json={"process": {"process_graph": _zonal_mean("rain")}}, headers=caller)
        assert computed.status_code == 200, computed.text
    # A response for one reader stays out of shared caches.
    assert "private" in client.get("/zarr/rain/zarr.json", headers=ALICE).headers["cache-control"]

    signed_out: dict[str, str] = {}
    for caller, status in ((BOB, 403), (signed_out, 401)):
        if caller is signed_out and require_for_read:
            continue  # every read needs a credential; covered by test_authentication
        listing = client.get("/datasets", headers={**caller, **JSON}).json()
        assert "rain" not in {item["dataset_id"] for item in listing["items"]}
        assert listing["restricted"] == [{"id": "rain", "title": rain.dataset_name}]
        for path in reads:
            assert client.get(path, headers={**caller, **JSON}).status_code == status, path
    refused = client.post("/result", json={"process": {"process_graph": _zonal_mean("rain")}}, headers=BOB)
    assert refused.status_code == 403, refused.text
    # The public collection is untouched.
    assert client.get("/features/regions", headers=BOB).status_code == 200

    # An ingestion or sync job names its dataset, and is shown to who may read it.
    monkeypatch.setattr(jobs_store, "JOBS_DIR", tmp_path / "jobs")
    monkeypatch.setattr(jobs_store, "JOBS_INDEX_PATH", tmp_path / "jobs" / "jobs.json")
    job = JobRecord(
        job_id="sync-rain",
        process_id="sync",
        status=JobStatus.SUCCESSFUL,
        created_at=rain.created_at,
        request={"dataset_id": "rain"},
    )
    jobs_store.create_job_record(job)
    assert client.get("/ingestions/jobs/sync-rain", headers=ALICE).status_code == 200
    assert client.get("/ingestions/jobs/sync-rain", headers=BOB).status_code == 403

    # A policy can be set before anything is ingested under the id, so no first version is public.
    _restrict(client, "rain_later", ["token:notebook"])
    assert client.get("/datasets/rain_later", headers={**BOB, **JSON}).status_code == 403

    # The written catalog lists it, and marks what reaches it as needing sign-in.
    catalog = layout.catalog_root()
    rasters = json.loads((catalog / "rasters" / "catalog.json").read_text())
    child = next(link for link in rasters["links"] if link["href"] == "./rain/collection.json")
    assert child["auth:refs"]
    assert "(restricted: sign in" in (catalog / "rasters" / "README.md").read_text()
    collection = json.loads((catalog / "rasters" / "rain" / "collection.json").read_text())
    assert all(asset["auth:refs"] for asset in collection["assets"].values())
    if not require_for_read:
        vectors = json.loads((catalog / "vectors" / "catalog.json").read_text())
        assert not any("auth:refs" in link for link in vectors["links"])

    # A new version keeps the restriction: it belongs to the dataset id.
    newer = rain.model_copy(update={"artifact_id": "r2", "created_at": rain.created_at.replace(year=2026)})
    ingestion_services._save_records([*ingestion_services._load_records(), newer])  # pyright: ignore[reportPrivateUsage]
    assert client.get("/datasets/rain", headers={**BOB, **JSON}).status_code == 403
    assert len(client.get("/datasets/rain", headers={**ALICE, **JSON}).json()["versions"]) == 2


def test_a_restricted_feature_collection_is_read_by_operators_only_with_no_readers(
    rain: ArtifactRecord, client: TestClient
) -> None:
    _restrict(client, "regions", [])
    for path in ("/features/regions", "/features/regions/data.parquet", "/stac/vectors/regions/collection.json"):
        assert client.get(path).status_code == 401, path
        assert client.get(path, headers=ALICE).status_code == 403, path
        assert client.get(path, headers=OPERATOR).status_code == 200, path
    listing = client.get("/features", headers=ALICE).json()
    assert "regions" not in {item["id"] for item in listing["items"]}
    assert [named["id"] for named in listing["restricted"]] == ["regions"]
    # Lifting the restriction lists it again.
    client.put("/datasets/regions/access", json={"mode": "unrestricted"}, headers=OPERATOR)
    assert client.get("/features/regions", headers=BOB).status_code == 200
    assert client.get("/stac/vectors/catalog.json", headers=BOB).status_code == 200
    assert "regions" in (layout.catalog_root() / "vectors" / "catalog.json").read_text()


def test_a_result_is_held_to_its_inputs_current_policies(rain: ArtifactRecord, client: TestClient) -> None:
    service = get_openeo_job_service()

    # Alice's result, made while the input was public, is hers while she reads the input and gone
    # once she no longer does.
    job_id = client.post("/jobs", json={"process": {"process_graph": _zonal_mean("rain")}}, headers=ALICE).json()["id"]
    assert _finished(client, job_id, ALICE) == "finished"
    _restrict(client, "rain", ["token:notebook"])
    assert client.get(f"/jobs/{job_id}/results", headers=ALICE).status_code == 200
    _restrict(client, "rain", [])
    assert client.get(f"/jobs/{job_id}/results", headers=ALICE).status_code == 403
    assert client.get(f"/jobs/{job_id}/results", headers=OPERATOR).status_code == 200
    # A result that recorded no inputs, from before they were noted, is held to every restriction.
    store_update_job(job_id, lambda r: r.model_copy(update={"inputs": None}))
    _restrict(client, "rain", ["token:notebook"])
    assert client.get(f"/jobs/{job_id}/results", headers=ALICE).status_code == 200
    _restrict(client, "regions", [])
    assert client.get(f"/jobs/{job_id}/results", headers=ALICE).status_code == 403
    client.put("/datasets/regions/access", json={"mode": "unrestricted"}, headers=OPERATOR)

    # A job queued before her grant was removed reads as she now may when recovery runs it.
    _restrict(client, "rain", ["token:notebook"])
    queued = client.post("/jobs", json={"process": {"process_graph": _zonal_mean("rain")}}, headers=ALICE).json()["id"]
    store_update_job(queued, lambda r: r.model_copy(update={"status": OpenEOJobStatus.QUEUED}))
    _restrict(client, "rain", [])
    service.recover_pending_jobs()
    assert _finished(client, queued, ALICE, start=False) == "error"
    assert "restricted to its readers" in (service.get_job_or_404(queued).error_message or "")

    # Nobody, operators included, publishes or exports a restricted dataset's data yet.
    publish = _zonal_mean("rain")
    publish["save"]["arguments"] = {
        "data": {"from_node": "load"},
        "format": "ZARR",
        "options": {"dataset_id": "rain_copy"},
    }
    job_id = client.post("/jobs", json={"process": {"process_graph": publish}}, headers=OPERATOR).json()["id"]
    assert _finished(client, job_id, OPERATOR) == "error"
    assert "restricted datasets (rain)" in (service.get_job_or_404(job_id).error_message or "")


def test_a_table_read_by_load_table_is_held_to_the_tables_policy(rain: ArtifactRecord, client: TestClient) -> None:
    """`load_table` loads a table as `load_collection` loads a raster: refused, and noted as an input."""
    from open_geo_service.tables import store as table_store

    rows = [
        {"feature_id": region, "period_start": "2025-01-01", "value": value, "reducer": "mean"}
        for region, value in (("WEST", 1.0), ("EAST", 2.0))
    ]
    table_store.write_rows(dataset_id="rain_regions", collection_id="regions", rows=rows, period_type="monthly")
    graph = {
        "regions": {"process_id": "load_features", "arguments": {"id": "regions"}},
        "values": {
            "process_id": "load_table",
            "arguments": {"id": "rain_regions", "geometries": {"from_node": "regions"}},
        },
        "save": {
            "process_id": "save_result",
            "arguments": {"data": {"from_node": "values"}, "format": "CSV"},
            "result": True,
        },
    }

    # Read while the table is public; held to its policy once it is restricted.
    job_id = client.post("/jobs", json={"process": {"process_graph": graph}}, headers=ALICE).json()["id"]
    assert _finished(client, job_id, ALICE) == "finished"
    _restrict(client, "rain_regions", ["token:notebook"])
    assert client.get(f"/jobs/{job_id}/results", headers=ALICE).status_code == 200
    # Bob is no reader: his read is refused.
    refused = client.post("/jobs", json={"process": {"process_graph": graph}}, headers=BOB).json()["id"]
    assert _finished(client, refused, BOB) == "error"
    assert "restricted to its readers" in (get_openeo_job_service().get_job_or_404(refused).error_message or "")
    _restrict(client, "rain_regions", [])
    assert client.get(f"/jobs/{job_id}/results", headers=ALICE).status_code == 403


def test_a_restriction_needs_authentication(
    rain: ArtifactRecord, client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    _restrict(client, "rain", ["token:notebook"])
    _configure(monkeypatch, [])  # authentication off: every caller would be an operator
    with pytest.raises(RuntimeError, match="authentication is off"):
        access.refuse_restrictions_without_authentication()
    refused = client.put("/datasets/regions/access", json={"mode": "restricted", "readers": []})
    assert refused.status_code == 409
    assert "only while authentication is on" in refused.text
    # A malformed reader is refused before anything is stored.
    _turn_on(monkeypatch)
    bad = client.put("/datasets/rain/access", json={"mode": "restricted", "readers": ["alice"]}, headers=OPERATOR)
    assert bad.status_code == 422
    assert Path(ingestion_services.ARTIFACTS_DIR, access.ACCESS_FILE).is_file()
    assert api_config.get_config()["authentication"]["tokens"]
