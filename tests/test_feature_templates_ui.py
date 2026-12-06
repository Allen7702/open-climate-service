"""Feature collection templates on the Data sources page and API, and fetching them.

Driven through the HTTP surface a browser and a client use: the template listing and detail
routes, the list and template pages, `POST /features/{id}/refresh` and the page's
`/manage/features/refresh` stream. A fake provider stands in for Overture or DHIS2 so nothing
leaves the machine.
"""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any

import pytest
from fastapi.testclient import TestClient

from open_geo_service import config as api_config
from open_geo_service.features import providers as feature_providers
from open_geo_service.features import templates as feature_templates
from open_geo_service.ingestions import services as ingestion_services

TEMPLATES = """
- id: demo_regions
  name: Demo regions
  description: Regions for the tests.
  license: ODbL-1.0
  attribution: © Demo contributors
  id_property: code
  source_url: https://example.org/source
  provider: fake
  params:
    release: 2026-09-23.0
    filters:
      subtype: region
- id: orphan_regions
  name: Orphan regions
  id_property: code
  source_url: https://example.org/source
  provider: missing
"""

HTML = {"Accept": "text/html"}


def _fake_provider(**_: Any) -> dict[str, Any]:
    ring = [[0.0, 0.0], [1.0, 0.0], [1.0, 1.0], [0.0, 1.0], [0.0, 0.0]]
    return {
        "type": "FeatureCollection",
        "features": [
            {"type": "Feature", "properties": {"code": "R1"}, "geometry": {"type": "Polygon", "coordinates": [ring]}}
        ],
    }


@pytest.fixture(autouse=True)
def _feature_instance(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    configs = tmp_path / "feature_templates"
    configs.mkdir()
    (configs / "demo.yaml").write_text(TEMPLATES, encoding="utf-8")
    monkeypatch.setattr(feature_templates, "CONFIGS_DIR", configs)
    feature_templates.reset_feature_template_caches()
    # `get_feature_provider` goes through `load_feature_providers`, so this covers both.
    monkeypatch.setattr(feature_providers, "load_feature_providers", lambda: {"fake": _fake_provider})
    monkeypatch.setattr(api_config, "get_data_root", lambda: tmp_path / "data")
    artifacts_dir = tmp_path / "artifacts"
    monkeypatch.setattr(ingestion_services, "ARTIFACTS_DIR", artifacts_dir)
    monkeypatch.setattr(ingestion_services, "ARTIFACTS_INDEX_PATH", artifacts_dir / "records.json")


def _collection_ids(client: TestClient) -> set[str]:
    return {item["id"] for item in client.get("/features").json()["items"]}


# --- listing -------------------------------------------------------------------------------


def test_the_template_listing_includes_feature_templates_marked_by_kind(client: TestClient) -> None:
    listed = {t["id"]: t for t in client.get("/data-sources").json()}

    assert listed["demo_regions"]["itemType"] == "feature"
    assert listed["demo_regions"]["ingestable"] is True
    assert listed["orphan_regions"]["ingestable"] is False  # names no provider this instance has
    rasters = [t for t in listed.values() if t["itemType"] == "coverage"]
    assert rasters, "raster templates are still listed"


def test_a_feature_template_is_fetchable_by_id_and_reports_whether_it_was_fetched(client: TestClient) -> None:
    before = client.get("/data-sources/demo_regions")
    assert before.status_code == 200
    assert before.json()["itemType"] == "feature" and before.json()["has_data"] is False
    assert before.json()["license"]["obligations"] == ["attribution", "share-alike"]

    client.post("/features/demo_regions/refresh")

    assert client.get("/data-sources/demo_regions").json()["has_data"] is True


def test_the_templates_page_lists_feature_templates_with_a_type_filter(client: TestClient) -> None:
    page = client.get("/data-sources", headers=HTML).text

    assert 'href="/data-sources/demo_regions"' in page
    assert 'data-kind="vector"' in page and 'data-kind="raster"' in page
    assert 'data-filter-field="kind"' in page
    # A template whose provider is missing is not offered for fetching.
    assert "orphan_regions" not in page


# --- the template page ---------------------------------------------------------------------


def test_a_feature_template_page_offers_fetching_without_a_date_range(client: TestClient) -> None:
    page = client.get("/data-sources/demo_regions", headers=HTML)

    assert page.status_code == 200
    html = page.text
    assert 'action="/manage/features/refresh"' in html
    assert 'name="start"' not in html and 'name="end"' not in html
    assert "region" in html and "2026-09-23.0" in html  # filters and the pinned release
    assert "ODbL-1.0" in html and "share-alike" in html  # the licence and what it requires


def test_a_read_only_instance_shows_the_page_without_the_form_and_refuses_fetching(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(api_config, "is_read_only", lambda: True)

    html = client.get("/data-sources/demo_regions", headers=HTML).text
    assert "fetch-form" not in html and "read-only" in html
    assert client.post("/features/demo_regions/refresh").status_code == 403
    assert client.post("/manage/features/refresh", data={"collection_id": "demo_regions"}).status_code == 403


# --- fetching ------------------------------------------------------------------------------


def test_refresh_fetches_the_collection_synchronously_and_announces_only_a_new_version(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    from open_geo_service.features.services import registered_collections
    from open_geo_service.jobs.events import read_event_log

    earlier = {event.event_id for event in read_event_log().events}

    def updates() -> list[tuple[str, str]]:
        """This test's updates: the job store outlives a test."""
        events = [event for event in read_event_log().events if event.event_id not in earlier]
        return [(event.data["dataset_id"], event.data["action"]) for event in events]

    response = client.post("/features/demo_regions/refresh")

    assert response.status_code == 200
    assert response.json()["id"] == "demo_regions"
    assert "demo_regions" in _collection_ids(client)
    assert updates() == [("demo_regions", "refresh")]
    version = registered_collections()["demo_regions"].created_at

    # The same boundaries again: the same version, and nothing for pipelines to rerun.
    assert client.post("/features/demo_regions/refresh").status_code == 200
    assert registered_collections()["demo_regions"].created_at == version
    assert updates() == [("demo_regions", "refresh")]
    # Unless an earlier attempt of the same job committed the version and died before its event
    # was kept: a record names the file it wrote, so the event is owed, without asking the
    # provider again (here it is down). A file no record names was never committed: the job
    # refreshes as any other, and the same boundaries announce nothing.
    from open_geo_service.features.refresh_jobs import execute_feature_refresh

    def down(**_: Any) -> dict[str, Any]:
        raise ConnectionError("provider down")

    committed = {"feature_version_planned": {"file": str(registered_collections()["demo_regions"].path)}}
    with monkeypatch.context() as patched:
        patched.setattr(feature_providers, "load_feature_providers", lambda: {"fake": down})
        recovered = execute_feature_refresh(collection_id="demo_regions", load_cursor=lambda: committed)
    assert [event.data["action"] for event in recovered.events] == ["refresh"]
    unregistered = Path(str(registered_collections()["demo_regions"].path)).with_name("never-registered.parquet")
    uncommitted = {"feature_version_planned": {"file": str(unregistered)}}
    assert execute_feature_refresh(collection_id="demo_regions", load_cursor=lambda: uncommitted).events == []
    assert registered_collections()["demo_regions"].created_at == version

    def moved(**_: Any) -> dict[str, Any]:
        collection = _fake_provider()
        collection["features"][0]["geometry"]["coordinates"][0][2] = [1.0, 2.0]
        return collection

    # An attempt whose registration failed: the earlier record is restored, listing the attempt's
    # file as replaced for readers that resolved it. That is no commit, so nothing is owed.
    def refused(**_: Any) -> Any:
        raise RuntimeError("registration failed")

    saved: list[dict[str, Any]] = []
    with monkeypatch.context() as patched:
        patched.setattr(feature_providers, "load_feature_providers", lambda: {"fake": moved})
        patched.setattr(ingestion_services, "create_feature_artifact", refused)
        with pytest.raises(RuntimeError):
            execute_feature_refresh(collection_id="demo_regions", save_cursor=saved.append)
    rolled_back = saved[-1]
    assert registered_collections()["demo_regions"].created_at == version
    assert execute_feature_refresh(collection_id="demo_regions", load_cursor=lambda: rolled_back).events == []

    monkeypatch.setattr(feature_providers, "load_feature_providers", lambda: {"fake": moved})
    assert client.post("/manage/features/refresh", data={"collection_id": "demo_regions"}).status_code == 200
    assert registered_collections()["demo_regions"].created_at > version
    assert updates() == [("demo_regions", "refresh")] * 2


def test_refresh_can_run_as_a_background_job(client: TestClient) -> None:
    response = client.post("/features/demo_regions/refresh", headers={"Prefer": "respond-async"})

    assert response.status_code == 202
    location = response.headers["Location"]
    assert location.startswith("/ingestions/jobs/")
    status = "accepted"
    for _ in range(100):
        status = client.get(location).json()["status"]
        if status not in ("accepted", "queued", "running"):
            break
        time.sleep(0.05)
    assert status in ("successful", "completed", "finished")
    assert "demo_regions" in _collection_ids(client)


def test_refresh_refuses_before_queueing_an_unknown_or_unfetchable_template(client: TestClient) -> None:
    assert client.post("/features/nowhere/refresh").status_code == 404
    assert client.post("/features/orphan_regions/refresh", headers={"Prefer": "respond-async"}).status_code == 400


def test_the_page_stream_fetches_and_finishes(client: TestClient) -> None:
    response = client.post("/manage/features/refresh", data={"collection_id": "demo_regions", "publish": "on"})

    assert response.status_code == 200
    events = [json.loads(line[len("data: ") :]) for line in response.text.splitlines() if line.startswith("data: ")]
    assert events[-1] == {"finished": True, "message": "Fetched Demo regions"}
    assert "demo_regions" in _collection_ids(client)


def test_the_page_stream_refuses_an_unknown_template_as_json(client: TestClient) -> None:
    response = client.post("/manage/features/refresh", data={"collection_id": "nowhere"})

    assert response.status_code == 404
    assert "not found" in response.json()["error"]


# --- review follow-ups ---------------------------------------------------------------------


def test_the_overview_counts_fetchable_feature_templates_among_dataset_templates(client: TestClient) -> None:
    import re

    fetchable = sum(1 for t in client.get("/data-sources").json() if t["ingestable"])
    page = client.get("/", headers=HTML).text
    shown = re.search(r'<span class="value">(\d+)</span>\s*<span class="label">Data sources</span>', page)

    assert shown is not None
    assert int(shown.group(1)) == fetchable


def test_an_id_declared_in_both_registries_is_listed_once_and_cannot_be_fetched_as_features(
    client: TestClient, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    raster_id = next(t["id"] for t in client.get("/data-sources").json() if t["itemType"] == "coverage")
    (tmp_path / "feature_templates" / "clash.yaml").write_text(
        f"- id: {raster_id}\n  name: Clash\n  id_property: code\n  provider: fake\n"
        "  source_url: https://example.org/source\n",
        encoding="utf-8",
    )
    feature_templates.reset_feature_template_caches()

    listed = [t for t in client.get("/data-sources").json() if t["id"] == raster_id]

    assert [t["itemType"] for t in listed] == ["coverage"]
    assert any(raster_id in record.getMessage() for record in caplog.records)
    assert client.post(f"/features/{raster_id}/refresh").status_code == 409


def test_a_listing_loads_the_provider_registry_once(client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[int] = []

    def counting() -> dict[str, Any]:
        calls.append(1)
        return {"fake": _fake_provider}

    monkeypatch.setattr(feature_providers, "load_feature_providers", counting)

    client.get("/data-sources")
    assert len(calls) == 1
    calls.clear()
    client.get("/data-sources", headers=HTML)
    assert len(calls) == 1
