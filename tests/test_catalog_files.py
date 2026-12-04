"""The STAC catalog written into `catalog/`: what `/stac` serves, and what a static host can.

Written through the real paths: every record write rewrites the catalog here, as in production,
rather than the `client` fixture writing it before a `/stac` request.
"""

from __future__ import annotations

import dataclasses
import json
import shutil
import subprocess
import sys
import threading
import time
import types
from collections.abc import Callable, Generator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import botocore.exceptions
import httpx
import numpy as np
import obstore
import pandas as pd
import pytest
import xarray as xr
from fastapi import HTTPException
from fastapi.testclient import TestClient

from open_geo_service import config as api_config
from open_geo_service import storage, writer_lease
from open_geo_service.data_manager.services import downloader
from open_geo_service.features import services as feature_services
from open_geo_service.features import templates as feature_templates
from open_geo_service.features.tiles import STYLE_MEDIA_TYPE
from open_geo_service.ingestions import services as ingestion_services
from open_geo_service.ingestions.schemas import (
    ArtifactCoverage,
    ArtifactFormat,
    ArtifactProvenance,
    ArtifactPublication,
    ArtifactRecord,
    ArtifactRequestScope,
    CoverageSpatial,
    CoverageTemporal,
    PublicationStatus,
)
from open_geo_service.main import app
from open_geo_service.shared import layout, versions
from open_geo_service.stac import catalog_files
from open_geo_service.stac import services as stac_services
from open_geo_service.storage import bucket_policy
from open_geo_service.storage.s3 import S3Objects, S3Settings
from open_geo_service.tables import store as table_store
from tests.test_authentication import (
    OPERATOR_SECRET,
    _bearer,  # pyright: ignore[reportPrivateUsage]
    _turn_on,  # pyright: ignore[reportPrivateUsage]
)

PUBLIC = "https://geo.example.org"
OPERATOR = _bearer(OPERATOR_SECRET)
PRODUCER = [{"name": "Example Agency", "url": "https://agency.example.org", "roles": ["producer", "licensor"]}]
SOURCE = "https://agency.example.org/data"
RAIN = {
    "id": "rain",
    "name": "Rain",
    "period_type": "daily",
    "license": "CC-BY-4.0",
    "providers": PRODUCER,
    "source_url": SOURCE,
}
DISTRICTS = {
    "id": "districts",
    "name": "Districts",
    "id_property": "orgUnitCode",
    "license": "CC-BY-4.0",
    "providers": PRODUCER,
    "source_url": SOURCE,
}


@pytest.fixture(autouse=True)
def _no_catalog_files_on_record_writes() -> None:
    """Overrides the conftest fixture: here a record write rewrites the catalog, as in production."""


@pytest.fixture(autouse=True)
def _no_vector_tiles() -> None:
    """Overrides the conftest fixture: the tiles bring a style, which Portolan checks for."""


def _box(code: str) -> dict[str, Any]:
    return {
        "type": "Feature",
        "properties": {"orgUnitCode": code},
        "geometry": {"type": "Polygon", "coordinates": [[[10, 0], [12, 0], [12, 2], [10, 2], [10, 0]]]},
    }


def write_one_of_each(data: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A data folder with a raster, a feature collection and a table, written through the real paths."""
    monkeypatch.setattr(api_config, "get_data_root", lambda: data)
    monkeypatch.setattr(ingestion_services, "ARTIFACTS_DIR", data / "artifacts")
    monkeypatch.setattr(ingestion_services, "ARTIFACTS_INDEX_PATH", data / "artifacts" / "records.json")
    monkeypatch.setattr(
        stac_services.registry_datasets, "get_dataset", lambda dataset_id: RAIN if dataset_id == "rain" else None
    )
    monkeypatch.setattr(
        feature_templates, "get_feature_template", lambda dataset_id: DISTRICTS if dataset_id == "districts" else None
    )

    cube = xr.Dataset(
        {"precip": (("t", "y", "x"), np.ones((2, 2, 2), dtype="float32"))},
        coords={"t": pd.date_range("2026-01-01", periods=2, freq="D"), "y": [1.5, 0.5], "x": [10.5, 11.5]},
    )
    store = layout.raster_store("rain")
    downloader.write_to_icechunk_store(cube, store, commit_message="test")
    ingestion_services.register_artifact_record(
        ArtifactRecord(
            artifact_id="a1",
            dataset_id="rain",
            dataset_name="Rain",
            variable="precip",
            period_type="daily",
            format=ArtifactFormat.ICECHUNK,
            path=str(store),
            asset_paths=[str(store)],
            variables=["precip"],
            request_scope=ArtifactRequestScope(start="2026-01-01", end="2026-01-02"),
            coverage=ArtifactCoverage(
                temporal=CoverageTemporal(start="2026-01-01", end="2026-01-02"),
                spatial=CoverageSpatial(xmin=10.0, ymin=0.0, xmax=12.0, ymax=2.0),
            ),
            created_at=datetime(2026, 1, 2, tzinfo=UTC),
            publication=ArtifactPublication(status=PublicationStatus.PUBLISHED, collection_id="rain"),
        ),
        publish=True,
    )
    feature_services.refresh_feature_collection(
        template=DISTRICTS, features={"type": "FeatureCollection", "features": [_box("D1")]}
    )
    # As a job writes it, so its licence and producers are its sources'. With a blank name, which
    # a table write accepts: the catalog titles it by its id rather than refusing every document.
    table_store.write_rows(
        dataset_id="rain_districts",
        dataset_name="  ",
        collection_id="districts",
        rows=[{"feature_id": "D1", "period_start": "2026-01-01", "value": 1.0, "reducer": "mean"}],
        provenance=ArtifactProvenance(
            producer_job_id="job-1",
            execution={
                "process_sha256": "f" * 64,
                "sources": [{"collection_id": "rain"}, {"collection_id": "districts"}],
            },
        ),
    )


@pytest.fixture
def data(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setenv("GEOSERVICE_BASE_URL", PUBLIC)
    folder = tmp_path / "data"
    write_one_of_each(folder, monkeypatch)
    return folder


def _rashid(catalog: Path) -> list[dict[str, Any]]:
    """The findings of `rashid check` on *catalog*, reading the data beside the documents."""
    rashid = Path(sys.executable).with_name("rashid")
    result = subprocess.run(
        # Only the files in the folder: the Zarr asset names an address that does not exist here.
        [str(rashid), "check", "--json", "--schema", "--data-scope", "local", str(catalog)],
        capture_output=True,
        text=True,
        check=False,
    )
    return json.loads(result.stdout)["findings"]


def _documents(catalog: Path) -> dict[str, Any]:
    """Every JSON document under *catalog*, parsed, by its path in it."""
    return {
        path.relative_to(catalog).as_posix(): json.loads(path.read_text())
        for path in catalog.rglob("*.json")
        if path.name in ("catalog.json", "collection.json")
    }


def _hrefs(document: dict[str, Any]) -> list[str]:
    links = [link["href"] for link in document.get("links", [])]
    return links + [asset["href"] for asset in document.get("assets", {}).values()]


def test_the_written_catalog_passes_rashid_and_links_only_inside_itself(data: Path) -> None:
    """Read as a static host would serve it, with GeoService not involved: rashid reads the folder."""
    catalog = data / "catalog"

    errors = [finding for finding in _rashid(catalog) if finding["severity"] == "error"]

    assert errors == []
    assert _documents(catalog)["tables/rain_districts/collection.json"]["title"] == "rain_districts"
    assert set(_documents(catalog)["vectors/districts/collection.json"]["assets"]) == {
        "data",
        "tiles",
        "style",
        "thumbnail",
    }
    for key, document in _documents(catalog).items():
        for href in _hrefs(document):
            # Inside the folder, a source elsewhere, or the Zarr route the configured address generates.
            assert not href.startswith(PUBLIC) or href.startswith(f"{PUBLIC}/zarr/"), (key, href)
            if "://" not in href:
                assert (catalog / key).parent.joinpath(href).resolve().exists(), (key, href)
    # The style beside the tiles names them by absolute URL, as MapLibre resolves it against the page.
    districts = catalog / "vectors" / "districts"
    assert _documents(catalog)["vectors/districts/collection.json"]["assets"]["style"]["href"] == (
        "./styles/default.json"
    )
    (source,) = json.loads((districts / "styles" / "default.json").read_text())["sources"].values()
    tiles_name = source["url"].removeprefix(f"pmtiles://{PUBLIC}/stac/vectors/districts/")
    assert tiles_name.endswith(".pmtiles") and (districts / tiles_name).is_file(), source["url"]
    for path in catalog.rglob("*.md"):
        # The Zarr route, and this instance named as a provider, as in the JSON.
        assert PUBLIC not in path.read_text().replace(f"{PUBLIC}/zarr/", "").replace(f"({PUBLIC}/)", ""), path
    # A table's example reads the file beside it, and says what its path is relative to.
    agents = (catalog / "tables" / "rain_districts" / "AGENTS.md").read_text()
    assert 'pd.read_parquet("./' in agents and catalog_files.RELATIVE_PATHS_NOTE in agents


def test_a_write_is_in_the_files_before_it_returns_and_an_unpublished_folder_has_no_collection(
    data: Path,
) -> None:
    catalog = data / "catalog"
    regions = {**DISTRICTS, "id": "regions", "name": "Regions"}

    feature_services.refresh_feature_collection(
        template=regions, features={"type": "FeatureCollection", "features": [_box("R1")]}, publish=False
    )

    # Its data is in its folder from the first write, but the catalog does not list it, so a
    # checker finds no unlinked collection (PTL-LNK-002).
    assert list((catalog / "vectors" / "regions").glob("*.parquet"))
    assert not (catalog / "vectors" / "regions" / "collection.json").exists()
    assert not [finding for finding in _rashid(catalog) if finding["rule_id"] == "PTL-LNK-002"]

    first = feature_services.refresh_feature_collection(
        template=regions, features={"type": "FeatureCollection", "features": [_box("R1")]}
    )
    written = _documents(catalog)
    assert "./regions/collection.json" in _hrefs(written["vectors/catalog.json"])
    # Its tiles, style and thumbnail, made after its record, are in the files when the refresh returns.
    assert set(written["vectors/regions/collection.json"]["assets"]) == {"data", "tiles", "style", "thumbnail"}
    assert written["vectors/regions/collection.json"]["assets"]["data"]["href"] == f"./{Path(str(first.path)).name}"

    second = feature_services.refresh_feature_collection(
        template=regions, features={"type": "FeatureCollection", "features": [_box("R1"), _box("R2")]}
    )
    data_href = _documents(catalog)["vectors/regions/collection.json"]["assets"]["data"]["href"]
    assert data_href == f"./{Path(str(second.path)).name}", "a refresh rewrites the collection"


def test_a_failed_rewrite_is_retried_and_the_files_it_links_are_kept_until_then(
    data: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(versions, "SUPERSEDED_FILE_GRACE_SECONDS", 0)
    client = TestClient(app)  # not the fixture that writes the catalog before each request
    collection = data / "catalog" / "tables" / "rain_districts" / "collection.json"

    def linked_file() -> str:
        return json.loads(collection.read_text())["assets"]["data"]["href"].removeprefix("./")

    def write(value: float) -> None:
        table_store.write_rows(
            dataset_id="rain_districts",
            collection_id="districts",
            rows=[{"feature_id": "D1", "period_start": "2026-01-01", "value": value, "reducer": "mean"}],
        )

    def disk_full() -> Any:
        raise OSError("the disk is full")

    linked = linked_file()
    with monkeypatch.context() as failing:
        failing.setattr(catalog_files, "catalog_documents", disk_full)
        write(2.0)
        write(3.0)
        catalog_files.retry_catalog_if_behind()

    # Two updates replaced the file the catalog links, which is still served.
    assert linked_file() == linked
    assert client.get(f"/stac/tables/rain_districts/{linked}").status_code == 200
    catalog_files.retry_catalog_if_behind()
    assert not catalog_files.catalog_behind()
    assert linked_file() != linked
    write(4.0)  # removes the files replaced while the catalog lagged
    assert not (collection.parent / linked).exists()


def test_an_older_rewrite_finishing_last_does_not_clear_a_newer_failure(
    data: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    older_inside, older_may_finish = threading.Event(), threading.Event()
    newer = threading.Thread(target=catalog_files.write_catalog_after_change)
    real_lock, real_documents = catalog_files._writing, catalog_files.catalog_documents

    class OlderFinishesLast:
        """The lock, holding the older rewrite after it releases it until the newer one is done."""

        def __enter__(self) -> None:
            real_lock.acquire()

        def __exit__(self, *_: object) -> None:
            real_lock.release()
            if threading.current_thread() is not newer:
                newer.join(timeout=10)

    def documents() -> dict[str, Any]:
        if threading.current_thread() is newer:
            raise OSError("the disk is full")
        older_inside.set()
        older_may_finish.wait(timeout=10)
        return real_documents()

    monkeypatch.setattr(catalog_files, "_writing", OlderFinishesLast())
    monkeypatch.setattr(catalog_files, "catalog_documents", documents)
    older = threading.Thread(target=catalog_files.write_catalog_after_change)
    older.start()
    assert older_inside.wait(timeout=10)
    newer.start()  # waits for the lock the older rewrite holds
    older_may_finish.set()
    older.join(timeout=20)

    assert catalog_files.catalog_behind(), "the newer rewrite failed, so the catalog is behind"


def test_the_zarr_asset_and_the_style_follow_the_configured_address(
    data: Path, monkeypatch: pytest.MonkeyPatch, restart_writer: Callable[[], None]
) -> None:
    collection = data / "catalog" / "rasters" / "rain" / "collection.json"
    style = data / "catalog" / "vectors" / "districts" / "styles" / "default.json"
    assert json.loads(collection.read_text())["assets"]["zarr"]["href"] == f"{PUBLIC}/zarr/rain"

    # A restart with another address rewrites every document.
    monkeypatch.setenv("GEOSERVICE_BASE_URL", "https://moved.example.org")
    restart_writer()
    assert json.loads(collection.read_text())["assets"]["zarr"]["href"] == "https://moved.example.org/zarr/rain"
    (source,) = json.loads(style.read_text())["sources"].values()
    assert source["url"].startswith("pmtiles://https://moved.example.org/stac/vectors/districts/")

    # An origin-only address behind a proxy prefix composes as a request-built URL does.
    monkeypatch.setenv("ROOT_PATH", "/geoservice")
    catalog_files.write_catalog()
    assert (
        json.loads(collection.read_text())["assets"]["zarr"]["href"] == "https://moved.example.org/geoservice/zarr/rain"
    )
    monkeypatch.delenv("ROOT_PATH")

    # Without one, nothing absolute on the instance is written: no Zarr asset, no host address,
    # and no render drawing the Zarr asset. The rewrite reads the records once, not per document.
    monkeypatch.delenv("GEOSERVICE_BASE_URL")
    reads: list[None] = []
    read = ingestion_services._latest_published_artifacts_by_dataset
    monkeypatch.setattr(
        ingestion_services, "_latest_published_artifacts_by_dataset", lambda: reads.append(None) or read()
    )
    catalog_files.write_catalog()
    assert len(reads) == 1
    # Nor the style, which could name its tiles only by a relative URL, which MapLibre misreads.
    assert not style.exists()
    assert "style" not in json.loads((style.parent.parent / "collection.json").read_text())["assets"]
    written = json.loads(collection.read_text())
    assert "zarr" not in written["assets"] and written["assets"]["icechunk"]["href"] == "./rain.icechunk/"
    for render in written.get("renders", {}).values():
        assert set(render["assets"]) <= set(written["assets"]), render
    assert "renders" in written or stac_services.RENDER_EXTENSION not in written["stac_extensions"]
    assert [provider.get("url") for provider in written["providers"] if "host" in provider["roles"]] == [None]
    # The raster's AGENTS.md opens the store beside it, run in its folder as it says.
    agents = (collection.parent / "AGENTS.md").read_text()
    assert "/zarr/" not in agents
    example = agents.split("```python\n")[1].split("```")[0]
    monkeypatch.chdir(collection.parent)
    namespace: dict[str, Any] = {}
    exec(example, namespace)
    assert namespace["values"].shape == (2, 2, 2)


def test_stac_serves_the_folder_as_a_static_host_would(
    storage_backend: str, data: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    feature_services.refresh_feature_collection(
        template={**DISTRICTS, "id": "regions", "name": "Regions"},
        features={"type": "FeatureCollection", "features": [_box("R1")]},
        publish=False,
    )
    client = TestClient(app)  # not the fixture that writes the catalog before each request

    served = client.get("/stac/vectors/districts/collection.json")
    assert served.content == storage.read(data / "catalog" / "vectors" / "districts" / "collection.json")
    # A document and a store's `repo` change in place, so they are revalidated; a chunk never changes.
    assert served.headers["cache-control"] == "no-cache"
    assert client.get("/stac/rasters/rain/rain.icechunk/repo").headers["cache-control"] == "no-cache"
    snapshot = storage.files(data / "catalog" / "rasters" / "rain" / "rain.icechunk" / "snapshots", "")[0]
    immutable = client.get(f"/stac/rasters/rain/rain.icechunk/snapshots/{snapshot.name}")
    assert immutable.headers["cache-control"] == "max-age=31536000, immutable"
    assert client.head("/stac/README.md").headers["content-type"].startswith("text/markdown")
    assert client.head("/stac/vectors/districts/styles/default.json").headers["content-type"] == STYLE_MEDIA_TYPE
    data_file = storage.files(data / "catalog" / "vectors" / "districts", ".parquet")[0]
    ranged = client.get(f"/stac/vectors/districts/{data_file.name}", headers={"Range": "bytes=0-3"})
    assert ranged.status_code == 206 and ranged.content == b"PAR1"
    whole = client.get(f"/stac/vectors/districts/{data_file.name}").content
    tail = client.get(f"/stac/vectors/districts/{data_file.name}", headers={"Range": "bytes=-4"})
    assert tail.status_code == 206 and tail.content == b"PAR1"
    # A range of another version than the one a reader resumes from is never served: it gets the whole file.
    stale = client.get(
        f"/stac/vectors/districts/{data_file.name}", headers={"Range": "bytes=0-3", "If-Range": '"another-version"'}
    )
    assert stale.status_code == 200 and stale.content == whole
    past_the_end = client.get(f"/stac/vectors/districts/{data_file.name}", headers={"Range": f"bytes={len(whole)}-"})
    assert past_the_end.status_code == 416
    # A range that cannot be read is never a server error. The bucket serves the whole file; the
    # local disk's FileResponse refuses some and clamps others, which HTTP allows too.
    for unreadable in ("bytes=--4", "bytes=0-18446744073709551615", "bytes=3-1", "bytes=²-"):  # noqa: RUF001
        # As a client sends it, Latin-1 bytes, which Starlette decodes back to the same text.
        answered = client.get(
            f"/stac/vectors/districts/{data_file.name}", headers={b"Range": unreadable.encode("latin-1")}
        )
        assert answered.status_code < 500, unreadable
        assert storage_backend == "local" or (answered.status_code, answered.content) == (200, whole), unreadable
    # A reader of a store sends a request per chunk, so a file is served without reading the records.
    with monkeypatch.context() as patched:
        patched.setattr(ingestion_services, "_load_records", lambda: pytest.fail("a file request read the records"))
        assert client.get(f"/stac/vectors/districts/{data_file.name}").status_code == 200
    # A read writes nothing, so a data folder mounted read-only serves it without `tmp/`.
    shutil.rmtree(data / "tmp", ignore_errors=True)
    storage._objects_at.cache_clear()  # pyright: ignore[reportPrivateUsage]
    assert client.get("/features/districts/data.parquet").status_code == 200
    assert not (data / "tmp").exists()

    # Not served before it is published, as `/zarr` and `/icechunk` serve no unpublished store.
    unpublished = storage.files(data / "catalog" / "vectors" / "regions", ".parquet")[0]
    assert client.get(f"/stac/vectors/regions/{unpublished.name}").status_code == 404
    assert client.get("/stac/vectors/regions/collection.json").status_code == 404
    feature_services.refresh_feature_collection(
        template={**DISTRICTS, "id": "regions", "name": "Regions"},
        features={"type": "FeatureCollection", "features": [_box("R1")]},
    )
    published = storage.files(data / "catalog" / "vectors" / "regions", ".parquet")[0]
    assert client.get(f"/stac/vectors/regions/{published.name}").status_code == 200
    assert client.get("/stac/../artifacts/records.json").status_code == 404
    assert client.get("/stac/rasters/%2E%2E/%2E%2E/artifacts/records.json").status_code == 404
    if storage_backend == "s3":
        # Read from the bucket directly, each file the writer put has the headers `/stac` sends.
        written = ("catalog.json", "README.md", "vectors/districts/styles/default.json")
        for path in (*written, f"vectors/districts/{data_file.name}"):
            store, key = storage.locate(data / "catalog" / path)
            assert isinstance(store, S3Objects)
            stored = obstore.get(store.store, key).attributes
            sent = client.head(f"/stac/{path}").headers
            expected = (sent["content-type"], sent["cache-control"])
            assert (stored.get("Content-Type"), stored.get("Cache-Control")) == expected, path
        return
    # A kind folder on another disk, linked into the catalog, is served as any other.
    elsewhere = data.parent / "big-disk" / "rasters"
    elsewhere.parent.mkdir()
    (data / "catalog" / "rasters").rename(elsewhere)
    (data / "catalog" / "rasters").symlink_to(elsewhere, target_is_directory=True)
    assert client.get("/stac/rasters/rain/rain.icechunk/repo").status_code == 200
    assert client.get("/icechunk/rain/repo").status_code == 200
    assert client.get("/stac/rasters/rain/collection.json").status_code == 200
    assert client.get("/stac/rasters/districts/README.md").status_code == 404
    # Written through such a link too: a feature refresh and a table write, then read back.
    for kind in ("vectors", "tables"):
        (data / "catalog" / kind).rename(elsewhere.parent / kind)
        (data / "catalog" / kind).symlink_to(elsewhere.parent / kind, target_is_directory=True)
    feature_services.refresh_feature_collection(
        template=DISTRICTS, features={"type": "FeatureCollection", "features": [_box("D1"), _box("D2")]}
    )
    table_store.write_rows(
        dataset_id="rain_districts",
        collection_id="districts",
        # For the refreshed boundaries, which replace the rows of the earlier ones.
        rows=[
            {"feature_id": feature_id, "period_start": "2026-01-01", "value": 2.0, "reducer": "mean"}
            for feature_id in ("D1", "D2")
        ],
    )
    assert client.get("/features/districts/data.parquet").status_code == 200
    assert len(client.get("/tables/rain_districts/rows").json()["items"]) == 2


@pytest.fixture
def public_bucket(s3_backend: dict[str, Any]) -> Generator[S3Settings]:
    """`catalog/` in the S3 test bucket, with `public_reads` and `public_url`; this test's statements are removed after.

    Only its own, as a hosted test bucket is shared; and not through the writer, whose lease a test
    may have released.
    """
    bucket = S3Settings.from_config(s3_backend)
    base = (
        f"{bucket.endpoint}/{bucket.bucket}"
        if bucket.endpoint
        else f"https://{bucket.bucket}.s3.{bucket.region}.amazonaws.com"
    )
    s3_backend |= {"public_reads": True, "public_url": f"{base}/{bucket.under_prefix('catalog')}"}
    settings = S3Settings.from_config(s3_backend)
    yield settings
    client = bucket_policy._client(settings)  # pyright: ignore[reportPrivateUsage]
    ours = {bucket_policy.statement_id(dataclasses.replace(settings, prefix=p)) for p in _test_prefixes(settings)}
    policy = _bucket_policy(settings)
    kept = [statement for statement in _statements(policy) if statement.get("Sid") not in ours]
    if kept:
        client.put_bucket_policy(Bucket=settings.bucket, Policy=json.dumps({**policy, "Statement": kept}))
    elif policy:
        client.delete_bucket_policy(Bucket=settings.bucket)


def _test_prefixes(settings: S3Settings) -> tuple[str, str]:
    """This test's prefix, and the one it gives another instance in the same bucket."""
    return settings.prefix, f"{settings.prefix}-b"


def _bucket_policy(settings: S3Settings) -> dict[str, Any]:
    try:
        policy = bucket_policy._client(settings).get_bucket_policy(Bucket=settings.bucket)["Policy"]  # pyright: ignore[reportPrivateUsage]
    except botocore.exceptions.ClientError as exc:
        if exc.response.get("Error", {}).get("Code") == "NoSuchBucketPolicy":
            return {}
        raise
    return json.loads(policy)


def _statements(policy: dict[str, Any]) -> list[dict[str, Any]]:
    statements = policy.get("Statement", [])
    return [statements] if isinstance(statements, dict) else statements


def test_the_bucket_lets_anyone_read_what_is_published_and_unrestricted(
    public_bucket: S3Settings, data: Path, monkeypatch: pytest.MonkeyPatch, restart_writer: Callable[[], None]
) -> None:
    settings = public_bucket
    catalog = str(settings.public_url)

    def read(url: str, status: int = 200) -> httpx.Response:
        """A read of *url* without credentials, repeated for up to 30 s until it answers *status*.

        RustFS applies a bucket policy change at once. AWS takes about five minutes to apply a
        change to who may read a key, answering reads of it both ways meanwhile, so on AWS a
        check passes once one read answers as the policy now says: it shows what the policy
        names, not that every front end applies it yet.
        """
        deadline = time.monotonic() + 30
        while (response := httpx.get(url)).status_code != status and time.monotonic() < deadline:
            time.sleep(0.5)
        return response

    def answers(url: str, status: int) -> bool:
        """Whether a read of *url* without credentials answers *status* within 30 s."""
        return read(url, status).status_code == status

    def anonymous(key: str, status: int) -> bool:
        """Whether a read of *key*, a data folder key, from the bucket without credentials answers *status*."""
        return answers(f"{catalog}/{key.removeprefix('catalog/')}", status)

    def stac_link(dataset_id: str) -> str:
        links = TestClient(app).get(f"/datasets/{dataset_id}").json()["links"]
        return next(link["href"] for link in links if link["rel"] == "stac")

    def children() -> dict[str, str]:
        """The `child` links of the vector sub-catalog read from the bucket, by the collection they name."""
        links = [link for link in read(f"{catalog}/vectors/catalog.json").json()["links"] if link["rel"] == "child"]
        named = {link["href"].split("/")[-2]: link["href"] for link in links}
        assert len(named) == len(links), "one link to each collection"
        return named

    def parquet(dataset_id: str) -> str:
        folder = f"catalog/vectors/{dataset_id}"
        return f"{folder}/{storage.files(data / folder, '.parquet')[0].name}"

    # Another instance's statement, under another prefix, is kept by every write of this one's.
    elsewhere = dataclasses.replace(settings, prefix=_test_prefixes(settings)[1])
    if _bucket_policy(settings):
        bucket_policy.allow_public_reads(elsewhere, ["catalog/catalog.json"])
    else:
        # As one statement can be written: an object, not a list of one.
        statement = {
            "Sid": bucket_policy.statement_id(elsewhere),
            "Effect": "Allow",
            "Principal": "*",
            "Action": "s3:GetObject",
            "Resource": f"arn:aws:s3:::{settings.bucket}/{elsewhere.under_prefix('catalog/catalog.json')}",
        }
        policy = json.dumps({"Version": "2012-10-17", "Statement": statement})
        bucket_policy._client(settings).put_bucket_policy(Bucket=settings.bucket, Policy=policy)  # pyright: ignore[reportPrivateUsage]
    feature_services.refresh_feature_collection(
        template={**DISTRICTS, "id": "regions", "name": "Regions"},
        features={"type": "FeatureCollection", "features": [_box("R1")]},
        publish=False,
    )
    for key in ("catalog/catalog.json", "catalog/vectors/catalog.json", parquet("districts")):
        assert anonymous(key, 200), key
    assert anonymous("catalog/rasters/rain/rain.icechunk/repo", 200)
    # Not a dataset before it is published.
    assert anonymous(parquet("regions"), 403)
    feature_services.refresh_feature_collection(
        template={**DISTRICTS, "id": "regions", "name": "Regions"},
        features={"type": "FeatureCollection", "features": [_box("R1")]},
    )
    assert anonymous(parquet("regions"), 200)

    # The API sends clients there, and a style read from there names its tiles there too.
    assert stac_link("districts") == f"{catalog}/vectors/districts/collection.json"
    assert answers(stac_link("districts"), 200)
    assets = TestClient(app).get("/collections/districts").json()["assets"]
    for name in ("data", "tiles", "style"):
        assert assets[name]["href"].startswith(f"{catalog}/vectors/districts/"), name
        assert answers(assets[name]["href"], 200), name
    (source,) = read(assets["style"]["href"]).json()["sources"].values()
    assert source["url"] == f"pmtiles://{assets['tiles']['href']}"
    icechunk = TestClient(app).get("/collections/rain").json()["assets"]["icechunk"]["href"]
    assert icechunk.startswith(f"{catalog}/rasters/rain/") and answers(f"{icechunk}repo", 200)

    # Not before the catalog's documents for a dataset are in the bucket, nor for one left out of it.
    def data_href(dataset_id: str) -> str:
        return TestClient(app).get(f"/collections/{dataset_id}").json()["assets"]["data"]["href"]

    def fail(*args: Any, **kwargs: Any) -> None:
        raise RuntimeError("refused")

    lakes = {**DISTRICTS, "id": "lakes", "name": "Lakes"}
    with monkeypatch.context() as patched:
        patched.setattr(catalog_files.portolan, "write", fail)
        feature_services.refresh_feature_collection(
            template=lakes, features={"type": "FeatureCollection", "features": [_box("L1")]}
        )
    assert data_href("lakes") == f"{PUBLIC}/features/lakes/data.parquet"
    # Nor to its style before that is written: a new collection's first write comes before its tiles.
    write = catalog_files.portolan.write

    def without_its_style(documents: dict[str, Any], prior_keys: Any, sink: Any) -> None:
        if "vectors/rivers/styles/default.json" in documents:
            fail()
        write(documents, prior_keys, sink)

    with monkeypatch.context() as patched:
        patched.setattr(catalog_files.portolan, "write", without_its_style)
        feature_services.refresh_feature_collection(
            template={**DISTRICTS, "id": "rivers", "name": "Rivers"},
            features={"type": "FeatureCollection", "features": [_box("V1")]},
        )
    assets = TestClient(app).get("/collections/rivers").json()["assets"]
    assert assets["data"]["href"].startswith(f"{catalog}/vectors/rivers/")
    assert assets["style"]["href"] == f"{PUBLIC}/features/rivers/styles/default.json"
    with monkeypatch.context() as patched:
        patched.setattr(catalog_files.documents, "collection_readme", fail)
        catalog_files.write_catalog()
    assert data_href("lakes") == f"{PUBLIC}/features/lakes/data.parquet"
    catalog_files.write_catalog()
    assert data_href("lakes").startswith(f"{catalog}/vectors/lakes/")

    # Nor while it is restricted, to operators or to named readers.
    _turn_on(monkeypatch)
    client = TestClient(app)
    for body in ({"mode": "restricted", "readers": []}, {"mode": "restricted", "readers": ["token:notebook"]}):
        assert client.put("/datasets/regions/access", json=body, headers=OPERATOR).status_code == 200
        assert anonymous(parquet("regions"), 403)
        assert anonymous("catalog/vectors/regions/collection.json", 403)
        assert anonymous(parquet("districts"), 200)
        # The catalog read from the bucket names it on GeoService, which takes the readers' sign-in.
        on_geoservice = f"{PUBLIC}/stac/vectors/regions/collection.json"
        assert children()["regions"] == on_geoservice and children()["districts"] == "./districts/collection.json"
        assert f"({on_geoservice})" in read(f"{catalog}/vectors/README.md").text
        data_href = client.get("/collections/regions", headers=OPERATOR).json()["assets"]["data"]["href"]
        assert data_href == f"{PUBLIC}/features/regions/data.parquet"
    # Nor at all once it is left out of the catalog, as a collection that cannot be described is.
    readme = catalog_files.documents.collection_readme

    def no_readme_for_regions(kind: layout.Kind, dataset_id: str, request: Any) -> str:
        if dataset_id == "regions":
            raise RuntimeError("an unreadable footer")
        return readme(kind, dataset_id, request)

    with monkeypatch.context() as patched:
        patched.setattr(catalog_files.documents, "collection_readme", no_readme_for_regions)
        catalog_files.write_catalog()
        assert "regions" not in children()
        assert "vectors/regions/" not in read(f"{catalog}/vectors/README.md").text
    client.put("/datasets/regions/access", json={"mode": "unrestricted"}, headers=OPERATOR)
    assert anonymous(parquet("regions"), 200)
    assert children()["regions"] == "./regions/collection.json"

    # A policy the bucket refuses, as one past its size limit, leaves nothing open rather than the old one.
    boto = bucket_policy._client(settings)  # pyright: ignore[reportPrivateUsage]
    put = boto.put_bucket_policy
    too_large = botocore.exceptions.ClientError({"Error": {"Code": "PolicyTooLarge"}}, "PutBucketPolicy")
    denied = botocore.exceptions.ClientError({"Error": {"Code": "AccessDenied"}}, "PutBucketPolicy")
    refusals: list[botocore.exceptions.ClientError] = []

    def refuse(**kwargs: Any) -> Any:
        if refusals:
            raise refusals.pop()
        return put(**kwargs)

    monkeypatch.setattr(boto, "put_bucket_policy", refuse)
    restrict = {"mode": "restricted", "readers": []}
    refusals[:] = [too_large]
    assert client.put("/datasets/regions/access", json=restrict, headers=OPERATOR).status_code == 200
    assert anonymous(parquet("regions"), 403) and anonymous(parquet("districts"), 403)
    assert stac_link("districts") == "/stac/vectors/districts/collection.json"
    (source,) = client.get("/stac/vectors/districts/styles/default.json").json()["sources"].values()
    assert source["url"].startswith(f"pmtiles://{PUBLIC}/")
    # With no statement left to remove, a refusal is only logged, and the documents are written.
    refusals[:] = [too_large]
    assert client.put("/datasets/regions/access", json={"mode": "unrestricted"}, headers=OPERATOR).status_code == 200
    assert not refusals and not catalog_files.catalog_behind()
    assert anonymous(parquet("districts"), 403)
    catalog_files.write_catalog()
    assert anonymous(parquet("districts"), 200)

    # A statement that can be neither rewritten nor removed may still open a restricted dataset:
    # the restriction answers 503, and the retry closes it once the bucket takes the policy.
    refusals[:] = [denied, denied]
    assert client.put("/datasets/regions/access", json=restrict, headers=OPERATOR).status_code == 503
    assert anonymous(parquet("regions"), 200) and catalog_files.catalog_behind()
    # A records write meanwhile only logs it, as its record is written: a table keeps its new file.
    refusals[:] = [denied, denied]
    rows = [{"feature_id": "D1", "period_start": "2026-01-02", "value": 3.0, "reducer": "mean"}]
    table_store.write_rows(dataset_id="rain_districts", collection_id="districts", rows=rows)
    assert len(client.get("/tables/rain_districts/rows", headers=OPERATOR).json()["items"]) == 2
    catalog_files.retry_catalog_if_behind()
    assert anonymous(parquet("regions"), 403)
    client.put("/datasets/regions/access", json={"mode": "unrestricted"}, headers=OPERATOR)

    # As does a lease lost before the rewrite, a catalog that cannot be built, or a policy write
    # that fails otherwise, as on a lost lease.
    def unbuildable() -> None:
        raise RuntimeError("cannot read the records")

    def lease_lost(*args: Any) -> None:
        raise writer_lease.WriterLeaseHeld("the lease may be lost")

    # Only the rewrite's check: the records write before it checks the lease too.
    rewrite_lease = types.SimpleNamespace(ensure_held=lease_lost)
    failures = (
        (catalog_files, "writer_lease", rewrite_lease),
        (catalog_files, "catalog_documents", unbuildable),
        (bucket_policy, "_client", lease_lost),
    )
    for module, name, failure in failures:
        with monkeypatch.context() as patched:
            patched.setattr(module, name, failure)
            assert client.put("/datasets/regions/access", json=restrict, headers=OPERATOR).status_code == 503, name
        assert anonymous(parquet("regions"), 200)
        catalog_files.retry_catalog_if_behind()
        assert anonymous(parquet("regions"), 403)
        client.put("/datasets/regions/access", json={"mode": "unrestricted"}, headers=OPERATOR)
        assert anonymous(parquet("regions"), 200)

    # Nothing while every read needs sign-in, from the writer's start.
    _turn_on(monkeypatch, require_for_read=True)
    restart_writer()
    assert anonymous("catalog/catalog.json", 403)
    assert anonymous(parquet("districts"), 403)
    sids = [statement.get("Sid") for statement in _statements(_bucket_policy(settings))]
    assert bucket_policy.statement_id(settings) not in sids and bucket_policy.statement_id(elsewhere) in sids
    # A stopped writer writes no policy, as it writes nothing else to the bucket.
    with pytest.raises(writer_lease.WriterLeaseHeld):
        bucket_policy.allow_public_reads(settings, ["catalog/catalog.json"])

    # A writer that cannot close what it opened does not start.
    _turn_on(monkeypatch)
    writer_lease.release_all()  # each start as a new process
    restart_writer()
    writer_lease.release_all()
    assert anonymous(parquet("districts"), 200)
    _turn_on(monkeypatch, require_for_read=True)
    refusals[:] = [denied, denied]
    with pytest.raises(bucket_policy.PublicReadsNotClosed):
        restart_writer()


def test_the_client_lists_every_kind_through_the_relative_links(data: Path) -> None:
    from .test_client import _service_on_app  # pyright: ignore[reportPrivateUsage]

    service = _service_on_app(TestClient(app))

    assert [link["id"] for link in service.datasets()] == [
        "rasters/rain",
        "tables/rain_districts",
        "vectors/districts",
    ]


@pytest.mark.parametrize("failing_step", ["readme", "style"])
def test_a_collection_that_cannot_be_described_leaves_no_link_to_it(
    data: Path, monkeypatch: pytest.MonkeyPatch, failing_step: str
) -> None:
    """The only vector collection fails, so no vector sub-catalog is written, and nothing links to either."""
    from open_geo_service.stac import documents

    describe = documents.collection_readme

    def failing(kind: layout.Kind, dataset_id: str, request: Any) -> str:
        if dataset_id == "districts":
            raise ValueError("an unreadable footer")
        return describe(kind, dataset_id, request)

    def no_style(dataset_id: str, tiles_url: str) -> Any:
        raise HTTPException(status_code=404, detail="its file is gone")

    if failing_step == "readme":
        monkeypatch.setattr(documents, "collection_readme", failing)
    else:
        monkeypatch.setattr(feature_services, "published_collection_style_or_404", no_style)
    catalog_files.write_catalog()
    catalog = data / "catalog"

    assert not (catalog / "vectors" / "catalog.json").exists()
    assert not (catalog / "vectors" / "districts" / "collection.json").exists()
    for path in catalog.rglob("*.md"):
        assert "vectors/districts/" not in path.read_text(), path
        assert "vectors/catalog.json" not in path.read_text(), path
    assert [finding for finding in _rashid(catalog) if finding["severity"] == "error"] == []


def test_a_raster_without_a_step_lists_its_timestamps(data: Path) -> None:
    """An openEO result saved without a period type, on uneven dates: xstac infers no step, so
    the collection lists the dates, which a client needs to step through them or count them."""
    days = pd.DatetimeIndex(["2026-01-01", "2026-01-03", "2026-02-11"])
    cube = xr.Dataset(
        {"precip": (("t", "y", "x"), np.ones((3, 2, 2), dtype="float32"))},
        coords={"t": days, "y": [1.5, 0.5], "x": [10.5, 11.5]},
    )
    store = layout.raster_store("events")
    downloader.write_to_icechunk_store(cube, store, commit_message="test")
    ingestion_services.register_artifact_record(
        ArtifactRecord(
            artifact_id="e1",
            dataset_id="events",
            dataset_name="Events",
            variable="precip",
            format=ArtifactFormat.ICECHUNK,
            path=str(store),
            asset_paths=[str(store)],
            variables=["precip"],
            request_scope=ArtifactRequestScope(),
            coverage=ArtifactCoverage(
                temporal=CoverageTemporal(start="2026-01-01", end="2026-02-11"),
                spatial=CoverageSpatial(xmin=10.0, ymin=0.0, xmax=12.0, ymax=2.0),
            ),
            created_at=datetime(2026, 2, 11, tzinfo=UTC),
            publication=ArtifactPublication(status=PublicationStatus.PUBLISHED, collection_id="events"),
        ),
        publish=True,
    )

    time = json.loads((data / "catalog" / "rasters" / "events" / "collection.json").read_text())["cube:dimensions"]["t"]
    assert not time.get("step")
    assert [value[:10] for value in time["values"]] == ["2026-01-01", "2026-01-03", "2026-02-11"]
    # A regular cadence is described by its step, without listing every date.
    rain = json.loads((data / "catalog" / "rasters" / "rain" / "collection.json").read_text())["cube:dimensions"]
    assert "values" not in next(dim for dim in rain.values() if dim.get("type") == "temporal")
