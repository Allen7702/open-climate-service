"""The object interface every record, data file and derived file is written through."""

from __future__ import annotations

import errno
import os
import socket
import stat
import threading
import time
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.parquet as pq
import pytest
import xarray as xr
from fastapi.testclient import TestClient

from open_geo_service import storage
from open_geo_service.data_manager.services import downloader
from open_geo_service.features import services as feature_services
from open_geo_service.features import store as feature_store
from open_geo_service.ingestions import services as ingestion_services
from open_geo_service.main import app
from open_geo_service.shared import layout
from open_geo_service.stac import catalog_files
from open_geo_service.storage import local as storage_local
from open_geo_service.tables import store as table_store

from .test_catalog_files import DISTRICTS, _box, write_one_of_each


def test_a_put_is_whole_flushed_and_create_refuses_an_existing_key(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "data"
    objects = storage.Objects(root, staging=root / "tmp")
    files: list[int] = []
    folders: list[Path] = []
    fsync, flush_folder = os.fsync, storage_local._flush_folder
    monkeypatch.setattr(storage_local.os, "fsync", lambda descriptor: files.append(descriptor) or fsync(descriptor))
    monkeypatch.setattr(storage_local, "_flush_folder", lambda folder: folders.append(folder) or flush_folder(folder))

    objects.put("catalog/a/collection.json", b"{}")

    assert objects.get("catalog/a/collection.json") == b"{}"
    assert list((root / "tmp").iterdir()) == [], "nothing staged is left behind"
    if os.name != "nt":
        # The file, then every folder from its own up to the root, before the put returns.
        assert folders == [root / "catalog" / "a", root / "catalog", root]
        assert len(files) == 1 + len(folders), "the file itself, and each folder"
        objects.path("catalog/a/collection.json").chmod(0o640)
        objects.put("catalog/a/collection.json", b"{ }")
        assert stat.S_IMODE(objects.path("catalog/a/collection.json").stat().st_mode) == 0o640, (
            "a replace keeps its mode"
        )
    else:
        objects.put("catalog/a/collection.json", b"{ }")
    with pytest.raises(FileExistsError):
        objects.put("catalog/a/collection.json", b"[]", create=True)

    assert objects.get("catalog/a/collection.json") == b"{ }"

    # With catalog/ on another filesystem than the staging folder, as a mount or a symlinked disk.
    replace = storage_local.replace_file

    def across(source: str | Path, target: Path) -> None:
        if Path(source).parent != target.parent:
            raise OSError(errno.EXDEV, "Invalid cross-device link")
        replace(source, target)

    monkeypatch.setattr(storage_local, "replace_file", across)
    objects.put("catalog/a/collection.json", b"{  }")
    assert objects.get("catalog/a/collection.json") == b"{  }"
    assert sorted(p.name for p in objects.path("catalog/a").iterdir()) == ["collection.json"], "nothing left beside it"
    assert [listed.key for listed in objects.scan("catalog")] == ["catalog/a/collection.json"]


def test_a_write_stopped_between_file_and_record_is_removed_at_the_writers_next_start(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, restart_writer: Callable[[], None]
) -> None:
    data = tmp_path / "data"
    write_one_of_each(data, monkeypatch)
    (replaced,) = [Path(str(r.path)) for r in ingestion_services._load_records() if r.dataset_id == "districts"]
    feature_services.refresh_feature_collection(
        template=DISTRICTS, features={"type": "FeatureCollection", "features": [_box("D1")]}
    )
    records = {record.dataset_id: record for record in ingestion_services._load_records()}
    districts = Path(str(records["districts"].path))
    table = Path(records["rain_districts"].asset_paths[0])

    # The first half of each write, the file, with no record after it: what a process stopped
    # between the two leaves. Made to look newer than the files the records name: no file time is read.
    stopped_vector, _count, _geometry = feature_store.write_feature_collection(
        dataset_id="districts",
        features={"type": "FeatureCollection", "features": [_box("D2")]},
        id_property="orgUnitCode",
    )
    stopped_table = table_store._write_file(
        layout.dataset_dir(layout.Kind.TABLE, "rain_districts"), pq.read_table(table), datetime.now(UTC)
    )
    for path in (districts, table, replaced):
        os.utime(path, (time.time() - 86400, time.time() - 86400))
    # A first write stopped the same way, in a folder no record names at all: left, as the
    # records may be what is missing.
    unrecorded, _count, _geometry = feature_store.write_feature_collection(
        dataset_id="regions",
        features={"type": "FeatureCollection", "features": [_box("R1")]},
        id_property="orgUnitCode",
    )

    restart_writer()

    assert not stopped_vector.exists() and not stopped_table.exists()
    assert unrecorded.exists(), "a folder no record names is left alone"
    assert replaced.exists(), "a file the record lists as replaced stays for its grace period"
    assert districts.exists() and table.exists(), "the files the records name stay"
    assert TestClient(app).get("/features/districts/data.parquet").status_code == 200

    # Without the records, as when `catalog/` is restored before them, no file is removed.
    index = ingestion_services.ARTIFACTS_INDEX_PATH
    index.rename(index.with_suffix(".away"))
    files = sorted((data / "catalog").rglob("*.p*"))
    restart_writer()
    assert sorted((data / "catalog").rglob("*.p*")) == files


def test_a_create_only_put_has_one_winner_among_writers_racing_for_a_key(
    storage_backend: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """On a bucket the server decides it with a conditional write, as Icechunk and the writer lease rely on."""
    monkeypatch.setattr(storage.api_config, "get_data_root", lambda: tmp_path)
    objects, key = storage.locate(tmp_path / "catalog" / "vectors" / "a" / "a.parquet")
    start = threading.Barrier(8)
    won: list[int] = []

    def put(writer: int) -> None:
        start.wait()
        try:
            objects.put(key, str(writer).encode(), create=True)
            won.append(writer)
        except FileExistsError:
            pass

    threads = [threading.Thread(target=put, args=(writer,)) for writer in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert len(won) == 1
    assert objects.get(key) == str(won[0]).encode(), "the stored bytes are the winner's"


def test_an_unreachable_bucket_fails_each_write_within_seconds(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """A server that accepts connections and never answers: ingest, catalog and feature writes fail, not hang."""
    silent = socket.socket()
    silent.bind(("127.0.0.1", 0))
    silent.listen(64)
    data = tmp_path / "data"
    monkeypatch.setattr(storage.api_config, "get_data_root", lambda: data)
    monkeypatch.setattr(ingestion_services, "ARTIFACTS_DIR", data / "artifacts")
    monkeypatch.setattr(ingestion_services, "ARTIFACTS_INDEX_PATH", data / "artifacts" / "records.json")
    block = {
        "backend": "s3",
        "bucket": "unreachable",
        "endpoint": f"http://127.0.0.1:{silent.getsockname()[1]}",
        "region": "us-east-1",
        "access_key_id": "key",
        "secret_access_key": "secret",
        "connect_timeout_seconds": 1,
        "timeout_seconds": 1,
        "retries": 1,
    }
    monkeypatch.setattr(storage.api_config, "get_storage", lambda: block)
    cube = xr.Dataset(
        {"precip": (("t", "y", "x"), np.ones((1, 2, 2), dtype="float32"))},
        coords={"t": pd.date_range("2026-01-01", periods=1, freq="D"), "y": [1.5, 0.5], "x": [10.5, 11.5]},
    )
    writes: dict[str, Callable[[], object]] = {
        "ingest": lambda: downloader.write_to_icechunk_store(cube, layout.raster_store("rain"), commit_message="test"),
        "catalog": catalog_files.write_catalog,
        # Not "no repository", which would drop a pending collection of a store that is there.
        "store lookup": lambda: storage.repository_exists(layout.raster_store("rain")),
        "parquet read": lambda: pq.read_schema("catalog/vectors/d/d.parquet", filesystem=storage.parquet_filesystem()),
        "feature": lambda: feature_services.refresh_feature_collection(
            template=DISTRICTS, features={"type": "FeatureCollection", "features": [_box("D1")]}
        ),
    }
    try:
        for name, write in writes.items():
            started = time.monotonic()
            with pytest.raises(Exception) as raised:  # noqa: B017, PT011 - each client raises its own
                write()
            assert time.monotonic() - started < 15, (name, raised.value)
    finally:
        silent.close()


def test_a_storage_block_that_cannot_reach_a_bucket_is_refused_naming_the_key(monkeypatch: pytest.MonkeyPatch) -> None:
    for block, message in [
        ({"backend": "s3"}, "storage.bucket"),
        ({"backend": "s3", "bucket": "b", "endpoint": "s3.example.org"}, "storage.endpoint"),
        ({"backend": "s3", "bucket": "b", "access_key_id": "only-the-id"}, "access_key_id and secret_access_key"),
        ({"backend": "s3", "bucket": "b", "buckett": "typo"}, "unknown keys for the s3 backend: buckett"),
        ({"backend": "s3", "bucket": "b", "public_url": "https://cdn.example.org"}, "needs public_reads: true"),
        ({"backend": "s3", "bucket": "b", "public_reads": True, "public_url": "cdn.example.org"}, "storage.public_url"),
        ({"backend": "local", "bucket": "b"}, "no other keys for the local backend"),
        ({"backend": "azure"}, "must be local or s3"),
    ]:
        monkeypatch.setattr(storage.api_config, "get_storage", lambda block=block: block)
        # At startup, by a writer and a read-only server alike, rather than by the first request.
        for read_only in (False, True):
            monkeypatch.setattr(storage.api_config, "is_read_only", lambda read_only=read_only: read_only)
            with pytest.raises(ValueError, match=message), TestClient(app):
                pass
        # Not taken for a store outside the data folder, which would open it on the local disk.
        with pytest.raises(ValueError, match=message):
            storage.icechunk_storage(storage.api_config.get_data_root() / "catalog" / "rasters" / "a" / "a.icechunk")
