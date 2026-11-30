"""Where GeoService's data lives: the one way into the data folder's `catalog/`.

Every Icechunk repository is opened, created or looked for through `storage.icechunk`, every record, data file and
derived file is written through the object interface (:class:`ObjectStore`), feature collection and
table files are found, measured and served through the functions here, and Parquet is read by
key through :func:`parquet_filesystem`, so a backend is chosen in one place: the local data
folder (`local`), or an S3-compatible bucket (`s3`) with `storage.backend: s3`. Only `catalog/`
moves to the backend; the writer's own state stays in the data folder on the local disk. Nothing
here may rely on renaming, which object storage does not have. The boundary is explained in
docs/data_folder_layout.md.
"""

from __future__ import annotations

import functools
import os
from collections.abc import Iterator
from pathlib import Path, PurePosixPath
from typing import Protocol

import pyarrow.fs
from fastapi.responses import FileResponse
from starlette.responses import Response

from open_geo_service import config as api_config
from open_geo_service.storage import s3
from open_geo_service.storage.icechunk import (
    icechunk_storage,
    open_or_create_repository,
    open_repository,
    repository_exists,
)
from open_geo_service.storage.local import Listed, Objects

__all__ = [
    "Listed",
    "ObjectStore",
    "Objects",
    "backend_settings",
    "exists",
    "file_response",
    "files",
    "folders",
    "icechunk_storage",
    "key",
    "local_file",
    "locate",
    "objects",
    "open_or_create_repository",
    "open_repository",
    "parquet_filesystem",
    "read",
    "remove",
    "repository_exists",
    "scan",
    "size",
    "stat",
    "write_file",
    "write_state",
]


class ObjectStore(Protocol):
    """The object interface of one backend, by keys relative to the data folder (`catalog/vectors/a/a.parquet`)."""

    root: Path

    def path(self, key: str) -> Path: ...
    def put(self, key: str, data: bytes, *, create: bool = False) -> None: ...
    def put_file(self, key: str, source: Path) -> None: ...
    def stat(self, key: str) -> Listed | None: ...
    def get(self, key: str) -> bytes: ...
    def delete(self, key: str) -> None: ...
    def scan(self, prefix: str) -> Iterator[Listed]: ...
    def level(self, prefix: str) -> tuple[list[str], list[str]]: ...


def backend_settings() -> s3.S3Settings | None:
    """The bucket `catalog/` is in, or None when it is in the data folder on the local disk."""
    block = api_config.get_storage()
    backend = block.get("backend", "local")
    if backend == "local":
        if set(block) - {"backend"}:
            raise ValueError("storage in GEOSERVICE_CONFIG takes no other keys for the local backend")
        return None
    if backend == "s3":
        return s3.S3Settings.from_config(block)
    raise ValueError(f"storage.backend in GEOSERVICE_CONFIG must be local or s3, got '{backend}'")


def objects() -> ObjectStore:
    """The objects of `catalog/`, on the configured backend; on the local disk staged in `tmp/` (`layout.STAGING`)."""
    root = api_config.get_data_root()
    settings = backend_settings()
    return _local_objects(root) if settings is None else _s3_objects(root, settings)


def _local_objects(root: Path) -> Objects:
    from open_geo_service.shared import layout

    return _objects_at(root, layout.STAGING)


@functools.cache
def _objects_at(root: Path, staging: str) -> Objects:
    # One per data folder, so a read does not build obstore's store again.
    return Objects(root, staging=root / staging)


@functools.cache
def _s3_objects(root: Path, settings: s3.S3Settings) -> s3.S3Objects:
    return s3.S3Objects(root, settings)


def locate(path: Path | str) -> tuple[ObjectStore, str]:
    """The objects holding *path*, a file in the data folder, and its key there.

    For a caller that still addresses files by path. A path in `catalog/` is on the configured
    backend, any other on the local disk. A path outside the data folder is refused: object
    storage has nothing else.
    """
    from open_geo_service.shared import layout

    root = api_config.get_data_root()
    # As written first, so a folder of `catalog/` that is a link to another disk stays in it;
    # then resolved, for a path through a link to the data folder itself.
    written = (Path(os.path.abspath(path)), Path(os.path.abspath(root)))
    for candidate, base in (written, (Path(path).resolve(), root.resolve())):
        if candidate.is_relative_to(base):
            at = candidate.relative_to(base).as_posix()
            in_catalog = at == layout.CATALOG or at.startswith(f"{layout.CATALOG}/")
            return (objects() if in_catalog else _local_objects(root)), at
    raise ValueError(f"'{path}' is not in the data folder")


def key(path: Path | str) -> str:
    """The key of *path*, a file in the data folder (`locate`)."""
    return locate(path)[1]


def stat(path: Path | str) -> Listed | None:
    """The file stored at *path*, its size and when it was last written, or None when there is none (`locate`)."""
    store, at = locate(path)
    return store.stat(at)


def size(path: Path | str) -> int | None:
    """The bytes stored at *path*, or None when there is no file (`locate`)."""
    found = stat(path)
    return found.size if found is not None else None


def exists(path: Path | str) -> bool:
    """Whether a file is stored at *path* (`locate`)."""
    return stat(path) is not None


def read(path: Path | str) -> bytes:
    """The bytes stored at *path*; `FileNotFoundError` when there are none (`locate`)."""
    store, at = locate(path)
    return store.get(at)


def files(folder: Path, suffix: str) -> list[Path]:
    """The files directly in *folder* whose names end in *suffix*, sorted (`locate`)."""
    store, prefix = locate(folder)
    keys, _folders = store.level(prefix)
    return sorted(store.path(found) for found in keys if found.endswith(suffix))


def folders(folder: Path) -> list[Path]:
    """The folders directly in *folder*, sorted (`locate`)."""
    store, prefix = locate(folder)
    _keys, found = store.level(prefix)
    return sorted(store.path(sub.rstrip("/")) for sub in found)


def scan(folder: Path) -> list[Listed]:
    """Every file under *folder*, at any depth (`locate`)."""
    store, prefix = locate(folder)
    return list(store.scan(prefix))


def file_response(
    path: Path | str, *, media_type: str, filename: str | None = None, headers: dict[str, str] | None = None
) -> Response:
    """A response serving the file at *path*, answering range requests (`locate`)."""
    store, at = locate(path)
    if isinstance(store, s3.S3Objects):
        return store.response(at, media_type=media_type, filename=filename, headers=headers)
    return FileResponse(store.path(at), media_type=media_type, filename=filename, headers=headers)


def local_file(path: Path, folder: Path) -> Path:
    """*path* as a file on the local disk, for a reader that takes only a file name (`locate`).

    On the local backend that is *path* itself; on S3 the object is downloaded into *folder*,
    which the caller removes.
    """
    store, at = locate(path)
    if not isinstance(store, s3.S3Objects):
        return store.path(at)
    copy = folder / PurePosixPath(at).name
    copy.write_bytes(store.get(at))
    return copy


def write_state(path: Path, data: bytes) -> None:
    """Write *data* at *path*, a file of the writer's own state such as the records, flushed to disk.

    The writer's state stays on the writer's disk, wherever `catalog/` is (docs/data_folder_layout.md),
    so *path* is any local file rather than a key in the data folder.
    """
    from open_geo_service.shared import layout

    Objects(path.parent, staging=layout.staging_dir()).put(path.name, data)


def write_file(path: Path, source: Path) -> None:
    """Move the staged file *source* to *path* through the object interface (`locate`)."""
    store, key = locate(path)
    store.put_file(key, source)


def remove(path: Path) -> None:
    """Remove *path* through the object interface (`locate`); nothing happens when it is gone."""
    store, key = locate(path)
    store.delete(key)


def parquet_filesystem() -> pyarrow.fs.FileSystem:
    """The filesystem Parquet files are read from, by their keys (`key`), on the configured backend."""
    settings = backend_settings()
    if settings is not None:
        return s3.parquet_filesystem(settings)
    return pyarrow.fs.SubTreeFileSystem(str(api_config.get_data_root().resolve()), pyarrow.fs.LocalFileSystem())
