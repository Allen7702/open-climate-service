"""Where clients read a published dataset's files: from the bucket when anyone may, else GeoService (CLIM-2083).

With `storage.public_reads`, the catalog writer keeps the bucket policy open to reads of every
published dataset anyone may read (`storage/bucket_policy.py`). With `storage.public_url`, where
clients read the bucket's `catalog/` from, the API also points them there for those datasets. A
file's address is `public_url` followed by its key in `catalog/`, so a document read from there
resolves its relative links in the bucket too.
"""

from __future__ import annotations

from collections.abc import Iterable
from pathlib import Path
from typing import Any

from open_geo_service import storage
from open_geo_service.auth.tokens import ANONYMOUS, auth_required_for_read
from open_geo_service.features import tiles
from open_geo_service.ingestions import access
from open_geo_service.ingestions.schemas import ArtifactFormat, ArtifactRecord
from open_geo_service.shared import layout
from open_geo_service.stac import portolan

# The datasets the bucket lets anyone read and holds the written documents of, by the writer's
# last catalog write; none after the bucket refused the policy. Of those, the ones whose style is
# written there: a new feature collection's first write comes before its tiles, and has none.
_open: frozenset[str] = frozenset()
_styled: frozenset[str] = frozenset()


def readable_by_anyone(dataset_id: str) -> bool:
    """Whether a caller who has not signed in may read the dataset: those the bucket policy opens."""
    return not auth_required_for_read() and access.refusal(dataset_id, ANONYMOUS) is None


def record_open(dataset_ids: Iterable[str], styled: Iterable[str]) -> None:
    """Note the datasets the bucket lets anyone read, and those with a style, once their documents are written there."""
    global _open, _styled
    _open = frozenset(dataset_ids)
    _styled = _open & frozenset(styled)


def narrow_open(dataset_ids: Iterable[str], styled: Iterable[str]) -> None:
    """Keep only what stays open, until the catalog writer has written the documents of the rest."""
    record_open(_open & frozenset(dataset_ids), _styled & frozenset(styled))


def catalog_url(dataset_id: str) -> str | None:
    """Where `catalog/` is read from for a dataset anyone may read, with `public_url` set; else None.

    For the written catalog, which names the bucket for what its policy is about to open.
    """
    settings = storage.backend_settings()
    if settings is None or settings.public_url is None or not readable_by_anyone(dataset_id):
        return None
    return settings.public_url


def bucket_url(dataset_id: str) -> str | None:
    """Where a client reads `catalog/` from for the dataset: the bucket's address while it is open there; else None."""
    return catalog_url(dataset_id) if dataset_id in _open else None


def collection_url(kind: layout.Kind, dataset_id: str) -> str | None:
    """The dataset's `collection.json` in the bucket, for a client to read from there; else None."""
    url = bucket_url(dataset_id)
    return None if url is None else f"{url}/{layout.dataset_key(kind, dataset_id)}/collection.json"


def in_bucket(document: dict[str, Any], dataset_id: str, artifact: ArtifactRecord, base: str) -> dict[str, Any]:
    """*document*, built for a request on *base*, with its links and assets to the dataset's files in the bucket.

    Unchanged unless the bucket lets anyone read the dataset. The style is the one the catalog
    writer puts in the dataset's folder, which names its tiles in the bucket too.
    """
    url = bucket_url(dataset_id)
    if url is None:
        return document
    files = data_files(dataset_id, artifact)
    tiles_key = files.get(f"/features/{dataset_id}/data.pmtiles")
    if tiles_key is not None and dataset_id in _styled:
        files[f"/features/{dataset_id}/styles/default.json"] = style_key(layout.kind_of(artifact.format), dataset_id)

    def located(item: dict[str, Any]) -> dict[str, Any]:
        href = item.get("href")
        key = files.get(href.removeprefix(base)) if isinstance(href, str) and href.startswith(f"{base}/") else None
        return item if key is None else {**item, "href": f"{url}/{key}"}

    located_document = {**document, "links": [located(link) for link in document.get("links", [])]}
    if isinstance(document.get("assets"), dict):
        located_document["assets"] = {name: located(asset) for name, asset in document["assets"].items()}
    return located_document


def style_key(kind: layout.Kind, dataset_id: str) -> str:
    """Where in `catalog/` the catalog writer puts a feature collection's MapLibre style."""
    return f"{layout.dataset_key(kind, dataset_id)}/{portolan.STYLES}/default.json"


def data_files(dataset_id: str, artifact: ArtifactRecord) -> dict[str, str]:
    """The data routes of one dataset and the keys of the files in `catalog/` they serve.

    A file recorded outside the dataset's folder has no key, so links to it are dropped.
    """
    kind = layout.kind_of(artifact.format)
    folder = layout.dataset_dir(kind, dataset_id)
    key = layout.dataset_key(kind, dataset_id)
    files = {f"/datasets/{dataset_id}/thumbnail.png": f"{key}/thumbnail.png"}
    # A table's record names its folder, and the current file as its one asset.
    recorded = artifact.asset_paths[0] if artifact.format == ArtifactFormat.PARQUET and artifact.asset_paths else None
    raw = recorded or artifact.path
    path = Path(raw) if raw else None
    if path is None or path.parent.resolve() != folder.resolve():
        return files
    if artifact.format == ArtifactFormat.GEOPARQUET:
        files[f"/features/{dataset_id}/data.parquet"] = f"{key}/{path.name}"
        files[f"/features/{dataset_id}/data.pmtiles"] = f"{key}/{tiles.archive_path(path).name}"
    elif artifact.format == ArtifactFormat.PARQUET:
        files[f"/tables/{dataset_id}/data.parquet"] = f"{key}/{path.name}"
    elif artifact.format == ArtifactFormat.ICECHUNK:
        files[f"/icechunk/{dataset_id}/"] = f"{key}/{path.name}/"
    return files
