"""The STAC catalog written as files into `catalog/`, which `/stac` serves and any static host can.

The documents are the ones the builders make for a request, with their links rewritten for a
folder: a link between documents becomes relative, a link to a dataset's data becomes the file
beside its `collection.json`, and a link to another GeoService route is dropped, so a copied
`catalog/` is a complete catalog wherever it is hosted. What GeoService generates on request
stays absolute and is written only when `GEOSERVICE_BASE_URL` is set: the `zarr` asset and the
instance's own address as a provider. A feature collection's MapLibre style is written as a file in
its `styles/` folder, also only then, as MapLibre resolves the tiles URL in a style against the
page rather than the style, so the style names its tiles by absolute URL. For a dataset anyone may
read from the bucket (`bucket_reads.py`), that URL is in the bucket, and the style is written with
or without `GEOSERVICE_BASE_URL`. The written layout is described in `docs/data_folder_layout.md`.
"""

from __future__ import annotations

import logging
import posixpath
import re
import threading
from collections.abc import Callable, Collection
from pathlib import Path, PurePosixPath
from typing import Any

from fastapi import HTTPException
from starlette.requests import Request

from open_geo_service import storage, writer_lease
from open_geo_service.auth.tokens import auth_required_for_read
from open_geo_service.features import services as features_services
from open_geo_service.ingestions import access
from open_geo_service.ingestions import services as ingestion_services
from open_geo_service.ingestions.schemas import ArtifactRecord
from open_geo_service.shared import layout
from open_geo_service.shared.urls import absolute_base, configured_base, configured_root_path
from open_geo_service.stac import bucket_reads, documents, portolan
from open_geo_service.stac import services as stac_services
from open_geo_service.storage import bucket_policy, headers

logger = logging.getLogger(__name__)

_writing = threading.Lock()

_PLACEHOLDER_HOST = "catalog.invalid"
"""The host documents are built for when no public address is configured; never written."""


def write_catalog() -> None:
    """Rewrite every document in `catalog/` from the records, and remove those no longer published.

    Called by the writer at startup and after every change to the records, so a publish, sync or
    refresh is in the files before it returns. A collection that cannot be described is left out,
    with the links to it, and logged.
    """
    # Built and written under one lock, so of two writes the later one reads the later records.
    with _writing:
        _write()


def _write() -> None:
    sink = _CatalogSink(storage.objects())
    settings = storage.backend_settings()
    opened: set[str] = set()
    if settings is None or not settings.public_reads:
        writer_lease.ensure_held()
        written = catalog_documents()
    else:
        # Until the policy is written, any failure, such as a lost lease, may leave open a dataset
        # restricted since.
        try:
            writer_lease.ensure_held()
            written = catalog_documents()
            keys = _public_keys(written)
            opened = {PurePosixPath(key).parts[2] for key in keys if key.endswith("/")}
            # Until its documents are in the bucket, the API sends clients there only for what stays open.
            bucket_reads.narrow_open(opened, _styled(written))
            # First, so a dataset restricted since is closed even if a document then fails to write.
            allowed = bucket_policy.allow_public_reads(settings, keys)
        except Exception as exc:
            opened = set()
            bucket_reads.record_open(opened, opened)
            if isinstance(exc, bucket_policy.PublicReadsNotClosed):
                raise
            raise bucket_policy.PublicReadsNotClosed(
                f"Cannot rewrite the catalog, so the bucket policy is not updated: {exc}"
            ) from exc
        if not allowed:
            opened = set()
            bucket_reads.record_open(opened, opened)
            # Read through GeoService, so the styles name their tiles there.
            written = catalog_documents(in_bucket=opened)
    portolan.write(written, sink.documents(), sink)
    bucket_reads.record_open(opened, _styled(written))


def _styled(written: dict[str, portolan.Document]) -> set[str]:
    """The datasets whose MapLibre style is among the *written* documents."""
    return {
        parts[1]
        for parts in (PurePosixPath(key).parts for key in written)
        if parts[2:] == (portolan.STYLES, "default.json")
    }


def _public_keys(written: dict[str, portolan.Document]) -> list[str]:
    """The catalog's own documents and the folder of every dataset anyone may read, as data folder keys.

    A dataset's folder is public while the catalog has its `collection.json`, from its publication,
    and `access` lets an anonymous caller read it; nothing is while every read needs sign-in.
    """
    if auth_required_for_read():
        return []
    keys: list[str] = []
    for key in written:
        parts = PurePosixPath(key).parts
        if len(parts) <= 2:
            keys.append(f"{layout.CATALOG}/{key}")
        elif parts[2:] == ("collection.json",) and bucket_reads.readable_by_anyone(parts[1]):
            keys.append(f"{layout.CATALOG}/{parts[0]}/{parts[1]}/")
    return keys


class _CatalogSink:
    """Applies the writer's plan through the object interface, under `catalog/`, leaving unchanged documents."""

    def __init__(self, objects: storage.ObjectStore) -> None:
        self._objects = objects
        self._prefix = f"{layout.CATALOG}/"

    def put(self, key: str, content: bytes, media_type: str) -> None:  # noqa: ARG002 - a file has no media type
        try:
            if self._objects.get(self._prefix + key) == content:
                return
        except FileNotFoundError:
            pass
        self._objects.put(self._prefix + key, content)

    def delete(self, key: str) -> None:
        self._objects.delete(self._prefix + key)

    def documents(self) -> list[str]:
        """The keys of the files in the catalog, its sub-catalogs and its dataset folders, relative to it.

        A level at a time, so the chunks of an Icechunk store are never listed.
        """
        keys: list[str] = []
        folders = [layout.CATALOG]
        for _depth in range(3):
            below: list[str] = []
            for folder in folders:
                files, subfolders = self._objects.level(folder)
                keys += files
                below += subfolders
            folders = below
        for folder in folders:
            if PurePosixPath(folder).name == portolan.STYLES:
                keys += self._objects.level(folder)[0]
        return [key.removeprefix(self._prefix) for key in keys]


# Set while the files lag the records after a failed rewrite; the writer retries until one succeeds.
_behind = threading.Event()
# Why the last rewrite could not close the bucket's public reads; None once a rewrite has.
_unclosed: bucket_policy.PublicReadsNotClosed | None = None


def write_catalog_after_change() -> None:
    """`write_catalog`, logging rather than raising: the records it follows are already written.

    A failure leaves the catalog behind the records until a rewrite succeeds: the next records
    write, or the writer's retry (`retry_catalog_if_behind`). Until then no replaced version of a
    vector or table dataset is removed, as the catalog may still advertise it. A caller that must
    not report success while the bucket may still let anyone read a dataset the records restrict
    asks `require_public_reads_closed` after it.
    """
    global _unclosed
    # The flag is set under the write's lock, so it follows the last write, not the last to finish.
    with _writing:
        try:
            _write()
        except Exception as exc:
            _behind.set()
            _unclosed = exc if isinstance(exc, bucket_policy.PublicReadsNotClosed) else None
            logger.exception("Could not rewrite the STAC catalog in the data folder; retrying")
        else:
            _behind.clear()
            _unclosed = None


def require_public_reads_closed() -> None:
    """Raise :class:`bucket_policy.PublicReadsNotClosed` if the last rewrite could not close the bucket's public reads.

    For the access route and the writer's start; a records write only logs it, as its record is
    already written.
    """
    unclosed = _unclosed
    if unclosed is not None:
        raise unclosed


def catalog_behind() -> bool:
    """Whether the last rewrite of the catalog failed, so its files may name versions the records replaced."""
    return _behind.is_set()


def retry_catalog_if_behind() -> None:
    """Rewrite the catalog if the last rewrite failed. Run periodically by the writer."""
    if _behind.is_set():
        write_catalog_after_change()


def catalog_documents(in_bucket: Collection[str] | None = None) -> dict[str, portolan.Document]:
    """Every document of the catalog, keyed by its path in `catalog/`, from one reading of the records.

    Written for every reader alike, so read as the instance: it lists a restricted dataset, marked
    as needing sign-in, and `served_file` serves its folder to its readers only. A feature
    collection's style names its tiles in the bucket when anyone may read it there, or only for the
    datasets in *in_bucket* when given.
    """
    with (
        access.reading_as(None),
        ingestion_services.reading_published_records(stac_services._eligible_artifacts_by_dataset()) as published,
    ):
        return _catalog_documents(published, in_bucket)


def _catalog_documents(
    published: dict[str, ArtifactRecord], in_bucket: Collection[str] | None
) -> dict[str, portolan.Document]:
    request = _catalog_request()
    base = absolute_base(request)
    built: dict[str, portolan.Document] = {}
    styles: dict[str, portolan.Document] = {}  # written as built: MapLibre styles, not STAC
    files: dict[str, str] = {}
    described: dict[str, ArtifactRecord] = {}
    for dataset_id, artifact in published.items():
        kind = layout.kind_of(artifact.format)
        folder = layout.dataset_key(kind, dataset_id)
        style_key = bucket_reads.style_key(kind, dataset_id)
        try:
            collection = stac_services.build_collection_for_artifact(dataset_id, artifact, request)
            readme = documents.collection_readme(kind, dataset_id, request)
            agents = documents.collection_agents(kind, dataset_id, request)
            data_files = bucket_reads.data_files(dataset_id, artifact)
            assets = collection.get("assets")
            # Not for tiles outside the dataset's folder, which the catalog does not hold.
            tiles_key = data_files.get(f"/features/{dataset_id}/data.pmtiles")
            # In the bucket for a dataset anyone may read, as its readers read the style from there.
            bucket = bucket_reads.catalog_url(dataset_id) if in_bucket is None or dataset_id in in_bucket else None
            if (bucket or configured_base()) and isinstance(assets, dict) and "style" in assets and tiles_key:
                tiles_url = f"{bucket}/{tiles_key}" if bucket else f"{base}/stac/{tiles_key}"
                styles[style_key] = features_services.published_collection_style_or_404(dataset_id, tiles_url)
                data_files[f"/features/{dataset_id}/styles/default.json"] = style_key
        except Exception:
            logger.exception("Could not describe '%s' for the catalog; leaving it out", folder)
            continue
        built |= {f"{folder}/collection.json": collection, f"{folder}/README.md": readme, f"{folder}/AGENTS.md": agents}
        files |= data_files
        described[dataset_id] = artifact
    # Only kinds with a collection written, so no sub-catalog is empty.
    for kind in stac_services.published_kinds(described):
        built |= {
            f"{kind.value}/catalog.json": stac_services.build_subcatalog(kind, request),
            f"{kind.value}/README.md": documents.subcatalog_readme(kind, request),
            f"{kind.value}/AGENTS.md": documents.subcatalog_agents(kind, request),
        }
    built |= {
        "catalog.json": stac_services.build_catalog(request),
        "README.md": documents.catalog_readme(request),
        "AGENTS.md": documents.catalog_agents(request),
    }
    written = set(built) | set(styles)
    return {
        key: _localized_markdown(document, key, base, files, written)
        if isinstance(document, str)
        else _localized_json(dict(document), key, base, files, written)
        for key, document in built.items()
    } | styles


def _catalog_request() -> Request:
    """A request for the instance's public address, or for a placeholder host when none is configured.

    Under the configured `ROOT_PATH`, as uvicorn serves the app, so an origin-only address gains
    the same prefix a request-built URL has.
    """
    return Request(
        {
            "type": "http",
            "scheme": "https",
            "server": (_PLACEHOLDER_HOST, 443),
            "path": "/",
            "root_path": configured_root_path(),
            "query_string": b"",
            "headers": [(b"host", _PLACEHOLDER_HOST.encode())],
        }
    )


def _localizer(key: str, base: str, files: dict[str, str], written: set[str]) -> Callable[[str], str | None]:
    """Where an href of the document at *key* points in the catalog, relative to it; None to drop it.

    The configured address stays absolute for the routes a static host cannot serve, and, while
    the bucket is open to public reads, for another dataset's files that only its readers may read.
    """
    here = posixpath.dirname(key) or "."
    keep_base = bool(configured_base())
    settings = storage.backend_settings()
    # Read from the bucket, a relative link to a restricted dataset reaches a 403 that no sign-in
    # opens, so it names the dataset on the instance instead, which knows its readers.
    bucket_is_public = settings is not None and settings.public_reads and not auth_required_for_read()

    def behind_sign_in(target: str) -> bool:
        folder = PurePosixPath(target).parts[:3]
        return (
            len(folder) == 3
            and PurePosixPath(here).parts[:2] != folder[:2]
            and not bucket_reads.readable_by_anyone(folder[1])
        )

    def localize(href: str) -> str | None:
        if not href.startswith(f"{base}/") and href != base:
            return href  # relative already, or on another host
        route, hash_, fragment = href.removeprefix(base).partition("#")
        target = route.removeprefix("/stac/") if route.startswith("/stac/") else files.get(route)
        if target is None:
            return href if keep_base and _served_by_the_instance_only(route) else None
        # A document left out of the catalog stays relative, so the callers drop the link to it.
        written_or_file = not target.endswith(".json") or target in written
        if keep_base and bucket_is_public and written_or_file and behind_sign_in(target):
            return f"{base}/stac/{target}{hash_}{fragment}"
        relative = posixpath.relpath(target.rstrip("/"), here) + ("/" if target.endswith("/") else "")
        return ("" if relative.startswith("..") else "./") + relative + hash_ + fragment

    return localize


def _served_by_the_instance_only(route: str) -> bool:
    """The routes a written document may name with the configured address: generated on request.

    Zarr, translated from Icechunk, and the instance itself, as a provider.
    """
    return route.startswith("/zarr/") or route in ("", "/")


def _localized_json(
    document: dict[str, Any], key: str, base: str, files: dict[str, str], written: set[str]
) -> dict[str, Any]:
    localize = _localizer(key, base, files, written)
    here = posixpath.dirname(key)
    links: list[dict[str, Any]] = []
    for link in document.get("links", []):
        href = localize(str(link.get("href", "")))
        # No `self`: a document in a folder is wherever it is read from (PORTO-CORE-081).
        if link.get("rel") == "self" or href is None:
            continue
        if (
            href.endswith(".json")
            and "://" not in href
            and posixpath.normpath(posixpath.join(here, href)) not in written
        ):
            continue  # a collection left out of the catalog, or an input that is not published
        links.append({**link, "href": href})
    document["links"] = links
    if isinstance(document.get("assets"), dict):
        assets: dict[str, Any] = {}
        for name, asset in document["assets"].items():
            href = localize(str(asset.get("href", "")))
            if href is not None:
                assets[name] = {**asset, "href": href}
        document["assets"] = assets
        if isinstance(document.get("renders"), dict):
            _drop_renders_of_missing_assets(document)
    if isinstance(document.get("providers"), list):
        document["providers"] = [_provider(provider, localize) for provider in document["providers"]]
    return document


def _drop_renders_of_missing_assets(document: dict[str, Any]) -> None:
    """Leave out a render whose assets were not written, such as one drawing the `zarr` asset."""
    renders = {
        name: render
        for name, render in document["renders"].items()
        if all(asset in document["assets"] for asset in render.get("assets", []))
    }
    if renders:
        document["renders"] = renders
        return
    del document["renders"]
    document["stac_extensions"] = [
        ext for ext in document.get("stac_extensions", []) if ext != stac_services.RENDER_EXTENSION
    ]


def _provider(provider: dict[str, Any], localize: Callable[[str], str | None]) -> dict[str, Any]:
    url = provider.get("url")
    if not isinstance(url, str):
        return provider
    localized = localize(url)
    if localized is None:
        return {name: value for name, value in provider.items() if name != "url"}
    return {**provider, "url": localized}


def _localized_markdown(text: str, key: str, base: str, files: dict[str, str], written: set[str]) -> str:
    """*text* with every URL on the instance localized, and the instance's own address left out without one.

    A line linking a document that is not written, a collection left out, is dropped, as its JSON link is.
    """
    localize = _localizer(key, base, files, written)

    def replace(match: re.Match[str]) -> str:
        # Punctuation that ends the sentence a URL closes is not part of it.
        url = match.group(0).rstrip(".,:;")
        localized = localize(url)
        shown = localized if localized is not None else url.removeprefix(base) or "/"
        return shown + match.group(0)[len(url) :]

    localized = re.sub(re.escape(base) + r"(?:/[^\s)\"'`<>]*)?", replace, text)
    here = posixpath.dirname(key)

    def missing(target: str) -> bool:
        in_folder = target.endswith(".json") and "://" not in target
        return in_folder and posixpath.normpath(posixpath.join(here, target)) not in written

    lines = localized.split("\n")
    kept = "\n".join(line for line in lines if not any(missing(t) for t in re.findall(r"\]\(([^)\s]+)\)", line)))
    if re.search(r"[\"'](?:\./|\.\./)", kept):
        # A path in a code example is opened by the reader's code, which does not know where this file came from.
        kept = kept.rstrip("\n") + f"\n\n{RELATIVE_PATHS_NOTE}\n"
    return kept


RELATIVE_PATHS_NOTE = (
    "Paths in the examples are relative to this file: run them in its folder, "
    "or join them to the URL this file was read from."
)


def served_file(path: str) -> tuple[Path, str]:
    """The file at *path* in `catalog/` and its media type, or 404, as a static host of the folder serves it.

    Except that a dataset folder is served only once the catalog has its `collection.json`, which
    is written for a published dataset only: not an openEO result saved with `publish: false`, nor
    a store's write branch before its first publication (`docs/data_folder_layout.md`). That is a
    file check, so a store reader's request per chunk does not read the records.
    """
    # Checked on the path as given rather than resolved, so a folder that is a symlink to another
    # disk is served; a `..` segment is what could leave the folder.
    parts = PurePosixPath(path).parts
    target = layout.catalog_root().joinpath(*parts)
    if path.startswith("/") or "\\" in path or ".." in parts:
        raise HTTPException(status_code=404, detail=f"No file '{path}' in the catalog")
    if len(parts) > 2:
        # A restricted dataset's folder is served to its readers only (`access.py`).
        access.require_readable(parts[1])
    unpublished = len(parts) > 2 and not storage.exists(layout.catalog_root().joinpath(*parts[:2], "collection.json"))
    if unpublished or not storage.exists(target):
        raise HTTPException(status_code=404, detail=f"No file '{path}' in the catalog")
    return target, headers.media_type(path)
