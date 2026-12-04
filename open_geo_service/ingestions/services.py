"""Services for ingestion, dataset persistence, and publication metadata."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import mimetypes
import os
import threading
from collections.abc import AsyncIterator, Callable, Coroutine, Generator, Iterator, Mapping, Sequence, Set
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Protocol, TypeVar, cast
from uuid import uuid4

from fastapi import HTTPException
from fastapi.responses import JSONResponse
from pydantic import ValidationError
from starlette.responses import Response
from zarr.abc.store import ByteRequest, RangeByteRequest
from zarr.core.buffer import default_buffer_prototype
from zarr.core.sync import sync as zarr_sync

from open_geo_service import config as api_config
from open_geo_service import storage, writer_lease
from open_geo_service.data_accessor.services.accessor import get_data_coverage_for_paths
from open_geo_service.data_manager.services import downloader
from open_geo_service.data_registry.services import datasets as registry_datasets
from open_geo_service.extents.services import get_extent
from open_geo_service.features import templates as feature_templates
from open_geo_service.ingestions import access
from open_geo_service.ingestions.artifact_paths import decode_record_paths, encode_record_paths
from open_geo_service.ingestions.schemas import (
    ArtifactCoverage,
    ArtifactFormat,
    ArtifactListResponse,
    ArtifactPublication,
    ArtifactRecord,
    ArtifactRequestScope,
    ArtifactStatistics,
    ArtifactVersion,
    CoverageSpatial,
    CoverageTemporal,
    DatasetAccessLink,
    DatasetDetailRecord,
    DatasetInput,
    DatasetItemType,
    DatasetListResponse,
    DatasetProvenance,
    DatasetProvider,
    DatasetPublication,
    DatasetRecord,
    DatasetVersionRecord,
    FeatureDetail,
    IngestionListResponse,
    IngestionResponse,
    ProvisionalPeriod,
    PublicationStatus,
    ReplacedFile,
    RestrictedDataset,
    SyncAction,
    SyncDetail,
    SyncKind,
    SyncResponse,
    canonical_feature_crs,
    parse_declared_artifact_version,
)
from open_geo_service.ingestions.sync_engine import SyncConfigurationError, plan_sync, run_sync
from open_geo_service.publications.services import managed_dataset_id_for, publish_artifact
from open_geo_service.shared import layout
from open_geo_service.shared.branches import PUBLISHED_BRANCH, WRITE_BRANCH
from open_geo_service.shared.compute import get_job_slots
from open_geo_service.shared.crs import transform_bbox
from open_geo_service.shared.licences import DatasetLicence, declared_providers
from open_geo_service.shared.persistence import exclusive_lock, index_lock
from open_geo_service.shared.provisional import provisional_periods, refresh_after_from_template
from open_geo_service.shared.raster_contract import TIME_ALIASES
from open_geo_service.shared.statistics import measure_statistics
from open_geo_service.shared.storage_size import stored_bytes
from open_geo_service.shared.thumbnails import write_dataset_thumbnail
from open_geo_service.shared.time import (
    datetime_to_period_string,
    dekad_start,
    has_calendar_periods,
    next_period_string,
    normalize_period_string,
    utc_now,
    utc_today,
)
from open_geo_service.shared.urls import path_segment as _segment
from open_geo_service.storage import headers
from open_geo_service.streaming.orchestrator import run_static_ingest_sync, run_streaming_ingest_sync
from open_geo_service.streaming.protocol import IngestionPlugin, StaticIngestionPlugin, close_ingestion_plugin
from open_geo_service.streaming.store import (
    adopt_write_branch,
    expire_replaced_snapshots,
    is_store_empty,
    needs_adoption,
    publish_snapshot,
    published_snapshot,
    read_committed_period_ids_ordered,
    read_fetched_at,
    read_snapshot,
    seal_version,
)

logger = logging.getLogger(__name__)
MutationResult = TypeVar("MutationResult")
StoreResult = TypeVar("StoreResult")


class StoreWriteLock:
    """Exclusive writer lock for one Icechunk store.

    Two writes to one store would make Icechunk reject one commit as a conflict. The writer
    lease keeps every process but the instance's writer out (`writer_lease.py`), so two writes
    can only meet inside the writer, as two threads, and a thread lock is all this needs.
    """

    def __init__(self) -> None:
        self._thread_lock = threading.Lock()

    def acquire(self, blocking: bool = True) -> bool:
        """Take the lock; with ``blocking=False`` return False at once when another write holds it.

        Raises `WriterLeaseHeld` when another process is the instance's writer: one that holds
        no lease, such as a script, takes it here, so it cannot write beside the server.
        """
        writer_lease.ensure_held()
        return self._thread_lock.acquire(blocking=blocking)

    def release(self) -> None:
        self._thread_lock.release()


_store_locks: dict[str, StoreWriteLock] = {}
_store_locks_mutex = threading.Lock()

# Consolidated zarr metadata cache: (store_path, snapshot_id) → metadata dict.
# Building consolidated metadata requires reading every zarr.json from the store;
# the result is stable for the lifetime of a snapshot, so we cache it keyed to
# the Icechunk branch tip.  Capped at 512 entries; the oldest half is evicted when
# the limit is hit (one entry per ingest per dataset, so 512 entries ≈ 85 ingests
# across 6 datasets before any eviction occurs).
_consolidated_metadata_cache: dict[str, dict[str, object]] = {}
_MAX_CONSOLIDATED_CACHE_ENTRIES = 512

# Published raster artifacts for the store routes; see `_latest_published_raster_artifacts_cached`.
_store_artifacts_cache: tuple[tuple[str, int, int, int], dict[str, "ArtifactRecord"]] | None = None
# Record writes made by this process, so the cache never misses one of them.
_records_write_count = 0

# Icechunk repositories the store routes keep open, and the read-only session last opened on
# each, by store path; see `_open_icechunk_store_or_404`. Dropped whenever the records change.
_open_repositories: dict[str, Any] = {}
_open_sessions: dict[str, _IcechunkSession] = {}
# Chunk requests run in worker threads, and a map view sends many at once: one opens a store's
# repository or session, and the others wait for it rather than opening their own.
_open_stores_lock = threading.Lock()


@dataclass(frozen=True)
class _StreamingMaterializationPlan:
    """Cumulative bounds and periods to fetch, selected before store mutation."""

    action: SyncAction
    start: str | None
    end: str | None
    periods: list[str] | None
    has_committed_periods: bool
    committed_periods: list[str] = field(default_factory=list)


@dataclass(frozen=True)
class _StoreNormalizationResult:
    """Outcome of normalizing a store, including whether it was rewritten whole."""

    completed: bool
    rewritten: bool = False


def _acquire_store_lock(store_path: Path) -> StoreWriteLock:
    """Return the exclusive writer lock for store_path, creating it if needed.

    Every writer of a managed Icechunk store must hold this lock, whichever path it takes:
    ingestion, sync, or an openEO job publishing a managed dataset.
    """
    key = str(store_path.resolve())
    with _store_locks_mutex:
        if key not in _store_locks:
            _store_locks[key] = StoreWriteLock()
        return _store_locks[key]


class _IcechunkReadableStore(Protocol):
    def list_dir(self, prefix: str) -> AsyncIterator[str]: ...
    def getsize(self, key: str) -> Coroutine[Any, Any, int]: ...
    def get(self, key: str, prototype: Any, byte_range: ByteRequest | None = None) -> Coroutine[Any, Any, Any]: ...


class _IcechunkSession:
    """Thin holder for a readonly Icechunk session and its branch-tip snapshot id."""

    __slots__ = ("store", "snapshot_id", "store_path")

    def __init__(self, store: _IcechunkReadableStore, snapshot_id: str, store_path: str) -> None:
        self.store = store
        self.snapshot_id = snapshot_id
        self.store_path = store_path

    @property
    def cache_key(self) -> str:
        return f"{self.store_path}:{self.snapshot_id}"


def _resolve_artifacts_dir() -> Path:
    return api_config.get_data_root() / "artifacts"


ARTIFACTS_DIR = _resolve_artifacts_dir()
ARTIFACTS_INDEX_PATH = ARTIFACTS_DIR / "records.json"


def list_artifacts() -> ArtifactListResponse:
    """Return the stored artifacts of every dataset the current reader may read (`access.py`)."""
    return ArtifactListResponse(items=access.readable_records(_materialized_records(_load_records())))


def group_datasets() -> dict[str, list[ArtifactRecord]]:
    """Return artifact records grouped by stable managed dataset id."""
    grouped: dict[str, list[ArtifactRecord]] = {}
    for record in list_artifacts().items:
        grouped.setdefault(managed_dataset_id_for(record), []).append(record)
    return grouped


LOADABLE_RASTER_FORMATS = frozenset({ArtifactFormat.ICECHUNK})
"""Stored formats a raster reader can open as a datacube.

Kept beside the gate that applies it so the two cannot drift: admitting a format no reader
opens turns a catalogue entry into a runtime failure, and excluding one a reader handles
hides a dataset that works. `openeo/execution.py::_open_artifact` opens exactly these. Every
raster GeoService writes is an Icechunk repository; the plain Zarr format went in CLIM-2017.

GEOPARQUET and PARQUET are absent: neither is a datacube, so no reader will ever open them here.
"""


def _latest_published_artifacts_by_dataset() -> dict[str, ArtifactRecord]:
    """Return the latest published artifact for each dataset id, whatever its format.

    Publication and recency are format-neutral questions, so they are answered once here.
    What each surface then *does* with a given format is the surface's own question, asked
    by the two gates below.

    Publication is filtered *before* recency, not after. Picking the newest record first and
    then testing it would drop a dataset entirely whenever its newest artifact happens to be
    unpublished — an ingest with `publish: false` over an already-published dataset would
    take it out of both catalogues, even though the earlier published record remains the
    correct catalogue representative.
    """
    result: dict[str, ArtifactRecord] = {}
    for dataset_id, artifacts in group_datasets().items():
        published = [artifact for artifact in artifacts if artifact.publication.status == PublicationStatus.PUBLISHED]
        if not published:
            continue
        result[dataset_id] = max(published, key=lambda artifact: artifact.created_at)
    return dict(sorted(result.items()))


def latest_published_raster_artifacts_by_dataset() -> dict[str, ArtifactRecord]:
    """Return the published raster datacube for each dataset id.

    This is the set that can actually be *opened* as a raster: openEO `/collections` and
    `load_collection`, the native Zarr and Icechunk routes, and job-result assets all
    dereference the record as a store, so all of them ask this question rather than the
    catalogue one. Membership follows `LOADABLE_RASTER_FORMATS` — the shape a reader can
    open, rather than one specific storage format — so a format that is not a datacube does
    not belong here however it is catalogued.
    """
    return {
        dataset_id: artifact
        for dataset_id, artifact in _latest_published_artifacts_by_dataset().items()
        if artifact.format in LOADABLE_RASTER_FORMATS
    }


CATALOGUED_FORMATS = LOADABLE_RASTER_FORMATS | {ArtifactFormat.GEOPARQUET, ArtifactFormat.PARQUET}
"""Stored formats the STAC catalogue and openEO `/collections` describe.

Wider than `LOADABLE_RASTER_FORMATS`, which is what can be opened as a raster datacube. A
feature collection is a STAC collection (licence, attribution, extent, table schema) and,
since CLIM-1326, an openEO collection too: `load_collection` loads it as a vector cube, the
same thing `load_features` returns. A table dataset is a STAC collection with its Parquet file
as the data asset (CLIM-1555), and not an openEO collection.
"""


def stac_eligible_artifacts_by_dataset() -> dict[str, ArtifactRecord]:
    """Return the artifacts the STAC catalogue advertises.

    Every published raster, feature collection and table dataset. Publication and recency are
    answered once, format-neutrally, by `_latest_published_artifacts_by_dataset`; this only
    decides which formats the catalogue has a representation for. `stac/services.py` has one per
    format — a datacube document for a raster, a table document for a collection or a table
    dataset — so admitting GEOPARQUET and PARQUET here never advertises a child the catalogue
    cannot serve.

    Deliberately not an alias for the raster gate, and the raster gate is deliberately not
    widened: the Zarr and Icechunk routes and the raster branch of `load_collection` still
    open only datacubes, so they keep asking the raster question.
    """
    snapshot = _published_records_read.get()
    if snapshot is not None:
        return snapshot
    return {
        dataset_id: artifact
        for dataset_id, artifact in _latest_published_artifacts_by_dataset().items()
        if artifact.format in CATALOGUED_FORMATS
    }


_published_records_read: ContextVar[dict[str, ArtifactRecord] | None] = ContextVar("published_snapshot", default=None)


@contextmanager
def reading_published_records(
    published: dict[str, ArtifactRecord] | None = None,
) -> Generator[dict[str, ArtifactRecord]]:
    """Read the published records once for everything in the block, as a catalog rewrite needs.

    `stac_eligible_artifacts_by_dataset` answers from that reading until the block ends, so the
    documents of one rewrite describe one state of the records. *published* is that reading,
    when the caller has made it.
    """
    token = _published_records_read.set(published if published is not None else stac_eligible_artifacts_by_dataset())
    try:
        yield stac_eligible_artifacts_by_dataset()
    finally:
        _published_records_read.reset(token)


OPENEO_COLLECTION_FORMATS = LOADABLE_RASTER_FORMATS | {ArtifactFormat.GEOPARQUET}
"""Stored formats `load_collection` can load: rasters as datacubes, GeoParquet as vector cubes."""


def openeo_collection_artifacts_by_dataset() -> dict[str, ArtifactRecord]:
    """Return the artifacts openEO `/collections` advertises and `load_collection` loads.

    Every published raster, loaded as a raster datacube, plus every published feature
    collection, loaded as a vector cube (CLIM-1326). The same formats STAC describes today, but
    a separate gate: openEO advertises what `load_collection` can consume, so a format STAC can
    describe but `load_collection` cannot load must not reach openEO by following STAC's set.
    """
    return {
        dataset_id: artifact
        for dataset_id, artifact in _latest_published_artifacts_by_dataset().items()
        if artifact.format in OPENEO_COLLECTION_FORMATS
    }


def published_table_artifacts_by_dataset() -> dict[str, ArtifactRecord]:
    """Return the published table dataset for each dataset id, the record the rows API reads."""
    return {
        dataset_id: artifact
        for dataset_id, artifact in _latest_published_artifacts_by_dataset().items()
        if artifact.format == ArtifactFormat.PARQUET
    }


def list_ingestions() -> IngestionListResponse:
    """Return ingestion run records for operational/admin use."""
    readable = access.readable_records(_materialized_records(_load_records()))
    records = sorted(readable, key=lambda record: record.created_at, reverse=True)
    items = [_build_ingestion_response(record) for record in records]
    return IngestionListResponse(items=items)


def get_artifact_or_404(artifact_id: str) -> ArtifactRecord:
    """Return a single artifact or raise 404."""
    for record in access.readable_records(_materialized_records(_load_records())):
        if record.artifact_id == artifact_id:
            return record
    raise HTTPException(status_code=404, detail=f"Artifact '{artifact_id}' not found")


def get_dataset_for_artifact_or_404(artifact_id: str) -> DatasetDetailRecord:
    """Return the managed dataset view corresponding to an internal artifact id."""
    artifact = get_artifact_or_404(artifact_id)
    return get_dataset_or_404(managed_dataset_id_for(artifact))


def get_dataset_summary_for_artifact_or_404(artifact_id: str) -> DatasetRecord:
    """Return the managed dataset summary corresponding to an internal artifact id."""
    artifact = get_artifact_or_404(artifact_id)
    dataset_id = managed_dataset_id_for(artifact)
    artifacts = group_datasets().get(dataset_id)
    if artifacts is None:
        raise HTTPException(status_code=404, detail=f"Dataset '{dataset_id}' not found")
    return _build_dataset_record(dataset_id, artifacts)


def get_ingestion_or_404(artifact_id: str) -> IngestionResponse:
    """Return an ingestion run record resolved to the managed dataset summary."""
    return _build_ingestion_response(get_artifact_or_404(artifact_id))


def list_datasets() -> DatasetListResponse:
    """Return managed datasets grouped by stable dataset id, and the restricted ones the reader may only name."""
    grouped = group_datasets()
    items = [_build_dataset_record(dataset_id, artifacts) for dataset_id, artifacts in sorted(grouped.items())]
    return DatasetListResponse(items=items, restricted=unreadable_datasets())


def unreadable_datasets(formats: Set[ArtifactFormat] | None = None) -> list[RestrictedDataset]:
    """The restricted datasets the current reader may not read, by id and title, for a listing to name.

    A restricted dataset's id and title are public, as in the catalog (`access.py`); *formats*
    narrows the list to the kinds a listing holds.
    """
    restricted = access.restricted_datasets()
    if not restricted:
        return []
    with access.reading_as(None):
        grouped = group_datasets()
    named: list[RestrictedDataset] = []
    for dataset_id, artifacts in sorted(grouped.items()):
        if dataset_id not in restricted or access.readable(dataset_id):
            continue
        latest = max(artifacts, key=lambda artifact: artifact.created_at)
        if formats is None or latest.format in formats:
            named.append(RestrictedDataset(id=dataset_id, title=latest.dataset_name))
    return named


def get_dataset_or_404(dataset_id: str) -> DatasetDetailRecord:
    """Return one managed dataset or raise 404."""
    grouped = group_datasets()
    artifacts = grouped.get(dataset_id)
    if artifacts is None:
        raise HTTPException(status_code=404, detail=f"Dataset '{dataset_id}' not found")
    return _build_dataset_detail_record(dataset_id, artifacts)


def get_latest_artifact_for_dataset_or_404(dataset_id: str) -> ArtifactRecord:
    """Return the latest artifact backing a managed dataset."""
    grouped = group_datasets()
    artifacts = grouped.get(dataset_id)
    if artifacts is None:
        raise HTTPException(status_code=404, detail=f"Dataset '{dataset_id}' not found")
    return max(artifacts, key=lambda artifact: artifact.created_at)


def ensure_ingestable(dataset: dict[str, Any], *, check_plugin: bool = True) -> None:
    """Raise 400 unless *dataset* declares a source to fetch from, through a plugin that loads.

    Called at every entrance to ingestion, not only inside `create_artifact`. The async
    branch of `POST /ingestions` (`Prefer: respond-async`) enqueues a job and returns 202
    before `create_artifact` runs, and the web form answers in an event stream, so a check
    that lived only there turned a client mistake into an accepted job that later failed —
    with a logged traceback, and with the 400 the caller needed buried in the job record
    instead of in the response.

    400 rather than 500. The request is well formed and the template is valid; it simply has
    no upstream it can reach, which is a property of the dataset the caller named. A 500 says
    the server broke and invites a retry that cannot succeed (CLIM-912, CLIM-2043).

    ``check_plugin=False`` checks only that a plugin is declared, for `create_artifact`, which
    loads the plugin itself and so runs the same check on it.
    """
    ingestable, reason = (
        registry_datasets.ingestability(dataset) if check_plugin else (registry_datasets.is_ingestable(dataset), None)
    )
    if ingestable:
        return
    if reason is not None:
        raise HTTPException(status_code=400, detail=f"Data source '{dataset['id']}' cannot be ingested: {reason}")
    raise HTTPException(
        status_code=400,
        detail=(
            f"Data source '{dataset['id']}' cannot be ingested: it declares no "
            "'ingestion.plugin', so there is no source to fetch from. If it is a derived "
            "product, it is published by a workflow through 'save_result' — run the workflow "
            "that produces it (see GET /process_graphs). Otherwise, add an 'ingestion.plugin' "
            "to the template. GET /data-sources reports 'ingestable' for every data source."
        ),
    )


def get_ingestable_template(dataset_id: str) -> dict[str, Any] | None:
    """The raster or table template `POST /ingestions` ingests as *dataset_id*, raster first, or None."""
    from open_geo_service.tables.templates import get_table_template

    return registry_datasets.get_dataset(dataset_id) or get_table_template(dataset_id)


def create_artifact(
    *,
    dataset: dict[str, object],
    start: str | None,
    end: str | None,
    bbox: list[float] | None,
    country_code: str | None,
    overwrite: bool,
    publish: bool,
    download_start: str | None = None,
    download_end: str | None = None,
    on_progress: Callable[[int | None, int | None, str | None], None] | None = None,
    is_cancel_requested: Callable[[], bool] | None = None,
    save_cursor: Callable[[dict[str, object]], None] | None = None,
    periods: list[str] | None = None,
    on_update_planned: Callable[[str | None], None] | None = None,
    refresh_periods: list[str] | None = None,
) -> ArtifactRecord:
    """Materialize one managed dataset artifact and persist its metadata.

    ``on_update_planned`` is called once the plan is known and before anything is fetched,
    only when the ingestion will change stored data. It receives the coverage end the data
    had before this update, or None when every period is new or rewritten. An up-to-date
    dataset returns its existing artifact without calling it.

    ``refresh_periods`` are committed periods the sync planner found fetched while
    preliminary and now final (CLIM-931). They are fetched again and written in place before
    any new period is appended; a rematerialization refetches everything and ignores them.

    Source dataset materialization is plugin-backed and always writes an
    Icechunk store. Sync requests may still pass `download_start` and
    `download_end`, but those only describe the requested append window. The
    streaming engine remains store-authoritative and appends only periods that
    are actually missing from the committed store.
    """
    # Before any request validation: whether this template can be ingested at all does not
    # depend on the request, and checking it later meant an operator who picked a workflow
    # output was first told to supply a start period — advice for a request that could never
    # have succeeded.
    ensure_ingestable(dataset, check_plugin=False)

    from open_geo_service.tables import templates as table_templates

    if table_templates.is_table_template(dataset):
        from open_geo_service.tables.ingest import ingest_table

        # A table has no store to plan against or overwrite: rows of a period it holds replace the stored ones.
        try:
            return ingest_table(
                dataset,
                start=start,
                end=end,
                publish=publish,
                on_progress=on_progress,
                is_cancel_requested=is_cancel_requested,
                on_update_planned=on_update_planned,
            )
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

    if registry_datasets.is_timeless(dataset):
        # No time axis, so no periods to resolve, plan or append: the plugin's `fetch` is called
        # once (CLIM-1448). A start or end in the request has nothing to select and is ignored.
        ingestion = dataset.get("ingestion")
        plugin_path = str((ingestion or {}).get("plugin", "")).strip() if isinstance(ingestion, dict) else ""
        return _create_streaming_artifact(
            dataset=dataset,
            plugin_path=plugin_path,
            start=None,
            end=None,
            bbox=bbox,
            country_code=country_code,
            overwrite=overwrite,
            publish=publish,
            request_scope=ArtifactRequestScope(bbox=(bbox[0], bbox[1], bbox[2], bbox[3]) if bbox is not None else None),
            on_progress=on_progress,
            is_cancel_requested=is_cancel_requested,
            on_update_planned=on_update_planned,
        )

    period_type = str(dataset["period_type"])
    start = _resolve_request_start(start, dataset=dataset, period_type=period_type)
    end = _normalize_optional_request_period(end, period_type=period_type, field_name="end")
    download_start = _normalize_optional_request_period(
        download_start, period_type=period_type, field_name="download_start"
    )
    download_end = _normalize_optional_request_period(download_end, period_type=period_type, field_name="download_end")
    _validate_download_scope(
        start=start,
        end=end,
        download_start=download_start,
        download_end=download_end,
    )
    resolved_download_end = download_end if download_end is not None else end
    if resolved_download_end is None:
        if not has_calendar_periods(period_type):
            # No "now" to end at either; the plugin enumerates the reference period's ordinals.
            resolved_download_end = _LAST_ORDINAL
        elif registry_datasets.is_future_facing(dataset):
            # "Now" is this dataset's *start*, so using it as the end would collapse a
            # seven-day forecast to a single day. Offer a generous horizon instead and let
            # the plugin clip to whatever it actually publishes. `request_scope.end` stays
            # None, so the coverage check does not hold the plugin to this wider bound.
            resolved_download_end = _forecast_horizon(dataset, period_type)
        else:
            resolved_download_end = _current_request_period(period_type)
    request_scope = ArtifactRequestScope(
        start=start,
        end=end,
        bbox=(bbox[0], bbox[1], bbox[2], bbox[3]) if bbox is not None else None,
    )
    # Guaranteed non-blank by the `is_ingestable` check above, which is the single definition
    # of what makes a template ingestable; re-testing it here would let the two drift.
    ingestion = dataset.get("ingestion")
    plugin_path = str((ingestion or {}).get("plugin", "")).strip() if isinstance(ingestion, dict) else ""
    return _create_streaming_artifact(
        dataset=dataset,
        plugin_path=plugin_path,
        start=start,
        end=resolved_download_end,
        bbox=bbox,
        country_code=country_code,
        overwrite=overwrite,
        publish=publish,
        request_scope=request_scope,
        on_progress=on_progress,
        is_cancel_requested=is_cancel_requested,
        save_cursor=save_cursor,
        periods=periods,
        on_update_planned=on_update_planned,
        refresh_periods=refresh_periods,
    )


DEFAULT_PRIMARY_GEOMETRY = "geometry"
"""Geometry column name assumed when a caller does not name the one it wrote.

The GeoParquet convention, and what every writer in scope produces. A parameter rather than a
constant at the record site because a collection may carry more than one geometry column, and
the writer is the only thing that knows which one is primary.
"""


def create_feature_artifact(
    *,
    template: dict[str, object],
    features: Mapping[str, Any],
    store_path: Path | str,
    crs: str,
    bbox: Sequence[float] | None = None,
    primary_geometry: str = DEFAULT_PRIMARY_GEOMETRY,
    provider: str | None = None,
    version: ArtifactVersion | None = None,
    publish: bool = True,
    replaced_files: Sequence[ReplacedFile] = (),
    content_sha256: str | None = None,
) -> ArtifactRecord:
    """Register one already-written feature collection as a managed dataset.

    The vector sibling of `create_artifact`, and a separate door rather than a branch inside
    it: `create_artifact` reads `period_type` on its first line and normalizes four period
    arguments before dispatching, and none of that describes a bbox extract. What the two
    share is everything *below* materialization — records, publication state, overwrite
    semantics — which is why this ends at `register_artifact_record` rather than at a second
    record store.

    This does not write bytes. The GeoParquet file at `store_path` is the store's output
    (CLIM-1068); what happens here is that a record starts existing, which is the only thing
    that makes the file a collection. An unregistered GeoParquet file is ignored, however it
    got there: the listing reads records, never the filesystem, so the store directory is not
    an inbox.

    `features` is a GeoJSON FeatureCollection, the one form the provider contract needs —
    both sources in scope (a country's Overture divisions, a DHIS2 hierarchy) are small enough
    to hold in memory, so there is no streaming-to-file variant to serve.

    `crs` is required rather than defaulted, and describes the geometry as the GeoParquet at
    `store_path` stores it — checked against the file's own footer rather than taken on trust.
    ADR 0002 decision 9 makes an explicit CRS a property of every stored collection; a default
    here would let a caller that reprojected before writing record WGS 84 by omission, and the
    extent would then describe a store it does not match. A projected store is recorded with its
    own extent as `coverage.spatial` and the WGS 84 one beside it.

    Raises ValueError for a template or collection that cannot produce a record: a missing
    `id_property`, a payload that is not a FeatureCollection, a malformed member, an empty
    collection, a `store_path` with no file at it, or a declared CRS the stored file
    contradicts. An empty collection is refused rather than registered, because a provider that
    returned nothing is reporting a failure, and a record for it would advertise a collection
    with no extent.

    `provider` names the `@feature_provider` that produced `features`, stamped verbatim onto
    `FeatureDetail.provider` (CLIM-926). None for a hand-registered collection. The caller's
    own selected registry name, never read from the payload: a provider does not get to declare
    its own identity, or one could claim ownership of a collection another provider wrote.

    `replaced_files` are the files the new record lists as replaced (`shared.versions`), and
    `content_sha256` is the refresh's digest of what it wrote (`FeatureDetail.content_sha256`).
    """
    dataset_id = _require_template_str(template, "id")
    dataset_name = _require_template_str(template, "name")
    # Required by FeatureDetail too, but read here so the error names the template field the
    # author has to fix rather than surfacing as a pydantic failure on a nested submodel.
    id_property = _require_template_str(template, "id_property")
    stored_crs = _require_feature_crs(crs, dataset_id=dataset_id)
    requested_bbox = _requested_extract_bbox(bbox, dataset_id=dataset_id)
    resolved_path = _require_written_feature_store(store_path, dataset_id=dataset_id)
    _require_declaration_matches_file(resolved_path, declared_crs=stored_crs, dataset_id=dataset_id)
    feature_list = _feature_collection_members(features, dataset_id=dataset_id)
    # Deliberately not validated per feature here. That each id_property value is present and
    # identifies exactly one feature is the identity contract, and it needs one implementation
    # governing the stored collection, a provider's output and both export paths — CLIM-1068.
    bounds = _feature_collection_bounds(feature_list, dataset_id=dataset_id)
    record = ArtifactRecord(
        artifact_id=str(uuid4()),
        dataset_id=dataset_id,
        dataset_name=dataset_name,
        # A boundary set measures nothing and has no temporal axis. Both fields are optional
        # precisely so this record does not have to invent values for them.
        variable=None,
        period_type=None,
        # A provider reports what it actually fetched, so that wins over the template's
        # declaration: the two can disagree, and only one of them was true of this extract.
        # A provider that reports nothing leaves the declared `sync.version` in place.
        version=version or _resolve_artifact_version(template),
        format=ArtifactFormat.GEOPARQUET,
        path=str(resolved_path),
        asset_paths=[str(resolved_path)],
        size_bytes=storage.size(resolved_path),
        variables=[],
        request_scope=ArtifactRequestScope(start=None, end=None, bbox=requested_bbox),
        coverage=_feature_coverage(bounds, stored_crs=stored_crs, dataset_id=dataset_id),
        created_at=datetime.now(UTC),
        publication=ArtifactPublication(),
        features=FeatureDetail(
            id_property=id_property,
            feature_count=len(feature_list),
            primary_geometry=primary_geometry,
            crs=stored_crs,
            provider=provider,
            content_sha256=content_sha256,
        ),
        replaced_files=list(replaced_files),
    )
    # Overwrite semantics, which is what a refresh is: replace this collection's name, extent
    # and paths in place while keeping its artifact id and publication state. There is no
    # version history for a feature collection — explaining why one run covered 47 districts
    # and the next 48 needs a version string, not an archive. `_find_replaceable_artifact`
    # is what makes that true across a changed extract window; see it for why.
    return register_artifact_record(record, publish=publish)


def _require_feature_crs(crs: str, *, dataset_id: str) -> str:
    """Return the canonical form of a declared store CRS, or refuse what is not a CRS at all.

    Two CRSs meet here and this is the only place that can tell them apart. The incoming
    `features` payload is GeoJSON, which RFC 7946 defines as WGS 84, and `crs` describes the
    GeoParquet already written at `store_path` — which the store may have reprojected on the
    way in. The coverage below is what keeps both true: the extent derived from the GeoJSON is
    recorded as `spatial_wgs84`, and `spatial` is that extent expressed in the store's own CRS,
    which is the same arrangement every raster record uses.

    A projected store was refused here until CLIM-1068, because until there was a CRS-correct
    reader there was nothing that could window one. Now that there is, refusing would only
    stop a collection being registered that the rest of the system can read.

    Normalized through `canonical_feature_crs`, the same function `FeatureDetail` validates
    with, so a provider declaring 'OGC:CRS84' — the spelling GeoJSON and GeoParquet both use —
    or a lowercase 'epsg:4326' is accepted here and stored in the one spelling there.
    """
    canonical = canonical_feature_crs(crs)
    if canonical is None:
        raise ValueError(
            f"feature collection '{dataset_id}' must declare the CRS of its stored geometry as an "
            "authority code such as 'EPSG:4326'"
        )
    return canonical


def _feature_coverage(bounds: CoverageSpatial, *, stored_crs: str, dataset_id: str) -> ArtifactCoverage:
    """Return the coverage for a feature collection, with `spatial` in the store's own CRS.

    `bounds` comes from GeoJSON coordinates, so it is a WGS 84 extent whatever the store holds.
    The record's convention is that `spatial` is native and `spatial_wgs84` is the WGS 84 copy —
    None when the two are the same — so a reprojected store records the projected extent as
    `spatial` and keeps the WGS 84 one beside it, exactly as a raster in a projected CRS does.
    Recording the WGS 84 extent as `spatial` for a projected store is the silent mismatch ADR
    0002 decision 9 exists to prevent.
    """
    if stored_crs == "EPSG:4326":
        return ArtifactCoverage(spatial=bounds, spatial_wgs84=None, temporal=CoverageTemporal(start=None, end=None))
    try:
        west, south, east, north = transform_bbox(
            (bounds.xmin, bounds.ymin, bounds.xmax, bounds.ymax), source="EPSG:4326", target=stored_crs
        )
    except ValueError as exc:
        raise ValueError(
            f"feature collection '{dataset_id}' declares stored CRS {stored_crs}, but its features do "
            f"not map into it: {exc}"
        ) from exc
    return ArtifactCoverage(
        spatial=CoverageSpatial(xmin=west, ymin=south, xmax=east, ymax=north),
        spatial_wgs84=bounds,
        temporal=CoverageTemporal(start=None, end=None),
    )


def _require_written_feature_store(store_path: Path | str, *, dataset_id: str) -> Path:
    """Return the resolved path of an already-written GeoParquet file, or refuse to register it.

    `resolve()` makes a path absolute; it does not make a file exist. Registering a record that
    points at nothing would succeed loudly and then fail silently: `_materialized_records` drops
    any record whose backing storage is missing, so the collection would be published, logged as
    registered, and absent from every listing — with a warning about a stale artifact as the
    only trace, which reads as corruption rather than as a caller that passed the wrong path.

    Checked before the record is built rather than after, so a caller that got the path wrong
    learns it without a half-done registration. `is_file` rather than `exists`: a feature
    collection is one GeoParquet file, and a directory at that path is the partitioned form this
    release does not write or read.
    """
    resolved = Path(os.path.abspath(store_path))  # not through links: `catalog/vectors` may be one
    if not storage.exists(resolved):
        raise ValueError(
            f"feature collection '{dataset_id}' has no GeoParquet file at {resolved}; the store "
            "writes the file, and this registers what it wrote"
        )
    return resolved


def _require_declaration_matches_file(path: Path, *, declared_crs: str, dataset_id: str) -> None:
    """Refuse a declared CRS the stored file contradicts.

    `crs` is the caller's word for what it wrote, and until here nothing checked it against the
    bytes. Getting it wrong is not a cosmetic error: declaring an EPSG:4326 file as EPSG:3857
    publishes coverage reprojected from degrees it never left, and every later read transforms
    its window into metres against a file indexed in degrees — so the reads return nothing, or
    the wrong rows, with no error anywhere.

    GeoParquet records the CRS in its footer. Missing or unreadable metadata cannot establish
    what was written; an omitted CRS in valid metadata means OGC:CRS84.
    """
    from open_geo_service.shared import geoparquet

    actual = geoparquet.stored_crs(path)
    if actual is None:
        raise ValueError(f"feature collection '{dataset_id}' has no readable GeoParquet CRS at {path}")
    if actual == declared_crs:
        return
    raise ValueError(
        f"feature collection '{dataset_id}' is declared as {declared_crs}, but the GeoParquet at "
        f"{path} stores {actual}; the record would describe a file it does not match"
    )


def _requested_extract_bbox(
    bbox: Sequence[float] | None, *, dataset_id: str
) -> tuple[float, float, float, float] | None:
    """Return the requested extract window as a west/south/east/north tuple, or None.

    Checked rather than indexed. A six-element bbox is GeoJSON's 3D form (RFC 7946 allows
    elevation bounds in positions 2 and 5), and taking its first four numbers would silently
    record `minx, miny, minz, maxx` — an extent that looks plausible and is wrong. Fewer than
    four would raise IndexError from inside the record constructor rather than the ValueError
    this entry point documents.
    """
    if bbox is None:
        return None
    values = list(bbox)
    if len(values) != 4:
        raise ValueError(
            f"feature collection '{dataset_id}' was given a {len(values)}-element bbox; it must be "
            "the four numbers west, south, east, north (a 3D bbox is not supported here)"
        )
    return (float(values[0]), float(values[1]), float(values[2]), float(values[3]))


def _require_template_str(template: dict[str, object], key: str) -> str:
    """Return a required string field from a feature collection template, verbatim.

    Padding is rejected rather than stripped, and returning the value unchanged is the point:
    `id` and `id_property` are compared exactly — against a managed dataset id and against a
    property key in the stored file — so a helper that validated the stripped value and then
    returned the padded one would pass a check the caller never made. `FeatureDetail` refuses
    the padded name a few lines later regardless; failing here names the template field the
    author has to fix instead.
    """
    value = template.get(key)
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"feature collection template must declare a non-empty '{key}'")
    if value != value.strip():
        raise ValueError(
            f"feature collection template declares '{key}' as {value!r}, with leading or "
            "trailing whitespace; it is compared exactly, so declare it without padding"
        )
    return value


def _feature_collection_members(features: object, *, dataset_id: str) -> list[Mapping[str, Any]]:
    """Return the features of a GeoJSON FeatureCollection, or raise ValueError.

    Takes `object` rather than the `Mapping` the caller's signature advertises, and that is the
    point: this is the boundary where a provider's return value stops being trusted. A provider
    is ordinary Python returning whatever it returns, so a list or None reaching here is a live
    possibility rather than a type-system impossibility, and `.get` on one would raise
    AttributeError — the wrong error, from the wrong layer, for a caller this module promises
    ValueError to. Narrowing here also keeps the annotation on `create_feature_artifact` honest
    about what it expects, without that annotation being mistaken for a guarantee.
    """
    if not isinstance(features, Mapping):
        raise ValueError(
            f"feature collection '{dataset_id}' must be a GeoJSON FeatureCollection object, got "
            f"{type(features).__name__}"
        )
    if features.get("type") != "FeatureCollection":
        raise ValueError(
            f"feature collection '{dataset_id}' must be a GeoJSON FeatureCollection, got type {features.get('type')!r}"
        )
    members = features.get("features")
    if not isinstance(members, Sequence) or isinstance(members, str | bytes):
        raise ValueError(f"feature collection '{dataset_id}' has no 'features' array")
    if not members:
        raise ValueError(
            f"feature collection '{dataset_id}' is empty; a provider that returned no features "
            "is reporting a failure, so nothing is registered"
        )
    # Structural only: a member must be a Mapping and must say it is a Feature. Rejected, not
    # filtered — dropping one would leave `feature_count` describing what survived the filter
    # rather than what the provider supplied or the store holds, and that count is what answers
    # "why did yesterday cover 47 districts and today 48". What a member *contains* is a
    # different question: that each id_property value is present and identifies exactly one
    # feature is the identity contract, and stays in CLIM-1068.
    malformed = [
        index
        for index, member in enumerate(members)
        if not isinstance(member, Mapping) or member.get("type") != "Feature"
    ]
    if malformed:
        raise ValueError(
            f"feature collection '{dataset_id}' has malformed members at "
            f"{', '.join(str(index) for index in malformed)}; each must be a GeoJSON object "
            "with type 'Feature'"
        )
    return [cast(Mapping[str, Any], member) for member in members]


def _feature_collection_bounds(features: Sequence[Mapping[str, Any]], *, dataset_id: str) -> CoverageSpatial:
    """Return the spatial extent of a FeatureCollection, computed from its coordinates.

    Computed rather than read from an advertised `bbox` member. RFC 7946 permits one on a
    FeatureCollection but nothing keeps it in step with the geometries, and this extent is what
    the catalogue publishes, so it is derived from the shapes themselves.
    """
    xs: list[float] = []
    ys: list[float] = []
    for index, feature in enumerate(features):
        for x, y in _geometry_positions(feature.get("geometry"), dataset_id=dataset_id, index=index):
            xs.append(x)
            ys.append(y)
    if not xs:
        raise ValueError(f"feature collection '{dataset_id}' has no usable geometry, so it has no spatial extent")
    return CoverageSpatial(xmin=min(xs), ymin=min(ys), xmax=max(xs), ymax=max(ys))


_GEOMETRY_COORDINATE_DEPTH = {
    "Point": 1,
    "MultiPoint": 2,
    "LineString": 2,
    "MultiLineString": 3,
    "Polygon": 3,
    "MultiPolygon": 4,
}
"""How deeply each RFC 7946 geometry nests its coordinate arrays, positions included.

A Point is one position; a Polygon is rings of positions, so three. Checking the depth is what
separates a real geometry from one that merely looks like JSON: a Polygon carrying a bare
position reads as a valid shape to a walker that only looks for numbers, and would contribute
a point to the extent of a collection that is supposed to hold areas.

GeometryCollection is absent deliberately — it nests *geometries*, not coordinates, and is
handled on its own branch.
"""


def _geometry_positions(geometry: object, *, dataset_id: str, index: int) -> Iterator[tuple[float, float]]:
    """Yield every (x, y) position in one feature's geometry, rejecting anything that is not one.

    Validated rather than best-effort. The extent computed from these positions is what the
    catalogue publishes and what a spatial read is checked against, so a geometry OGS cannot
    interpret has to fail here: silently skipping it would publish an extent derived from the
    features that happened to parse, and `feature_count` would still claim all of them.

    An unlocated feature is refused too. RFC 7946 permits `geometry: null`, but a boundary with
    no boundary cannot be aggregated over, joined to, or drawn, so a provider that emitted one
    is reporting a failure rather than a feature.

    What stays out of scope here: whether a polygon ring is closed and has four positions, and
    whether coordinates fall in a plausible range for the declared CRS. Those are read against
    the stored file by the reader that opens it (CLIM-1068); this rules out the payloads that
    are not geometry at all.
    """
    if geometry is None:
        raise ValueError(
            f"feature collection '{dataset_id}' has an unlocated feature at {index}; every feature "
            "must carry a geometry"
        )
    if not isinstance(geometry, Mapping):
        raise ValueError(
            f"feature collection '{dataset_id}' has a feature at {index} whose geometry is "
            f"{type(geometry).__name__}, not a GeoJSON geometry object"
        )
    geometry_type = geometry.get("type")
    if geometry_type == "GeometryCollection":
        nested = geometry.get("geometries")
        if not isinstance(nested, Sequence) or isinstance(nested, str | bytes) or not nested:
            raise ValueError(
                f"feature collection '{dataset_id}' has a feature at {index} whose "
                "GeometryCollection declares no 'geometries' array"
            )
        for member in nested:
            yield from _geometry_positions(member, dataset_id=dataset_id, index=index)
        return
    if not isinstance(geometry_type, str) or geometry_type not in _GEOMETRY_COORDINATE_DEPTH:
        raise ValueError(
            f"feature collection '{dataset_id}' has a feature at {index} with geometry type "
            f"{geometry_type!r}; expected one of "
            f"{', '.join(sorted([*_GEOMETRY_COORDINATE_DEPTH, 'GeometryCollection']))}"
        )
    yield from _coordinate_positions(
        geometry.get("coordinates"),
        depth=_GEOMETRY_COORDINATE_DEPTH[geometry_type],
        dataset_id=dataset_id,
        index=index,
        geometry_type=geometry_type,
    )


def _coordinate_positions(
    coordinates: object, *, depth: int, dataset_id: str, index: int, geometry_type: str
) -> Iterator[tuple[float, float]]:
    """Yield the (x, y) pairs of a coordinate array nested exactly *depth* levels deep."""

    def fail(detail: str) -> ValueError:
        return ValueError(f"feature collection '{dataset_id}' has a malformed {geometry_type} at {index}: {detail}")

    if depth == 1:
        if not isinstance(coordinates, Sequence) or isinstance(coordinates, str | bytes) or len(coordinates) < 2:
            raise fail("a position must be an array of at least two numbers")
        x, y = coordinates[0], coordinates[1]
        # bool is an int in Python, and `[True, False]` is not a position.
        if (
            isinstance(x, bool)
            or isinstance(y, bool)
            or not isinstance(x, int | float)
            or not isinstance(y, int | float)
        ):
            raise fail(f"a position must hold numbers, got {coordinates[:2]!r}")
        # A third element is elevation (RFC 7946 permits one); the extent is 2D, so it is read
        # past rather than rejected.
        yield float(x), float(y)
        return
    if not isinstance(coordinates, Sequence) or isinstance(coordinates, str | bytes) or not coordinates:
        raise fail(f"expected a non-empty array {depth} levels deep, got {coordinates!r}")
    for member in coordinates:
        yield from _coordinate_positions(
            member, depth=depth - 1, dataset_id=dataset_id, index=index, geometry_type=geometry_type
        )


def _resolve_artifact_version(dataset: dict[str, object]) -> ArtifactVersion | None:
    """Return the release identity to stamp on a newly materialized artifact.

    Only a release-kind template's declared `sync.version` produces one, and it declares
    both halves — the upstream's identifier and the authority whose scheme names it. Neither
    half is inferred: deriving `value` from `coverage.temporal.end` is the coupling this
    field exists to remove, and deriving `authority` from a display field such as `source`
    would repeat that mistake one level up, since editing a label for presentation would
    silently rename every release under it.

    A dataset with no declared release identity has `version=None`, and release planning
    falls back to period comparison for it, as it did before this field existed.
    """
    sync_config = dataset.get("sync")
    if not isinstance(sync_config, dict) or sync_config.get("kind") != SyncKind.RELEASE:
        return None
    # One interpreter for the declaration, shared with registration and sync planning, so
    # the version stamped here is the one the planner will compare against.
    return parse_declared_artifact_version(sync_config.get("version"))


def _period_order_key(period: str, period_type: str) -> str:
    """Return a lexically sortable key for one normalized period id."""
    if period_type == "climatology":
        try:
            return f"{int(period):03d}"
        except ValueError as exc:
            raise HTTPException(
                status_code=409,
                detail=f"Invalid climatology period '{period}'",
            ) from exc
    return period


def _normalize_ordered_periods(
    periods: list[str], *, period_type: str, source: str, require_ordered: bool = True
) -> list[str]:
    """Normalize periods and optionally require a unique, ascending sequence."""
    try:
        normalized = [normalize_period_string(period, period_type) for period in periods]
    except (TypeError, ValueError) as exc:
        raise HTTPException(status_code=409, detail=f"{source} returned an invalid period sequence: {exc}") from exc
    if require_ordered:
        keys = [_period_order_key(period, period_type) for period in normalized]
        if len(set(normalized)) != len(normalized) or keys != sorted(keys):
            raise HTTPException(
                status_code=409,
                detail=f"{source} periods must be unique and in ascending order; refusing to mutate the store",
            )
    return normalized


def _periods_are_contiguous(periods: list[str], period_type: str) -> bool:
    """Return whether each period immediately follows the previous one."""
    return all(next_period_string(previous, period_type) == current for previous, current in zip(periods, periods[1:]))


def _validate_source_periods(
    periods: list[str],
    *,
    start: str,
    end: str,
    period_type: str,
    scope: str,
) -> list[str]:
    """Normalize and validate one source-provided materialization sequence."""
    available = _normalize_ordered_periods(periods, period_type=period_type, source="Ingestion plugin")
    if not available:
        raise HTTPException(status_code=409, detail=f"Source has no data for the requested {scope}")
    # Climatology plugins enumerate ordinal day-of-year values while the API and
    # management UI use date-shaped dataset bounds. Those bounds describe the
    # reference climate interval, not the ordinal materialization axis.
    if period_type != "climatology" and available[0] != start:
        raise HTTPException(
            status_code=409,
            detail=f"Source cannot materialize the requested {scope} from {start}; first available is {available[0]}",
        )
    if period_type != "climatology" and _period_order_key(available[-1], period_type) > _period_order_key(
        end, period_type
    ):
        raise HTTPException(
            status_code=409,
            detail=f"Source returned period {available[-1]} beyond the requested {scope} ending {end}",
        )
    if not _periods_are_contiguous(available, period_type):
        raise HTTPException(
            status_code=409,
            detail=f"Source returned a non-contiguous period sequence for the requested {scope}",
        )
    return available


def _no_op_streaming_plan(committed: list[str], current_start: str, current_end: str) -> _StreamingMaterializationPlan:
    """Build the common plan for reusing an already complete store."""
    return _StreamingMaterializationPlan(
        action=SyncAction.NO_OP,
        start=current_start,
        end=current_end,
        periods=committed,
        has_committed_periods=True,
        committed_periods=committed,
    )


def _plan_streaming_materialization(
    *,
    plugin: IngestionPlugin,
    store_path: Path,
    start: str,
    end: str,
    period_type: str,
    overwrite: bool,
    periods: list[str] | None,
) -> _StreamingMaterializationPlan:
    """Plan a contiguous union before allowing streaming ingest to write.

    A forward request extends a contiguous committed prefix by enumerating only
    the missing delta; the source need not reproduce committed history. Earlier
    requests, gaps, or non-monotonic committed coordinates require a sibling-store
    rematerialization and a source that can reproduce the complete union.
    """
    committed = _normalize_ordered_periods(
        read_committed_period_ids_ordered(
            store_path,
            period_type,
            time_dim=str(getattr(plugin, "time_dim", "t")),
        ),
        period_type=period_type,
        source="Committed store",
        require_ordered=False,
    )
    if overwrite or not committed:
        available = _validate_source_periods(
            periods if periods is not None else asyncio.run(plugin.periods(start, end)),
            start=start,
            end=end,
            period_type=period_type,
            scope="temporal scope",
        )
        return _StreamingMaterializationPlan(
            action=SyncAction.REMATERIALIZE if overwrite else SyncAction.APPEND,
            start=available[0] if period_type == "climatology" else start,
            end=available[-1],
            periods=available,
            has_committed_periods=bool(committed),
            committed_periods=committed,
        )

    climatology_has_reference_bounds = period_type == "climatology" and not (
        start.isdigit() and end.isdigit() and 1 <= int(start) <= 366 and 1 <= int(end) <= 366
    )
    if climatology_has_reference_bounds:
        # Date-shaped bounds describe the reference interval. Ask the source for
        # the ordinal materialization scope so a partial store cannot define its
        # own target and incorrectly appear complete.
        available = _validate_source_periods(
            periods if periods is not None else asyncio.run(plugin.periods(start, end)),
            start=start,
            end=end,
            period_type=period_type,
            scope="temporal scope",
        )
        start, end = available[0], available[-1]
        periods = available

    current_start = min(committed, key=lambda value: _period_order_key(value, period_type))
    current_end = max(committed, key=lambda value: _period_order_key(value, period_type))
    materialization_start = min((current_start, start), key=lambda value: _period_order_key(value, period_type))
    materialization_end = max((current_end, end), key=lambda value: _period_order_key(value, period_type))
    committed_is_contiguous = _periods_are_contiguous(committed, period_type)

    # A request wholly contained by an already contiguous store cannot add data.
    # Reuse the current artifact without asking a rolling source to enumerate
    # historical periods that it may no longer expose.
    if materialization_start == current_start and materialization_end == current_end and committed_is_contiguous:
        return _no_op_streaming_plan(committed, current_start, current_end)

    # A contiguous store that only needs a forward extension requires the source
    # to enumerate the missing delta, not reproduce committed history. Reuse a
    # sync planner's prefetched delta when present; direct ingestion queries it here.
    if materialization_start == current_start and committed_is_contiguous:
        expected_start = next_period_string(current_end, period_type)
        source_periods = _normalize_ordered_periods(
            periods if periods is not None else asyncio.run(plugin.periods(expected_start, materialization_end)),
            period_type=period_type,
            source="Ingestion plugin",
        )
        # Plugins should honor the requested bounds, but accepting an already
        # committed leading prefix keeps broader source enumerators compatible.
        delta = [
            period
            for period in source_periods
            if _period_order_key(period, period_type) >= _period_order_key(expected_start, period_type)
        ]
        if not delta:
            return _no_op_streaming_plan(committed, current_start, current_end)
        if delta[0] != expected_start or not _periods_are_contiguous(delta, period_type):
            raise HTTPException(
                status_code=409,
                detail=(f"Source append periods must form a contiguous sequence beginning at {expected_start}"),
            )
        if _period_order_key(delta[-1], period_type) > _period_order_key(materialization_end, period_type):
            raise HTTPException(
                status_code=409,
                detail=(
                    f"Source returned period {delta[-1]} beyond the requested temporal union ending "
                    f"{materialization_end}"
                ),
            )
        return _StreamingMaterializationPlan(
            action=SyncAction.APPEND,
            start=current_start,
            end=delta[-1],
            periods=delta,
            has_committed_periods=True,
            committed_periods=committed,
        )

    available = _validate_source_periods(
        asyncio.run(plugin.periods(materialization_start, materialization_end)),
        start=materialization_start,
        end=materialization_end,
        period_type=period_type,
        scope="temporal union",
    )
    available_set = set(available)
    missing_committed = [period for period in committed if period not in available_set]
    if missing_committed:
        missing_summary = ", ".join(missing_committed[:5])
        if len(missing_committed) > 5:
            missing_summary += f" and {len(missing_committed) - 5} more"
        raise HTTPException(
            status_code=409,
            detail=(
                "Source can no longer reproduce committed period(s) required for the temporal union: " + missing_summary
            ),
        )

    return _StreamingMaterializationPlan(
        action=SyncAction.REMATERIALIZE,
        start=materialization_start,
        end=available[-1],
        periods=available,
        has_committed_periods=True,
        committed_periods=committed,
    )


def _plan_static_materialization(*, store_path: Path, overwrite: bool) -> _StreamingMaterializationPlan:
    """Plan an ingest of a static dataset without a time axis (CLIM-1448).

    There are no periods to compare, so a stored dataset is current: an ingest without
    ``overwrite`` keeps it, and one with ``overwrite`` fetches it again into a replacement that
    the write branch moves to once it is complete.
    """
    has_store = storage.repository_exists(store_path) and not is_store_empty(store_path)
    if has_store and not overwrite:
        action = SyncAction.NO_OP
    elif has_store:
        action = SyncAction.REMATERIALIZE
    else:
        action = SyncAction.APPEND
    # A stored dataset counts as committed data, so a failed rebuild of its replacement raises
    # instead of publishing a store that was never normalized.
    return _StreamingMaterializationPlan(
        action=action, start=None, end=None, periods=None, has_committed_periods=has_store
    )


def _previous_coverage_end(dataset: dict[str, object], plan: _StreamingMaterializationPlan) -> str | None:
    """The coverage end stored data had before an update, or None when all of it is new.

    Only a forward append keeps earlier periods as they were. A new store has none, and a
    rematerialization rewrites every period, so both report None: everything up to the new
    end changed.
    """
    if plan.action != SyncAction.APPEND or not plan.has_committed_periods:
        return None
    try:
        existing = get_latest_artifact_for_dataset_or_404(str(dataset["id"]))
    except HTTPException as exc:
        if exc.status_code != 404:
            raise
        return None
    return existing.coverage.temporal.end


def _create_streaming_artifact(
    *,
    dataset: dict[str, object],
    plugin_path: str,
    start: str | None,
    end: str | None,
    bbox: list[float] | None,
    country_code: str | None,
    overwrite: bool,
    publish: bool,
    request_scope: ArtifactRequestScope,
    on_progress: Callable[[int | None, int | None, str | None], None] | None = None,
    is_cancel_requested: Callable[[], bool] | None = None,
    save_cursor: Callable[[dict[str, object]], None] | None = None,
    periods: list[str] | None = None,
    on_update_planned: Callable[[str | None], None] | None = None,
    refresh_periods: list[str] | None = None,
) -> ArtifactRecord:
    """Create or update one plugin-backed Icechunk artifact.

    The same helper is used for both initial ingest and store-based sync. Planning
    enumerates the missing delta for a forward append, or the complete scope for
    a new store or rematerialization. The orchestrator receives the planned periods
    and fetches only those not already committed in its target Icechunk store.
    """
    if bbox is None:
        raise HTTPException(status_code=400, detail="Streaming ingest requires a bounding box")

    ingestion = dataset.get("ingestion")
    raw_params = ingestion.get("params") if isinstance(ingestion, dict) else None
    if raw_params is None:
        params: dict[str, object] = {}
    elif isinstance(raw_params, dict):
        params = dict(raw_params)
    else:
        raise HTTPException(status_code=500, detail="ingestion.params must be an object")
    if country_code is not None:
        params["country_code"] = country_code

    store_path = downloader.get_icechunk_path(dataset)

    lock = _acquire_store_lock(store_path)
    if not lock.acquire(blocking=False):
        raise HTTPException(
            status_code=409,
            detail=f"An ingest or sync is already running for dataset '{dataset['id']}'. Wait for it to finish.",
        )
    plugin: IngestionPlugin | StaticIngestionPlugin | None = None
    # Set when the store already holds data: the tip of the write branch before this ingest, kept
    # by a rollback branch until the new version is recorded.
    repo: Any | None = None
    rollback_branch: str | None = None
    rollback_snapshot: str | None = None
    replacement_branch: str | None = None
    # Where `main` was before this ingest published to it, when it did.
    published_before: str | None = None
    rewritten = False
    # Whether this ingest committed periods, which normalization then amends into one version, and
    # whether it amended earlier ones away, which leaves data for a collection.
    wrote_this_run = False
    amended_periods = False
    store_committed = False
    plugin_handed_to_orchestrator = False
    ingest_completed = False
    refreshed_indices: list[int] = []
    try:
        timeless = registry_datasets.is_timeless(dataset)
        plugin = _load_streaming_plugin(plugin_path, params=params, static=timeless)
        # Before anything looks at the store, so a killed ingest's branches never reach planning.
        clean_up_interrupted_ingest(store_path)

        if timeless:
            plan = _plan_static_materialization(store_path=store_path, overwrite=overwrite)
        else:
            assert start is not None and end is not None
            plan = _plan_streaming_materialization(
                plugin=cast(IngestionPlugin, plugin),  # loaded against this contract above
                store_path=store_path,
                start=start,
                end=end,
                period_type=str(dataset["period_type"]),
                overwrite=overwrite,
                periods=periods,
            )
        # A rematerialization fetches every period again anyway, so only an update in place
        # refreshes. One with nothing new to append still writes the refreshed periods.
        refresh = list(refresh_periods or []) if plan.action != SyncAction.REMATERIALIZE else []
        if refresh and plan.action == SyncAction.NO_OP:
            plan = replace(plan, action=SyncAction.APPEND, periods=[])
        if plan.action == SyncAction.NO_OP:
            try:
                existing = get_latest_artifact_for_dataset_or_404(str(dataset["id"]))
            except HTTPException as exc:
                if exc.status_code != 404:
                    raise
                # Committed data may outlive its registration after a crash or
                # loss of the index. Validate and register it without refetching.
                logger.warning("Re-registering committed store '%s' without an artifact record", store_path)
            else:
                temporal = existing.coverage.temporal
                # A timeless store has no periods to fall behind: what is stored is the dataset.
                coverage_is_current = (
                    timeless
                    or str(dataset["period_type"]) == "climatology"
                    or (temporal.start == plan.start and temporal.end == plan.end)
                )
                if coverage_is_current:
                    if publish and existing.publication.status != PublicationStatus.PUBLISHED:
                        return publish_artifact_record(existing.artifact_id)
                    return existing
                logger.warning(
                    "Re-registering committed store '%s' because coverage %s..%s is stale",
                    store_path,
                    temporal.start,
                    temporal.end,
                )
        if plan.action != SyncAction.NO_OP and on_update_planned is not None:
            on_update_planned(_previous_coverage_end(dataset, plan))
        materialization_scope = request_scope.model_copy(update={"start": plan.start, "end": plan.end})

        held_back: list[str] = []
        ingest_branch = WRITE_BRANCH
        rematerialize = plan.action == SyncAction.REMATERIALIZE and storage.repository_exists(store_path)
        if rematerialize or (plan.action != SyncAction.NO_OP and plan.has_committed_periods):
            # Keep the current version reachable until the new one is recorded, so a failure after
            # the ingest completes (normalization, the record) resets the write branch to it. A
            # forward append that fails part way keeps the periods it committed instead, so a
            # retry resumes rather than downloading them again.
            existing_repo = storage.open_or_create_repository(store_path)
            rollback_snapshot = existing_repo.lookup_branch(WRITE_BRANCH)
            rollback_branch = f"{_INGEST_BRANCH_PREFIX}rollback-{uuid4().hex}"
            existing_repo.create_branch(rollback_branch, rollback_snapshot)
            repo = existing_repo
        if rematerialize:
            assert repo is not None
            # A prepend or overwrite is built on its own branch and replaces what it holds, and
            # the write branch moves to it only once it is fetched, validated and normalized.
            # Fetching is the least reliable part of ingestion. The branch starts from the write
            # branch, so the version it replaces stays in the history, kept for the retention
            # period like any other.
            replacement_branch = f"{_INGEST_BRANCH_PREFIX}replacement-{uuid4().hex}"
            repo.create_branch(replacement_branch, rollback_snapshot)
            ingest_branch = replacement_branch

        if plan.action != SyncAction.NO_OP and timeless:
            plugin_handed_to_orchestrator = True
            run_static_ingest_sync(
                plugin=cast(StaticIngestionPlugin, plugin),
                params=params,
                dataset=dataset,
                bbox=bbox,
                store_path=store_path,
                is_cancel_requested=is_cancel_requested,
                branch=ingest_branch,
            )
            ingest_completed = True
            wrote_this_run = True
        elif plan.action != SyncAction.NO_OP:
            assert plan.start is not None and plan.end is not None
            plugin_handed_to_orchestrator = True
            result = run_streaming_ingest_sync(
                refresh_periods=refresh if replacement_branch is None else None,
                plugin=cast(IngestionPlugin, plugin),
                params=params,
                dataset=dataset,
                bbox=bbox,
                start=plan.start,
                end=plan.end,
                store_path=store_path,
                period_type=str(dataset["period_type"]),
                on_progress=on_progress,
                is_cancel_requested=is_cancel_requested,
                save_cursor=save_cursor,
                periods=plan.periods,
                committed_periods=plan.committed_periods if replacement_branch is None else [],
                branch=ingest_branch,
                replace=replacement_branch is not None,
            )
            ingest_completed = True
            refreshed_indices = result.refreshed_indices
            held_back = result.held_back
            wrote_this_run = result.periods_written > 0
            # Held-back periods were committed and then reset away, which also leaves data to collect.
            amended_periods = result.periods_written > 1 or bool(held_back)
            if result.periods_written == 0 and (
                replacement_branch is not None or not storage.repository_exists(store_path)
            ):
                raise HTTPException(status_code=409, detail="Source has no data for the requested temporal scope")

        coverage_data = get_data_coverage_for_paths(
            dataset, icechunk_path=str(store_path.resolve()), branch=ingest_branch
        )
        if not coverage_data.get("has_data", True):
            raise HTTPException(
                status_code=409,
                detail="Materialized artifact contains no data for the requested scope",
            )

        coverage = _artifact_coverage(coverage_data)
        # Temporal datasets validate against the cumulative materialization scope, not
        # the raw user request. The latter remains on the record as operation provenance.
        # A brand-new store may legitimately clamp its end to source availability; an
        # update was already planned from the source's exact available period sequence.
        # A run that held back empty periods at its end (see "Empty periods at the end of a run are
        # not stored" in docs/architecture.md) ends before the plan, like a first ingest may.
        if coverage.temporal.start is not None:
            coverage_matches_plan = (
                _temporal_coverage_matches_request_scope(coverage.temporal, materialization_scope)
                if plan.has_committed_periods and not held_back
                else _temporal_coverage_matches_streaming_request_scope(coverage.temporal, materialization_scope)
            )
            if not coverage_matches_plan:
                raise HTTPException(
                    status_code=409,
                    detail=(
                        "Materialized artifact coverage does not match the planned contiguous scope: "
                        f"coverage={coverage.temporal.start}..{coverage.temporal.end}, "
                        f"plan={materialization_scope.start}..{materialization_scope.end}"
                    ),
                )

        normalization = _maybe_build_pyramid(
            store_path, dataset, branch=ingest_branch, amend=wrote_this_run, refreshed_indices=refreshed_indices
        )
        rewritten = normalization.rewritten
        if plan.action != SyncAction.NO_OP and plan.has_committed_periods and not normalization.completed:
            raise RuntimeError(f"Could not normalize '{dataset['id']}'; the dataset update was rolled back")
        if wrote_this_run:
            # Complete now, so a rollback may publish it; a run that fails before here leaves its
            # periods on the write branch unmarked, for a retry. Only the mark: the update stands without it.
            try:
                seal_version(store_path, ingest_branch)
            except Exception:
                logger.warning("Could not mark '%s' as a complete version", store_path, exc_info=True)
        if replacement_branch is not None:
            assert repo is not None
            # The write branch moves from the old version to the complete new one in one step.
            # Nothing else moves it meanwhile: the writer lease keeps other processes out and the
            # store lock other ingests, which is also what lets a failure reset it below.
            writer_lease.ensure_held()
            repo.reset_branch(WRITE_BRANCH, repo.lookup_branch(replacement_branch))
        if (
            storage.repository_exists(store_path)
            and published_snapshot(storage.open_or_create_repository(store_path)) is not None
        ):
            # A published dataset's readers move to the new version before its record is written,
            # as every publication does: the branch decides, the record follows.
            published_before = publish_snapshot(store_path)
        # Once per sync run, here rather than per commit: a streaming ingest commits one
        # period at a time, so rendering on each would produce a few hundred PNGs during a
        # historical backfill and keep the last. After the write branch has moved, so it renders
        # the new version. Never raises — see write_dataset_thumbnail.
        write_dataset_thumbnail(store_path, dataset)

        record = ArtifactRecord(
            artifact_id=str(uuid4()),
            dataset_id=str(dataset["id"]),
            dataset_name=str(dataset["name"]),
            variable=str(dataset["variable"]),
            period_type=str(dataset.get("period_type")) if dataset.get("period_type") is not None else None,
            version=_resolve_artifact_version(dataset),
            format=ArtifactFormat.ICECHUNK,
            # As written, not resolved: a folder of `catalog/` may be a link to another disk.
            path=os.path.abspath(store_path),
            asset_paths=[os.path.abspath(store_path)],
            # After the write branch has moved, like the thumbnail: the size and statistics of the new version.
            size_bytes=stored_bytes(store_path),
            statistics=measure_statistics(store_path, str(dataset["variable"])),
            variables=[str(dataset["variable"])],
            request_scope=request_scope,
            coverage=coverage,
            provisional_periods=_recorded_provisional_periods(store_path, dataset),
            created_at=datetime.now(UTC),
            publication=ArtifactPublication(),
        )
        stored_record = _upsert_artifact_record(record, overwrite=overwrite)
        store_committed = True
        if published_before is not None:
            # The branch moved above, so the record follows it.
            return _record_publication(stored_record)
        if stored_record.publication.status == PublicationStatus.PUBLISHED:
            return stored_record
        if publish:
            return publish_artifact_record(stored_record.artifact_id)
        return stored_record
    finally:
        try:
            rollback_error: Exception | None = None
            if not plugin_handed_to_orchestrator and plugin is not None:
                try:
                    close_ingestion_plugin(plugin)
                except Exception:
                    logger.warning("Could not close ingestion plugin after planning failure", exc_info=True)
            rolled_back = False
            if published_before is not None and not store_committed:
                # Readers go back to the version the record still describes, also after a NO_OP
                # that re-registered the store and so has no rollback of the write branch.
                try:
                    writer_lease.ensure_held()
                    storage.open_or_create_repository(store_path).reset_branch(PUBLISHED_BRANCH, published_before)
                except Exception:
                    logger.error(
                        "Could not move '%s' of '%s' back; the next writer start describes what it holds",
                        PUBLISHED_BRANCH,
                        store_path,
                        exc_info=True,
                    )
            if repo is not None and rollback_snapshot is not None:
                rolled_back = not store_committed and ingest_completed
                if rolled_back:
                    try:
                        writer_lease.ensure_held()
                        repo.reset_branch(WRITE_BRANCH, rollback_snapshot)
                    except Exception as exc:
                        rollback_error = exc
                        logger.error("Could not roll back the update of '%s'", store_path, exc_info=True)
                        rollback_branch = _keep_for_restore(repo, rollback_branch, rollback_snapshot)
                for branch in (rollback_branch, replacement_branch):
                    if branch is None or (rollback_error is not None and branch == rollback_branch):
                        continue  # the rollback branch still names the version to restore by hand
                    _delete_branch(repo, branch, store_path)
            expired = rollback_error is None and repo is not None and _expire_replaced_versions(store_path)
            collected = rollback_error is None and (
                rolled_back or replacement_branch is not None or rewritten or expired or amended_periods
            )
            if collected:
                # Still under the store lock, so nothing is mid-write. Only when something became
                # unreachable: what this ingest replaced, abandoned or expired, or the periods it
                # amended away. Once the retention window is full, a daily sync expires a
                # snapshot a day, so this runs on most of them: 8 s on a 21 GB store of 415,000 files.
                _collect_replaced_versions(store_path)
            kept_partial_append = (
                not store_committed and not ingest_completed and replacement_branch is None and repo is not None
            )
            if collected or kept_partial_append:
                # What the store keeps changed after its size was recorded: cleanup dropped the version
                # a rollback branch held, or a forward append that failed part way kept its periods.
                _refresh_recorded_size(store_path)
            if rollback_error is not None:
                raise RuntimeError(
                    f"Ingestion failed and rollback could not complete for '{store_path}'. "
                    f"Branch '{rollback_branch}' names the version before it, snapshot "
                    f"'{rollback_snapshot}'; reset '{WRITE_BRANCH}' to it before retrying, then delete the branch. "
                    "Nothing else deletes it."
                ) from rollback_error
        finally:
            # Releasing the in-process writer lock must not depend on store cleanup.
            lock.release()


def _recorded_provisional_periods(store_path: Path, dataset: dict[str, object]) -> list[ProvisionalPeriod]:
    """The store's preliminary periods under the template's current ``sync.refresh_after``.

    Derived from the store at the record step, as coverage is, and never stored separately.
    """
    window = refresh_after_from_template(dataset)
    if window is None:
        return []
    period_type = str(dataset["period_type"])
    fetched_at = read_fetched_at(store_path)
    period_ids = read_committed_period_ids_ordered(store_path, period_type)
    if fetched_at is None or len(fetched_at) != len(period_ids):
        return []
    return [
        ProvisionalPeriod(period=found.period, fetched_at=found.fetched_at, final_after=found.final_after)
        for found in provisional_periods(period_ids, fetched_at, period_type, window)
    ]


# Every branch an ingest creates for itself starts with this, and only lives while the ingest runs.
_INGEST_BRANCH_PREFIX = "ogs-ingest-"

# A branch naming the version a failed rollback could not restore; cleanup leaves it for the operator.
_RESTORE_BRANCH_PREFIX = "ogs-restore-"


def _keep_for_restore(repo: Any, branch: str | None, snapshot: str) -> str | None:
    """Name *snapshot* by a branch cleanup leaves alone, in place of the ingest's own *branch*.

    Returns the branch that names it, *branch* itself if a new one could not be made.
    """
    kept = f"{_RESTORE_BRANCH_PREFIX}{uuid4().hex}"
    try:
        writer_lease.ensure_held()
        repo.create_branch(kept, snapshot)
    except Exception:
        logger.error("Could not keep snapshot '%s' on a branch of its own", snapshot, exc_info=True)
        return branch
    if branch is not None:
        _delete_branch(repo, branch)
    return kept


def _delete_branch(repo: Any, branch: str, store_path: Path | None = None) -> bool:
    """Delete *branch*, and return whether it is gone; one already gone is fine.

    Never raises: a branch that could not be deleted is logged and left for the next cleanup
    (:func:`clean_up_interrupted_ingest`), so one failure does not stop the cleanup around it.
    """
    try:
        writer_lease.ensure_held()
        repo.delete_branch(branch)
    except Exception as exc:
        if "ref not found" not in str(exc).lower():
            logger.warning("Could not delete branch '%s' of '%s'", branch, store_path or "a store", exc_info=True)
            return False
    return True


def clean_up_interrupted_ingest(store_path: Path) -> bool:
    """Remove the branches an ingest killed part way left in *store_path*, and free what only they kept.

    An ingest that is killed rather than failing never runs its own cleanup. Its branches hold
    nothing readers use: the write branch is either where the ingest found it or where it moved
    it, and either is a complete version. They only keep an abandoned replacement, or the version
    the write branch replaced, from being collected. A collection left pending by an earlier ingest runs here too,
    once its retention window has passed.

    Call with the store's write lock held. Returns True when it removed a branch.
    """
    if not storage.repository_exists(store_path):
        return False
    removed = False
    try:
        repo = storage.open_or_create_repository(store_path)
        stale = [branch for branch in repo.list_branches() if branch.startswith(_INGEST_BRANCH_PREFIX)]
        deleted = [branch for branch in stale if _delete_branch(repo, branch, store_path)]
        if deleted:
            removed = True
            logger.warning("Removed %d branch(es) of an interrupted ingest from '%s'", len(deleted), store_path)
            _collect_replaced_versions(store_path)
        collect_pending_garbage(store_path)
    except Exception:
        logger.warning("Could not clean up an interrupted ingest in '%s'", store_path, exc_info=True)
    return removed


def _expire_replaced_versions(store_path: Path) -> bool:
    """Drop versions older than `snapshot_retention_days` from the history; return whether any went.

    Expiry keeps every branch's tip. Never raises: a failure is logged and leaves the history as
    it was, and collection still runs.
    """
    try:
        expired = expire_replaced_snapshots(storage.open_or_create_repository(store_path))
    except Exception:
        logger.warning("Could not expire old snapshots in '%s'", store_path, exc_info=True)
        return False
    if expired:
        logger.info("Expired %d snapshots older than the retention setting from '%s'", len(expired), store_path.name)
    return bool(expired)


def expire_and_collect(store_path: Path) -> None:
    """Expire the versions past the retention setting and free what only they kept.

    For a writer other than ingestion, such as an openEO publication, after it has committed.
    Call with the store's write lock held. Never raises.
    """
    if _expire_replaced_versions(store_path):
        _collect_replaced_versions(store_path)


def _collect_replaced_versions(store_path: Path) -> None:
    """Free the data no branch reaches any more.

    A replaced version stays in the history of the write branch, readable and a rollback target, for the
    retention period (`snapshot_retention_days`); an abandoned or expired one is reachable from
    no branch. Objects written within :data:`_GC_RETENTION` are kept for readers that opened
    them, and a pending collection frees them later. Never raises.
    """
    try:
        repo = storage.open_or_create_repository(store_path)
    except Exception:
        logger.warning("Could not open '%s' to collect it", store_path, exc_info=True)
        return
    collect_unreachable_objects(repo, store_path)
    _mark_collection_pending(store_path)
    # A version older than the retention window was freed at once, and the recorded size counted it.
    _refresh_recorded_size(store_path)


# Unreachable objects younger than this are kept. Readers take no store lock, and one that
# opened the write branch while an ingest was committing sits on a snapshot the rollback makes
# unreachable. Icechunk keeps every snapshot newer than the cutoff, and all it references, so
# such a reader can keep reading for this long after the commit it opened. It is a window, not
# a guarantee: a reader still on that interim snapshot after it can fail with "object not
# found". Snapshots a branch still reaches, such as the version published before the failed
# attempt, are never collected.
_GC_RETENTION = timedelta(hours=1)


def collect_unreachable_objects(repo: Any, store_path: Path) -> bool:
    """Delete the snapshots, manifests and chunks that no branch or tag reaches.

    A rolled-back ingest resets the write branch to where it was, so every period the attempt
    committed becomes unreachable, and Icechunk keeps it until collected: on the Norway
    instance a daily store held 44 GB of such data, two thirds of its size. Only unreachable
    objects are removed, so every version any branch or tag can reach is kept, and so is
    anything committed within :data:`_GC_RETENTION`, which a pending collection frees later
    (see :func:`collect_pending_garbage`).

    Call with the store's write lock held. Never raises, and returns whether it ran; a failure
    leaves the objects for a later collection and must not mask the ingest's own outcome.
    """
    try:
        writer_lease.ensure_held()
        summary = repo.garbage_collect(datetime.now(UTC) - _GC_RETENTION)
    except Exception:
        logger.warning("Could not collect unreachable objects in '%s'", store_path, exc_info=True)
        return False
    freed = int(getattr(summary, "bytes_deleted", 0) or 0)
    if freed:
        logger.info(
            "Collected %.1f MB of unreachable data from '%s' (%d snapshots)",
            freed / 1e6,
            store_path.name,
            int(getattr(summary, "snapshots_deleted", 0) or 0),
        )
    return True


def _collection_marker(store_path: Path) -> Path:
    return layout.collection_marker(store_path.name.removesuffix(".icechunk"))


def _mark_collection_pending(store_path: Path, *, at: datetime | None = None) -> None:
    """Record that *store_path* holds unreachable objects too recent to collect yet.

    A file in the data folder holding the time, so the collection survives a restart and runs
    whether or not the dataset is ever synced again. A later rollback moves the time forward.
    """
    marker = _collection_marker(store_path)
    try:
        marker.parent.mkdir(parents=True, exist_ok=True)
        marker.write_text((at or datetime.now(UTC)).isoformat())
    except OSError:
        logger.warning("Could not mark a pending collection for '%s'", store_path, exc_info=True)


def _move_collection_after_writes(store_path: Path) -> None:
    """Move a pending collection of *store_path* to its newest update, when that is later than the marker.

    The newest update is the first entry of Icechunk's operations log, a commit, reset or branch
    change. Its time is written by GeoService, so it compares with the marker's on one clock; an
    object's last-modified time comes from the storage's clock, which on S3 is the bucket's.
    """
    marker = _collection_marker(store_path)
    try:
        marked = datetime.fromisoformat(marker.read_text().strip())
    except (OSError, ValueError):
        return  # none pending, or unreadable, which `collect_pending_garbage` collects at once
    if not storage.repository_exists(store_path):
        return
    newest = next(iter(storage.open_repository(store_path).ops_log()), None)
    if newest is not None and newest.updated_at > marked:
        _mark_collection_pending(store_path, at=newest.updated_at)


def collect_pending_garbage(store_path: Path) -> bool:
    """Run a collection marked pending for *store_path* once its retention window has passed.

    Call with the store's write lock held. Everything the marked rollback or replacement left
    unreachable was committed before the marker's time, so a collection at least
    :data:`_GC_RETENTION` later frees all of it; the marker is then removed. The recorded size
    counts only what a branch reaches, so it does not change. Returns True when a collection ran.
    """
    marker = _collection_marker(store_path)
    try:
        marked = datetime.fromisoformat(marker.read_text().strip())
    except FileNotFoundError:
        return False
    except (OSError, ValueError):
        logger.warning("Unreadable pending-collection marker '%s'; collecting now", marker, exc_info=True)
        marked = datetime.min.replace(tzinfo=UTC)
    if datetime.now(UTC) - marked < _GC_RETENTION:
        return False
    if not storage.repository_exists(store_path):
        marker.unlink(missing_ok=True)
        return False
    if not collect_unreachable_objects(storage.open_or_create_repository(store_path), store_path):
        return False
    marker.unlink(missing_ok=True)
    return True


def clean_up_interrupted_ingests() -> int:
    """Clean up after every ingest a previous process left part way; return how many stores changed.

    Run by the writer at startup, so a store that is never ingested again is cleaned up too: a
    killed overwrite's branches, and what a killed pyramid build wrote. Nothing of the previous
    process is still writing, so a pending collection is moved to start after the store's newest
    write, which covers whatever it wrote after marking; a clean restart moves nothing. A store an
    ingest already holds is skipped.
    """
    changed = 0
    for store_path in layout.raster_stores():
        lock = _acquire_store_lock(store_path)
        if not lock.acquire(blocking=False):
            continue
        try:
            _move_collection_after_writes(store_path)
            changed += clean_up_interrupted_ingest(store_path)
        finally:
            lock.release()
    return changed


def remove_files_no_record_names() -> int:
    """Remove the vector and table files no record names or lists as replaced; return how many.

    Run by the writer at startup, when no write is in progress, with the rule a write applies to
    its own folder (`shared.versions.remove_unneeded`): such a file was left by a write stopped
    before its record, or replaced longer ago than the grace period, and no reader can hold it.
    A folder no record names is left alone: its records may be missing rather than its files
    unwanted, as when `catalog/` is restored before `artifacts/records.json`. A first write
    stopped part way is removed by the next write of that dataset instead.
    """
    from open_geo_service.shared.versions import needed_keys

    objects = storage.objects()
    needed: set[str] = set()
    for record in _load_records():
        if record.format in (ArtifactFormat.GEOPARQUET, ArtifactFormat.PARQUET):
            needed |= needed_keys(record)
    needed |= {key.removesuffix(".parquet") + ".pmtiles" for key in needed if key.endswith(".parquet")}
    named_folders = {key.rpartition("/")[0] for key in needed}
    removed = 0
    for kind in (layout.Kind.VECTOR, layout.Kind.TABLE):
        for listed in objects.scan(f"{layout.CATALOG}/{kind.value}"):
            unneeded = listed.key.endswith((".parquet", ".pmtiles")) and listed.key not in needed
            if unneeded and listed.key.rpartition("/")[0] in named_folders:
                logger.info("Removing '%s', which no record names", listed.key)
                objects.delete(listed.key)
                removed += 1
    return removed


def collect_pending_garbage_everywhere() -> int:
    """Run every collection that is due, skipping a store an ingest holds; returns how many ran.

    Called at startup and periodically on a writable instance, which is what guarantees a
    failed attempt's data is freed even when it was the last ingest the store will see.
    """
    collected = 0
    for dataset_id in layout.pending_collections():
        store_path = layout.raster_store(dataset_id)
        lock = _acquire_store_lock(store_path)
        if not lock.acquire(blocking=False):
            continue  # an ingest is running; its own recovery or the next sweep collects
        try:
            collected += collect_pending_garbage(store_path)
        except Exception:
            logger.warning("Pending collection failed for '%s'", store_path, exc_info=True)
        finally:
            lock.release()
    return collected


def _maybe_build_pyramid(
    store_path: Path,
    dataset: dict[str, object],
    *,
    branch: str = WRITE_BRANCH,
    amend: bool = False,
    refreshed_indices: list[int] | None = None,
) -> _StoreNormalizationResult:
    """Apply GeoZarr conventions and a multiscale pyramid to what *branch* of the Icechunk store holds.

    With *amend*, each change joins the branch's last commit, the one the ingest just wrote, so
    the sync leaves a single, complete version.

    Streaming ingest writes a flat store with root GeoZarr attrs but no
    ``spatial_ref`` CRS coordinate or pyramid levels. This rewrites the store via
    ``write_to_icechunk_store`` to add them, so every Icechunk store follows the
    same GeoZarr layout regardless of size.

    The rewrite is one commit on *branch* of the same repository, read lazily from the version
    the branch held before it: a readonly session keeps the version it opened, so topozarr
    streams the pyramid out of it while the commit is written, without materialising the whole
    store in RAM. Readers of *branch* see the old version until the commit lands and the new one
    after, with no moment in between.

    A *temporal append* to an already-normalised flat store produces nothing new, though:
    ``spatial_ref`` is a scalar that survives the append and streaming refreshes the root
    attrs on every commit. We detect that case and skip the read-rewrite entirely, avoiding
    the write amplification of re-emitting the whole store on every sync.

    A temporal append to a pyramid store only needs the coarser levels extended to the
    periods level 0 has gained, which ``append_pyramid_levels`` does in place, and periods
    refreshed in place on level 0 (``refreshed_indices``) only need their coarser levels
    rewritten, which ``rewrite_pyramid_levels`` does. Anything else (a first ingest, a
    replacement, a changed resampling method) rebuilds.

    Returns whether normalization completed and whether it rewrote the store.
    Errors remain logged and swallowed so a brand-new plain flat artifact can
    still be registered; callers updating an existing store use the result to
    roll back instead.
    """
    from open_geo_service.data_accessor.services.accessor import open_icechunk_dataset

    pyramid_method = downloader.resampling_method_from_template(dataset)
    try:
        appended = downloader.append_pyramid_levels(
            store_path, pyramid_method=pyramid_method, branch=branch, amend=amend
        )
        if appended is not None and refreshed_indices:
            appended = downloader.rewrite_pyramid_levels(
                store_path, refreshed_indices, pyramid_method=pyramid_method, branch=branch, amend=amend
            )
    except Exception:
        # One commit each, so a failure leaves the store as the last one committed it.
        logger.warning("Could not update the pyramid levels of '%s'; rebuilding", store_path.name, exc_info=True)
        appended = None
    if appended is not None:
        return _StoreNormalizationResult(completed=True)

    try:
        # Stored chunks, one period each, not merged along time: topozarr sizes each level's
        # time shards from the source's dask chunks, and a sync appends one period at a time,
        # so a shard several periods wide would be rewritten on every append (CLIM-879).
        # Splitting merged chunks afterwards instead made the build five times slower and
        # larger in memory, since every split re-reads its merged block (CLIM-1765).
        # With `fetched_at`, so the rebuilt store keeps it on every level.
        ds = open_icechunk_dataset(store_path, merge_time=False, branch=branch, with_fetched_at=True)
    except Exception:
        logger.warning("Could not open Icechunk store for GeoZarr write; skipping", exc_info=True)
        return _StoreNormalizationResult(completed=False)

    try:
        # None for a static dataset without a time axis (CLIM-1448).
        t_dim = next((d for d in ("t", *TIME_ALIASES) if d in ds.sizes), None)
        already_normalized = "spatial_ref" in ds.coords or "spatial_ref" in ds.variables
        if already_normalized and "x" in ds.sizes and "y" in ds.sizes and not downloader.needs_pyramid(ds):
            # A flat, already-normalized store needs no read-rewrite — but streaming ingests
            # append one period at a time, leaving the time coordinate chunked at size 1.
            # That makes a map client fetch one tiny chunk per timestep to read the axis
            # (thousands of requests for a multi-year daily store), so re-chunk just the
            # coordinate here (cheap; data variables untouched).
            if t_dim is not None:
                try:
                    downloader.ensure_time_coordinate_chunking(store_path, t_dim, branch=branch, amend=amend)
                except Exception:
                    logger.warning("Time-coordinate re-chunk failed for '%s'", store_path.name, exc_info=True)
            logger.info(
                "Store '%s' is already GeoZarr-normalized and flat; skipping read-rewrite",
                store_path.name,
            )
            return _StoreNormalizationResult(completed=True)
        # `ds` reads lazily from the version the branch held, which the commit leaves as it was.
        # Lazy rather than loaded: the whole store is 3.47 GB for Uganda's GPP. Until the old
        # version is collected it costs disk instead, as one extra copy.
        #
        # Marked before the build, so what it writes is collected even if it is killed part way:
        # chunks no snapshot references, which nothing else would collect on a first ingest. A
        # failure marks again once it has stopped writing; after a kill, the writer's startup does.
        _mark_collection_pending(store_path)
        try:
            downloader.write_to_icechunk_store(
                ds,
                store_path,
                t_dim=t_dim,
                pyramid_method=downloader.resampling_method_from_template(dataset),
                class_values=downloader.class_values_from_template(dataset),
                commit_message="Applied GeoZarr conventions",
                branch=branch,
                amend=amend,
            )
        except Exception:
            _mark_collection_pending(store_path)
            raise
    except Exception:
        logger.error(
            "GeoZarr/pyramid write failed for '%s'; flat Icechunk artifact will be used as-is",
            store_path.name,
            exc_info=True,
        )
        return _StoreNormalizationResult(completed=False)
    finally:
        ds.close()
    return _StoreNormalizationResult(completed=True, rewritten=True)


def _load_streaming_plugin(
    plugin_path: str, *, params: dict[str, object], static: bool = False
) -> IngestionPlugin | StaticIngestionPlugin:
    """Load and instantiate one streaming plugin class from a dotted import path.

    A static dataset's plugin is checked against the static contract (``fetch``), every other
    against the temporal one (``periods`` and ``fetch_period``).

    Template-defined `ingestion.params` are treated as plugin
    configuration and passed to the constructor here. The same params are also
    forwarded later to `fetch_period(...)` so plugins may keep configuration in
    constructor state, per-call kwargs, or both.
    """
    from open_geo_service.shared.plugin_loader import instantiate_plugin, instantiate_static_plugin

    module_path, _, attr_name = plugin_path.rpartition(".")
    if not module_path or not attr_name:
        raise HTTPException(status_code=500, detail=f"Invalid ingestion.plugin path '{plugin_path}'")
    try:
        plugin: IngestionPlugin | StaticIngestionPlugin = (
            instantiate_static_plugin(plugin_path, dict(params))
            if static
            else instantiate_plugin(plugin_path, dict(params))
        )
    except HTTPException:
        raise
    except Exception as exc:
        logger.error("Failed to load ingestion.plugin '%s'", plugin_path, exc_info=exc)
        raise HTTPException(status_code=500, detail=f"Failed to load ingestion.plugin '{plugin_path}'") from exc
    return plugin


def register_artifact_record(record: ArtifactRecord, *, publish: bool, replace_store: bool = False) -> ArtifactRecord:
    """Store a pre-built artifact record and optionally publish it to STAC.

    ``replace_store`` is for a writer that replaces one managed store as a whole, such
    as openEO ``save_result``. It keeps that store's logical artifact id and publication
    state even when the rewrite changes request scope, and coalesces stale duplicate
    records for the same store. Other callers retain request-scope overwrite semantics.
    """
    stored = _upsert_artifact_record(record, overwrite=True, replace_store=replace_store)
    # A rewrite of a published store publishes the new version too: readers follow the branch.
    if publish or stored.publication.status == PublicationStatus.PUBLISHED:
        return publish_artifact_record(stored.artifact_id)
    return stored


def publish_artifact_record(artifact_id: str, snapshot_id: str | None = None) -> ArtifactRecord:
    """Publish an artifact and persist publication metadata.

    For an Icechunk raster `main` decides and the record follows: the branch moves first, to the
    tip of the write branch or to *snapshot_id*, an older version kept by retention, which rolls
    the dataset back. Readers outside GeoService see only the branch. Call while no ingest of the
    same store runs.

    A rollback also describes the version it publishes on the record: its coverage and
    statistics. The write branch keeps the newer versions; publishing it again, which the next
    sync does, describes it again too.
    """
    record = get_artifact_or_404(artifact_id)
    if record.format == ArtifactFormat.ICECHUNK and record.path:
        store_path = Path(record.path)
        if not storage.repository_exists(store_path):
            raise HTTPException(status_code=409, detail=f"Artifact '{artifact_id}' has no store at {store_path}")
        rolled_back = snapshot_id is None and _rolled_back(store_path)
        try:
            publish_snapshot(store_path, snapshot_id)
        except ValueError as exc:
            raise HTTPException(status_code=404, detail=str(exc)) from exc
        if snapshot_id is not None or rolled_back:
            record = _describing_published(record, store_path)
    elif snapshot_id is not None:
        raise HTTPException(status_code=409, detail=f"Artifact '{artifact_id}' has no versions to publish")
    return _record_publication(record)


def _rolled_back(store_path: Path) -> bool:
    """Whether `main` holds an older version than a complete tip of the write branch, as after a rollback.

    A sync that failed part way also leaves `main` behind, but on a tip not marked complete. Call
    holding the store lock: an ingest between sealing the write branch and publishing it looks the same.
    """
    if not storage.repository_exists(store_path):
        return False
    repo = storage.open_or_create_repository(store_path)
    published = published_snapshot(repo)
    tip = next(iter(repo.ancestry(branch=WRITE_BRANCH)))
    return published is not None and published != str(tip.id) and bool(tip.metadata.get("ogs_complete"))


def _describing_published(record: ArtifactRecord, store_path: Path) -> ArtifactRecord:
    """*record* with the coverage and statistics of the version `main` holds."""
    coverage = get_data_coverage_for_paths(
        {"period_type": record.period_type}, icechunk_path=str(store_path), branch=PUBLISHED_BRANCH
    )
    statistics = measure_statistics(store_path, record.variable, branch=PUBLISHED_BRANCH) if record.variable else None
    return record.model_copy(update={"coverage": _artifact_coverage(coverage), "statistics": statistics})


def _artifact_coverage(coverage_data: dict[str, Any]) -> ArtifactCoverage:
    """The coverage `get_data_coverage_for_paths` reports, as a record holds it."""
    wgs84 = coverage_data["coverage"].get("spatial_wgs84")
    return ArtifactCoverage(
        temporal=CoverageTemporal(**coverage_data["coverage"]["temporal"]),
        spatial=CoverageSpatial(**coverage_data["coverage"]["spatial"]),
        spatial_wgs84=CoverageSpatial(**wgs84) if wgs84 else None,
    )


def _record_publication(record: ArtifactRecord) -> ArtifactRecord:
    """Mark *record* published, keeping its publication metadata if it already was.

    For an Icechunk raster, also note the snapshot of `main` it now describes.
    """
    artifact_id = record.artifact_id
    published = record if record.publication.status == PublicationStatus.PUBLISHED else publish_artifact(record)
    if (
        published.format == ArtifactFormat.ICECHUNK
        and published.path
        and storage.repository_exists(Path(published.path))
    ):
        snapshot = published_snapshot(storage.open_or_create_repository(Path(published.path)))
        published = published.model_copy(
            update={"publication": published.publication.model_copy(update={"snapshot_id": snapshot})}
        )

    def mutate(records: list[ArtifactRecord]) -> ArtifactRecord:
        for index, stored in enumerate(records):
            if stored.artifact_id != artifact_id:
                continue
            records[index] = published
            return published
        raise HTTPException(status_code=404, detail=f"Artifact '{artifact_id}' not found")

    return _mutate_records(mutate)


def reconcile_published_branches() -> int:
    """Bring each raster store's `main` branch and its records into step; return how many changed.

    Run by the writer at startup. Publication and sync move `main` before they write the record,
    so a crash between the two leaves a newest record that is not marked published, or that
    describes an earlier snapshot than `main` holds; the record then follows the branch. A store
    with a published record and nothing on `main` is published from its write branch. A new
    store whose creation stopped before its write branch, with or without a record, gets it, so a
    retry can write to it. A store written before the write branch existed is left to
    `migrate_layout`, which a writer does not start without. There is no unpublishing, so nothing
    else leaves the two apart.
    """
    by_store: dict[str, list[ArtifactRecord]] = {}
    for record in _load_records():
        if record.format == ArtifactFormat.ICECHUNK and record.path:
            by_store.setdefault(record.path, []).append(record)
    changed = 0
    for path, records in by_store.items():
        store_path = Path(path)
        if not storage.repository_exists(store_path):
            continue
        try:
            if needs_adoption(store_path):
                continue
            any_published = any(r.publication.status == PublicationStatus.PUBLISHED for r in records)
            adopted = adopt_write_branch(store_path, published=False)
            tip = published_snapshot(storage.open_or_create_repository(store_path))
            newest = max(records, key=lambda record: record.created_at)
            published = newest.publication.status == PublicationStatus.PUBLISHED
            if tip is None and any_published:
                publish_snapshot(store_path)
                # Its tip may hold more than the record describes, such as periods a failed sync kept.
                _record_publication(_describing_published(newest, store_path))
            elif tip is not None and not published:
                _record_publication(newest)
            elif tip is not None and newest.publication.snapshot_id != tip:
                _record_publication(_describing_published(newest, store_path))
            else:
                changed += adopted
                continue
        except Exception:
            logger.warning("Could not reconcile the publication of '%s'", store_path, exc_info=True)
            continue
        changed += 1
        logger.warning("Brought the publication of '%s' and its record into step", store_path.name)
    registered = {Path(path).resolve() for path in by_store}
    for store_path in layout.raster_stores():
        if store_path.resolve() in registered or not storage.repository_exists(store_path):
            continue
        try:
            changed += not needs_adoption(store_path) and adopt_write_branch(store_path, published=False)
        except Exception:
            logger.warning("Could not give '%s' its write branch", store_path, exc_info=True)
    return changed


def sync_dataset(
    *,
    dataset_id: str,
    end: str | None,
    publish: bool,
    on_progress: Callable[[int | None, int | None, str | None], None] | None = None,
) -> SyncResponse:
    """Resolve sync inputs and delegate managed-dataset sync to the sync engine.

    The service layer stays thin on purpose: it validates that the requested
    public dataset id resolves to a managed dataset plus a source template, then
    hands execution to `sync_engine.run_sync(...)`.
    """
    latest_artifact = get_latest_artifact_for_dataset_or_404(dataset_id)
    _refuse_non_raster_sync(latest_artifact)
    if latest_artifact.format == ArtifactFormat.PARQUET:
        return _sync_table(latest_artifact, end=end, publish=publish, on_progress=on_progress)
    source_dataset = registry_datasets.get_dataset(latest_artifact.dataset_id)
    if source_dataset is None:
        raise HTTPException(status_code=404, detail=f"Source dataset '{latest_artifact.dataset_id}' not found")
    if latest_artifact.format == ArtifactFormat.ICECHUNK and latest_artifact.path:
        # After a rollback, the sync publishes the write branch again, also when nothing new is due. An
        # ingest holding the store publishes it itself.
        lock = _acquire_store_lock(Path(latest_artifact.path))
        if lock.acquire(blocking=False):
            try:
                if _rolled_back(Path(latest_artifact.path)):
                    latest_artifact = publish_artifact_record(latest_artifact.artifact_id)
            finally:
                lock.release()
    extent = get_extent()
    resolved_country_code = extent.get("country_code") if extent else None
    try:
        return run_sync(
            latest_artifact=latest_artifact,
            source_dataset=source_dataset,
            requested_end=end,
            country_code=resolved_country_code,
            publish=publish,
            create_artifact_fn=create_artifact,
            get_dataset_fn=get_dataset_or_404,
            on_progress=on_progress,
        )
    except SyncConfigurationError as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


def plan_sync_dataset(
    *,
    dataset_id: str,
    end: str | None,
) -> SyncDetail:
    """Return the sync plan for a managed dataset without downloading or writing artifacts."""
    latest_artifact = get_latest_artifact_for_dataset_or_404(dataset_id)
    _refuse_non_raster_sync(latest_artifact)
    if latest_artifact.format == ArtifactFormat.PARQUET:
        from open_geo_service.tables.ingest import plan_table_sync

        try:
            return plan_table_sync(_table_template_or_409(latest_artifact), latest_artifact, end)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc
    source_dataset = registry_datasets.get_dataset(latest_artifact.dataset_id)
    if source_dataset is None:
        raise HTTPException(status_code=404, detail=f"Source dataset '{latest_artifact.dataset_id}' not found")
    try:
        return plan_sync(
            latest_artifact=latest_artifact,
            source_dataset=source_dataset,
            requested_end=end,
        )
    except SyncConfigurationError as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc


def _table_template_or_409(record: ArtifactRecord) -> dict[str, Any]:
    """The template a table dataset is synced from; a computed table has none, its pipeline updates it."""
    from open_geo_service.tables.templates import get_table_template

    template = get_table_template(record.dataset_id)
    if template is None:
        raise HTTPException(
            status_code=409,
            detail=(
                f"Table dataset '{record.dataset_id}' has no data source to sync from; "
                "the pipeline that computes it writes its rows"
            ),
        )
    return template


def _sync_table(
    record: ArtifactRecord,
    *,
    end: str | None,
    publish: bool,
    on_progress: Callable[[int | None, int | None, str | None], None] | None,
) -> SyncResponse:
    """Sync a table dataset from its template: the periods after its last one that the source has."""
    from open_geo_service.tables.ingest import sync_table

    try:
        detail, written = sync_table(
            _table_template_or_409(record), record, end=end, publish=publish, on_progress=on_progress
        )
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    return SyncResponse(
        sync_id=written.artifact_id if written is not None else None,
        status="completed" if written is not None else "up_to_date",
        message=detail.message,
        dataset=get_dataset_or_404(record.dataset_id),
        sync_detail=detail,
    )


def _refuse_non_raster_sync(artifact: ArtifactRecord) -> None:
    """Refuse to plan or run a raster sync for a record that is not a raster.

    The whole sync engine is period arithmetic: it resolves a target end, compares it against
    `coverage.temporal.end` and appends or rematerializes the missing periods. A feature
    collection has no temporal axis and no `period_type`, so every one of those steps is
    meaningless for it, and rematerialize would call `create_artifact` — the raster door.

    Refused here with a message that says so, rather than leaving it to fail further in. A
    feature collection refreshes by re-running its provider (CLIM-926), which lands on
    `create_feature_artifact` and replaces the record in place.
    """
    if artifact.format != ArtifactFormat.GEOPARQUET:
        return
    raise HTTPException(
        status_code=409,
        detail=(
            f"Dataset '{managed_dataset_id_for(artifact)}' is a feature collection and is not "
            "synced on the raster period axis; refresh it by re-running its provider"
        ),
    )


def get_dataset_zarr_store_file_or_404(
    dataset_id: str, relative_path: str, range_header: str | None = None
) -> Response | dict[str, object]:
    """Serve a file, metadata document, or directory listing within a dataset Zarr store."""
    artifact = _readable_store(dataset_id)
    if artifact is None:
        raise HTTPException(status_code=404, detail=f"Dataset '{dataset_id}' not found")
    session = _open_icechunk_store_or_404(artifact)
    return _get_icechunk_store_path_or_404(
        dataset_id=dataset_id, session=session, relative_path=relative_path, range_header=range_header
    )


def serve_icechunk_file(dataset_id: str, file_path: str) -> Response:
    """Serve a raw Icechunk store file for native SDK access via icechunk.http_storage()."""
    artifact = _get_latest_published_icechunk_artifact(dataset_id)
    # Normalised as written rather than resolved, so a linked folder of `catalog/` is served.
    store_root = Path(os.path.abspath(artifact.path or artifact.asset_paths[0]))

    # A client given the asset href, which ends in a slash, asks for `<href>/repo`; without the
    # strip, `//repo` would name the absolute path /repo.
    full_path = Path(os.path.abspath(store_root / file_path.lstrip("/")))
    if not full_path.is_relative_to(store_root):
        raise HTTPException(status_code=404, detail="Not found")
    if not storage.exists(full_path):
        raise HTTPException(status_code=404, detail=f"Icechunk store file not found: {file_path}")
    top = full_path.relative_to(store_root).parts[0]
    if top == "repo":
        # Every reader starts at `repo`, which names the branches; refused, as `/zarr` refuses it,
        # for a store whose `main` is not yet the published version (`read_snapshot`).
        import icechunk

        try:
            read_snapshot(storage.open_repository(store_root))
        except icechunk.RefNotFoundError as exc:
            raise HTTPException(status_code=404, detail="Icechunk store has no readable branch") from exc

    cache = headers.IMMUTABLE_CACHE if top in headers.IMMUTABLE_ICECHUNK_FOLDERS else headers.REVALIDATE
    return storage.file_response(full_path, media_type="application/octet-stream", headers={"Cache-Control": cache})


def _latest_published_raster_artifacts_cached() -> dict[str, ArtifactRecord]:
    """Return `latest_published_raster_artifacts_by_dataset()`, recomputed only when records.json changes.

    A map view requests hundreds of chunks, and resolving the dataset from scratch reads, validates
    and path-resolves every record on the instance each time. Record writes replace records.json
    whole, so the cache is keyed on its path, modification time and size, which catches writes by
    other processes, and on this process's write count, which catches writes the modification time
    cannot tell apart where it is coarse. A store deleted from disk without a record change stays in
    the result until the next write; serving it then fails as a missing path.
    """
    global _store_artifacts_cache
    # Shared by every caller, so read as the instance, and checked per caller by `_readable_store`.
    with access.reading_as(None):
        try:
            stat = ARTIFACTS_INDEX_PATH.stat()
        except OSError:
            return latest_published_raster_artifacts_by_dataset()
        key = (str(ARTIFACTS_INDEX_PATH), stat.st_mtime_ns, stat.st_size, _records_write_count)
        if _store_artifacts_cache is not None and _store_artifacts_cache[0] == key:
            return _store_artifacts_cache[1]
        artifacts = latest_published_raster_artifacts_by_dataset()
    _store_artifacts_cache = (key, artifacts)
    # A dataset deleted and ingested again has a new store at the same path; reopen everything.
    with _open_stores_lock:
        _open_repositories.clear()
        _open_sessions.clear()
    return artifacts


def _readable_store(dataset_id: str) -> ArtifactRecord | None:
    """The published raster the current reader may read, from the records cached for every caller."""
    artifact = _latest_published_raster_artifacts_cached().get(dataset_id)
    return artifact if artifact is not None and access.readable(dataset_id) else None


def _get_latest_published_icechunk_artifact(dataset_id: str) -> ArtifactRecord:
    """Return the latest published Icechunk artifact for dataset_id, or raise 404/409."""
    artifact = _readable_store(dataset_id)
    if artifact is None:
        raise HTTPException(status_code=404, detail=f"Dataset '{dataset_id}' not found")
    if artifact.format != ArtifactFormat.ICECHUNK:
        raise HTTPException(status_code=409, detail=f"Dataset '{dataset_id}' is not Icechunk-backed")
    return artifact


def _open_icechunk_store_or_404(artifact: ArtifactRecord) -> _IcechunkSession:
    """Return a read-only session on the version readers see: the tip of `main` once published.

    The repository stays open between requests, so its snapshot and manifests stay in its cache,
    and the session is reopened only when the branch has moved. A chunk request then costs one
    read of the branch ref besides the chunk itself (CLIM-1580). Each open repository keeps its
    own caches until the records change and everything is reopened.

    A store without its branches is a 404; any other failure to read them is a 500.
    """
    if artifact.format != ArtifactFormat.ICECHUNK:
        raise HTTPException(status_code=409, detail="Artifact is not an Icechunk-backed Zarr store")
    store_path = artifact.path or (artifact.asset_paths[0] if artifact.asset_paths else None)
    if store_path is None:
        raise HTTPException(status_code=409, detail="Artifact has no resolvable store path")

    import icechunk

    repo = _open_repositories.get(store_path)
    if repo is None:
        with _open_stores_lock:
            repo = _open_repositories.get(store_path)
            if repo is None:
                path = Path(store_path).resolve()
                if not storage.repository_exists(path):
                    raise HTTPException(status_code=404, detail="Icechunk store path does not exist on disk")
                repo = storage.open_repository(path)
                _open_repositories[store_path] = repo
    try:
        snapshot_id = read_snapshot(repo)
    except icechunk.IcechunkError as exc:
        # Drop the repository, so a transient failure is not kept for the next request.
        with _open_stores_lock:
            if _open_repositories.get(store_path) is repo:
                del _open_repositories[store_path]
        if isinstance(exc, icechunk.RefNotFoundError):
            raise HTTPException(status_code=404, detail="Icechunk store has no readable branch") from exc
        raise _store_read_failed(store_path, exc) from exc
    session = _open_sessions.get(store_path)
    if session is None or session.snapshot_id != snapshot_id:
        with _open_stores_lock:
            session = _open_sessions.get(store_path)
            if session is None or session.snapshot_id != snapshot_id:
                store = cast(_IcechunkReadableStore, repo.readonly_session(snapshot_id=snapshot_id).store)
                session = _IcechunkSession(store=store, snapshot_id=snapshot_id, store_path=store_path)
                _open_sessions[store_path] = session
    return session


def _run_async(coroutine: Coroutine[Any, Any, StoreResult]) -> StoreResult:
    """Run an async Icechunk store call from sync route and service code.

    On zarr's long-lived I/O loop: a new event loop per call cost more than the read itself.
    """
    return zarr_sync(coroutine)


def _store_read_failed(where: str, exc: Exception) -> HTTPException:
    """A 500 for a store that exists but cannot be read, logged with its cause.

    Raised as an HTTPException rather than left to escape: an unhandled error is answered above
    the CORS middleware, so the browser would see a CORS failure instead of the 500.
    """
    logger.error("Icechunk read failed at %s: %s", where, exc)
    return HTTPException(status_code=500, detail="Icechunk store could not be read")


def _icechunk_list_dir(store: _IcechunkReadableStore, prefix: str) -> list[str]:
    async def collect() -> list[str]:
        items: list[str] = []
        async for item in store.list_dir(prefix):
            items.append(item)
        return items

    return _run_async(collect())


def _icechunk_get(store: _IcechunkReadableStore, key: str, byte_range: ByteRequest | None = None) -> bytes | None:
    """The bytes at *key*, or *byte_range* of them; None for anything Icechunk cannot address.

    A browser probing an unknown store asks for keys that are not Zarr keys at all, and Icechunk
    rejects those as ``KeyError`` (``NodeNotFoundError`` is one) or as ``InvalidInputError:
    invalid zarr key format`` for paths outside the Zarr namespace entirely (``repo``,
    ``refs/branch.main/ref.json`` — the layout probes zarr-viewer uses to decide whether a URL
    is an Icechunk repository).

    Both mean "not here", so both must answer None. Letting the second escape turned a probe
    into a 500, and because an unhandled 500 is raised above the CORS middleware it reached the
    browser with no ``Access-Control-Allow-Origin`` — reported as a CORS failure, which is not
    where anyone would look for a missing-key bug.

    Any other Icechunk error, such as a ``StorageError`` for a chunk file that is gone, is a 500:
    answering it as missing would show a fill value where the data is broken.
    """
    from icechunk import IcechunkError, InvalidInputError

    try:
        buffer: Any = _run_async(store.get(key, prototype=default_buffer_prototype(), byte_range=byte_range))
    except (KeyError, InvalidInputError):
        return None
    except IcechunkError as exc:
        raise _store_read_failed(key, exc) from exc
    if buffer is None:
        return None
    if hasattr(buffer, "to_bytes"):
        return cast(bytes, buffer.to_bytes())
    return cast(bytes, buffer)


def _icechunk_getsize(store: _IcechunkReadableStore, key: str) -> int | None:
    """The size of the value at *key*, from the manifest; None where `_icechunk_get` gives None.

    Icechunk reports an unwritten chunk as size 0 rather than missing; a written value never is,
    so 0 is None too, and a range request on the chunk is a 404 (fill value), not a 416.
    """
    from icechunk import IcechunkError, InvalidInputError

    try:
        size = _run_async(store.getsize(key))
    except (KeyError, FileNotFoundError, InvalidInputError):
        return None
    except IcechunkError as exc:
        raise _store_read_failed(key, exc) from exc
    return size or None


def _build_icechunk_consolidated_metadata(session: _IcechunkSession) -> dict[str, object]:
    """Recursively build zarr v3 consolidated metadata for all groups and arrays in the store.

    Icechunk explicitly blocks ``zarr.consolidate_metadata()`` because its transactional
    snapshot system makes a static .zmetadata incompatible with multi-writer safety.
    We generate equivalent consolidated metadata dynamically at serve time so that HTTP
    clients can open the store with a single request (``consolidated=True``) without
    needing server-side directory enumeration.

    Results are cached per (store_path, snapshot_id) so repeated requests within the
    lifetime of a snapshot — which is the common case between ingests — read once and
    serve many times.
    """
    cached = _consolidated_metadata_cache.get(session.cache_key)
    if cached is not None:
        return cached

    if len(_consolidated_metadata_cache) >= _MAX_CONSOLIDATED_CACHE_ENTRIES:
        evict_count = _MAX_CONSOLIDATED_CACHE_ENTRIES // 2
        for key in list(_consolidated_metadata_cache)[:evict_count]:
            # pop(..., None) rather than del: this can run in a worker thread, so a
            # concurrent request may have already evicted the same key.
            _consolidated_metadata_cache.pop(key, None)

    node_metadata: dict[str, object] = {}

    def traverse(prefix: str) -> None:
        try:
            children = _icechunk_list_dir(session.store, prefix)
        except Exception:
            logger.warning("Failed to list Icechunk store prefix '%s' for consolidated metadata", prefix, exc_info=True)
            return
        for child in sorted(children):
            path = f"{prefix}/{child}" if prefix else child
            meta_bytes = _icechunk_get(session.store, f"{path}/zarr.json")
            if meta_bytes is not None:
                meta: dict[str, object] = json.loads(meta_bytes.decode("utf-8"))
                node_metadata[path] = meta
                if meta.get("node_type") == "group":
                    traverse(path)

    traverse("")
    result: dict[str, object] = {"kind": "inline", "must_understand": False, "metadata": node_metadata}
    _consolidated_metadata_cache[session.cache_key] = result
    return result


def _consolidated_metadata_for_group(session: _IcechunkSession, group_path: str) -> dict[str, object]:
    """Consolidated metadata for the group at *group_path*, keyed relative to that group.

    Cut from the store-wide metadata rather than traversed again, so a level group costs no
    extra store reads and shares the root's per-snapshot cache.
    """
    consolidated = _build_icechunk_consolidated_metadata(session)
    if not group_path:
        return consolidated
    prefix = f"{group_path}/"
    nodes = cast(dict[str, object], consolidated["metadata"])
    subtree = {path.removeprefix(prefix): meta for path, meta in nodes.items() if path.startswith(prefix)}
    return {**consolidated, "metadata": subtree}


def _normalize_zarr_relative_path(relative_path: str) -> str:
    """Normalize a requested Zarr key path and reject unsafe segments."""
    if "\\" in relative_path:
        raise HTTPException(status_code=400, detail="Zarr path must use '/' separators")
    target = relative_path.strip("/")
    if target == "":
        return ""
    segments = target.split("/")
    if any(segment in {"", ".", ".."} for segment in segments):
        raise HTTPException(status_code=400, detail="Zarr path contains invalid segments")
    return target


def _requested_byte_range(range_header: str | None, total: int) -> tuple[int, int] | None:
    """The inclusive (start, end) a ``Range`` header asks of *total* bytes; None for all of them.

    Raises ValueError for a range that cannot be satisfied.
    """
    if not range_header or not range_header.startswith("bytes="):
        return None
    spec = range_header[len("bytes=") :].strip()
    if spec.startswith("-"):
        start, end = max(0, total - int(spec[1:])), total - 1
    elif spec.endswith("-"):
        start, end = int(spec[:-1]), total - 1
    else:
        first, _, last = spec.partition("-")
        start, end = int(first), int(last)
    if start > end or start >= total or end >= total:
        raise ValueError("unsatisfiable range")
    return start, end


def _range_not_satisfiable(total: int) -> Response:
    return Response(status_code=416, headers={"Content-Range": f"bytes */{total}"})


def _partial_content(part: bytes, start: int, end: int, total: int, media_type: str) -> Response:
    return Response(
        content=part,
        status_code=206,
        media_type=media_type,
        headers={
            "Content-Range": f"bytes {start}-{end}/{total}",
            "Content-Length": str(len(part)),
            "Accept-Ranges": "bytes",
        },
    )


def _serve_bytes_ranged(content: bytes, media_type: str, range_header: str | None) -> Response:
    """Serve bytes with HTTP range request support (RFC 7233).

    Zarrita's sharding_indexed codec requires range requests to read the shard index
    suffix and individual inner chunks without downloading the full shard file.
    """
    total = len(content)
    try:
        requested = _requested_byte_range(range_header, total)
    except ValueError:
        return _range_not_satisfiable(total)
    if requested is None:
        return Response(
            content=content, media_type=media_type, headers={"Accept-Ranges": "bytes", "Content-Length": str(total)}
        )
    start, end = requested
    return _partial_content(content[start : end + 1], start, end, total, media_type)


def _serve_icechunk_range_or_none(
    store: _IcechunkReadableStore, key: str, media_type: str, range_header: str | None
) -> Response | None:
    """Answer a range request by reading only that range of *key*; None when there is no range.

    The size comes from the manifest, so the read is the requested bytes and nothing more.
    """
    if not range_header or not range_header.startswith("bytes="):
        return None
    total = _icechunk_getsize(store, key)
    if total is None:
        raise HTTPException(status_code=404, detail=f"Zarr path '{key}' not found")
    try:
        requested = _requested_byte_range(range_header, total)
    except ValueError:
        return _range_not_satisfiable(total)
    if requested is None:
        return None
    start, end = requested
    part = _icechunk_get(store, key, RangeByteRequest(start, end + 1))
    if part is None:
        raise HTTPException(status_code=404, detail=f"Zarr path '{key}' not found")
    return _partial_content(part, start, end, total, media_type)


def _get_icechunk_store_path_or_404(
    dataset_id: str, session: _IcechunkSession, relative_path: str, range_header: str | None = None
) -> Response | dict[str, object]:
    store = session.store
    target = _normalize_zarr_relative_path(relative_path)
    if target == "":
        # The store root. A Zarr library never asks for it — it treats the URL as a base and
        # appends keys — but a person pasting the URL does, and FastAPI's redirect sends the
        # slashless form here too, so 404 made the root of every store look like a dead store.
        # Serve the group metadata it stands for, which is also what the appended request gets.
        target = "zarr.json"

    media_type = mimetypes.guess_type(target)[0] or "application/octet-stream"
    if not target.endswith("zarr.json"):
        ranged = _serve_icechunk_range_or_none(store, target, media_type, range_header)
        if ranged is not None:
            return ranged

    # One store read per request: an absent key reads as None, without asking first whether it exists.
    payload = _icechunk_get(store, target)
    if payload is None:
        raise HTTPException(status_code=404, detail=f"Zarr path '{relative_path}' not found")
    if target.endswith("zarr.json"):
        meta = json.loads(payload.decode("utf-8"))
        # Inject consolidated metadata into every group's zarr.json so xarray can
        # enumerate variables when accessing the store over HTTP, without needing
        # directory listing or a separate consolidation step.  Result is cached
        # per snapshot so repeated requests within a snapshot lifetime are free.
        # Every group, not just the root: a pyramid level (`/zarr/{id}/0`) is the URL
        # an analysis client opens for full-resolution data, and without its own
        # subtree it opens as an empty dataset.
        if meta.get("node_type") == "group":
            group_path = target.removesuffix("zarr.json").rstrip("/")
            meta["consolidated_metadata"] = _consolidated_metadata_for_group(session, group_path)
        return JSONResponse(content=meta)
    return _serve_bytes_ranged(payload, media_type, None)


def _decode_record(item: dict[str, object]) -> ArtifactRecord:
    """Rebuild a record from its stored form, applying schema and path migrations."""
    return ArtifactRecord.model_validate(decode_record_paths(_upgrade_legacy_record(item)))


def _encode_records(records: list[ArtifactRecord]) -> str:
    """Serialize records for disk, with store paths in their data-root-relative form."""
    payload = [encode_record_paths(record.model_dump(mode="json")) for record in records]
    return f"{json.dumps(payload, indent=2)}\n"


def records_digest() -> str:
    """A digest of the stored records, handed to the next writer by the lease in a bucket (`storage.s3_lease`).

    Under the records' lock, so a write in flight is in it or not at all.
    """
    with exclusive_lock(ARTIFACTS_INDEX_PATH):
        try:
            return hashlib.sha256(ARTIFACTS_INDEX_PATH.read_bytes()).hexdigest()
        except FileNotFoundError:
            return "none"


def _load_records() -> list[ArtifactRecord]:
    """The stored records; none before the first write, so a read never creates the index."""
    try:
        raw = ARTIFACTS_INDEX_PATH.read_text(encoding="utf-8")
    except FileNotFoundError:
        return []
    records: list[ArtifactRecord] = []
    for item in json.loads(raw or "[]"):
        try:
            records.append(_decode_record(item))
        except ValidationError as exc:
            # One unreadable record fails every listing, so say which one.
            named = item.get("artifact_id")
            raise ValueError(f"cannot read record {named!r} in {ARTIFACTS_INDEX_PATH}: {exc}") from exc
    return records


def _save_records(records: list[ArtifactRecord]) -> None:
    global _records_write_count
    with index_lock(ARTIFACTS_INDEX_PATH):
        storage.write_state(ARTIFACTS_INDEX_PATH, _encode_records(records).encode())
        _records_write_count += 1
    rewrite_catalog()


def rewrite_catalog() -> None:
    """Rewrite the catalog files, which describe the records and the files beside them.

    Called after every records write, before it returns, and by a write that adds files after its
    record, such as a feature collection's tiles and thumbnail.
    """
    from open_geo_service.stac.catalog_files import write_catalog_after_change

    write_catalog_after_change()


def _store_artifact_record(record: ArtifactRecord) -> ArtifactRecord:
    """Persist a newly created artifact record while avoiding lost updates.

    A record for the same request and coverage is replaced in place, keeping its id and
    publication: a sync that only replaced preliminary periods with final values (CLIM-931)
    changed the values, statistics and provisional periods without changing the coverage.
    """

    def mutate(records: list[ArtifactRecord]) -> ArtifactRecord:
        existing = _find_artifact_by_request_scope(
            records=records,
            dataset_id=record.dataset_id,
            request_scope=record.request_scope,
            format=record.format,
        )
        if existing is not None and existing.coverage == record.coverage:
            replacement = record.model_copy(
                update={"artifact_id": existing.artifact_id, "publication": existing.publication}
            )
            records[records.index(existing)] = replacement
            return replacement

        records.append(record)
        return record

    return _mutate_records(mutate)


def _upsert_artifact_record(
    record: ArtifactRecord,
    *,
    overwrite: bool,
    replace_store: bool = False,
) -> ArtifactRecord:
    """Persist a new or replacement artifact record for the same logical request scope."""
    if not overwrite:
        return _store_artifact_record(record)

    def mutate(records: list[ArtifactRecord]) -> ArtifactRecord:
        if replace_store:
            if record.path is None:
                raise ValueError("Replacing a managed store requires its path")
            store_path = str(Path(record.path).resolve())
            matching = [
                stored
                for stored in records
                if stored.dataset_id == record.dataset_id
                and stored.format == record.format
                and stored.path is not None
                and str(Path(stored.path).resolve()) == store_path
            ]
            if matching:
                store_existing = next(
                    (
                        stored
                        for stored in reversed(matching)
                        if stored.publication.status == PublicationStatus.PUBLISHED
                    ),
                    matching[-1],
                )
                replacement = record.model_copy(
                    update={
                        "artifact_id": store_existing.artifact_id,
                        "publication": store_existing.publication,
                    }
                )
                matching_ids = {stored.artifact_id for stored in matching}
                records[:] = [stored for stored in records if stored.artifact_id not in matching_ids]
                records.append(replacement)
                return replacement
        existing = _find_replaceable_artifact(records=records, record=record)
        if existing is None:
            records.append(record)
            return record

        replacement = record.model_copy(
            update={
                "artifact_id": existing.artifact_id,
                "publication": existing.publication,
            }
        )
        for index, current in enumerate(records):
            if current.artifact_id != existing.artifact_id:
                continue
            records[index] = replacement
            return replacement
        raise HTTPException(status_code=404, detail=f"Artifact '{existing.artifact_id}' not found")

    return _mutate_records(mutate)


def _refresh_recorded_size(store_path: Path) -> None:
    """Re-measure *store_path* and record it on the newest record for that path, if there is one.

    For a failed append that kept its committed periods, and after an ingest's cleanup changed
    which versions a branch reaches. Best-effort: a size is a figure for display, so this logs rather than raising and
    never masks the failure that led here.
    """
    try:
        path = os.path.abspath(store_path)
        size = stored_bytes(store_path)

        def newest(records: list[ArtifactRecord]) -> int | None:
            matching = [index for index, record in enumerate(records) if record.path == path]
            return max(matching, key=lambda index: records[index].created_at) if matching else None

        def update(records: list[ArtifactRecord]) -> None:
            index = newest(records)
            if index is not None:
                records[index] = records[index].model_copy(update={"size_bytes": size})

        # Rewriting the index empties every dataset's cached repositories and sessions.
        current = _load_records()
        index = newest(current)
        if index is not None and current[index].size_bytes != size:
            _mutate_records(update)
    except Exception:
        logger.warning("Could not refresh the recorded size of '%s'", store_path, exc_info=True)


def measure_missing_statistics(should_stop: Callable[[], bool] = lambda: False) -> int:
    """Measure each Icechunk store whose newest record lacks a statistic; return how many were filled.

    Run in the background at startup, so a dataset written before statistics were measured, or
    whose measurement failed, gets them without waiting for its next sync, and a static one
    without being ingested again. Kept rather than run once: it is also how a statistic a later
    release adds reaches existing datasets, since a record measured before it holds None for it,
    and with nothing missing it only reads the records.

    One store at a time, each holding a job slot, so it waits behind running ingests instead of
    adding to them. Only the newest record of a store is measured, as only it is read. Written
    only if that record is unchanged, so statistics a sync recorded meanwhile are kept. A store
    with no finite value measures as None and is tried again at the next start.
    """
    newest: dict[str, ArtifactRecord] = {}
    for record in _load_records():
        if record.path is None:
            continue
        if record.path not in newest or record.created_at > newest[record.path].created_at:
            newest[record.path] = record
    slots = get_job_slots()
    filled = 0
    for record in newest.values():
        if record.format != ArtifactFormat.ICECHUNK or _fully_measured(record.statistics) or record.variable is None:
            continue
        if record.path is None or not storage.repository_exists(record.path):
            continue
        if not slots.acquire(should_stop):
            break
        try:
            # A published record describes `main`, which a rollback leaves behind the write branch.
            published = record.publication.status == PublicationStatus.PUBLISHED
            statistics = measure_statistics(
                record.path, record.variable, branch=PUBLISHED_BRANCH if published else WRITE_BRANCH
            )
        finally:
            slots.release()
        if statistics is not None and _fill_statistics(record, statistics):
            filled += 1
    return filled


def _fully_measured(statistics: ArtifactStatistics | None) -> bool:
    """Whether *statistics* holds every statistic this release measures."""
    return statistics is not None and all(value is not None for value in statistics.model_dump().values())


def _fill_statistics(measured: ArtifactRecord, statistics: ArtifactStatistics) -> bool:
    """Record *statistics* on *measured* if it is still stored unchanged and still lacks one."""

    def fill(records: list[ArtifactRecord]) -> bool:
        for index, current in enumerate(records):
            if current.artifact_id == measured.artifact_id and current.created_at == measured.created_at:
                if _fully_measured(current.statistics):
                    return False
                records[index] = current.model_copy(update={"statistics": statistics})
                return True
        return False

    return _mutate_records(fill)


def _mutate_records(mutation: Callable[[list[ArtifactRecord]], MutationResult]) -> MutationResult:
    """Apply a read-modify-write mutation under an exclusive lock.

    The lock is a sibling file and the index is replaced whole, so readers, which take no lock,
    see the records before the write or after it and never a partly written file.
    """
    global _records_write_count
    with index_lock(ARTIFACTS_INDEX_PATH):
        records = _load_records()
        result = mutation(records)
        storage.write_state(ARTIFACTS_INDEX_PATH, _encode_records(records).encode())
        _records_write_count += 1
    rewrite_catalog()
    return result


def _normalize_request_period(value: str, *, period_type: str, field_name: str) -> str:
    """Normalize a required request period or raise a clear client error."""
    try:
        return normalize_period_string(value, period_type)
    except (TypeError, ValueError) as exc:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid {field_name} period '{value}': {exc}",
        ) from exc


def _normalize_optional_request_period(value: str | None, *, period_type: str, field_name: str) -> str | None:
    """Normalize an optional request period or raise a clear client error."""
    if value is None:
        return None
    return _normalize_request_period(value, period_type=period_type, field_name=field_name)


_FIRST_ORDINAL = "1"
_LAST_ORDINAL = "366"
"""The widest scope of a climatology, whose ids are day-of-year (or month) ordinals.

Used only when a request leaves the bounds out. The plugin enumerates the ordinals its reference
period has, so the bounds name "all of it" rather than select a part.
"""


def _resolve_request_start(value: str | None, *, dataset: dict[str, object], period_type: str) -> str:
    """Return the normalized start period, substituting "now" for a forecast dataset.

    A future-facing dataset may omit ``start``: its periods lie ahead of now, so any fixed
    date would be stale by the next day and a scheduled re-ingest would silently drift out
    of the forecast window. Omitting it means "from now", resolved here in the dataset's
    native period format.

    Note what is deliberately *not* done: ``None`` is never passed through to
    ``plugin.periods()``. Every existing plugin's signature is ``periods(start: str, end:
    str)`` and several parse the value immediately (``date.fromisoformat(start)``), so
    handing them ``None`` would turn an omitted field into a ``TypeError`` deep inside a
    plugin. Resolving here keeps the plugin contract exactly as it is.

    A historical dataset with no start is a client error, not a defaulted one — silently
    ingesting from "now" backwards would be a guess about intent, and the whole record is
    rarely what someone wants.
    """
    if value is not None:
        return _normalize_request_period(value, period_type=period_type, field_name="start")

    if not has_calendar_periods(period_type):
        # A climatology's ids are ordinals and its reference period is fixed by the template,
        # so there is no start to ask for: the scope is all of it, from the first ordinal.
        return _FIRST_ORDINAL

    if not registry_datasets.is_future_facing(dataset):
        raise HTTPException(
            status_code=400,
            detail=(
                f"Dataset '{dataset.get('id')}' requires a start period: its periods are historical. "
                "Only datasets declaring 'temporal_direction: future' (e.g. forecasts) may omit it."
            ),
        )
    return _current_request_period(period_type)


def _forecast_horizon(dataset: dict[str, object], period_type: str) -> str:
    """Return how far ahead to ask a forecast plugin for, when no end was requested.

    Prefers the template's declared ``extents.temporal.end``. Otherwise offers a year
    ahead — deliberately generous, because the real limit belongs to the plugin (its own
    lead-time parameter) and a bound here would silently truncate a longer forecast. The
    plugin is expected to clip to what it publishes; ``request_scope.end`` remains None so
    the coverage check does not require it to fill this whole window.

    A year rather than no bound at all keeps ``periods()`` typed as ``end: str``, so a
    plugin author never has to handle a missing end.
    """
    declared = registry_datasets.declared_temporal_end(dataset)
    if declared:
        return declared
    # 365 days rather than replace(year=+1): the latter raises "day is out of range for
    # month" on 29 February, since the following year has no such date — a crash on leap
    # day for a horizon that is approximate by design. Read the date once, so a run
    # crossing midnight cannot mix two different days.
    horizon = utc_today() + timedelta(days=365)
    if period_type == "yearly":
        return str(horizon.year)
    if period_type == "monthly":
        return f"{horizon.year:04d}-{horizon.month:02d}"
    if period_type in {"hourly", "weekly"}:
        return datetime_to_period_string(datetime.combine(horizon, datetime.min.time(), tzinfo=UTC), period_type)
    return horizon.isoformat()


def _current_request_period(period_type: str) -> str:
    """Return "now" as a dataset-native period string.

    Used for both an omitted ``end`` (sync through the latest period) and an omitted
    ``start`` on a future-facing dataset (ingest from now forward).
    """
    if period_type == "hourly":
        return datetime_to_period_string(utc_now(), period_type)
    if period_type == "daily":
        return utc_today().isoformat()
    if period_type == "dekadal":
        return dekad_start(utc_today()).isoformat()
    if period_type == "weekly":
        return datetime_to_period_string(utc_now(), period_type)
    if period_type == "monthly":
        today = utc_today()
        return f"{today.year:04d}-{today.month:02d}"
    if period_type == "yearly":
        return str(utc_today().year)
    if period_type == "climatology":
        # Day-of-year climatology: the plugin enumerates 1..366 regardless of the
        # request range, so the end value is unused — return a stable sentinel.
        return "366"
    raise HTTPException(status_code=400, detail=f"Invalid period_type '{period_type}' for request period defaulting")


def _validate_download_scope(
    *,
    start: str,
    end: str | None,
    download_start: str | None,
    download_end: str | None,
) -> None:
    """Validate optional delta download scope against the normalized request scope."""
    if (download_start is None) != (download_end is None):
        raise HTTPException(
            status_code=400,
            detail="download_start and download_end must either both be provided or both be omitted",
        )
    if download_start is None or download_end is None:
        return
    if download_start < start:
        raise HTTPException(status_code=400, detail="download_start must be greater than or equal to start")
    if download_end < download_start:
        raise HTTPException(status_code=400, detail="download_end must be greater than or equal to download_start")
    if end is not None and download_end > end:
        raise HTTPException(status_code=400, detail="download_end must be less than or equal to end")


def _find_replaceable_artifact(*, records: list[ArtifactRecord], record: ArtifactRecord) -> ArtifactRecord | None:
    """Return the stored record an overwrite should replace, by that format's own identity.

    A raster is identified by its request scope: two ingests of the same dataset over different
    periods or extents are different materializations, and both are kept, which is what gives a
    dataset its version history.

    A feature collection has no version history by design — a refresh updates in place — so its
    identity is the managed dataset itself. Matching it on request scope instead would make a
    refresh that widened the extract window, or omitted the bbox, append a second record rather
    than replace the first: the collection would gain a "version", the older record would keep
    the publication state, and `feature_count` would answer for whichever record won the
    recency test. Format is part of the match so this can never reach across a dataset id that
    holds both, which nothing produces today and nothing should silently start doing.
    """
    # A table dataset keeps its history in its rows, not in records, so it has one record too.
    if record.format in (ArtifactFormat.GEOPARQUET, ArtifactFormat.PARQUET):
        for stored in reversed(records):
            if stored.dataset_id == record.dataset_id and stored.format == record.format:
                return stored
        return None
    return _find_artifact_by_request_scope(
        records=records,
        dataset_id=record.dataset_id,
        request_scope=record.request_scope,
        format=record.format,
    )


def _find_artifact_by_request_scope(
    *,
    records: list[ArtifactRecord],
    dataset_id: str,
    request_scope: ArtifactRequestScope,
    format: ArtifactFormat | None = None,
) -> ArtifactRecord | None:
    """Return the latest materialized record for the same operation request.

    Persistence allows cumulative coverage to extend beyond a finite incremental
    request. The caller compares coverage when deduplicating and replaces the record
    explicitly for overwrite semantics.
    """
    for record in reversed(records):
        if record.dataset_id != dataset_id or record.request_scope != request_scope:
            continue
        if format is not None and record.format != format:
            continue
        if _artifact_storage_exists(record):
            return record
    return None


def _materialized_records(records: list[ArtifactRecord]) -> list[ArtifactRecord]:
    """Return only artifact records whose backing storage still exists."""
    materialized: list[ArtifactRecord] = []
    for record in records:
        if _artifact_storage_exists(record):
            materialized.append(record)
            continue
        logger.warning("Ignoring stale artifact '%s' because backing storage is missing", record.artifact_id)
    return materialized


def _artifact_storage_exists(record: ArtifactRecord) -> bool:
    """Return whether an artifact's store, or every file it names, is still there.

    A record naming a location outside the data folder has nothing there.
    """
    try:
        if record.format == ArtifactFormat.ICECHUNK:
            return record.path is not None and storage.repository_exists(record.path)
        files = record.asset_paths or ([record.path] if record.path else [])
        return bool(files) and all(storage.exists(path) for path in files)
    except ValueError:
        return False


def _temporal_coverage_matches_request_scope(
    temporal: CoverageTemporal,
    request_scope: ArtifactRequestScope,
) -> bool:
    """Return whether temporal coverage exactly matches the requested temporal scope."""
    if temporal.start != request_scope.start:
        return False
    # Open-ended requests intentionally reuse the latest artifact for the same
    # logical start/scope even though the realized end is time-dependent.
    if request_scope.end is not None and temporal.end != request_scope.end:
        return False
    return True


def _temporal_coverage_matches_streaming_request_scope(
    temporal: CoverageTemporal,
    request_scope: ArtifactRequestScope,
) -> bool:
    """Return whether streaming coverage is compatible with the requested scope.

    Plugin-backed streaming ingest may legitimately clamp the realized end of an
    artifact to the source's latest available period. That should still be
    treated as a successful ingest as long as the coverage starts where
    requested and does not extend beyond the requested temporal end.

    Start handling remains strict by design. A later-than-requested start
    indicates the realized dataset does not cover the requested opening period
    at all, while a shorter realized end can be a normal consequence of source
    availability clamping.
    """
    if temporal.start != request_scope.start:
        return False
    if request_scope.end is not None and temporal.end is not None and temporal.end > request_scope.end:
        return False
    return True


def _build_dataset_record(dataset_id: str, artifacts: list[ArtifactRecord]) -> DatasetRecord:
    latest = max(artifacts, key=lambda artifact: artifact.created_at)
    if latest.format == ArtifactFormat.PARQUET:
        from open_geo_service.tables.sources import table_sources

        # A table from a data source takes its metadata from its template; a computed table, from
        # the datasets it was computed from.
        sources = table_sources(latest)
        source_dataset = {**sources.template(), "description": sources.description(latest)}
        licence_id, licence_url = sources.license, sources.license_url
    else:
        if latest.format == ArtifactFormat.GEOPARQUET:
            source_dataset = feature_templates.get_feature_template(latest.dataset_id) or {}
        else:
            source_dataset = registry_datasets.get_dataset(latest.dataset_id) or {}
        licence = _licence_for(source_dataset)
        licence_id, licence_url = licence.stac_license, licence.url
    return DatasetRecord(
        dataset_id=dataset_id,
        source_dataset_id=latest.source_dataset_id or latest.dataset_id,
        # From the template like the fields below, so renaming one needs no re-ingest; a computed
        # table has no template and keeps the name it was stored with.
        dataset_name=_as_optional_str(source_dataset.get("name")) or latest.dataset_name,
        short_name=_as_optional_str(source_dataset.get("short_name")),
        description=_as_optional_text(source_dataset.get("description")),
        item_type=_item_type_for(latest),
        variable=latest.variable,
        period_type=_dataset_period_type(latest, source_dataset),
        units=_as_optional_str(source_dataset.get("units")) or latest.units,
        resolution=_as_optional_str(source_dataset.get("resolution")),
        source=_template_source(source_dataset),
        source_url=_as_optional_str(source_dataset.get("source_url")),
        license=licence_id,
        license_url=licence_url,
        providers=[DatasetProvider(**provider) for provider in declared_providers(source_dataset)],
        extent=latest.coverage,
        provisional_periods=latest.provisional_periods,
        last_updated=latest.created_at,
        links=_dataset_links(dataset_id, latest, published=_latest_published(artifacts)),
        publication=DatasetPublication(
            status=latest.publication.status,
            published_at=latest.publication.published_at,
        ),
    )


def _build_ingestion_response(artifact: ArtifactRecord) -> IngestionResponse:
    """Build an operational ingestion response from one stored artifact record."""
    return IngestionResponse(
        ingestion_id=artifact.artifact_id,
        status="completed",
        dataset=get_dataset_summary_for_artifact_or_404(artifact.artifact_id),
    )


def _build_dataset_detail_record(dataset_id: str, artifacts: list[ArtifactRecord]) -> DatasetDetailRecord:
    base = _build_dataset_record(dataset_id, artifacts)
    ordered_artifacts = sorted(artifacts, key=lambda artifact: artifact.created_at, reverse=True)
    return DatasetDetailRecord(
        **base.model_dump(),
        versions=[
            DatasetVersionRecord(
                created_at=artifact.created_at,
                format=artifact.format,
                coverage=artifact.coverage,
                request_scope=artifact.request_scope,
            )
            for artifact in ordered_artifacts
        ],
        provenance=dataset_provenance(ordered_artifacts[0]),
    )


def recorded_inputs(record: ArtifactRecord) -> list[dict[str, str | None]]:
    """The inputs the producing job read, once each: their dataset, source, artifact and snapshot ids.

    Only these ids leave the recorded execution evidence, so nothing else it may hold is
    published. A collection the graph loaded more than once is listed once.
    """
    execution = record.provenance.execution if record.provenance is not None else None
    sources = execution.get("sources") if isinstance(execution, dict) else None
    inputs: list[dict[str, str | None]] = []
    for source in sources if isinstance(sources, list) else []:
        if not isinstance(source, dict) or not isinstance(source.get("collection_id"), str):
            continue
        entry = {key: source.get(key) for key in ("collection_id", "source_dataset_id", "artifact_id", "snapshot_id")}
        if entry not in inputs:
            inputs.append(entry)
    return inputs


def dataset_provenance(record: ArtifactRecord) -> DatasetProvenance | None:
    """How a workflow-produced artifact was made, and which of its inputs have changed since.

    An input is compared with what `load_collection` would read now: a different artifact, or
    another snapshot of the same Icechunk store, means it was re-ingested or synced since. An
    input without snapshots, such as a feature collection, keeps its artifact id when refreshed,
    so whether it changed cannot be told.
    """
    provenance = record.provenance
    if provenance is None:
        return None
    execution = provenance.execution or {}
    current_artifacts = openeo_collection_artifacts_by_dataset()
    inputs: list[DatasetInput] = []
    for recorded in recorded_inputs(record):
        dataset_id = str(recorded["collection_id"])
        current = current_artifacts.get(dataset_id)
        current_snapshot = (
            read_snapshot(storage.open_repository(current.path))
            if current is not None
            and current.format == ArtifactFormat.ICECHUNK
            and current.path
            and storage.repository_exists(Path(current.path))
            else None
        )
        changed: bool | None = None
        if current is not None and recorded["artifact_id"] is not None:
            if recorded["artifact_id"] != current.artifact_id:
                changed = True
            elif recorded["snapshot_id"] is not None and current_snapshot is not None:
                changed = recorded["snapshot_id"] != current_snapshot
        inputs.append(
            DatasetInput(
                dataset_id=dataset_id,
                source_dataset_id=recorded["source_dataset_id"],
                artifact_id=recorded["artifact_id"],
                snapshot_id=recorded["snapshot_id"],
                current_snapshot_id=current_snapshot,
                changed=changed,
                href=f"/datasets/{_segment(dataset_id)}",
            )
        )
    process_sha256 = execution.get("process_sha256")
    return DatasetProvenance(
        producer_job_id=provenance.producer_job_id,
        producer_job_href=f"/jobs/{_segment(provenance.producer_job_id)}",
        process_sha256=process_sha256 if isinstance(process_sha256, str) else None,
        ogs_version=provenance.ogs_version,
        output_snapshot_id=provenance.output_snapshot_id,
        inputs=inputs,
    )


def _dataset_period_type(latest: ArtifactRecord, source_dataset: dict[str, Any]) -> str | None:
    """Return the dataset's period type, or None only where there genuinely is no period axis.

    `period_type` became optional for feature collections, and the fallback below is what keeps
    that from quietly changing an existing raster response. A raster whose template has been
    removed has always reported "unknown" here rather than omitting the field, and a client
    reading that string is entitled to keep receiving it; a null would be a new value to handle
    for a case that has nothing to do with this work.

    A feature collection gets None instead, which is not a missing value but the true one: a
    boundary set has no temporal axis to name. `itemType` is the field that says which of the
    two a null means, which is why the discriminator exists.

    The format is answered first, before anything is read from the template. `source_dataset` is
    resolved by dataset id, so a feature collection whose id also names a raster template — an
    older template, or one an operator left behind — would otherwise pick up that template's
    `period_type` and publish `itemType: "feature"` beside `period_type: "daily"`. The record's
    own format is the authority on whether a period axis exists; the template is only ever the
    source of what to call one.
    """
    if latest.format == ArtifactFormat.GEOPARQUET:
        return None
    if latest.format == ArtifactFormat.PARQUET:
        return latest.period_type
    declared = _as_optional_str(source_dataset.get("period_type")) or latest.period_type
    if declared is None and source_dataset and registry_datasets.is_timeless(source_dataset):
        # A static raster without a time axis (CLIM-1448): no period axis, like a feature collection.
        # A cadence recorded for a workflow result that has one still wins, above. Only a template
        # can say so: with no template left, the period type is unknown, as before.
        return None
    return declared if declared is not None else "unknown"


def _item_type_for(artifact: ArtifactRecord) -> DatasetItemType:
    """Return the public `itemType` discriminator for one stored record.

    Read from `format` rather than from the presence of `features`, so the discriminator and
    the thing it discriminates cannot disagree: format is what every other branch in the
    codebase dispatches on, and a record that somehow carried feature detail under a raster
    format would still be opened as a raster.
    """
    if artifact.format == ArtifactFormat.GEOPARQUET:
        return DatasetItemType.FEATURE
    if artifact.format == ArtifactFormat.PARQUET:
        return DatasetItemType.TABLE
    return DatasetItemType.COVERAGE


def _latest_published(artifacts: list[ArtifactRecord]) -> ArtifactRecord | None:
    """Return the artifact every published-data surface resolves for this dataset, or None.

    The same rule `_latest_published_artifacts_by_dataset` applies, from the same grouping:
    filter by publication *first*, then take the newest. Recomputed from the caller's own list
    rather than read back through that function, because `_build_dataset_record` runs once per
    dataset and the gate rescans every artifact in the store.
    """
    published = [artifact for artifact in artifacts if artifact.publication.status == PublicationStatus.PUBLISHED]
    return max(published, key=lambda artifact: artifact.created_at) if published else None


def _dataset_links(
    dataset_id: str, latest: ArtifactRecord, *, published: ArtifactRecord | None
) -> list[DatasetAccessLink]:
    """Build the access links for a dataset, each keyed on the artifact its route resolves.

    Two different artifacts answer here, which is why `published` is separate from `latest`.
    Every published-data route — `/zarr`, `/stac`, `/features` — resolves the latest
    *published* artifact, so an ingest with `publish: false` over an already-published dataset
    leaves those routes serving the earlier record. Keying the links on `latest` instead made
    `/datasets` withhold links to collections STAC was still advertising: the newest artifact was
    unpublished, so `published` read false, while the catalogue went on serving the older one.

    `download` stays on `latest`, because `download_artifact_file` resolves the latest artifact
    regardless of publication. The rule is the same throughout: a link says what its own route
    will do.
    """
    links = [DatasetAccessLink(href=f"/datasets/{_segment(dataset_id)}", rel="self", title="Dataset detail")]
    if published is not None and published.format in LOADABLE_RASTER_FORMATS:
        links.append(DatasetAccessLink(href=f"/zarr/{_segment(dataset_id)}", rel="zarr", title="Zarr store"))
    # Where the catalog writes the collection of every published dataset, in the bucket when anyone
    # may read it there. It is missing while the writer has not yet written it, or when the
    # collection could not be described (logged).
    if published is not None and published.format in CATALOGUED_FORMATS:
        from open_geo_service.stac import bucket_reads
        from open_geo_service.stac.services import collection_path

        kind = layout.kind_of(published.format)
        href = bucket_reads.collection_url(kind, dataset_id) or collection_path(kind, dataset_id)
        links.append(DatasetAccessLink(href=href, rel="stac", title="STAC collection"))
    if published is not None and published.format == ArtifactFormat.GEOPARQUET:
        links.append(
            DatasetAccessLink(
                href=f"/features/{_segment(dataset_id)}", rel="features", title="Feature collection detail"
            )
        )
    if published is not None and published.format == ArtifactFormat.PARQUET:
        links.append(DatasetAccessLink(href=f"/tables/{_segment(dataset_id)}/rows", rel="rows", title="Table rows"))
    return links


def _as_optional_str(value: object) -> str | None:
    return value if isinstance(value, str) else None


def _licence_for(source_dataset: dict[str, Any]) -> "DatasetLicence":
    """The dataset's parsed licence (CLIM-946), never None — undeclared resolves to `other`."""
    from open_geo_service.shared.licences import parse_licence

    return parse_licence(source_dataset.get("license"))


def _template_source(template: Mapping[str, Any]) -> str | None:
    """The short name of where a dataset comes from, for the listing and its tiles.

    A raster template says it in ``source``; a feature template declares structured
    ``providers`` instead, so the first declared provider's name stands in for it.
    """
    source = _as_optional_str(template.get("source"))
    if source is not None:
        return source
    providers = template.get("providers")
    if isinstance(providers, list):
        for provider in providers:
            if isinstance(provider, dict):
                name = _as_optional_str(provider.get("name"))
                if name is not None:
                    return name
    return None


def _as_optional_text(value: object) -> str | None:
    """A prose field, normalised the way the STAC path normalises it.

    `_as_optional_str` passes a string through untouched, which is right for an identifier but
    wrong for prose: `description: >-` folded YAML leaves a trailing newline, and a
    whitespace-only value is a mistake rather than a description. Without this, `/datasets`
    would publish "   " where the STAC collection falls back to the generated sentence — two
    public catalogue surfaces disagreeing about the same template field.

    Deliberately not applied to `short_name`, `units` and the rest: widening the change would
    alter fields this ticket has no reason to touch.
    """
    if not isinstance(value, str):
        return None
    stripped = value.strip()
    return stripped or None


def _upgrade_legacy_record(item: dict[str, object]) -> dict[str, object]:
    """Backfill newer schema fields for records created before migrations existed."""
    if "request_scope" not in item:
        coverage = item.get("coverage")
        if isinstance(coverage, dict):
            spatial = coverage.get("spatial")
            temporal = coverage.get("temporal")
            bbox: tuple[float, float, float, float] | None = None
            if isinstance(spatial, dict):
                xmin = spatial.get("xmin")
                ymin = spatial.get("ymin")
                xmax = spatial.get("xmax")
                ymax = spatial.get("ymax")
                if (
                    isinstance(xmin, int | float)
                    and isinstance(ymin, int | float)
                    and isinstance(xmax, int | float)
                    and isinstance(ymax, int | float)
                ):
                    bbox = (float(xmin), float(ymin), float(xmax), float(ymax))

            start = ""
            end: str | None = None
            if isinstance(temporal, dict):
                raw_start = temporal.get("start")
                raw_end = temporal.get("end")
                if isinstance(raw_start, str):
                    start = raw_start
                if isinstance(raw_end, str):
                    end = raw_end

            item["request_scope"] = {
                "start": start,
                "end": end,
                "bbox": bbox,
            }
    return item
