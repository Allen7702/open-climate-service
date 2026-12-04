"""Icechunk-backed store helpers for the internal streaming engine.

Ticket 1 is deliberately flat-store-only. These helpers therefore focus on the
minimum store concerns needed for initial per-period append:
open or create an Icechunk repository, inspect committed time steps for resume,
and keep GeoZarr-compatible root attributes stable on the written Zarr v3
store.

Rechunking, multiscale/pyramid behavior, and broader publication concerns are
explicitly deferred to later tickets.
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, cast

from geozarr_toolkit import create_geozarr_attrs

from open_geo_service import storage, writer_lease
from open_geo_service.shared.branches import PUBLISHED_BRANCH, WRITE_BRANCH
from open_geo_service.shared.crs import store_crs_attrs
from open_geo_service.shared.geozarr import (
    check_grid_description,
    grid_geometry,
    name_grid_mapping,
    write_gdal_geotransform,
)
from open_geo_service.stac.media_types import is_multiscales_convention
from open_geo_service.streaming.protocol import GridSpec

logger = logging.getLogger(__name__)


# Snapshot metadata on a version a sync or job completed, which a rollback may publish. A sync
# that fails part way leaves its periods on the write branch for a retry without it.
COMPLETE_VERSION = {"ogs_complete": True}


def seal_version(store_path: Path, branch: str = WRITE_BRANCH) -> None:
    """Mark the tip of *branch* as a complete version, in place: an empty amend that adds the mark."""
    repo = storage.open_or_create_repository(store_path)
    tip = next(iter(repo.ancestry(branch=branch)))
    writer_lease.ensure_held()  # an amend rewrites the tip, which a writer that took over may own
    repo.writable_session(branch).amend(tip.message, metadata=COMPLETE_VERSION, allow_empty=True)


def read_snapshot(repo: Any) -> str:
    """The snapshot readers see: the tip of `main`, or of the write branch for a store not published yet.

    Raises icechunk's RefNotFoundError for a store without the write branch: one written before it
    existed, whose `main` is not the published version until `migrate_layout` moves it.
    """
    write_tip = str(repo.lookup_branch(WRITE_BRANCH))
    return published_snapshot(repo) or write_tip


def published_snapshot(repo: Any) -> str | None:
    """The tip of `main`, or None while it is still the repository's initial, empty snapshot."""
    tip = next(iter(repo.ancestry(branch=PUBLISHED_BRANCH)))
    return None if tip.parent_id is None else str(tip.id)


# The branch readers opened before `main` became the published version.
_OLD_PUBLISHED_BRANCH = "published"
# Holds the old write tip while a store is moved to the current layout, so a move that stopped part
# way is finished by the next one.
_ADOPTING_BRANCH = "adopting"


def needs_adoption(store_path: Path) -> bool:
    """Whether the store was written before the write branch existed, with data on `main` to move.

    Such a store's `main` is its old write tip, which readers would take for the published version,
    so it is not read until `migrate_layout` has moved it (`adopt_write_branch`).
    """
    repo = storage.open_or_create_repository(store_path)
    branches = repo.list_branches()
    return _ADOPTING_BRANCH in branches or (WRITE_BRANCH not in branches and published_snapshot(repo) is not None)


def adopt_write_branch(store_path: Path, published: bool) -> bool:
    """Move a store written before the write branch existed to the current layout; return whether it did.

    Its writers committed to `main`, and its readers opened `published` once it was published.
    The write branch takes the tip of `main`, and `main` takes the tip of `published`, or goes back
    to the initial, empty snapshot when the store was never published. A store published before
    either branch existed (*published* with no `published` branch) keeps `main` where it is, marked
    complete so a rollback may return to it. The write branch is created last, so a store that has
    it is done. Also gives a new store the write branch its creation stopped before.
    """
    repo = storage.open_or_create_repository(store_path)
    branches = repo.list_branches()
    if WRITE_BRANCH in branches and _ADOPTING_BRANCH not in branches:
        return False
    writer_lease.ensure_held()
    if WRITE_BRANCH not in branches:
        if _ADOPTING_BRANCH not in branches:
            if published and _OLD_PUBLISHED_BRANCH not in branches:
                seal_version(store_path, PUBLISHED_BRANCH)
            repo.create_branch(_ADOPTING_BRANCH, repo.lookup_branch(PUBLISHED_BRANCH))
        if _OLD_PUBLISHED_BRANCH in branches:
            repo.reset_branch(PUBLISHED_BRANCH, repo.lookup_branch(_OLD_PUBLISHED_BRANCH))
            repo.delete_branch(_OLD_PUBLISHED_BRANCH)
        elif not published:
            *_, initial = repo.ancestry(branch=PUBLISHED_BRANCH)
            repo.reset_branch(PUBLISHED_BRANCH, initial.id)
        repo.create_branch(WRITE_BRANCH, repo.lookup_branch(_ADOPTING_BRANCH))
    repo.delete_branch(_ADOPTING_BRANCH)
    return True


def publish_snapshot(store_path: Path, snapshot_id: str | None = None) -> str | None:
    """Move `main` to *snapshot_id*, or to the tip of the write branch; return where it was, or None.

    The tip of the write branch is marked complete first, if it is not. An older *snapshot_id*
    rolls the store back; it must be a complete version (see :data:`COMPLETE_VERSION`) in the
    history of the write branch that retention has kept. The move is conditional on `main`
    being where it was read, so a move this process did not expect fails instead of being
    overwritten.
    """
    writer_lease.ensure_held()
    repo = storage.open_or_create_repository(store_path)
    if snapshot_id is None:
        if not next(iter(repo.ancestry(branch=WRITE_BRANCH))).metadata.get("ogs_complete"):
            # Readers are served it from now on, so it is a version a rollback may return to.
            seal_version(store_path)
        target = str(repo.lookup_branch(WRITE_BRANCH))
    elif any(
        str(snapshot.id) == snapshot_id and snapshot.metadata.get("ogs_complete")
        for snapshot in repo.ancestry(branch=WRITE_BRANCH)
    ):
        target = snapshot_id
    else:
        raise ValueError(f"Snapshot '{snapshot_id}' is not a complete, kept version of {store_path.name}")
    before = published_snapshot(repo)
    current = str(repo.lookup_branch(PUBLISHED_BRANCH))
    if current != target:
        repo.reset_branch(PUBLISHED_BRANCH, target, from_snapshot_id=current)
    return before


def expire_replaced_snapshots(repo: Any) -> set[str]:
    """Expire the snapshots older than the retention setting; every branch keeps its tip."""
    from datetime import UTC, datetime

    from open_geo_service import config as api_config

    writer_lease.ensure_held()
    return set(repo.expire_snapshots(older_than=datetime.now(UTC) - api_config.get_snapshot_retention()))


def committed_data_group(store_path: Path, *, branch: str = WRITE_BRANCH) -> str | None:
    """Return the group holding the committed data variables: ``"0"``, or ``None`` for the root.

    A pyramided store keeps its data in level groups and leaves the root with only the time
    coordinate and ``spatial_ref``, so every reader and the *appender* have to descend. Getting
    this wrong is not a degraded read: appending at the root of a pyramided store creates a
    second, one-timestep ``gpp`` beside the pyramid, after which the root no longer opens at
    all — ``conflicting sizes for dimension 't'`` — and nothing can repair it in place.

    Returns None for a missing or unreadable store, which callers already treat as "nothing
    committed to compare against".
    """
    import xarray as xr

    if not storage.repository_exists(store_path):
        return None
    try:
        repo = storage.open_or_create_repository(store_path)
        store = repo.readonly_session(branch).store
        ds = xr.open_zarr(store)
        try:
            if ds.data_vars:
                return None
        finally:
            ds.close()
        # Confirm the level exists rather than assuming the layout.
        level0 = xr.open_zarr(store, group="0")
        level0.close()
        return "0"
    except Exception:
        logger.debug("Could not determine the committed data group for %s", store_path, exc_info=True)
        return None


def _open_committed(store_path: Path, branch: str) -> Any:
    """Open the committed store at whichever group actually holds the data."""
    import xarray as xr

    repo = storage.open_or_create_repository(store_path)
    store = repo.readonly_session(branch).store
    group = committed_data_group(store_path, branch=branch)
    return xr.open_zarr(store) if group is None else xr.open_zarr(store, group=group)


def read_committed_period_ids_ordered(
    store_path: Path, period_type: str, *, time_dim: str = "t", branch: str = WRITE_BRANCH
) -> list[str]:
    """Return committed period ids in their stored coordinate order.

    Resume correctness is store-first: if the repository already contains a
    committed time step, the orchestrator treats that as authoritative even when
    a persisted cursor is stale or missing.

    Order matters to ingestion planning: a set can identify already-written
    periods, but cannot distinguish a safe forward append from a store whose time
    axis contains a gap or runs backwards.
    """
    import pandas as pd

    from open_geo_service.shared.time import datetime_to_period_string

    if not storage.repository_exists(store_path):
        return []

    try:
        # Level 0 rather than the root: the root time coordinate of a pyramided store is
        # rebuilt at the end of a sync, so mid-sync it lags the data and resume would
        # re-append periods that are already committed.
        ds = _open_committed(store_path, branch)
        try:
            if time_dim not in ds.coords:
                return []
            coord = ds[time_dim]
            if coord.dtype.kind != "M":
                # Non-datetime (ordinal) step dimension — e.g. an integer
                # ``dayofyear`` axis. Period ids are the coord values as plain
                # strings, matching what ``plugin.periods()`` emits; parsing them
                # as datetimes would mangle every value and leave ``committed``
                # empty, causing duplicate appends on resume.
                if coord.dtype.kind in "iu":
                    return [str(int(item)) for item in coord.values]
                return [str(item.item()) for item in coord.values]
            return [
                datetime_to_period_string(pd.Timestamp(item.item()).to_pydatetime(), period_type)
                for item in coord.values
            ]
        finally:
            ds.close()
    except Exception:
        logger.debug("Could not read committed periods from %s", store_path, exc_info=True)
        return []


def read_committed_period_ids(
    store_path: Path, period_type: str, *, time_dim: str = "t", branch: str = WRITE_BRANCH
) -> set[str]:
    """Return period ids already committed in the store, or an empty set."""
    return set(read_committed_period_ids_ordered(store_path, period_type, time_dim=time_dim, branch=branch))


def read_fetched_at(store_path: Path, *, branch: str = WRITE_BRANCH) -> list[datetime | None] | None:
    """When each committed period was fetched, in stored order; None for unknown (NaT).

    Aligned index for index with :func:`read_committed_period_ids_ordered`. Returns None when
    the store has no ``fetched_at`` (a store written before it was recorded, or none at all),
    which callers treat as every period being final. Reads only that 1-D array.
    """
    import pandas as pd

    from open_geo_service.shared.provisional import FETCHED_AT

    if not storage.repository_exists(store_path):
        return None
    try:
        ds = _open_committed(store_path, branch)
        try:
            if FETCHED_AT not in ds.variables:
                return None
            values = ds[FETCHED_AT].values
        finally:
            ds.close()
    except Exception:
        logger.debug("Could not read %s from %s", FETCHED_AT, store_path, exc_info=True)
        return None
    return [None if pd.isna(value) else pd.Timestamp(value).tz_localize(UTC).to_pydatetime() for value in values]


def ensure_fetched_at(store: Any, *, group: str | None, time_dim: str) -> None:
    """Give a store written before ``fetched_at`` existed the array, NaT for every period it holds.

    Called before the first write of a run to an existing store, so that an append extends an
    array as long as the time axis rather than creating a one-period one beside it. NaT means
    unknown, which is treated as final. The data variables then name it as a coordinate, as a
    first write would have; an append does not update their attributes.
    """
    import numpy as np
    import xarray as xr
    import zarr

    from open_geo_service.shared.provisional import FETCHED_AT, FETCHED_AT_ENCODING

    target = zarr.open_group(store, path=group or "", mode="r+")
    if FETCHED_AT in target or time_dim not in target:
        return
    length = int(cast(zarr.Array, target[time_dim]).shape[0])
    attrs = dict(target.attrs)
    unknown = xr.Dataset(coords={FETCHED_AT: (time_dim, np.full(length, np.datetime64("NaT", "ns")))})
    unknown[FETCHED_AT].encoding.update(FETCHED_AT_ENCODING)
    unknown.to_zarr(store, group=group, mode="a", zarr_format=3)
    target = zarr.open_group(store, path=group or "", mode="r+")
    target.attrs.update(attrs)  # xarray replaced the group's attrs with the empty dataset's
    for name, array in target.arrays():
        dims = tuple(str(d) for d in (array.metadata.dimension_names or ()))  # type: ignore[union-attr]
        if name in (FETCHED_AT, time_dim) or time_dim not in dims or len(dims) < 2:
            continue
        coordinates = str(array.attrs.get("coordinates") or "").split()
        if FETCHED_AT not in coordinates:
            array.attrs["coordinates"] = " ".join([*coordinates, FETCHED_AT])


def is_store_empty(store_path: Path, *, branch: str = WRITE_BRANCH) -> bool:
    """Return whether an Icechunk repository has no arrays, groups, or attrs.

    This is a conservative safety check for first-write detection. If the store
    cannot be inspected, we treat it as non-empty to avoid a destructive
    `mode="w"` rewrite of data that may already exist.

    A repository created but never written to is the one inspection failure that means
    the opposite. Ingest creates the repo before fetching, so any failure before the first
    period commits leaves a repo holding nothing but its initial snapshot. Reading that as
    "cannot inspect, assume data" made the emptiest possible store look occupied, and the
    orchestrator's first-write guard then refused every retry until the directory was
    deleted by hand (CLIM-898). Nothing committed is not an unknown state: it is an empty
    one, and there is nothing for a `mode="w"` write to destroy.

    That case is decided from Icechunk's own history rather than from how `zarr.open_group`
    reports a missing hierarchy, which varies by version. The `GroupNotFoundError` branch
    below then only covers a repo that has commits but no group, and cannot be the sole
    signal for a never-written store.
    """
    import itertools

    import zarr
    from zarr.errors import GroupNotFoundError

    if not storage.repository_exists(store_path):
        return True

    try:
        repo = storage.open_or_create_repository(store_path)
        # Two is enough to answer "more than the initial snapshot?" — ancestry is lazy, so
        # this does not walk the history of a store with thousands of commits.
        if len(list(itertools.islice(repo.ancestry(branch=branch), 2))) < 2:
            logger.debug("%s has no commits beyond initialization; treating as empty", store_path)
            return True
        session = repo.readonly_session(branch)
        try:
            root = zarr.open_group(session.store, mode="r")
        except GroupNotFoundError:
            logger.debug("%s holds no zarr group; treating as empty", store_path)
            return True
        return not list(root.array_keys()) and not list(root.group_keys()) and not bool(root.attrs.asdict())
    except Exception:
        logger.debug("Could not determine whether %s is empty", store_path, exc_info=True)
        return False


def read_committed_spatial_coords(
    store_path: Path, *, x_dim: str = "x", y_dim: str = "y", branch: str = WRITE_BRANCH
) -> Any:
    """The spatial coordinate arrays already committed to a store, or None.

    An append writes along the time axis only, leaving these as they are — so a period whose
    rows or columns have been reordered by normalisation would land under coordinates that no
    longer describe it. The orchestrator compares against these before its first append.

    Returns None when there is nothing to compare against (new store, unreadable, no coords).

    Reads level 0 for a pyramided store. The root there carries only the time coordinate and
    ``spatial_ref``, so reading the root returned None and silently disabled the check — on
    exactly the large stores where a mirrored raster is hardest to spot by eye.
    """
    if not storage.repository_exists(store_path):
        return None
    try:
        ds = _open_committed(store_path, branch)
        try:
            if x_dim not in ds.coords or y_dim not in ds.coords:
                return None
            return {x_dim: ds[x_dim].values, y_dim: ds[y_dim].values}
        finally:
            ds.close()
    except Exception:  # noqa: BLE001 — best effort; a store we cannot read cannot be checked
        logger.debug("Could not read committed spatial coordinates from %s", store_path, exc_info=True)
        return None


def _stored_grid_geometry(root: Any, spec: GridSpec) -> dict[str, Any] | None:
    """Grid geometry read from the store's own coordinate arrays, or None if unavailable.

    The coordinate arrays are the ground truth for where the data actually is. The requested
    ``bbox`` is not: a source can return less than was asked for (CHIRPS ends at 60°N, so a
    Norway request to 72.5°N yields a grid that stops at 60°N), and describing the request
    would stretch the raster over ground it does not cover.

    Returns None for a store whose coordinates aren't readable yet — the first-write path
    calls this before any data exists, and a 1-cell axis has no derivable cell size.

    A pyramid store keeps its coordinates in level ``0``, not at the root.
    """
    group = root if spec.x_dim in root or "0" not in root else root["0"]
    try:
        x_centres = group[spec.x_dim][:]
        y_centres = group[spec.y_dim][:]
    except (KeyError, TypeError):
        return None
    return grid_geometry(x_centres, y_centres)


def write_geozarr_attrs(store: Any, *, spec: GridSpec, bbox: list[float]) -> None:
    """Write root metadata for a flat Zarr v3 store.

    The attrs are rewritten after each commit rather than only on first write so
    root metadata stays stable across repeated append sessions.
    """
    import zarr

    root = zarr.open_group(store, mode="r+")
    geometry = _stored_grid_geometry(root, spec)

    attrs = create_geozarr_attrs(
        # Array order, (y, x) — `spatial:dimensions` and `spatial:shape` are read
        # positionally, so naming them x-first transposes the grid for any client that
        # trusts the convention.
        dimensions=[spec.y_dim, spec.x_dim],
        crs=f"EPSG:{spec.crs}",
        bbox=bbox,
        shape=spec.shape,
    )
    # `create_geozarr_attrs` records an EPSG input as `proj:code` and nothing else, which
    # only describes the store to a reader that can look the code up. Overwrite with the full
    # `proj:` set so the store carries its own definition — see store_crs_attrs.
    attrs.update(store_crs_attrs(f"EPSG:{spec.crs}"))
    # Native-CRS extent, in the GeoZarr `spatial:bbox` convention. Direct-Zarr clients
    # (GDAL/QGIS, zarr-layer) read the CRS from the CF grid-mapping (`crs_wkt`) / the `proj:`
    # convention above, and the extent from here or the coordinate arrays — no non-standard
    # `proj4`/`bounds` attrs required. stac/services.py publishes the same CRS fields plus
    # `proj:bbox` on the collection, for clients that read the catalogue and not the store.
    attrs["spatial:bbox"] = bbox
    if geometry is not None:
        # The affine is what a client actually places the raster with. Without it, viewers
        # fall back to inferring a grid from the coordinate arrays and assume EPSG:4326 while
        # doing so, which puts every projected store (seNorge's UTM33 metres) off the map.
        attrs["spatial:transform"] = geometry["transform"]
        attrs["spatial:shape"] = geometry["shape"]
        attrs["spatial:bbox"] = geometry["bbox"]
    attrs.update(spec.attrs)

    # Checked after `spec.attrs` is merged, not before: a plugin's own attrs land last and
    # could otherwise reintroduce a bad description past the guard. `spec.shape` is (y, x).
    check_grid_description(
        attrs,
        y_dim=spec.y_dim,
        x_dim=spec.x_dim,
        y_size=int(spec.shape[0]),
        x_size=int(spec.shape[1]),
    )

    # An append to a pyramided store must not un-declare its pyramid. `create_geozarr_attrs`
    # builds `zarr_conventions` for a *flat* store, and the `update` below replaces the list
    # wholesale — dropping the multiscales entry while the data still lives under `0/`, so the
    # store would advertise itself as flat while having no root data variables at all. That
    # then persists if the run aborts before the end-of-sync pyramid rebuild.
    existing_conventions = root.attrs.get("zarr_conventions")
    if isinstance(existing_conventions, list):
        preserved = [c for c in existing_conventions if is_multiscales_convention(c)]
        if preserved:
            declared = attrs.get("zarr_conventions")
            attrs["zarr_conventions"] = ([*declared] if isinstance(declared, list) else []) + preserved

    # Keep `spatial_ref` a coordinate: an append replaces the root attrs, dropping `coordinates`.
    if "spatial_ref" in root.array_keys():
        coordinates = str(attrs.get("coordinates") or "").split()
        if "spatial_ref" not in coordinates:
            attrs["coordinates"] = " ".join([*coordinates, "spatial_ref"])

    root.attrs.update(attrs)
    if geometry is not None:
        write_gdal_geotransform(root, geometry["transform"])
    # A flat store's data arrays are at the root; a pyramid's levels carry their own.
    name_grid_mapping(root, x_dim=spec.x_dim, y_dim=spec.y_dim)
