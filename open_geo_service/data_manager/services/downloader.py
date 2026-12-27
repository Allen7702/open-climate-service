"""Write raster datasets to Icechunk stores with GeoZarr conventions."""

import logging
from collections.abc import Callable, Collection
from pathlib import Path
from typing import Any, cast

import numpy as np
import xarray as xr
import xproj  # noqa: F401  # pyright: ignore[reportUnusedImport]
import zarr
from geozarr_toolkit import MultiscalesConventionMetadata, create_geozarr_attrs
from topozarr import CoarseningMethod
from topozarr.coarsen import create_pyramid
from topozarr.metadata import strip_geozarr_attrs
from xarray.backends.zarr import FillValueCoder

from open_geo_service import storage
from open_geo_service.shared.branches import WRITE_BRANCH
from open_geo_service.shared.classes import classification_from_template
from open_geo_service.shared.crs import store_crs_attrs, write_spatial_ref
from open_geo_service.shared.geozarr import (
    check_grid_description,
    grid_geometry,
    name_grid_mapping,
    write_gdal_geotransform,
)
from open_geo_service.shared.provisional import FETCHED_AT
from open_geo_service.shared.raster_contract import prepare_for_publication
from open_geo_service.shared.statistics import (
    record_summaries,
    refuse_reserved_names,
    summarise_full_write,
    summarise_stored,
    summarised_variable,
)
from open_geo_service.storage import layout, writer_lease

logger = logging.getLogger(__name__)


# A grid larger than this gets overviews. Compared against the *grid* (nx * ny), not the
# chunk shape — a pyramid appends coarser levels beside level 0 and costs ~+33% storage
# (1 + 1/4 + 1/16), so the only question is whether a map client would benefit.
#
# 1024x1024 rather than 2048x2048: at 2048² a 1949 x 1895 store (Uganda's CLMS GPP, 3.69 Mpx)
# fell 0.88x short of the bar and rendered flat, making every frame at every zoom read the
# full grid — 32 chunk requests and 14.8 MB per timestep to fill a few hundred screen pixels.
# 1024² catches that while still skipping grids small enough to send whole.
_PYRAMID_PIXEL_THRESHOLD = 1024 * 1024
_PYRAMID_MAX_LEVELS = 8
_PYRAMID_TARGET_TILE_SIZE = 512
_ROOT_TIME_COORD_MAX_CHUNK = 4096
# Memory budget per streamed level-0 region. topozarr writes region by region from a *lazy*
# source, so this — not the store size — bounds the pyramid build. Its own default is 256 MB;
# 64 MB keeps peak well within a small on-prem box, since peak is roughly
# `max_workers * 5 * region_bytes`.
_PYRAMID_MAX_REGION_BYTES = 64 * 1024 * 1024


def _uniform_chunks(ds: xr.Dataset) -> xr.Dataset:
    """Rechunk any dim whose dask chunks are non-uniform except for the final chunk.

    Zarr requires that shape; dask does not. Reversing an axis produces exactly the illegal
    case — ``raster_contract.ensure_north_up`` flips a south-up source with
    ``isel(slice(None, None, -1))``, which reverses the chunk *tuple* too, so a legal
    trailing remainder (244, 244, …, 241) becomes a leading one (241, 244, …) and
    ``to_zarr`` refuses the write.

    Rechunking to the largest existing chunk restores the source layout, since dask fills
    uniformly and leaves the remainder last.

    Only the flat path needs this. The pyramid path is unaffected because topozarr plans its
    own chunk layout per level from ``target_chunk_bytes`` rather than inheriting the source's,
    so a reversed tuple never reaches the write. (Deliberately not "because the pyramid path
    calls ``load()``" — it does today, but that materialisation is being removed, and this
    would then read as a guarantee that no longer holds.)

    Applied per dimension across the whole dataset, so a variable with a legal layout can be
    rechunked because a sibling on the same dim was illegal. Harmless, and only when at least
    one variable needs it.
    """
    targets: dict[Any, int] = {}
    for var in ds.data_vars.values():
        for dim, chunks in zip(var.dims, var.chunks or (), strict=False):
            # Legal already when every chunk but the last matches and the last is no larger.
            # Checked rather than blanket-rechunked because rechunking a full-resolution grid
            # costs a graph rewrite and a shuffle for nothing.
            if len(set(chunks[:-1])) <= 1 and chunks[-1] <= chunks[0]:
                continue
            targets[dim] = max(targets.get(dim, 0), max(chunks))
    if not targets:
        return ds
    logger.info("Rechunking to uniform Zarr-legal chunks: %s", targets)
    return ds.chunk(targets)


def _one_step_per_chunk(ds: xr.Dataset, x_dim: str, y_dim: str) -> xr.Dataset:
    """Rechunk every non-spatial dim of the data variables to one step per chunk.

    The flat path otherwise stores the dataset's dask chunks as they arrive, and a computed
    result arrives with the read chunks: ``open_icechunk_dataset`` merges up to a year of steps
    per dask chunk, so an openEO anomaly over daily data was stored 183 days per chunk, and a
    map client drawing one day read all of them. Ingested stores hold one step per chunk, and
    the Portolan Zarr profile asks the same of every non-spatial dimension (CLIM-1861).

    Spatial chunks are kept. A source's stored layout is dropped where it no longer applies, also
    when the dask chunks are one step already: stored chunks spanning several steps, which the
    write would refuse to fill from one-step dask chunks, and shards, which a flat store does not
    have. Inherited shards are worse than refused: the parallel one-step writes into one shard
    lose steps without an error.
    """
    targets: dict[Any, int] = {}
    for var in ds.data_vars.values():
        chunks = var.chunks or ((size,) for size in var.shape)
        for dim, dim_chunks in zip(var.dims, chunks, strict=False):
            if dim not in (x_dim, y_dim) and max(dim_chunks, default=1) > 1:
                targets[dim] = 1
    ds = ds.copy()
    for var in ds.data_vars.values():
        var.encoding.pop("shards", None)
        stored = var.encoding.get("chunks") or ()
        if any(size > 1 for dim, size in zip(var.dims, stored, strict=False) if dim not in (x_dim, y_dim)):
            for key in ("chunks", "preferred_chunks"):
                var.encoding.pop(key, None)
    return ds.chunk(targets) if targets else ds


def _needs_pyramid(ds: xr.Dataset, x_dim: str, y_dim: str) -> bool:
    """Return True when the spatial extent is large enough to benefit from a pyramid."""
    return ds.sizes[x_dim] * ds.sizes[y_dim] > _PYRAMID_PIXEL_THRESHOLD


def _pyramid_levels(ds: xr.Dataset, x_dim: str, y_dim: str) -> int:
    """Compute the number of pyramid levels needed to reach a manageable tile size."""
    import math

    max_dim = max(ds.sizes[x_dim], ds.sizes[y_dim])
    levels = math.ceil(math.log2(max_dim / _PYRAMID_TARGET_TILE_SIZE))
    return max(2, min(levels, _PYRAMID_MAX_LEVELS))


# Pyramid coarsening methods, all computed by topozarr, each level reduced from the one above.
# For `mode` that makes levels past the first a mode of modes rather than the majority of the
# native cells; accepted, since pyramids serve display only (CLIM-2100).
_RESAMPLING_METHODS = frozenset({"mean", "max", "min", "sum", "nearest", "mode"})
_DEFAULT_RESAMPLING = "mean"


def _normalize_resampling_method(raw: object) -> str:
    """Trim/lower-case a resampling method and validate it against the supported set.

    Unknown or missing values fall back to ``mean`` (the safe default for continuous
    data) with a warning, so neither a mistyped template value nor a stray direct call
    reaches topozarr as an invalid ``CoarseningMethod``.
    """
    if raw is None:
        return _DEFAULT_RESAMPLING
    method = str(raw).strip().lower()
    if method not in _RESAMPLING_METHODS:
        logger.warning(
            "Unknown resampling method %r (expected one of %s); using %r",
            raw,
            sorted(_RESAMPLING_METHODS),
            _DEFAULT_RESAMPLING,
        )
        return _DEFAULT_RESAMPLING
    return method


def _unused_code(dtype: np.dtype[Any], class_values: Collection[int]) -> int:
    """The highest value of an integer *dtype* that no declared class takes."""
    taken = set(class_values)
    info = np.iinfo(dtype)
    code = int(info.max)
    while code in taken:
        code -= 1
        if code < info.min:
            raise ValueError(f"Every {dtype} value is a declared class, so none is left for no-data")
    return code


def resampling_method_from_template(template: dict[str, Any] | None) -> str:
    """Pyramid coarsening method from a dataset template's ``ingestion.resampling`` field.

    It lives under ``ingestion`` rather than ``display`` because it changes the *stored*
    pyramid data (how coarse levels are aggregated), not how the layer is rendered.

    Defaults to ``mean`` — correct for continuous data (temperature, precipitation, …).
    Categorical layers should declare ``mode`` (multi-class, e.g. land-cover class codes)
    or ``max`` (binary presence masks); ``mean`` averages class codes into meaningless
    values at coarse zoom. An unrecognised value falls back to ``mean`` with a warning.
    """
    ingestion = (template or {}).get("ingestion")
    raw = ingestion.get("resampling") if isinstance(ingestion, dict) else None
    if raw is None and (template or {}).get("classes"):
        # A dataset that declares classes holds codes: the most common code, never an average.
        return "mode"
    return _normalize_resampling_method(raw)


def class_values_from_template(template: dict[str, Any] | None) -> list[int]:
    """The class codes a dataset template declares, none for a continuous dataset."""
    classification = classification_from_template(template)
    return classification.values if classification is not None else []


def _write_root_time_coordinate(zarr_store: "Path | Any", ds: xr.Dataset, *, time_dim: str) -> None:
    """Expose the time coordinate at the pyramid root with bounded chunking for browser clients.

    zarr_store may be a filesystem Path (plain Zarr) or a zarr-compatible store object
    (e.g. an Icechunk session store).
    """
    if time_dim not in ds.dims:
        logger.debug("Skipping root time coordinate write: no %s dimension found", time_dim)
        return
    if time_dim not in ds.coords or ds.sizes.get(time_dim, 0) == 0:
        logger.debug("Skipping root time coordinate write: empty or missing %s coordinate", time_dim)
        return

    store_arg = str(zarr_store) if isinstance(zarr_store, Path) else zarr_store
    root = zarr.open_group(store_arg, mode="a", zarr_format=3)
    root_attrs = dict(root.attrs)
    if time_dim in root:
        del root[time_dim]
    # The axis alone: `ds[time_dim]` also carries the coordinates along it (`fetched_at`), which
    # belong to the levels and would go stale here at the first append.
    time_coord = xr.Dataset(coords={time_dim: ds[time_dim].reset_coords(drop=True)})
    time_coord.to_zarr(
        store_arg,
        mode="a",
        zarr_format=3,
        consolidated=False,
        encoding={time_dim: {"chunks": (min(ds.sizes[time_dim], _ROOT_TIME_COORD_MAX_CHUNK),)}},
    )
    root = zarr.open_group(store_arg, mode="a", zarr_format=3)
    root.attrs.update(root_attrs)


def _dimension_names(arr: zarr.Array) -> tuple[str, ...]:
    return tuple(str(d) for d in (arr.metadata.dimension_names or ()))  # type: ignore[union-attr]


class _PyramidLevels:
    """An open pyramid store whose levels can be updated in place, one period at a time.

    Each level is reduced from the level above in space only, never along time, so a period's
    coarser levels depend on nothing but that period's own slice of level 0. ``write_periods``
    computes them as ``write_to_icechunk_store`` does (topozarr's kernel from the level above),
    so an updated store matches a full rebuild.
    """

    def __init__(
        self,
        session: Any,
        root: zarr.Group,
        groups: list[zarr.Group],
        t_dim: str,
        *,
        method: str,
        x_dim: str,
        y_dim: str,
    ) -> None:
        self.session = session
        self.root = root
        self.groups = groups
        self.base = groups[0]
        self.t_dim = t_dim
        self.method = method
        self.x_dim = x_dim
        self.y_dim = y_dim
        self.base_t = np.asarray(cast(zarr.Array, self.base[t_dim])[:])
        self.total = int(self.base_t.shape[0])

    def timed_arrays(self, group: zarr.Group) -> dict[str, zarr.Array]:
        """Every array along time, the level's own time coordinate included."""
        return {str(name): arr for name, arr in group.arrays() if _dimension_names(arr)[:1] == (self.t_dim,)}

    def add_missing_fetched_at(self) -> None:
        """Copy level 0's ``fetched_at`` to coarser levels of a store pyramided before it existed.

        The first sync of such a store gives level 0 the array (NaT for its earlier periods); the
        coarser levels get the same values here, rather than a rebuild of the whole pyramid.
        """
        if FETCHED_AT not in self.base:
            return
        source = cast(zarr.Array, self.base[FETCHED_AT])
        for group in self.groups[1:]:
            if FETCHED_AT in group or self.t_dim not in group:
                continue
            length = int(cast(zarr.Array, group[self.t_dim]).shape[0])
            target = group.create_array(
                FETCHED_AT,
                shape=(length,),
                chunks=source.chunks,
                dtype=source.dtype,
                fill_value=source.fill_value,
                dimension_names=(self.t_dim,),
                attributes=dict(source.attrs),
            )
            target[:] = source[:length]
            for _, array in group.arrays():
                dims = _dimension_names(array)
                if len(dims) > 1 and dims[0] == self.t_dim:
                    coordinates = str(array.attrs.get("coordinates") or "").split()
                    if FETCHED_AT not in coordinates:
                        array.attrs["coordinates"] = " ".join([*coordinates, FETCHED_AT])

    def write_periods(self, indices: list[int]) -> None:
        """Write every coarser level of the periods at ``indices`` from level 0.

        Contiguous runs are written in batches as large as the pyramid build's own region budget
        allows; one period always goes, however large.
        """
        from topozarr_core import block_reduce

        base_arrays = self.timed_arrays(self.base)
        x_dim, y_dim = self.x_dim, self.y_dim
        spatial = {
            name
            for name, arr in base_arrays.items()
            if {x_dim, y_dim} & set(_dimension_names(arr)) and np.issubdtype(arr.dtype, np.number)
        }
        step_bytes = max(
            (int(np.prod(base_arrays[name].shape[1:])) * base_arrays[name].dtype.itemsize for name in spatial),
            default=1,
        )
        batch = max(1, _PYRAMID_MAX_REGION_BYTES // step_bytes)
        windows: list[tuple[int, int]] = []
        for index in sorted(set(indices)):
            if windows and windows[-1][1] == index and index - windows[-1][0] < batch:
                windows[-1] = (windows[-1][0], index + 1)
            else:
                windows.append((index, index + 1))

        for a, b in windows:
            for name, base_arr in base_arrays.items():
                if name not in spatial:
                    values = base_arr[a:b]
                    for group in self.groups[1:]:
                        cast(zarr.Array, group[name])[a:b] = values
                    continue
                # As topozarr's downsample_level: each level from the stored level above.
                stride = tuple(2 if d in (x_dim, y_dim) else 1 for d in _dimension_names(base_arr))
                values = np.ascontiguousarray(base_arr[a:b])
                for group in self.groups[1:]:
                    target = cast(zarr.Array, group[name])
                    reduced = block_reduce(values, stride, self.method, target.fill_value)
                    reduced = reduced[(slice(None), *(slice(0, s) for s in target.shape[1:]))]
                    values = np.ascontiguousarray(reduced.astype(target.dtype, copy=False))
                    target[a:b] = values


def _open_pyramid_levels(
    store_path: Path,
    *,
    pyramid_method: str,
    t_dim: str | None,
    x_dim: str,
    y_dim: str,
    branch: str,
    session: Any | None = None,
) -> _PyramidLevels | None:
    """Open a pyramid store on *branch* for an in-place update, or None when it cannot take one.

    None for a store that is not a pyramid, whose levels were reduced with another method than
    the template's current one, or whose levels or time dim cannot be identified. The caller
    rebuilds then.

    ``t_dim`` defaults to the leading dim of level 0's data variables: publication renames
    time aliases to ``t``, but a climatology keeps its own (``dayofyear``). ``session`` is a
    writable session already open on *branch*, whose uncommitted writes to level 0 the levels
    then follow; by default a new one is opened.
    """
    from open_geo_service.stac.media_types import attributes_declare_multiscales

    method = _normalize_resampling_method(pyramid_method)
    if session is None:
        session = storage.open_repository(store_path).writable_session(branch)
    root = zarr.open_group(session.store, mode="r+")
    root_attrs = dict(root.attrs)
    if not attributes_declare_multiscales(root_attrs):
        return None
    multiscales: Any = root_attrs["multiscales"]
    if multiscales.get("resampling_method") != method:
        # The template's method changed since the pyramid was built. Levels reduced one way
        # must not be updated another, so the rebuild redoes them all.
        return None
    level_names = sorted((k for k in root.group_keys() if k.isdigit()), key=int)
    if level_names != [str(i) for i in range(len(level_names))] or len(level_names) != len(multiscales["layout"]):
        return None
    groups = [cast(zarr.Group, root[name]) for name in level_names]
    base = groups[0]
    if t_dim is None:
        leading = {
            _dimension_names(arr)[0]
            for _, arr in base.arrays()
            if {x_dim, y_dim} <= set(_dimension_names(arr)) and len(_dimension_names(arr)) > 2
        }
        if len(leading) != 1:
            return None
        t_dim = leading.pop()
    if t_dim not in base:
        return None
    return _PyramidLevels(session, root, groups, t_dim, method=method, x_dim=x_dim, y_dim=y_dim)


def append_pyramid_levels(
    store_path: Path,
    *,
    pyramid_method: str = "mean",
    t_dim: str | None = None,
    x_dim: str = "x",
    y_dim: str = "y",
    branch: str = WRITE_BRANCH,
    amend: bool = False,
) -> int | None:
    """Extend every coarser level of a pyramid store on *branch* to the periods level 0 has gained.

    With *amend*, the levels join the branch's last commit instead of a commit of their own, so
    a sync that wrote level 0 leaves one complete version.

    A streaming sync appends new periods to level 0 only, and rebuilding the pyramid to cover
    them rewrites every period ever stored (CLIM-1237). The new periods' coarser levels are
    computed by ``_PyramidLevels.write_periods`` and committed in one commit, so the store
    matches a full rebuild.

    Returns the number of periods appended, 0 when the levels are already current, or None
    when the store is not a pyramid that level 0 has simply grown past. The caller rebuilds
    then.
    """
    pyramid = _open_pyramid_levels(
        store_path, pyramid_method=pyramid_method, t_dim=t_dim, x_dim=x_dim, y_dim=y_dim, branch=branch
    )
    if pyramid is None:
        return None
    appended = _extend_pyramid(pyramid)
    if not appended:
        return appended
    _commit(pyramid.session, f"Appended {appended} period(s) to every pyramid level", amend=amend)
    logger.info("Appended %d period(s) to the pyramid levels of '%s'", appended, store_path.parent.name)
    return appended


def _extend_pyramid(pyramid: _PyramidLevels) -> int | None:
    """Write the coarser levels of the periods level 0 has gained, uncommitted; as `append_pyramid_levels`."""
    session, root, groups, base, t_dim = pyramid.session, pyramid.root, pyramid.groups, pyramid.base, pyramid.t_dim
    base_t, total = pyramid.base_t, pyramid.total

    base_arrays = pyramid.timed_arrays(base)
    if any(arr.shape[0] != total for arr in base_arrays.values()):
        return None
    pyramid.add_missing_fetched_at()
    start: int | None = None
    for group in groups[1:]:
        arrays = pyramid.timed_arrays(group)
        if set(arrays) != set(base_arrays):
            return None
        lengths = {arr.shape[0] for arr in arrays.values()}
        level_start = lengths.pop()
        if lengths or level_start > total or (start is not None and level_start != start):
            return None
        start = level_start
        level_t = cast(zarr.Array, group[t_dim])
        if dict(level_t.attrs) != dict(cast(zarr.Array, base[t_dim]).attrs):
            return None
        if not np.array_equal(np.asarray(level_t[:]), base_t[:level_start]):
            return None
    if start is None:
        return None
    # The root coordinate is encoded on its own (its units start at its first period), so
    # it is compared and rewritten decoded.
    with xr.open_zarr(session.store, group="0", zarr_format=3) as level0:
        base_times = level0[t_dim].values
    root_times = None
    if t_dim in root:
        with xr.open_zarr(session.store, zarr_format=3) as root_ds:
            root_times = root_ds[t_dim].values
    if root_times is not None and not np.array_equal(root_times, base_times[: len(root_times)]):
        return None
    if start > 0 and not bool(np.all(np.diff(base_t[start - 1 :]) > 0)):
        # A forward append only. The rebuild sorts by time; this would not.
        return None
    appended = total - start
    if appended == 0 and (root_times is None or len(root_times) == total):
        return 0

    for group in groups[1:]:
        for arr in pyramid.timed_arrays(group).values():
            arr.resize((total, *arr.shape[1:]))
    pyramid.write_periods(list(range(start, total)))

    if root_times is not None:
        _write_root_time_coordinate(session.store, xr.Dataset(coords={t_dim: base_times}), time_dim=t_dim)
    return appended


def rewrite_pyramid_levels(
    store_path: Path,
    indices: list[int],
    *,
    pyramid_method: str = "mean",
    t_dim: str | None = None,
    x_dim: str = "x",
    y_dim: str = "y",
    branch: str = WRITE_BRANCH,
    amend: bool = False,
) -> int | None:
    """Rewrite every coarser level of the periods at ``indices`` after level 0 replaced them.

    A sync that refreshes a preliminary period writes it into its existing slot on level 0
    (CLIM-931). Its coarser levels on *branch* are recomputed in place by the kernel
    ``append_pyramid_levels`` uses, so the store matches a full rebuild, and committed in one
    commit, or joined to the branch's last commit with *amend*.

    Returns the number of periods rewritten, or None when the store is not a pyramid whose
    levels all cover level 0's periods. The caller rebuilds then.
    """
    pyramid = _open_pyramid_levels(
        store_path, pyramid_method=pyramid_method, t_dim=t_dim, x_dim=x_dim, y_dim=y_dim, branch=branch
    )
    if pyramid is None:
        return None
    rewritten = _rewrite_pyramid(pyramid, indices)
    if not rewritten:
        return rewritten
    _commit(pyramid.session, f"Rewrote {rewritten} period(s) on every pyramid level", amend=amend)
    logger.info("Rewrote %d period(s) on the pyramid levels of '%s'", rewritten, store_path.parent.name)
    return rewritten


def _rewrite_pyramid(pyramid: _PyramidLevels, indices: list[int]) -> int | None:
    """Rewrite the coarser levels of the periods at ``indices``, uncommitted; as `rewrite_pyramid_levels`."""
    base_arrays = pyramid.timed_arrays(pyramid.base)
    for group in pyramid.groups:
        arrays = pyramid.timed_arrays(group)
        if set(arrays) != set(base_arrays) or any(arr.shape[0] != pyramid.total for arr in arrays.values()):
            return None
    if any(not 0 <= index < pyramid.total for index in indices):
        return None
    if not indices:
        return 0
    pyramid.write_periods(indices)
    return len(set(indices))


def _get_cache_prefix(dataset: dict[str, Any]) -> str:
    return str(dataset["id"])


def get_icechunk_path(dataset: dict[str, Any]) -> Path:
    """Return the Icechunk store path for a dataset."""
    return layout.raster_store(_get_cache_prefix(dataset))


def needs_pyramid(ds: xr.Dataset) -> bool:
    """Return True when the dataset is large enough to need a multiscale pyramid."""
    return _needs_pyramid(ds, "x", "y")


def ensure_time_coordinate_chunking(
    store_path: Path, time_dim: str, *, branch: str = WRITE_BRANCH, amend: bool = False
) -> bool:
    """Re-chunk an existing Icechunk store's 1-D time coordinates to a bounded chunk size.

    Streaming ingests append one period at a time, which leaves the ``time_dim`` coordinate
    chunked at size 1. A browser map client reads the whole time axis to drive its step
    control, so a chunk-per-timestep coordinate means one tiny HTTP request per step — tens
    of thousands of them for a multi-year daily store, dominating load/step latency. Rewrite
    only the coordinate arrays to ``<= _ROOT_TIME_COORD_MAX_CHUNK`` values per chunk (the data
    variables, chunked at one timestep for independent per-step reads, are left untouched).
    ``fetched_at`` is chunked as ``time_dim``: every sync reads all of it to plan refreshes.

    Surgical and transactional (Icechunk commit-or-nothing), and idempotent — a no-op when
    the coordinates are already coarse enough. Returns True if it re-chunked.
    """
    repo = storage.open_repository(store_path)
    read_group = zarr.open_group(repo.readonly_session(branch).store, mode="r")
    fine: list[zarr.Array] = []
    for name in (time_dim, FETCHED_AT):
        coord = read_group.get(name)
        if not isinstance(coord, zarr.Array) or coord.ndim != 1:
            continue
        if int(coord.chunks[0]) < min(int(coord.shape[0]), _ROOT_TIME_COORD_MAX_CHUNK):
            fine.append(coord)
    if not fine:
        return False  # already coarse enough

    session = repo.writable_session(branch)
    write_group = zarr.open_group(session.store, mode="r+")
    for coord in fine:
        name = coord.basename
        n = int(coord.shape[0])
        target = min(n, _ROOT_TIME_COORD_MAX_CHUNK)
        attrs = dict(coord.attrs)
        attrs.pop("_ChunkSizes", None)  # stale netCDF per-chunk hint from the source
        values = coord[:]
        del write_group[name]
        new_coord = write_group.create_array(
            name,
            shape=(n,),
            chunks=(target,),
            dtype=coord.dtype,
            fill_value=coord.fill_value,
            dimension_names=(time_dim,),
        )
        new_coord[:] = values
        new_coord.attrs.update(attrs)
        logger.info("Re-chunked '%s' of '%s' to %d values/chunk", name, store_path.parent.name, target)
    names = ", ".join(f"'{coord.basename}'" for coord in fine)
    _commit(session, f"Re-chunk {names} to <= {_ROOT_TIME_COORD_MAX_CHUNK}/chunk for whole-axis reads", amend=amend)
    return True


def _time_coord_encoding(ds: xr.Dataset, name: str, chunk: int) -> dict[str, Any]:
    """The write encoding of a coordinate along time, with a chunk of ``chunk`` values.

    An encoding given to a write replaces the variable's own, so its CF keys are carried over:
    `fetched_at` is float64 seconds (FETCHED_AT_ENCODING), not whole days.
    """
    kept = {key: value for key, value in ds[name].encoding.items() if key in ("units", "calendar", "dtype")}
    return {**kept, "chunks": (chunk,)}


def write_to_icechunk_store(
    ds: xr.Dataset,
    store_path: Path,
    x_dim: str = "x",
    y_dim: str = "y",
    t_dim: str | None = "t",
    *,
    crs: str | None = None,
    pyramid_method: str = "mean",
    class_values: Collection[int] = (),
    variable: str | None = None,
    period_summaries: np.ndarray | None = None,
    commit_message: str = "Materialized dataset",
    before_commit: Callable[[], None] | None = None,
    branch: str = WRITE_BRANCH,
    amend: bool = False,
    metadata: dict[str, Any] | None = None,
) -> str:
    """Write *ds* to an Icechunk store, building a multiscale pyramid when needed.

    ``class_values`` are the codes a categorical dataset declares, which a ``mode`` pyramid's
    fill value must not take.

    Each period of *variable* is summarised for the statistics (`shared.statistics`): with
    *period_summaries* when the caller has a row for each period of *ds*, as a rebuild of a store
    has from it, or from the written data. *variable* defaults to the only data variable on the
    grid.

    ``before_commit`` runs after every write and immediately before the single commit. If it
    raises, nothing is committed and the store keeps its previous state.

    Returns the id of the committed Icechunk snapshot: the physical identity of what was
    written, which callers may record as provenance. It is not a logical release version.

    Applies GeoZarr conventions throughout. Creates the store if it does not exist;
    overwrites any existing content in the new commit on *branch*. *ds* may be read lazily from
    the same store: a readonly session keeps the version it opened, so the commit does not
    change what it reads.

    The CRS is written as the ``spatial_ref`` coordinate (`shared.crs.write_spatial_ref`).
    """
    # Bring the cube up to the published-store contract, and resolve the CRS that describes it,
    # at the write boundary — rather than relying on every plugin to get it right (CLIM-821).
    # The published axis is always `t`; a dataset without one (CLIM-1448) has none to name.
    published_time = "t" if t_dim is not None else None
    prepared = prepare_for_publication(ds, fallback_crs=crs, time_dim=published_time, x_dim=x_dim, y_dim=y_dim)
    ds, crs = prepared.dataset, prepared.crs
    # Onto the cube itself, not only the root attrs written below, because a client reads the
    # `proj:` convention from the innermost source that declares any of it: the data array,
    # then the level-0 group, and only then the root. `prepare_for_publication` puts a bare
    # `proj:code` on the cube, and the pyramid path writes each level group from it — so a
    # definition written at the root alone would sit behind a level-0 `proj:code` that
    # shadows it, and an unresolvable code would stay unresolvable. Both levels agree now.
    crs_attrs = store_crs_attrs(crs)
    ds = ds.assign_attrs(crs_attrs)
    if t_dim is not None and t_dim != "t":
        # The caller named the temporal dim as it arrived; normalisation has renamed it, so the
        # rest of this function (root time coordinate, chunking) must follow the new name.
        t_dim = "t" if "t" in ds.dims else t_dim

    # Array order, (y, x): `spatial:dimensions` and `spatial:shape` are read positionally, so
    # naming them x-first transposes the grid for any client that trusts the convention.
    dims = [y_dim, x_dim]
    geometry = grid_geometry(ds[x_dim], ds[y_dim])
    if geometry is None:
        # Degenerate grid (a single cell on an axis) — the cell size can't be derived from
        # coordinates, so fall back to the centre-based extent and omit the affine.
        bbox = [
            float(ds[x_dim].min()),
            float(ds[y_dim].min()),
            float(ds[x_dim].max()),
            float(ds[y_dim].max()),
        ]
        shape: tuple[int, ...] = (ds.sizes[y_dim], ds.sizes[x_dim])
    else:
        bbox = geometry["bbox"]
        shape = tuple(geometry["shape"])
    geozarr_attrs = create_geozarr_attrs(dimensions=dims, crs=crs, bbox=bbox, shape=shape)
    # `create_geozarr_attrs` reduces an EPSG input to `proj:code`, which describes the store
    # only to a reader that can look the code up. Overwrite with the full `proj:` set.
    geozarr_attrs.update(crs_attrs)
    if geometry is not None:
        # The affine is what a client places the raster with; without it, viewers infer a grid
        # from the coordinate arrays and assume EPSG:4326 while doing so, which puts every
        # projected store off the map. topozarr writes the same affine for pyramid level 0,
        # and this matches it exactly (pixel registration, so the origin is the cell edge).
        geozarr_attrs["spatial:transform"] = geometry["transform"]

    # Refuse to write a grid description that contradicts the grid. Getting the positional
    # order wrong is silent otherwise — see check_grid_description.
    check_grid_description(
        geozarr_attrs,
        y_dim=y_dim,
        x_dim=x_dim,
        y_size=int(ds.sizes[y_dim]),
        x_size=int(ds.sizes[x_dim]),
        store=store_path.parent.name,
    )

    ds = write_spatial_ref(ds, crs)
    refuse_reserved_names(ds)
    if variable is None:
        variable = summarised_variable(ds, x_dim=x_dim, y_dim=y_dim)

    from open_geo_service import storage

    repo = storage.open_or_create_repository(store_path)
    session = repo.writable_session(branch)

    if _needs_pyramid(ds, x_dim, y_dim):
        zarr_conventions = list(geozarr_attrs.get("zarr_conventions", []))
        zarr_conventions.append(MultiscalesConventionMetadata().model_dump())
        geozarr_attrs["zarr_conventions"] = zarr_conventions

        levels = _pyramid_levels(ds, x_dim, y_dim)
        logger.info(
            "Building %d-level pyramid into Icechunk store '%s' (dims %dx%d)",
            levels,
            store_path.parent.name,
            ds.sizes[x_dim],
            ds.sizes[y_dim],
        )

        # Deliberately *not* `ds.load()`. topozarr streams level 0 region by region and sizes
        # those regions from `max_region_bytes`, so a lazy source is what bounds peak memory —
        # its own docs say "for bounded memory on large stores, open the source lazily".
        # Materialising first defeated that: Uganda's GPP store is 3.47 GB and growing ~0.6 GB
        # per year of dekads, which is what made a lower threshold risky on a small box.
        # Validate/normalize here too, so a direct caller passing e.g. "MAX" or a mistyped
        # value never reaches topozarr as an invalid CoarseningMethod (falls back to mean).
        pyramid_method = _normalize_resampling_method(pyramid_method)
        time_coords: list[str] = []
        if t_dim is not None:
            # Every sync reads level 0's whole time axis (`t`, `fetched_at`) to plan, so the
            # coordinates along it are chunked as the root's, not one value per chunk (CLIM-2015).
            # A fixed chunk rather than the current length: an append keeps the chunk the array
            # was built with. In memory (1-D, small), so no dask chunk spans two stored ones; the
            # data variables stay lazy.
            time_coords = [str(name) for name, coord in ds.coords.items() if coord.dims == (t_dim,)]
            ds = ds.assign_coords({name: ds.variables[name].compute() for name in time_coords})
        pyramid = create_pyramid(
            ds, levels=levels, x_dim=x_dim, y_dim=y_dim, method=cast(CoarseningMethod, pyramid_method)
        )
        for level_encoding in pyramid.encoding.values():
            for name in time_coords:
                level_encoding[name] = _time_coord_encoding(ds, name, _ROOT_TIME_COORD_MAX_CHUNK)
        # Pyramid.write() writes the root group attributes from ``pyramid.attrs`` alone, so merge
        # in the dataset's own (a template's licence and attribution), as the flat write keeps
        # them, and the GeoZarr conventions (multiscales / proj / spatial).
        pyramid.attrs.update({**strip_geozarr_attrs(ds.attrs), **pyramid.attrs, **geozarr_attrs})

        # Keep the no-data sentinel consistent across pyramid levels so the map
        # renders the same pixels transparent at every zoom. topozarr keeps an integer
        # variable's dtype at every level (a mean rounds half to even), but gives it no
        # fill value unless the source declares one, so an integer-coded mask (e.g. a 0/1
        # hotspot raster, where 0 is the no-data background) would have no sentinel at all.
        # Pin the fill_value to 0 for integer-coded variables (Pyramid.write applies it
        # across all levels); float variables already use NaN as both data and fill.
        # Only the source's own fill values are declared to readers below: 0 can be a class in
        # categorical data, so a pinned 0 stays a storage default until a template can declare
        # its no-data code (CLIM-1450). `mode` skips the fill value, so there it is the highest
        # value no class takes, or class 0 would lose every window it shares with another class.
        # A sync reduces with the stored fill value, so both paths agree.
        declared_fill_values = dict(pyramid.fill_values)
        for var_name, var_da in ds.data_vars.items():
            if var_da.dtype.kind != "f" and pyramid.fill_values.get(str(var_name)) is None:
                pyramid.fill_values[str(var_name)] = (
                    _unused_code(var_da.dtype, class_values)
                    if pyramid_method == "mode" and var_da.dtype.kind in "iu"
                    else 0
                )

        pyramid.write(session.store, mode="w", max_region_bytes=_PYRAMID_MAX_REGION_BYTES)

        # topozarr writes each level's `proj:`/`spatial:` attrs, its `spatial_ref` coordinate,
        # and the level's affine in the root `multiscales.layout`. GDAL reads those only from
        # consolidated metadata, which these stores do not have. So each level also gets the
        # GDAL GeoTransform, taken from its own layout entry (one copied from level 0 would
        # place every overview at twice its true size), and a CF `grid_mapping` on its data
        # arrays, through which GDAL finds the CRS. The data arrays also get the source's fill
        # value as CF `_FillValue`: topozarr sets only Zarr's `fill_value`, and xarray reads a
        # Zarr v3 array's missing value from `_FillValue` alone, so without it no level has
        # one, and the STAC band no `nodata` (CLIM-1974).
        root = zarr.open_group(session.store, mode="a")
        if geometry is not None:
            write_gdal_geotransform(root, geometry["transform"])
        multiscales = root.attrs.get("multiscales")
        layout = multiscales.get("layout") if isinstance(multiscales, dict) else None
        for entry in layout if isinstance(layout, list) else []:
            if not isinstance(entry, dict):
                continue
            level_group = root.get(str(entry.get("asset")))
            if not isinstance(level_group, zarr.Group):
                continue
            transform = entry.get("spatial:transform")
            if geometry is not None and isinstance(transform, list):
                write_gdal_geotransform(level_group, cast(list[float], transform))
            name_grid_mapping(level_group, x_dim=x_dim, y_dim=y_dim)
            for name, array in level_group.arrays():
                if not {x_dim, y_dim} <= set(_dimension_names(array)):
                    continue
                fill = declared_fill_values.get(name)
                if fill is not None:
                    array.attrs["_FillValue"] = FillValueCoder.encode(fill, np.dtype(array.dtype))

        if t_dim is not None:
            _write_root_time_coordinate(session.store, ds, time_dim=t_dim)
    else:
        logger.info(
            "Writing flat Icechunk store '%s' (dims %dx%d)",
            store_path.parent.name,
            ds.sizes[x_dim],
            ds.sizes[y_dim],
        )
        ds = ds.assign_attrs({**ds.attrs, **geozarr_attrs})
        ds = _uniform_chunks(_one_step_per_chunk(ds, x_dim, y_dim))
        # Bound the chunk of the time coordinates so map clients read the axis, and every sync
        # `fetched_at`, in a few requests rather than one per timestep (data variables keep their
        # own chunking). Set it for every length: a store reopened after a streaming ingest
        # carries a chunk of 1 in their encoding, which the write would otherwise keep.
        flat_encoding = {}
        if t_dim is not None and t_dim in ds.coords and ds.sizes.get(t_dim, 0) > 0:
            chunk = min(ds.sizes[t_dim], _ROOT_TIME_COORD_MAX_CHUNK)
            flat_encoding = {
                name: _time_coord_encoding(ds, name, chunk) for name in (t_dim, FETCHED_AT) if name in ds.coords
            }
            if FETCHED_AT in ds.coords:
                # Read with the chunk of one value per period it was appended with, which the
                # bounded chunk would overlap. One value per period, so small enough to load.
                ds = ds.assign_coords({FETCHED_AT: ds[FETCHED_AT].compute()})
        ds.to_zarr(session.store, mode="w", zarr_format=3, encoding=flat_encoding or None)

        # xarray demotes scalar coordinates (like spatial_ref) to data variables in zarr v3.
        # Patch the root group so rioxarray can follow the CF grid_mapping attribute.
        root_flat = zarr.open_group(session.store, mode="a")
        flat_attrs = dict(root_flat.attrs)
        flat_attrs["coordinates"] = "spatial_ref"
        root_flat.attrs.update(flat_attrs)
        if geometry is not None:
            write_gdal_geotransform(root_flat, geometry["transform"])

    if variable is not None:
        group = "0" if _needs_pyramid(ds, x_dim, y_dim) else None
        summarise_full_write(session.store, group=group, variable=variable, rows=period_summaries)

    if before_commit is not None:
        before_commit()
    return str(_commit(session, commit_message, amend=amend, metadata=metadata))


def merge_into_icechunk_store(
    ds: xr.Dataset,
    store_path: Path,
    x_dim: str = "x",
    y_dim: str = "y",
    *,
    period_type: str,
    variable: str,
    crs: str | None = None,
    pyramid_method: str = "mean",
    commit_message: str = "Merged periods",
    before_commit: Callable[[], None] | None = None,
    branch: str = WRITE_BRANCH,
    metadata: dict[str, Any] | None = None,
) -> str:
    """Write *ds*'s periods into the existing store at *store_path*, leaving its other periods as they are.

    Periods are matched as *period_type* periods, as ingestion and sync match them, so a
    result's March dated the 15th is the store's March. A period the store holds is written
    in its place and keeps its stored date; a later one is appended. Both use the write a sync
    makes (`streaming.store.write_periods`); a pyramid's coarser levels follow those periods
    only, and so does the summary of *variable* (`shared.statistics`). The caller makes sure the
    new periods follow the store's last one with no gap (`openeo.jobs._plan_merge`). One commit,
    with ``before_commit`` run just before it, as in `write_to_icechunk_store`. Returns the
    committed snapshot id.

    Raises ValueError, writing nothing, when *ds*'s grid or time-aligned variables differ from
    the store's, or the pyramid's levels cannot be updated in place: such a result needs a full
    rewrite.
    """
    from open_geo_service.shared.time import numpy_datetime_to_period_string
    from open_geo_service.streaming.store import assert_appendable_axes, committed_data_group, write_periods

    refuse_reserved_names(ds)
    t_dim = "t"  # the published time axis, whatever *ds* names it
    prepared = prepare_for_publication(ds, fallback_crs=crs, time_dim=t_dim, x_dim=x_dim, y_dim=y_dim)
    # As `write_to_icechunk_store` describes the CRS, since an append rewrites `spatial_ref`.
    ds = prepared.dataset.assign_attrs(store_crs_attrs(prepared.crs)).sortby(t_dim)
    ds = write_spatial_ref(ds, prepared.crs)
    assert_appendable_axes(store_path, ds, x_dim=x_dim, y_dim=y_dim, branch=branch)
    group = committed_data_group(store_path, branch=branch)
    session = storage.open_repository(store_path).writable_session(branch)
    with xr.open_zarr(session.store, group=group, zarr_format=3) as stored:
        stored_times = stored[t_dim].values
        stored_timed = {str(name) for name, var in stored.data_vars.items() if t_dim in var.dims}
    timed = {str(name) for name, var in ds.data_vars.items() if t_dim in var.dims}
    if timed != stored_timed:
        raise ValueError(
            f"Cannot merge into {store_path.parent.name}: it holds {sorted(stored_timed)} along time, "
            f"the result {sorted(timed)}"
        )
    stored_periods = numpy_datetime_to_period_string(stored_times, period_type).tolist()
    positions = {period: index for index, period in enumerate(stored_periods)}
    periods = numpy_datetime_to_period_string(ds[t_dim].values, period_type).tolist()
    in_place = [(step, positions[period]) for step, period in enumerate(periods) if period in positions]
    appended = [step for step, period in enumerate(periods) if period not in positions]
    # The coarser levels of a pyramid hold the same dates, so a replaced period keeps its own.
    times = ds[t_dim].values.copy()
    for step, index in in_place:
        times[step] = stored_times[index]
    ds = ds.assign_coords({t_dim: ds[t_dim].copy(data=times)})
    for step, index in in_place:
        write_periods(session.store, ds.isel({t_dim: [step]}), group=group, time_dim=t_dim, at=index)
    if appended:
        write_periods(session.store, ds.isel({t_dim: appended}), group=group, time_dim=t_dim)
    written = [index for _, index in in_place] + list(range(len(stored_periods), len(stored_periods) + len(appended)))
    rows = summarise_stored(session.store, group=group, time_dim=t_dim, variable=variable, indices=written)
    record_summaries(session.store, group=group, time_dim=t_dim, variable=variable, rows=rows)

    if group is not None:
        pyramid = _open_pyramid_levels(
            store_path,
            pyramid_method=pyramid_method,
            t_dim=t_dim,
            x_dim=x_dim,
            y_dim=y_dim,
            branch=branch,
            session=session,
        )
        if (
            pyramid is None
            or _extend_pyramid(pyramid) is None
            or _rewrite_pyramid(pyramid, [index for _, index in in_place]) is None
        ):
            raise ValueError(
                f"Cannot merge into {store_path.parent.name}: its pyramid levels cannot be updated in place"
            )

    if before_commit is not None:
        before_commit()
    return str(_commit(session, commit_message, amend=False, metadata=metadata))


def _commit(session: Any, message: str, *, amend: bool, metadata: dict[str, Any] | None = None) -> str:
    """Commit *session*, or with *amend* fold it into the branch's last commit.

    A sync amends its normalization into the commit that wrote its periods, so every snapshot it
    leaves in the history is a complete version, which a rollback may publish.
    """
    writer_lease.ensure_held()
    return str(session.amend(message, metadata=metadata) if amend else session.commit(message, metadata=metadata))
