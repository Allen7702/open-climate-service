"""Internal per-period streaming ingest orchestrator.

This module implements the Ticket 1 execution loop:
1. enumerate source-valid periods,
2. reconcile those periods with committed store state,
3. fetch missing periods with bounded concurrency,
4. infer the store grid from the first fetched period, and
5. append each fetched period into a flat Icechunk-backed Zarr v3 store.

It is intentionally lower-level than `open_geo_service.ingestions.services`.
The ingestion service decides *when* to use streaming and how to persist
artifact metadata. This module decides *how* one plugin-backed stream is
fetched and committed safely.
"""

from __future__ import annotations

import asyncio
import inspect
import logging
from collections import deque
from collections.abc import Awaitable, Callable, Coroutine
from dataclasses import dataclass, field
from datetime import UTC
from itertools import islice
from pathlib import Path
from typing import Any, cast

import numpy as np
import xarray as xr

from open_geo_service import storage
from open_geo_service.shared.branches import WRITE_BRANCH
from open_geo_service.shared.cf import (
    apply_cf_metadata,
    cf_attrs_from_template,
    convert_to_template_units,
    store_attrs_from_template,
)
from open_geo_service.shared.crs import write_spatial_ref
from open_geo_service.shared.missing import all_values_missing, nodata_of
from open_geo_service.shared.provisional import FETCHED_AT, FETCHED_AT_ENCODING
from open_geo_service.shared.raster_contract import TIME_ALIASES, prepare_for_publication, spatial_coords_match
from open_geo_service.shared.statistics import (
    fill_missing_summaries,
    record_summaries,
    refuse_reserved_names,
    summarise_periods,
    summarise_stored,
)
from open_geo_service.shared.time import utc_now
from open_geo_service.storage import writer_lease
from open_geo_service.streaming.protocol import (
    GridSpec,
    IngestionPlugin,
    StaticIngestionPlugin,
    close_ingestion_plugin,
)
from open_geo_service.streaming.store import (
    assert_appendable_axes,
    committed_data_group,
    coordinate_period_ids,
    ensure_fetched_at,
    is_store_empty,
    read_committed_period_ids,
    read_committed_period_ids_ordered,
    write_geozarr_attrs,
    write_periods,
)

logger = logging.getLogger(__name__)


@dataclass
class StreamingIngestResult:
    """Structured result returned to the ingestion service layer.

    The result is intentionally small. Artifact persistence, publication, and
    public API response construction remain the responsibility of
    `open_geo_service.ingestions`.
    """

    store_path: Path
    period_type: str | None
    periods_written: int
    # Periods at the end of the run whose values were all missing, and so were not kept. A later
    # sync fetches them again.
    held_back: list[str] = field(default_factory=list)
    # Positions on the time axis of the committed periods this run replaced, for the
    # pyramid's coarser levels to follow.
    refreshed_indices: list[int] = field(default_factory=lambda: list[int]())


def _stamp_fetched_at(ds: xr.Dataset, *, time_dim: str) -> xr.Dataset:
    """Record on ``ds`` the instant it is written, as the ``fetched_at`` coordinate along time.

    An instant in UTC, not the server's timezone or ``utc_offset_hours``, which only define
    period boundaries. Read back by the sync planner to decide whether a period fetched while
    preliminary is due again (see ``shared.provisional``).
    """
    if time_dim not in ds.dims:
        return ds
    now = np.datetime64(utc_now().astimezone(UTC).replace(tzinfo=None), "ns")
    ds = ds.assign_coords({FETCHED_AT: (time_dim, np.full(ds.sizes[time_dim], now))})
    ds[FETCHED_AT].encoding.update(FETCHED_AT_ENCODING)
    return ds


_SUMMARY_WRITE_PERIODS = 365
"""Periods a run summarises before it writes their statistics, and with its last period.

Each write rewrites the store's whole `STATISTICS` group, which Icechunk keeps until garbage
collection even when a later period amends the commit: written for every period, thirty years of
daily periods wrote about 6 GB for a group of 1 MB, in batches about 17 MB."""


def _period_summaries(
    store: Any, ds: xr.Dataset, *, group: str | None, time_dim: str, variable: str, at: int | None, in_memory: bool
) -> dict[int, np.ndarray]:
    """The summary rows of *ds*'s periods, just written at index *at* or after the others, by index.

    A period fetched lazily is summarised from what was written, not fetched from its source again;
    one in memory as stored, so at the stored precision where an append casts it to that. A store
    written before periods were summarised gets rows for its earlier periods at startup instead
    (`ingestions.services.summarise_unsummarised_stores`), so a sync reads none of them.
    """
    import zarr

    target = zarr.open_group(store, path=group or "", mode="r", use_consolidated=False)
    count = ds.sizes[time_dim]
    if at is None:
        at = int(cast(zarr.Array, target[time_dim]).shape[0]) - count
    indices = range(at, at + count)
    values = ds[variable]
    stored = np.dtype(cast(zarr.Array, target[variable]).dtype)
    if values.dtype.kind == "f" and stored.kind == "f":
        values = values.astype(stored)
    if in_memory:
        return dict(zip(indices, summarise_periods(values, time_dim), strict=True))
    return summarise_stored(store, group=group, time_dim=time_dim, variable=variable, indices=indices)


def _write_summaries(
    store: Any, *, group: str | None, time_dim: str, variable: str, rows: dict[int, np.ndarray]
) -> None:
    """Write the run's *rows* not yet written, and empty them, uncommitted.

    The periods of a run that stopped before it wrote their rows have none until the startup pass
    summarises them, as it does those of a store written before periods were summarised.
    """
    record_summaries(store, group=group, time_dim=time_dim, variable=variable, rows=rows)
    rows.clear()


def _strip_cf_encoding(ds: xr.Dataset, period_type: str, *, time_dim: str) -> None:
    """Normalize xarray encodings so repeated zarr appends remain stable.

    Source datasets frequently carry CF encoding hints that are useful for
    one-off writes but unstable across repeated append sessions. The streaming
    path strips them to keep later commits shape-compatible, and with them the
    chunk sizes a netCDF file read over OPeNDAP leaves on each variable.

    The source's dataset attributes are dropped too: they describe the source's product, such
    as dynamical.org's daily, global CHIRPS3 on a monthly sum over one country. The store's own
    are written from the grid spec, with the template's licence and attribution.
    """
    cf_keys = frozenset({"scale_factor", "add_offset", "missing_value", "_FillValue", "coordinates", "_ChunkSizes"})
    for name in list(ds.data_vars) + list(ds.coords):
        ds[name].encoding.clear()
        ds[name].attrs = {key: value for key, value in ds[name].attrs.items() if key not in cf_keys}
    ds.attrs = {}
    # Only force datetime CF encoding for an actual datetime axis. An ordinal step
    # dimension (e.g. an integer day-of-year climatology) is left as-is.
    if time_dim in ds.coords and ds[time_dim].dtype.kind == "M":
        units = "hours since 1970-01-01" if period_type == "hourly" else "days since 1970-01-01"
        ds[time_dim].encoding.update({"units": units, "dtype": "int32"})


def _grid_spec_from_dataset(
    ds: xr.Dataset, *, time_dim: str, x_dim: str, y_dim: str, crs: str, dataset: dict[str, Any] | None = None
) -> GridSpec:
    """Infer the store `GridSpec` from the first fetched period.

    Reads dtype/nodata before CF encoding is stripped, so the no-data sentinel survives into the
    store's fill value. ``crs`` comes from :func:`prepare_for_publication`, which is the single
    place a dataset's CRS is decided — a second inference here would be a second answer. The
    root attributes are the template's ``license`` and ``attribution``.
    """
    try:
        primary = next(iter(ds.data_vars))
    except StopIteration as exc:
        raise RuntimeError("Fetched dataset has no data variables to infer a GridSpec from") from exc
    da = ds[primary]
    nodata = nodata_of(da)
    try:
        shape = (int(ds.sizes[y_dim]), int(ds.sizes[x_dim]))
    except KeyError as exc:
        raise RuntimeError(
            f"Fetched dataset is missing the expected spatial dimensions '{y_dim}' and '{x_dim}'; "
            f"got dims {tuple(ds.sizes)}. The plugin must return data on those dims (or set x_dim/y_dim)."
        ) from exc
    return GridSpec(
        shape=shape,
        crs=crs,
        dtype=da.dtype,
        nodata=float(nodata) if nodata is not None else None,
        time_dim=time_dim,
        x_dim=x_dim,
        y_dim=y_dim,
        attrs=store_attrs_from_template(dataset),
    )


async def run_streaming_ingest(
    *,
    plugin: IngestionPlugin,
    params: dict[str, Any],
    dataset: dict[str, Any] | None = None,
    bbox: list[float],
    start: str,
    end: str,
    store_path: Path,
    period_type: str,
    on_progress: Callable[[int | None, int | None, str | None], None] | None = None,
    is_cancel_requested: Callable[[], bool] | None = None,
    save_cursor: Callable[[dict[str, Any]], None] | None = None,
    periods: list[str] | None = None,
    committed_periods: list[str] | None = None,
    branch: str = WRITE_BRANCH,
    replace: bool = False,
    refresh_periods: list[str] | None = None,
) -> StreamingIngestResult:
    """Stream one dataset into a flat Zarr v3 store one period at a time, committing to *branch*.

    The periods are written in batches of the plugin's ``commit_batch_size``, one session each. A
    run is one snapshot: its first batch is committed and each later one amends that commit, so the
    history keeps one version per sync rather than one per period or batch. Each amend writes a
    manifest listing every chunk so far, so committing every period would make the metadata grow
    with the square of the number of periods. A run that stops loses at most the batch it was
    writing. With *replace*, the first period replaces what *branch* holds instead of appending to it.

    Resume policy:
    - committed store state is authoritative

    This avoids replaying already-committed periods after crashes that happen
    between a store commit and a later cursor write.

    ``periods`` may be supplied by the sync planner to avoid a second
    ``plugin.periods()`` call when the list was already fetched during planning.

    ``refresh_periods`` are committed periods to fetch again and write in place, before any
    new period is appended: those fetched while preliminary whose final version is now
    expected. Each is written with a new ``fetched_at`` and committed with its batch, so an
    interrupted refresh resumes at the periods it did not reach. A *replace* run refreshes nothing; it
    rewrites every period.
    """
    from open_geo_service.jobs.models import JobCancelledError

    # The grid is inferred from the first fetched period (below). Dimension names and
    # the CRS fallback come from the plugin's class attributes (defaults t/x/y, 4326).
    time_dim: str = getattr(plugin, "time_dim", "t")
    x_dim: str = getattr(plugin, "x_dim", "x")
    y_dim: str = getattr(plugin, "y_dim", "y")
    fallback_crs: int | str = getattr(plugin, "crs", 4326)
    spec: GridSpec | None = None

    # Where each committed period sits on the stored time axis, for writing it in place.
    refresh_index: dict[str, int] = {}
    if refresh_periods and not replace:
        stored = read_committed_period_ids_ordered(store_path, period_type, time_dim=time_dim, branch=branch)
        positions = {period: index for index, period in enumerate(stored)}
        refresh_index = {period: positions[period] for period in refresh_periods if period in positions}

    all_periods = periods if periods is not None else await plugin.periods(start, end)
    if not all_periods and not refresh_index:
        close_ingestion_plugin(plugin)
        return StreamingIngestResult(store_path=store_path, period_type=period_type, periods_written=0)

    committed = (
        set(committed_periods)
        if committed_periods is not None
        else read_committed_period_ids(store_path, period_type, time_dim=time_dim, branch=branch)
    )
    pending = [*refresh_index, *(period for period in all_periods if period not in committed)]
    if not pending:
        close_ingestion_plugin(plugin)
        return StreamingIngestResult(store_path=store_path, period_type=period_type, periods_written=0)
    total = len(all_periods) + len(refresh_index)

    if on_progress:
        on_progress(total - len(pending), total, f"{len(pending)} periods pending")

    if replace:
        is_first_write = True
    elif committed or refresh_index:
        is_first_write = False
    elif is_store_empty(store_path, branch=branch):
        is_first_write = True
    else:
        close_ingestion_plugin(plugin)
        raise RuntimeError(
            f"Existing store at {store_path} holds data whose committed periods could not be read, so it is "
            "neither safe to append to nor safe to overwrite. Inspect the store, or remove it to re-ingest "
            "from scratch. A store that was created but never written to is not this case and is handled as "
            "a first write."
        )

    repo = storage.open_or_create_repository(store_path)
    period_queue = iter(pending)
    in_flight: deque[tuple[str, asyncio.Task[xr.Dataset]]] = deque()
    max_parallel = max(1, int(getattr(plugin, "max_concurrency", 1)))
    commit_batch_size = max(1, int(getattr(plugin, "commit_batch_size", 1)))
    # The open batch: written, not yet committed.
    session: Any = None
    batch_size = 0
    # The last new (not refreshed) period of the open batch, for the cursor once it is committed.
    batch_last_new: str | None = None
    expected_spatial_shape: tuple[int, int] | None = None
    # The first period's x and y, which every later period of the run must match: a write of
    # periods touches the time axis only, so a shifted grid would be stored under the first's.
    expected_axes: dict[str, Any] | None = None
    # The append-axes check runs once per run, on the first period appended to an existing store.
    axes_checked = False
    # Group to append into: None for a flat store, "0" for a pyramided one.
    append_group: str | None = None
    # The period this run wrote first, and whether its first commit is made; every later one amends it.
    run_start: str | None = None
    run_committed = False
    last_written = ""
    last_kind = ""
    # CF attributes (units / standard_name / cell_methods) declared on the template,
    # stamped onto each written period so the store is CF-compliant on disk (#280).
    # Each period is first converted to the template's units where its own measure the same
    # quantity; the stamping then overwrites any generic or placeholder value the source left
    # behind (e.g. GRIB's standard_name="unknown", or an amount per step "mm" for what the
    # template declares as a rate "mm/d"). Fields the template omits are kept.
    cf_attrs = cf_attrs_from_template(dataset)
    template_variable = (dataset or {}).get("variable")

    # fetch_period may be a plain (blocking) method or an async one. Run blocking
    # implementations in a worker thread; await native coroutines directly.
    fetch_is_async = inspect.iscoroutinefunction(plugin.fetch_period)

    async def _fetch(period_id: str) -> xr.Dataset:
        if fetch_is_async:
            return await cast("Awaitable[xr.Dataset]", plugin.fetch_period(period_id, bbox, **params))
        sync_fetch = cast("Callable[..., xr.Dataset]", plugin.fetch_period)
        return await asyncio.to_thread(sync_fetch, period_id, bbox, **params)

    # Keep only a rolling fetch window in memory rather than creating one task
    # for every pending period up front. This keeps long backfills bounded.
    for _ in range(min(max_parallel, len(pending))):
        period_id = next(period_queue, None)
        if period_id is None:
            break
        in_flight.append((period_id, asyncio.create_task(_fetch(period_id))))
    written = 0
    # The periods at the end of the run whose values are all missing, and the snapshot before
    # the first of them, to reset to. See "Empty periods at the end of a run are not stored" in
    # docs/reference/architecture.md.
    empty_tail: list[str] = []
    before_empty_tail: str | None = None
    # A period with data followed the empty ones, but its batch is not committed yet: until it is,
    # a failure still resets to before_empty_tail.
    tail_ended = False
    refreshed_indices: list[int] = []
    # The rows of periods written but whose statistics are not yet (`_SUMMARY_WRITE_PERIODS`).
    unwritten_rows: dict[int, np.ndarray] = {}

    def commit_batch() -> None:
        """Commit the open batch as the run's first commit, or amend that commit with it."""
        nonlocal session, batch_size, run_committed, tail_ended
        assert session is not None and spec is not None
        # Root attrs are rewritten on every commit so later append sessions preserve GeoZarr
        # metadata even if the underlying store layer only touches array content.
        write_geozarr_attrs(session.store, spec=spec, bbox=bbox)
        span = run_start if last_written == run_start else f"{run_start} to {last_written}"
        commit_message = f"{last_kind}: {span}"
        writer_lease.ensure_held()  # a long ingest checks before each commit, not only at its start
        if run_committed:
            session.amend(commit_message)
        else:
            session.commit(commit_message)
            run_committed = True
        session = None
        batch_size = 0
        if tail_ended:
            empty_tail.clear()
            tail_ended = False

    try:
        while in_flight:
            if is_cancel_requested and is_cancel_requested():
                raise JobCancelledError("Streaming ingest cancelled")

            period_id, task = in_flight.popleft()
            refresh_at = refresh_index.get(period_id)
            ds = await task
            # Always release the fetched dataset's backing handles (open_rasterio /
            # open_dataset / remote HTTP) once it is written, so long backfills don't
            # leak file descriptors one period at a time.
            try:
                # Enforce the published-store contract on every period, so a plugin can return
                # data in whatever orientation its source delivers (CLIM-821). Deterministic, so
                # every period of a run agrees; a store written before the contract can disagree,
                # which assert_appendable_axes catches below.
                prepared = prepare_for_publication(
                    ds, fallback_crs=fallback_crs, time_dim=time_dim, x_dim=x_dim, y_dim=y_dim
                )
                ds = prepared.dataset
                refuse_reserved_names(ds)
                if time_dim not in ds.coords:
                    names = [str(name)[:80] for name in islice(ds.coords, 8)]
                    suffix = f" (showing 8 of {len(ds.coords)})" if len(ds.coords) > 8 else ""
                    raise RuntimeError(
                        f"Fetched dataset for {period_id} has no {time_dim!r} coordinate; "
                        f"got coordinates {names!r}{suffix}"
                    )
                coord = ds.coords[time_dim]
                if coord.dims != (time_dim,):
                    raise RuntimeError(
                        f"Fetched dataset for {period_id} has {time_dim!r} along dimensions "
                        f"{coord.dims!r}, expected {(time_dim,)!r}"
                    )
                if coord.size == 0:
                    raise RuntimeError(
                        f"Fetched dataset for {period_id} has no values in its {time_dim!r} coordinate, expected one"
                    )
                if coord.size > 1:
                    count = min(4, coord.size)
                    try:
                        sample = coord.isel({time_dim: slice(0, count)})
                        values = repr([value[:80] for value in coordinate_period_ids(sample, period_type)])
                    except Exception:
                        # Formatting an optional sample must not change the rejection.
                        values = "(could not format sample values)"
                    suffix = f" (showing first {count} of {coord.size})" if count < coord.size else ""
                    raise RuntimeError(
                        f"Fetched dataset for {period_id} has more than one {time_dim!r} value: {values}{suffix}"
                    )
                actual = coordinate_period_ids(coord, period_type)
                if actual != [period_id]:
                    raise RuntimeError(
                        f"Fetched dataset for {period_id} has {time_dim!r} period {actual[0][:80]!r}, "
                        f"expected {period_id}"
                    )
                # Infer the grid from the first fetched period, before _strip_cf_encoding
                # so the nodata sentinel survives into the spec.
                if spec is None:
                    spec = _grid_spec_from_dataset(
                        ds, time_dim=time_dim, x_dim=x_dim, y_dim=y_dim, crs=prepared.crs, dataset=dataset
                    )

                # Before _strip_cf_encoding, which removes the _FillValue the check needs.
                # to_zarr reads a variable without dask chunks whole anyway, so loading it first
                # costs no extra memory and spares a second read of the source. A dask-backed
                # period stays lazy, so to_zarr can still write it chunk by chunk.
                in_memory = all(var.chunks is None for var in ds.data_vars.values())
                if in_memory:
                    ds.load()
                checked = str(template_variable if template_variable in ds.data_vars else next(iter(ds.data_vars)))
                # New periods only: the end of the series is where a source lists periods before
                # their data. A refreshed period is written as it comes back.
                if refresh_at is None:
                    if all_values_missing(ds[checked]):
                        if not empty_tail or tail_ended:
                            # What the run resets to keeps every period before this one, and their
                            # statistics.
                            if unwritten_rows:
                                if session is None:
                                    session = repo.writable_session(branch)
                                _write_summaries(
                                    session.store,
                                    group=append_group,
                                    time_dim=spec.time_dim,
                                    variable=checked,
                                    rows=unwritten_rows,
                                )
                            if session is not None:
                                commit_batch()
                            before_empty_tail = repo.lookup_branch(branch)
                        empty_tail.append(period_id)
                    elif empty_tail:
                        tail_ended = True

                # Before _strip_cf_encoding, so a converted no-data sentinel becomes NaN, not a value.
                ds = convert_to_template_units(ds, dataset)
                _strip_cf_encoding(ds, period_type, time_dim=spec.time_dim)
                apply_cf_metadata(ds, cf_attrs, variable=template_variable, overwrite=True)
                # Under one name in every store, so a finished ingest need not rewrite it to add it.
                ds = write_spatial_ref(ds, spec.crs)
                try:
                    spatial_shape = (int(ds.sizes[spec.y_dim]), int(ds.sizes[spec.x_dim]))
                except KeyError as exc:
                    raise RuntimeError(
                        f"Fetched dataset for {period_id} is missing expected spatial dimensions "
                        f"'{spec.y_dim}' and '{spec.x_dim}'"
                    ) from exc
                if expected_spatial_shape is None:
                    expected_spatial_shape = spatial_shape
                elif spatial_shape != expected_spatial_shape:
                    raise RuntimeError(
                        f"Fetched dataset for {period_id} has spatial shape {spatial_shape}, "
                        f"expected {expected_spatial_shape}"
                    )
                axes = {axis: ds[axis].values for axis in (spec.y_dim, spec.x_dim) if axis in ds.coords}
                if expected_axes is None:
                    expected_axes = axes
                for axis, coords in axes.items():
                    if axis in expected_axes and not spatial_coords_match(expected_axes[axis], coords, axis=axis):
                        raise RuntimeError(
                            f"Fetched dataset for {period_id} has {axis!r} coordinates "
                            f"{float(coords[0])!r}…{float(coords[-1])!r}, expected "
                            f"{float(expected_axes[axis][0])!r}…{float(expected_axes[axis][-1])!r}"
                        )

                # Every path below writes it: first write, append and refresh alike.
                ds = _stamp_fetched_at(ds, time_dim=spec.time_dim)
                if session is None:
                    session = repo.writable_session(branch)
                written_at: int | None = refresh_at
                if is_first_write:
                    ds.to_zarr(session.store, mode="w", zarr_format=3)
                    is_first_write = False
                    written_at = 0
                    # The periods after it are appended to what this run wrote, uncommitted, in the
                    # root group: there is no committed store to check them against.
                    axes_checked = True
                else:
                    if not axes_checked:
                        assert_appendable_axes(store_path, ds, x_dim=x_dim, y_dim=y_dim, branch=branch)
                        # Where the data actually lives. A store promoted to a pyramid by an
                        # earlier sync keeps its variables in level groups, and appending at the
                        # root would create a second one-timestep array beside the pyramid,
                        # leaving the store unopenable. Resolved once per sync, since promotion
                        # only happens between syncs.
                        append_group = committed_data_group(store_path, branch=branch)
                        axes_checked = True
                        ensure_fetched_at(session.store, group=append_group, time_dim=spec.time_dim)
                    write_periods(session.store, ds, group=append_group, time_dim=spec.time_dim, at=refresh_at)
                unwritten_rows.update(
                    _period_summaries(
                        session.store,
                        ds,
                        group=append_group,
                        time_dim=spec.time_dim,
                        variable=checked,
                        at=written_at,
                        in_memory=in_memory,
                    )
                )
                if len(unwritten_rows) >= _SUMMARY_WRITE_PERIODS or written + 1 == len(pending):
                    _write_summaries(
                        session.store, group=append_group, time_dim=spec.time_dim, variable=checked, rows=unwritten_rows
                    )
                if run_start is None:
                    run_start = period_id
                last_written = period_id
                last_kind = "refresh" if refresh_at is not None else "ingest"
                batch_size += 1
                if refresh_at is not None:
                    refreshed_indices.append(refresh_at)
                else:
                    batch_last_new = period_id
                if batch_size >= commit_batch_size or written + 1 == len(pending):
                    commit_batch()
                    if save_cursor and batch_last_new is not None:
                        save_cursor({"last_committed": batch_last_new})
                    batch_last_new = None
            finally:
                ds.close()

            written += 1
            if on_progress:
                on_progress(total - len(pending) + written, total, f"Wrote {period_id}")

            next_period = next(period_queue, None)
            if next_period is not None:
                in_flight.append((next_period, asyncio.create_task(_fetch(next_period))))

        if empty_tail:
            span = empty_tail[0] if len(empty_tail) == 1 else f"{empty_tail[0]} to {empty_tail[-1]}"
            logger.warning(
                "Every value is missing for %s at the end of this run, in %s: the source lists these periods "
                "but may not have published their data yet. They were not kept; a later sync fetches them again.",
                span,
                store_path,
            )
    finally:
        try:
            if empty_tail:
                # However the run ends, undo the empty periods at its end, the way ingestions/services.py
                # rolls back a failed sync, so a later sync fetches them again. A writer that lost its
                # lease refuses it, and still releases what it holds below.
                assert before_empty_tail is not None
                writer_lease.ensure_held()
                repo.reset_branch(branch, before_empty_tail)
        finally:
            tasks_to_cancel = [task for _, task in in_flight if not task.done()]
            for task in tasks_to_cancel:
                task.cancel()
            if tasks_to_cancel:
                await asyncio.gather(*tasks_to_cancel, return_exceptions=True)
            close_ingestion_plugin(plugin)

    return StreamingIngestResult(
        store_path=store_path,
        period_type=period_type,
        periods_written=written - len(empty_tail),
        held_back=list(empty_tail),
        refreshed_indices=refreshed_indices,
    )


def run_streaming_ingest_sync(
    *,
    plugin: IngestionPlugin,
    params: dict[str, Any],
    dataset: dict[str, Any] | None = None,
    bbox: list[float],
    start: str,
    end: str,
    store_path: Path,
    period_type: str,
    on_progress: Callable[[int | None, int | None, str | None], None] | None = None,
    is_cancel_requested: Callable[[], bool] | None = None,
    save_cursor: Callable[[dict[str, Any]], None] | None = None,
    periods: list[str] | None = None,
    committed_periods: list[str] | None = None,
    branch: str = WRITE_BRANCH,
    replace: bool = False,
    refresh_periods: list[str] | None = None,
) -> StreamingIngestResult:
    """Synchronous wrapper for threaded job execution.

    The jobs framework invokes callables in worker threads today, so the
    ingestion service exposes this sync wrapper and lets the orchestrator keep
    its async internal structure.
    """
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        pass
    else:
        raise RuntimeError("run_streaming_ingest_sync cannot be called from a running event loop")

    return asyncio.run(
        run_streaming_ingest(
            plugin=plugin,
            params=params,
            dataset=dataset,
            bbox=bbox,
            start=start,
            end=end,
            store_path=store_path,
            period_type=period_type,
            on_progress=on_progress,
            is_cancel_requested=is_cancel_requested,
            save_cursor=save_cursor,
            periods=periods,
            committed_periods=committed_periods,
            branch=branch,
            replace=replace,
            refresh_periods=refresh_periods,
        )
    )


def run_static_ingest_sync(
    *,
    plugin: StaticIngestionPlugin,
    params: dict[str, Any],
    dataset: dict[str, Any] | None = None,
    bbox: list[float],
    store_path: Path,
    is_cancel_requested: Callable[[], bool] | None = None,
    branch: str = WRITE_BRANCH,
) -> StreamingIngestResult:
    """Fetch a static dataset without a time axis once and write it as a ``(y, x)`` store (CLIM-1448).

    The counterpart of a streaming ingest's first write, for a plugin implementing ``fetch``:
    there are no periods to plan, append or resume, so the whole dataset is one commit, to
    *branch*: ``main`` of a new store, or the branch a replacement is built on.
    """
    from open_geo_service.jobs.models import JobCancelledError

    x_dim: str = getattr(plugin, "x_dim", "x")
    y_dim: str = getattr(plugin, "y_dim", "y")
    fallback_crs: int | str = getattr(plugin, "crs", 4326)

    def _check_cancelled() -> None:
        if is_cancel_requested and is_cancel_requested():
            raise JobCancelledError("Static ingest cancelled")

    try:
        _check_cancelled()
        fetch = plugin.fetch
        ds: xr.Dataset
        if inspect.iscoroutinefunction(fetch):
            ds = asyncio.run(cast("Coroutine[Any, Any, xr.Dataset]", fetch(bbox, **params)))
        else:
            ds = cast("xr.Dataset", fetch(bbox, **params))
        try:
            # A leftover length-one time axis, or the scalar time coordinate `isel` leaves behind,
            # would make readers treat the store as a series.
            extra = [str(d) for d in ds.dims if d not in (x_dim, y_dim)]
            if extra:
                raise RuntimeError(
                    f"A static dataset without a time axis must be fetched as ({y_dim}, {x_dim}); got dims "
                    f"{tuple(str(d) for d in ds.dims)}. Drop the extra dimensions {extra} in the plugin."
                )
            time_coords = [
                str(name)
                for name, coord in ds.coords.items()
                if name not in (x_dim, y_dim) and (name in ("t", *TIME_ALIASES) or coord.dtype.kind == "M")
            ]
            if time_coords:
                raise RuntimeError(
                    f"A static dataset without a time axis must not carry a time coordinate; got {time_coords}. "
                    "Drop it in the plugin, for example with ds.drop_vars(...) after isel."
                )
            prepared = prepare_for_publication(ds, fallback_crs=fallback_crs, time_dim=None, x_dim=x_dim, y_dim=y_dim)
            ds = prepared.dataset
            spec = _grid_spec_from_dataset(
                ds, time_dim="t", x_dim=x_dim, y_dim=y_dim, crs=prepared.crs, dataset=dataset
            )
            cf_attrs = cf_attrs_from_template(dataset)
            # Before the fill values are read: a converted variable's sentinel becomes NaN.
            ds = convert_to_template_units(ds, dataset)
            # Written once and never appended to, so each variable keeps its fill value: an integer
            # raster's no-data sentinel (255, say) would otherwise be stored as an ordinary value.
            fills = {
                name: ds[name].encoding.get("_FillValue", ds[name].attrs.get("_FillValue")) for name in ds.data_vars
            }
            _strip_cf_encoding(ds, "", time_dim="t")
            for name, fill in fills.items():
                if fill is not None:
                    ds[name].encoding["_FillValue"] = fill
            apply_cf_metadata(ds, cf_attrs, variable=(dataset or {}).get("variable"), overwrite=True)
            _check_cancelled()
            session = storage.open_or_create_repository(store_path).writable_session(branch)
            ds.to_zarr(session.store, mode="w", zarr_format=3)
            variable = (dataset or {}).get("variable")
            fill_missing_summaries(
                session.store,
                group=None,
                time_dim=None,
                variable=str(variable) if variable in ds.data_vars else str(next(iter(ds.data_vars))),
            )
            write_geozarr_attrs(session.store, spec=spec, bbox=bbox)
            writer_lease.ensure_held()
            session.commit("ingest: static")
        finally:
            ds.close()
    finally:
        close_ingestion_plugin(plugin)
    return StreamingIngestResult(store_path=store_path, period_type=None, periods_written=1)
