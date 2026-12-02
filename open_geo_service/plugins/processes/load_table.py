"""load_table -- a table dataset's stored values as a vector cube over the features they report on (CLIM-1558)."""

from __future__ import annotations

import re
from datetime import date
from typing import Any

import numpy as np
import xarray as xr
import xvec  # type: ignore[import-untyped]  # noqa: F401  # pyright: ignore[reportUnusedImport]

from open_geo_service.process import process
from open_geo_service.tables.schemas import TableSchema


@process(
    summary="Load a table dataset's values per feature and period",
    parameters={
        "id": {"description": "Table dataset id, as listed under GET /datasets with itemType table."},
        "geometries": {
            "description": (
                "The features the table reports on, as GeoJSON: each feature's `id` is matched to the "
                "table's feature column, and becomes the result's `feature_id`."
            )
        },
        "temporal_extent": {
            "description": "Periods to load as [start, end], both inclusive, as period strings or dates; all when null."
        },
    },
)
def load_table(id: str, geometries: Any, temporal_extent: Any = None) -> xr.DataArray:
    """A published table dataset's values as the vector cube an aggregation returns: time by feature.

    The stored values are what an earlier aggregation computed, so a workflow that sends them on
    (to DHIS2, say) needs no raster and does not compute them again. The cube has the shape
    `aggregate_spatial_weighted` gives, with the table's cadence, unit and reducer, so the
    destinations that take an aggregation's result take this one too.

    The table must hold one value per feature and period: a table with a class, a second reducer
    or another key column that varies is refused. A feature the table reports on must be among
    *geometries*; a feature without values for a period is missing (NaN) there. Geometries
    `load_features` read must be from the collection the table reports on, and only values for
    that read's version are loaded; for inline GeoJSON, the collection's current version. After a
    boundary refresh, the values for the earlier boundaries are out of date until the table's
    pipeline has written new ones.
    """
    from open_geo_service.ingestions import access
    from open_geo_service.ingestions.services import published_table_artifacts_by_dataset
    from open_geo_service.shared.provenance import record_features, record_source, record_spatial_aggregation
    from open_geo_service.shared.time import stamp_cadence
    from open_geo_service.shared.vectors import SPATIAL_REDUCER_ATTR, attach_feature_ids, geometries_to_frame
    from open_geo_service.tables import store

    # Refused for a reader the table is restricted against, and noted as an input either way, so a
    # result is held to the table's policy, now and if it is restricted later (CLIM-1482).
    access.load(id)
    record = published_table_artifacts_by_dataset().get(id)
    if record is None:
        raise ValueError(f"load_table: '{id}' is not a published table dataset")
    declared = store.schema_of(record)
    feature_column, period_column = declared.represented_by("feature_id"), declared.represented_by("period_start")
    if feature_column is None or period_column is None or len(declared.values) != 1:
        raise ValueError(
            f"load_table: table dataset '{id}' needs a feature column, a period column and one value column"
        )
    value_column = declared.values[0]
    start, end = _bounds(temporal_extent, record.period_type)
    rows = store.read_rows(record, start=start, end=end).to_pylist()
    rows = _rows_for_geometries(id, rows, declared, _source_of(geometries))
    record_features(geometries)
    frame = geometries_to_frame(geometries)
    ids = [str(label) for label in frame.index]
    if unknown := sorted({str(row[feature_column]) for row in rows} - set(ids)):
        raise ValueError(
            f"load_table: table dataset '{id}' holds values for features the geometries lack: {unknown[:5]}; "
            "bind the feature collection the table was computed for"
        )
    periods = sorted({row[period_column] for row in rows})
    cells: dict[tuple[date, str], Any] = {}
    for row in rows:
        cell = (row[period_column], str(row[feature_column]))
        if cell in cells:
            varying = [
                name
                for name in declared.key
                if name not in (feature_column, period_column) and len({row[name] for row in rows}) > 1
            ]
            raise ValueError(
                f"load_table: table dataset '{id}' holds more than one value for feature '{cell[1]}' in "
                f"{cell[0]}; it varies by {varying}, and a cube holds one value per feature and period"
            )
        cells[cell] = row[value_column]
    values = np.full((len(periods), len(ids)), np.nan)
    position = {feature: index for index, feature in enumerate(ids)}
    for index, period in enumerate(periods):
        for feature in ids:
            value = cells.get((period, feature))
            if value is not None:
                values[index, position[feature]] = value

    cube: xr.DataArray = xr.DataArray(
        values,
        dims=("t", "geometry"),
        coords={"t": np.array(periods, dtype="datetime64[ns]"), "geometry": frame.geometry.to_numpy()},
        name=value_column,
    ).xvec.set_geom_indexes("geometry", crs=frame.crs)
    cube = attach_feature_ids(cube, ids, "geometry")
    if unit := store.unit_of(record, value_column):
        cube.attrs["units"] = unit
    # The aggregation schema's `reducer`: the statistic each value was aggregated with.
    reducers = {row["reducer"] for row in rows} if declared.column("reducer") is not None else set()
    if len(reducers) == 1 and (reducer := next(iter(reducers))) is not None:
        cube.attrs[SPATIAL_REDUCER_ATTR] = reducer
        # The aggregation that produced the values, so a DHIS2 export can check what it declares.
        record_spatial_aggregation(reducer)
    record_source(id, record)
    stamp_cadence(cube, record.period_type)
    return cube


def _source_of(geometries: Any) -> tuple[str, str] | None:
    """The collection id and version `load_features` stamped on *geometries*; None for others, as inline GeoJSON."""
    from open_geo_service.plugins.processes.load_features import SOURCE_MEMBER

    source = geometries.get(SOURCE_MEMBER) if isinstance(geometries, dict) else None
    if isinstance(source, dict) and isinstance(source.get("id"), str) and isinstance(source.get("version"), str):
        return source["id"], source["version"]
    return None


def _rows_for_geometries(
    table_id: str, rows: list[dict[str, Any]], declared: TableSchema, source: tuple[str, str] | None
) -> list[dict[str, Any]]:
    """The *rows* computed for the geometries: their collection's version, the current one when unknown.

    Geometries a registered collection's read gave (*source*) must be the collection the rows
    report on: another with the same feature ids but other shapes would pass the id check and give
    the rows shapes they were not computed for. Geometries that name no collection, as inline
    GeoJSON, are checked by feature id alone. Without a collection or version column, all rows.
    """
    from open_geo_service.features.bindings import version_instant
    from open_geo_service.features.services import registered_collections

    collection_column = declared.represented_by("collection_id")
    version_column = declared.represented_by("collection_version")
    if collection_column is None:
        return rows
    if source is not None and (reported := sorted({str(row[collection_column]) for row in rows} - {source[0]})):
        raise ValueError(
            f"load_table: table dataset '{table_id}' reports on {reported}, but the geometries are from "
            f"'{source[0]}'; bind the feature collection the table was computed for"
        )
    if version_column is None:
        return rows
    if source is not None:
        versions = {source[0]: version_instant(source[1])}
    else:
        versions = {key: version_instant(record.created_at) for key, record in registered_collections().items()}

    def current(row: dict[str, Any]) -> bool:
        version = versions.get(str(row[collection_column]))
        return version is None or row[version_column] is None or version_instant(row[version_column]) == version

    return [row for row in rows if current(row)]


_QUARTER = re.compile(r"(?P<year>\d{4})-Q(?P<quarter>[1-4])")


def _bounds(temporal_extent: Any, period_type: str | None) -> tuple[date | None, date | None]:
    """The first and last period starts to load, from an openEO temporal extent; None for an open end.

    Each bound is a date or a period as the table names it (`2026-01`, `2026-W02`, `2026-Q2`).
    """
    from open_geo_service.openeo.execution import _temporal_to_list
    from open_geo_service.shared.time import parse_period_string_to_datetime
    from open_geo_service.tables.store import start_of_period

    # The openEO parser hands a temporal interval over as an object, not a list.
    extent = _temporal_to_list(list(temporal_extent) if isinstance(temporal_extent, tuple) else temporal_extent)
    if extent is None:
        return None, None
    if len(extent) != 2:
        raise ValueError("load_table: temporal_extent must be [start, end]")
    bounds: list[date | None] = []
    for value in extent:
        if value is None:
            bounds.append(None)
        elif quarter := _QUARTER.fullmatch(value):
            bounds.append(date(int(quarter["year"]), 3 * int(quarter["quarter"]) - 2, 1))
        else:
            day = parse_period_string_to_datetime(value).date()
            bounds.append(start_of_period(day, period_type))
    return bounds[0], bounds[1]
