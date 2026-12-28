"""A table dataset's columns as a datacube: its key columns the dimensions, its other columns the variables.

The mapping is described in docs/reference/api.md (Table datasets).
"""

from __future__ import annotations

from datetime import UTC, date, datetime
from typing import Any

from open_geo_service.ingestions.schemas import ArtifactRecord
from open_geo_service.tables.schemas import TableSchema

_FIXED = ("dataset_id", "collection_version")
"""What key columns a write fills itself represent: each holds one value, so none is an axis."""


def table_cube(
    artifact: ArtifactRecord, declared: TableSchema, first: date | None, last: date | None
) -> tuple[dict[str, Any], dict[str, Any]]:
    """`cube:dimensions` and `cube:variables` for a table dataset whose periods run from *first* to *last*."""
    from open_geo_service.shared.time import period_type_to_iso_step
    from open_geo_service.tables.store import distinct_values, unit_of

    feature, period = declared.represented_by("feature_id"), declared.represented_by("period_start")
    fixed = {declared.represented_by(meaning) for meaning in _FIXED}
    others = [name for name in declared.key if name not in {feature, period, *fixed}]
    # A period type with no ISO duration (a dekad) or none at all: the periods are listed instead.
    step = period_type_to_iso_step(artifact.period_type) if period else None
    listed = distinct_values(artifact, [*others, *([period] if period and step is None else [])])

    dimensions: dict[str, Any] = {}
    if feature:
        box = artifact.coverage.spatial_wgs84 or artifact.coverage.spatial
        dimensions[feature] = _described(
            {"type": "geometry", "axes": ["x", "y"], "bbox": [box.xmin, box.ymin, box.xmax, box.ymax]},
            declared,
            feature,
        )
    if period:
        temporal: dict[str, Any] = {"type": "temporal", "extent": [_instant(first), _instant(last)], "step": step}
        if step is None and listed[period]:
            temporal["values"] = [_instant(day) for day in listed[period]]
        dimensions[period] = _described(temporal, declared, period)
    for name in others:
        # A key column no row fills, such as the class of a table without classes, is no axis.
        if listed[name]:
            dimensions[name] = _described(
                {"type": "other", "values": [_json_value(value) for value in listed[name]]}, declared, name
            )

    # A feature's name depends on the feature alone, which is how a client tells it from other columns.
    name_column = declared.represented_by("feature_name")
    variables: dict[str, Any] = {}
    for name in declared.names:
        if name in dimensions:
            continue
        variable: dict[str, Any] = {
            "type": "data" if name in declared.values else "auxiliary",
            "dimensions": [feature] if feature and name == name_column else list(dimensions),
        }
        if name in declared.values and (unit := unit_of(artifact, name)):
            variable["unit"] = unit
        variables[name] = _described(variable, declared, name)
    return dimensions, variables


def _described(entry: dict[str, Any], declared: TableSchema, name: str) -> dict[str, Any]:
    from open_geo_service.tables.schemas import STORE_COLUMNS

    described = declared.column(name)
    description = described.description if described is not None else STORE_COLUMNS.get(name)
    return {**entry, "description": description} if description else entry


def _instant(day: date | None) -> str | None:
    return f"{day.isoformat()}T00:00:00Z" if day is not None else None


def _json_value(value: object) -> str | int | float:
    """A dimension value as the datacube extension takes one: a number or a string."""
    if isinstance(value, datetime):
        return value.astimezone(UTC).isoformat().replace("+00:00", "Z")
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return value
    return str(value)
