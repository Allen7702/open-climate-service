"""Unit conversion through xclim's pint registry, for every process that converts a cube's units."""

from __future__ import annotations

from typing import TYPE_CHECKING, Literal

import numpy as np

from open_geo_service.shared.import_lock import IMPORT_LOCK

if TYPE_CHECKING:
    import xarray as xr


def convert_to(data: xr.DataArray, units: str) -> xr.DataArray:
    """Return *data* converted from its `units` attribute to *units*, labelled *units* as given.

    Uses xclim's `convert_units_to`, so any spelling its registry parses works, a temperature
    converts with its offset, and precipitation with a CF `standard_name` converts between a flux
    and a depth per time. A temperature difference (`units_metadata: "temperature: difference"`)
    converts without the offset, so 5 K becomes 5 degC. Other attributes are kept.

    Raises ValueError naming both units when either is unknown or they measure different
    quantities; callers prefix it with what was being converted.
    """
    # Not alongside the process warm-up's own first import of xclim (CLIM-1549).
    with IMPORT_LOCK:
        from pint.errors import DimensionalityError, UndefinedUnitError
        from xclim.core.units import convert_units_to, ensure_delta

    current = data.attrs.get("units")
    difference = data.attrs.get("units_metadata") == "temperature: difference"
    try:
        converted: xr.DataArray = convert_units_to(data, ensure_delta(units) if difference else units)
    except UndefinedUnitError as exc:
        raise ValueError(f"unknown units in '{current}' to '{units}': {exc}") from None
    except DimensionalityError:
        raise ValueError(f"cannot convert '{current}' to '{units}', which measures a different quantity") from None
    converted.attrs["units"] = units
    return converted


def compare_units(current: str, declared: str) -> Literal["same", "rescaled", "different"] | None:
    """Return how *current* units relate to *declared* ones, or None when either does not parse.

    "same" is one unit however it is spelled (`mm/d` and `mm/day`), "rescaled" the same quantity on
    another scale (`K` and `degC`, `m` and `mm`), and "different" another quantity (`mm` and `mm/d`).
    """
    with IMPORT_LOCK:
        from xclim.core.units import units2pint
    try:
        source, target = units2pint(current), units2pint(declared)
    except Exception:  # noqa: BLE001 — any unit the registry cannot parse, whatever pint raises for it
        return None
    if source == target:
        return "same"
    return "rescaled" if source.dimensionality == target.dimensionality else "different"


def convert_to_declared(data: xr.DataArray, units: str, *, template: str) -> xr.DataArray:
    """Return *data* converted to the *units* its dataset template declares.

    Converts with `convert_to` when the `units` attribute measures the same quantity on another
    scale (`K` to `degC`, `m` to `mm`, dimensionless `""` to `%`). Units the registry does not
    know (`people`) are returned unchanged when they match *units* exactly. A converted variable's
    no-data sentinel becomes NaN, so call this before its `_FillValue` is read or stripped.

    Raises ValueError naming the variable, its units and *template* when it has no `units`
    attribute, when unknown units do not match exactly, or when the units measure different
    quantities (`mm` declared as `mm/d`): labelling would change what the values mean.
    """
    current = data.attrs.get("units")
    if not isinstance(current, str):
        raise ValueError(
            f"{data.name} has no units, so it cannot be converted to the '{units}' dataset template "
            f"'{template}' declares; set the units the source gives on the variable in the plugin"
        )
    relation = compare_units(current, units)
    if relation is None:
        if current.strip() == units.strip():
            return data
        raise ValueError(
            f"{data.name} is in '{current}', which cannot be compared with the '{units}' dataset template "
            f"'{template}' declares, as one is not a known unit; units the registry does not know must match exactly"
        )
    if relation == "different":
        raise ValueError(
            f"{data.name} is in '{current}', which measures a different quantity from the '{units}' "
            f"dataset template '{template}' declares; correct the template's units or convert in the plugin"
        )
    if relation == "same":
        return data
    return convert_to(_masked(data), units)


def _masked(data: xr.DataArray) -> xr.DataArray:
    """*data* with its no-data sentinel as NaN, so a conversion does not scale it into a value."""
    from open_geo_service.shared.missing import nodata_of

    nodata = nodata_of(data)
    if nodata is None or np.isnan(float(nodata)):
        return data
    masked = data.where(data != nodata)
    masked.attrs = {key: value for key, value in data.attrs.items() if key not in ("_FillValue", "missing_value")}
    return masked
