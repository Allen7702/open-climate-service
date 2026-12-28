import logging
from typing import Any

import numpy as np
import pytest
import xarray as xr

from open_geo_service.shared.cf import convert_to_template_units
from open_geo_service.transforms.unit_conversion import amount_as_rate, is_accumulated


@pytest.mark.parametrize(("step_type", "expected"), [("accum", True), ("instant", False)])
def test_is_accumulated_reads_the_grib_step_type(step_type: str, expected: bool) -> None:
    da = xr.DataArray(1.0, name="v", attrs={"GRIB_stepType": step_type})

    assert is_accumulated(da) is expected


def test_a_missing_step_type_is_instantaneous_with_a_warning(caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(logging.WARNING):
        assert is_accumulated(xr.DataArray(1.0, name="v")) is False

    assert [r.getMessage() for r in caplog.records] == ["v declares no GRIB_stepType; treating it as instantaneous"]


@pytest.mark.parametrize(
    ("units", "expected"),
    [
        ("mm", "mm d-1"),
        ("J m**-2", "J m**-2 d-1"),  # an amount, though a joule carries time in its base dimensions
        ("kg m-2", "kg m-2 d-1"),
        ("kg m-2 s-1", "kg m-2 s-1"),  # already a rate
        ("mm/d", "mm/d"),
        ("W m-2", "W m-2"),  # a watt is J/s, so already a rate
        ("m of water equivalent", "m of water equivalent"),  # not parseable, so left as declared
    ],
)
def test_amount_as_rate_labels_only_amounts(units: str, expected: str) -> None:
    ds = xr.Dataset({"v": ((), 1.0, {"units": units})})

    out = amount_as_rate(ds, "v", "d")

    assert out["v"].attrs["units"] == expected
    assert float(out["v"]) == 1.0


def test_amount_as_rate_leaves_a_variable_without_units() -> None:
    ds = xr.Dataset({"v": ((), 1.0)})

    assert "units" not in amount_as_rate(ds, "v", "d")["v"].attrs


@pytest.mark.parametrize(
    ("source", "template", "expected"),
    [
        ({"units": "K"}, {"units": "degC"}, [-273.15, 0.0, 26.85]),  # the same quantity: converted
        ({"units": "m"}, {"units": "mm"}, [0.0, 273150.0, 300000.0]),
        ({"units": "mm/day"}, {"units": "mm/d"}, [0.0, 273.15, 300.0]),  # another spelling of the same unit
        ({"units": ""}, {"units": "%"}, [0.0, 27315.0, 30000.0]),  # dimensionless
        ({"units": "people"}, {"units": "people"}, [0.0, 273.15, 300.0]),  # unknown units that match exactly
        # Class codes: never converted, whatever the units say.
        ({"units": "%"}, {"units": "1", "classes": [{"value": 10, "label": "Cropland"}]}, [0.0, 273.15, 300.0]),
    ],
)
def test_a_variable_is_converted_to_its_templates_units_only_when_they_measure_the_same_quantity(
    source: dict[str, str], template: dict[str, Any], expected: list[float]
) -> None:
    values = np.array([0.0, 273.15, 300.0], dtype="float32")
    ds = xr.Dataset({"v": ("x", values, {**source, "GRIB_stepType": "instant"})})

    out = convert_to_template_units(ds, {"id": "t", "variable": "v", **template})["v"]

    np.testing.assert_allclose(out.values, expected, rtol=1e-6)
    assert out.dtype == np.float32
    assert out.attrs["GRIB_stepType"] == "instant"


_OTHER_QUANTITY = "which measures a different quantity"
_NOT_COMPARABLE = "which cannot be compared"


@pytest.mark.parametrize(
    ("source", "template", "reason"),
    [
        ({"units": "mm"}, "mm/d", _OTHER_QUANTITY),  # an amount per step declared as a rate
        ({"units": "m"}, "mm/d", _OTHER_QUANTITY),
        ({"units": "kg m-2 s-1"}, "mm/d", _OTHER_QUANTITY),  # a flux, which labelling would scale by 1/86400
        ({"units": ""}, "degC", _OTHER_QUANTITY),  # dimensionless
        # Labelled unconverted, 300 K would be stored as 300 degC.
        ({}, "degC", "v has no units"),
        ({"units": "unknown"}, "degC", _NOT_COMPARABLE),  # a placeholder, as GRIB leaves
        ({"units": "m of water equivalent"}, "mm", _NOT_COMPARABLE),
        ({"units": "K"}, "people", _NOT_COMPARABLE),
    ],
)
def test_a_variable_whose_units_cannot_be_converted_to_its_templates_is_refused(
    source: dict[str, str], template: str, reason: str
) -> None:
    ds = xr.Dataset({"v": ("x", np.array([1.0]), source)})

    with pytest.raises(ValueError, match=rf"{reason}.* the '{template}' dataset template 't' declares"):
        convert_to_template_units(ds, {"id": "t", "variable": "v", "units": template})
