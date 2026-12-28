import asyncio
import importlib
import pathlib
from pathlib import Path
from typing import Any

import numpy as np
import pytest
import xarray as xr
import yaml

from open_geo_service import storage
from open_geo_service.plugins.rasters import era5_heat, era5_land_cds, era5_land_edh
from open_geo_service.plugins.rasters.era5_land_cds import (
    ERA5LandCDSDailyFromHourlyPlugin,
    ERA5LandCDSDailyRelHumPlugin,
)
from open_geo_service.plugins.rasters.era5_land_edh import ERA5LandEDHMonthlyFromDailyPlugin
from open_geo_service.shared.branches import WRITE_BRANCH
from open_geo_service.streaming.orchestrator import run_streaming_ingest_sync

_CDS_BBOX = [28.0, -3.0, 29.5, -1.5]
# Crosses the prime meridian, which the EDH store's 0-360 longitude axis wraps.
_EDH_BBOX = [-1.0, 9.0, 1.0, 10.5]

# The attributes the real stores carry for each variable: its units and GRIB step type.
_SOURCE_ATTRS = {
    "t2m": {"units": "K", "GRIB_stepType": "instant"},
    "d2m": {"units": "K", "GRIB_stepType": "instant"},
    "tp": {"units": "m", "GRIB_stepType": "accum"},
    "utci": {"units": "K"},
}


def _cds_store(variable: str, hourly_values: np.ndarray) -> xr.Dataset:
    """Hourly values from 2020-01-01 00:00 on the CDS ARCO layout: -180..180 longitude, south-up latitude."""
    times = (np.datetime64("2020-01-01T00", "h") + np.arange(len(hourly_values))).astype("datetime64[ns]")
    data = np.broadcast_to(hourly_values.reshape(-1, 1, 1), (len(times), 2, 2)).copy()
    return xr.Dataset(
        {variable: (("time", "latitude", "longitude"), data, _SOURCE_ATTRS[variable])},
        coords={"time": times, "latitude": [-2.5, -2.0], "longitude": [28.5, 29.0]},
    )


def _edh_store(variable: str, end: str, daily_values: np.ndarray | None = None) -> xr.Dataset:
    """Daily values from 2020-01-01 to ``end`` on the EDH layout: 0-360 longitude, north-up latitude."""
    times = np.arange("2020-01-01", np.datetime64(end) + 1, dtype="datetime64[D]").astype("datetime64[ns]")
    values = np.arange(len(times), dtype=float) if daily_values is None else daily_values[: len(times)]
    data = np.broadcast_to(values.reshape(-1, 1, 1), (len(times), 2, 4)).copy()
    return xr.Dataset(
        {variable: (("valid_time", "latitude", "longitude"), data, _SOURCE_ATTRS[variable])},
        coords={"valid_time": times, "latitude": [10.0, 9.5], "longitude": [0.0, 0.5, 359.0, 359.5]},
    )


# --- units: the ingest converts what a plugin returns to its template's units -------------


def _era5_templates() -> list[dict[str, Any]]:
    rasters = pathlib.Path(era5_land_cds.__file__).parent
    templates: list[dict[str, Any]] = []
    for name in ("era5_land_cds.yaml", "era5_land_edh.yaml", "era5_heat.yaml"):
        templates += yaml.safe_load((rasters / name).read_text(encoding="utf-8"))
    # A static template is produced by a workflow, not ingested by a plugin.
    return [template for template in templates if "ingestion" in template]


def _template(template_id: str) -> dict[str, Any]:
    return next(template for template in _era5_templates() if template["id"] == template_id)


def _plugin(template: dict[str, Any]) -> Any:
    module_name, class_name = template["ingestion"]["plugin"].rsplit(".", 1)
    return getattr(importlib.import_module(module_name), class_name)(**template["ingestion"]["params"])


def _ingest(template: dict[str, Any], period: str, bbox: list[float], tmp_path: Path) -> xr.DataArray:
    """Ingest one period of a template, as a sync does, and return its stored variable."""
    store_path = tmp_path / f"{template['id']}.icechunk"
    run_streaming_ingest_sync(
        plugin=_plugin(template),
        params={},
        dataset=template,
        bbox=bbox,
        start=period,
        end=period,
        store_path=store_path,
        period_type=template["period_type"],
    )
    session = storage.open_repository(store_path).readonly_session(WRITE_BRANCH)
    return xr.open_zarr(session.store, consolidated=False)[template["variable"]].load()


@pytest.mark.parametrize("template", _era5_templates(), ids=lambda t: t["id"])
def test_plugin_output_units_convert_to_the_template(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, template: dict[str, Any]
) -> None:
    """The ingest refuses units of another quantity, so each template must declare what its plugin can convert to."""
    module = template["ingestion"]["plugin"].rsplit(".", 2)[1]
    if module == "era5_land_cds":
        # One store holding every variable, as a plugin may read more than one (relative humidity).
        store = xr.merge([_cds_store(variable, np.ones(49)) for variable in ("t2m", "d2m", "tp")])
        monkeypatch.setattr(era5_land_cds, "_open_cds_zarr", lambda _url: store)
        period, bbox = "2020-01-01", _CDS_BBOX
    elif module == "era5_heat":
        store = _cds_store("utci", np.full(48, 300.0))
        monkeypatch.setattr(era5_heat, "_open_cds_zarr", lambda _url: store)
        period, bbox = "2020-01-01", _CDS_BBOX
    else:
        store = _edh_store(template["ingestion"]["params"]["variable"], "2020-01-31")
        monkeypatch.setattr(era5_land_edh, "_open_edh_zarr", lambda _url: store)
        period, bbox = "2020-01", _EDH_BBOX

    assert _ingest(template, period, bbox, tmp_path).attrs["units"] == template["units"]


# --- CDS: hourly to daily ----------------------------------------------------------------


def test_cds_daily_temperature_is_the_mean_of_the_utc_day_in_celsius(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    store = _cds_store("t2m", np.arange(48, dtype=float) + 273.15)
    monkeypatch.setattr(era5_land_cds, "_open_cds_zarr", lambda _url: store)

    day = _ingest(_template("era5land_temperature_daily"), "2020-01-02", _CDS_BBOX, tmp_path)

    assert dict(day.sizes) == {"t": 1, "y": 2, "x": 2}
    assert day.t.values[0] == np.datetime64("2020-01-02", "ns")
    assert float(day.mean()) == pytest.approx(35.5)  # hours 24..47
    assert day.attrs["units"] == "degC"
    assert day.y.values.tolist() == [-2.0, -2.5]  # north-up


def test_cds_daily_precipitation_sums_the_hours_in_mm(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """A cell with no data in any hour, such as the sea, stays no-data, while a dry cell is 0 mm."""
    store = _cds_store("tp", np.full(48, 0.001))  # 1 mm every hour
    tp = store.tp.values
    tp[:, 0, 0] = np.nan  # (-2.5, 28.5): no data
    tp[1:13, 0, 1] = np.nan  # (-2.5, 29.0): the first 12 hours of the day missing
    tp[:, 1, 0] = 0.0  # (-2.0, 28.5): dry
    monkeypatch.setattr(era5_land_cds, "_open_cds_zarr", lambda _url: store)

    day = _ingest(_template("era5land_precipitation_daily"), "2020-01-01", _CDS_BBOX, tmp_path).isel(t=0)

    assert np.isnan(float(day.sel(y=-2.5, x=28.5)))
    assert float(day.sel(y=-2.5, x=29.0)) == pytest.approx(12.0)
    assert float(day.sel(y=-2.0, x=28.5)) == 0.0
    assert float(day.sel(y=-2.0, x=29.0)) == pytest.approx(24.0)
    assert day.attrs["units"] == "mm"

    # Declared as a rate, the day's total in metres would be relabelled 1000 times too small.
    as_rate = {**_template("era5land_precipitation_daily"), "units": "mm/d"}
    with pytest.raises(ValueError, match="tp is in 'm', .* from the 'mm/d' dataset template"):
        _ingest(as_rate, "2020-01-01", _CDS_BBOX, tmp_path / "as_rate")


def test_cds_daily_precipitation_runs_from_0100_through_the_next_midnight(monkeypatch: pytest.MonkeyPatch) -> None:
    """De-accumulated values are stamped at the end of their hour, so 00:00 closes the previous day."""
    hourly = np.zeros(49)
    hourly[0] = 0.001  # 2020-01-01 00:00: the last hour of 2019-12-31
    hourly[1] = 0.002  # 2020-01-01 01:00: the first hour of 2020-01-01
    hourly[24] = 0.004  # 2020-01-02 00:00: the last hour of 2020-01-01
    store = _cds_store("tp", hourly)
    monkeypatch.setattr(era5_land_cds, "_open_cds_zarr", lambda _url: store)
    plugin = ERA5LandCDSDailyFromHourlyPlugin(variable="tp", temporal_aggregation="sum")

    day = plugin.fetch_period("2020-01-01", _CDS_BBOX)

    assert day.sizes["t"] == 1
    assert day.t.values[0] == np.datetime64("2020-01-01", "ns")
    assert float(day.tp.mean()) == pytest.approx(0.006)  # in the store's metres


@pytest.mark.parametrize(
    ("variable", "hours", "last_day"),
    [
        ("t2m", 47, "2020-01-01"),  # 2020-01-02 ends at 23:00, which is not published yet
        ("t2m", 48, "2020-01-02"),
        ("tp", 48, "2020-01-01"),  # an accumulated day ends at 00:00 the next day
        ("tp", 49, "2020-01-02"),
    ],
)
def test_cds_daily_periods_offer_only_days_whose_last_hour_is_published(
    monkeypatch: pytest.MonkeyPatch, variable: str, hours: int, last_day: str
) -> None:
    store = _cds_store(variable, np.zeros(hours))
    monkeypatch.setattr(era5_land_cds, "_open_cds_zarr", lambda _url: store)
    plugin = ERA5LandCDSDailyFromHourlyPlugin(variable=variable, temporal_aggregation="mean")

    assert asyncio.run(plugin.periods("2019-12-31", "2020-01-10"))[-1] == last_day


def test_cds_rejects_a_variable_without_a_known_store() -> None:
    with pytest.raises(ValueError, match="zarr_url"):
        ERA5LandCDSDailyFromHourlyPlugin(variable="nope", temporal_aggregation="mean")


def test_cds_rejects_an_unknown_aggregation() -> None:
    with pytest.raises(ValueError, match="temporal_aggregation"):
        ERA5LandCDSDailyFromHourlyPlugin(variable="t2m", temporal_aggregation="median")


@pytest.mark.parametrize("template", _era5_templates(), ids=lambda t: t["id"])
def test_a_left_over_unit_transform_is_refused(template: dict[str, Any]) -> None:
    """Instance templates copied from an older core still carry it; the template's units replace it."""
    template = {**template, "ingestion": {**template["ingestion"]}}
    template["ingestion"]["params"] = {**template["ingestion"]["params"], "unit_transform": "kelvin_to_celsius"}

    with pytest.raises(ValueError, match="unit_transform is no longer a plugin parameter"):
        _plugin(template)


def _cds_humidity_store(temperature: np.ndarray, dewpoint: np.ndarray) -> xr.Dataset:
    """The ARCO ``sfc-2m-temperature`` group, which holds both 2 m temperature and dewpoint."""
    return xr.merge([_cds_store("t2m", temperature), _cds_store("d2m", dewpoint)])


def test_cds_daily_relative_humidity_averages_hourly_values_not_daily_means(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # A constant 15 degC dewpoint under a diurnal swing of 15..35 degC: RH runs from 100 %
    # at night to about 30 % in the afternoon.
    hours = np.arange(48)
    temperature = 298.15 + 10.0 * np.sin(2 * np.pi * (hours - 9) / 24)
    dewpoint = np.full(48, 288.15)
    store = _cds_humidity_store(temperature, dewpoint)
    monkeypatch.setattr(era5_land_cds, "_open_cds_zarr", lambda _url: store)
    mean_plugin = ERA5LandCDSDailyRelHumPlugin(temporal_aggregation="mean")
    max_plugin = ERA5LandCDSDailyRelHumPlugin(temporal_aggregation="max")

    day = mean_plugin.fetch_period("2020-01-02", _CDS_BBOX)
    day_max = max_plugin.fetch_period("2020-01-02", _CDS_BBOX)

    assert dict(day.sizes) == {"t": 1, "y": 2, "x": 2}
    assert day.t.values[0] == np.datetime64("2020-01-02", "ns")
    assert day.rh.attrs == {"units": "%"}
    assert float(day_max.rh.max()) == pytest.approx(100.0, abs=0.01)
    # RH of the daily means would be 53.8 %.
    assert float(day.rh.mean()) == pytest.approx(59.41, abs=0.01)


@pytest.mark.parametrize(
    ("hours", "last_day"),
    [
        (47, "2020-01-01"),  # 2020-01-02 ends at 23:00, which is not published yet
        (48, "2020-01-02"),
    ],
)
def test_cds_daily_relative_humidity_periods_offer_only_days_whose_last_hour_is_published(
    monkeypatch: pytest.MonkeyPatch, hours: int, last_day: str
) -> None:
    store = _cds_humidity_store(np.full(hours, 298.15), np.full(hours, 288.15))
    monkeypatch.setattr(era5_land_cds, "_open_cds_zarr", lambda _url: store)
    plugin = ERA5LandCDSDailyRelHumPlugin(temporal_aggregation="mean")

    assert asyncio.run(plugin.periods("2019-12-31", "2020-01-10"))[-1] == last_day


def test_cds_daily_relative_humidity_rejects_a_sum() -> None:
    with pytest.raises(ValueError, match="temporal_aggregation"):
        ERA5LandCDSDailyRelHumPlugin(temporal_aggregation="sum")


# --- EDH: daily to monthly ---------------------------------------------------------------


def test_edh_monthly_temperature_is_the_mean_of_daily_means(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    store = _edh_store("t2m", "2020-02-29", np.arange(60, dtype=float) + 273.15)
    monkeypatch.setattr(era5_land_edh, "_open_edh_zarr", lambda _url: store)
    template = _template("era5land_temperature_monthly")

    january = _ingest(template, "2020-01", _EDH_BBOX, tmp_path / "january")
    february = _ingest(template, "2020-02", _EDH_BBOX, tmp_path / "february")

    assert january.sizes["t"] == 1
    assert january.t.values[0] == np.datetime64("2020-01-01", "ns")
    assert float(january.mean()) == pytest.approx(15.0)  # days 0..30
    assert float(february.mean()) == pytest.approx(45.0)  # days 31..59
    assert january.attrs["units"] == "degC"


def test_edh_monthly_precipitation_is_the_months_total(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """A cell with no data on any day, such as the sea, stays no-data, while a dry cell is 0 mm."""
    store = _edh_store("tp", "2020-02-29", np.full(60, 0.002))  # 2 mm every day
    tp = store.tp.values
    tp[:, 0, 2] = np.nan  # (10.0, -1.0): no data
    tp[:10, 0, 3] = np.nan  # (10.0, -0.5): the first 10 days of January missing
    tp[:, 1, 0] = 0.0  # (9.5, 0.0): dry
    monkeypatch.setattr(era5_land_edh, "_open_edh_zarr", lambda _url: store)
    template = _template("era5land_precipitation_monthly")

    january = _ingest(template, "2020-01", _EDH_BBOX, tmp_path / "january").isel(t=0)
    february = _ingest(template, "2020-02", _EDH_BBOX, tmp_path / "february").isel(t=0)

    # On the values: bottleneck's mean is wrong on the summed array's transposed strides.
    assert float(january.sel(y=10.0, x=0.5)) == pytest.approx(62.0)
    assert float(february.sel(y=10.0, x=0.5)) == pytest.approx(58.0)  # a leap-year February
    assert np.isnan(float(january.sel(y=10.0, x=-1.0)))
    assert float(january.sel(y=10.0, x=-0.5)) == pytest.approx(42.0)
    assert float(january.sel(y=9.5, x=0.0)) == 0.0
    assert january.attrs["units"] == "mm"


def test_edh_longitude_is_remapped_so_a_bbox_across_greenwich_runs_west_to_east(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    store = _edh_store("t2m", "2020-01-31")
    monkeypatch.setattr(era5_land_edh, "_open_edh_zarr", lambda _url: store)
    plugin = ERA5LandEDHMonthlyFromDailyPlugin(variable="t2m", temporal_aggregation="mean")

    month = plugin.fetch_period("2020-01", _EDH_BBOX)

    assert month.x.values.tolist() == [-1.0, -0.5, 0.0, 0.5]
    assert month.y.values.tolist() == [10.0, 9.5]


@pytest.mark.parametrize(
    ("latest", "expected"),
    [
        ("2020-03-15", ["2020-01", "2020-02"]),  # March is still incomplete
        ("2020-03-31", ["2020-01", "2020-02", "2020-03"]),
    ],
)
def test_edh_monthly_periods_offer_only_complete_months(
    monkeypatch: pytest.MonkeyPatch, latest: str, expected: list[str]
) -> None:
    store = _edh_store("t2m", latest)
    monkeypatch.setattr(era5_land_edh, "_open_edh_zarr", lambda _url: store)
    plugin = ERA5LandEDHMonthlyFromDailyPlugin(variable="t2m", temporal_aggregation="mean")

    assert asyncio.run(plugin.periods("2020-01", "2020-12")) == expected


def test_edh_rejects_an_unknown_aggregation() -> None:
    with pytest.raises(ValueError, match="temporal_aggregation"):
        ERA5LandEDHMonthlyFromDailyPlugin(variable="t2m", temporal_aggregation="median")
