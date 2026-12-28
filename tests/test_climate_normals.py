"""The `climate_normal` workflow makes a normal from data the instance holds (CLIM-2146).

Core ships no normals: an instance ingests a daily or monthly data source and runs the workflow.
Each case runs the real path: ingest through `POST /ingestions`, run the workflow as a batch job,
and read the published normal back the way a process loads it.
"""

from __future__ import annotations

import time
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import pytest
import xarray as xr
from fastapi.testclient import TestClient

from open_geo_service import config as api_config
from open_geo_service.extents import services as extent_services
from open_geo_service.openeo import execution
from open_geo_service.streaming import BaseDatasetPlugin, normalize_period


def _grid(value: float) -> xr.DataArray:
    return xr.DataArray(
        np.full((2, 2), value, dtype="float32"), dims=("y", "x"), coords={"y": [8.75, 8.25], "x": [-11.75, -11.25]}
    )


class DailyTemperaturePlugin(BaseDatasetPlugin):
    """Daily temperature across the end of leap year 2020, equal to the day of the year.

    Four days, not years: each ingested day costs a write, and the process's own tests cover
    a whole year, the leap day and smoothing.
    """

    async def periods(self, start: str, end: str) -> list[str]:
        days = pd.date_range("2020-12-30", "2021-01-02", freq="D").strftime("%Y-%m-%d")
        return [day for day in days if start <= day <= end]

    def fetch_period(self, period_id: str, bbox: list[float], **params: object) -> xr.Dataset:
        tas = _grid(pd.Timestamp(period_id).day_of_year).assign_attrs(units="degC")
        return normalize_period(tas, variable="tas", period=period_id)


class MonthlyTemperaturePlugin(BaseDatasetPlugin):
    """Monthly temperature from December 2019 to December 2020, equal to the month in 2019 and ten more in 2020."""

    async def periods(self, start: str, end: str) -> list[str]:
        months = pd.date_range("2019-12", "2020-12", freq="MS").strftime("%Y-%m")
        return [month for month in months if start <= month <= end]

    def fetch_period(self, period_id: str, bbox: list[float], **params: object) -> xr.Dataset:
        month = pd.Timestamp(period_id)
        tas = _grid(month.month + 10 * (month.year - 2019)).assign_attrs(units="degC")
        return normalize_period(tas, variable="tas", period=period_id)


_TEMPLATES = """\
- id: temperature_daily
  name: Daily temperature
  description: A test source of daily temperature.
  variable: tas
  units: degC
  period_type: daily
  license: CC-BY-4.0
  source_url: https://example.org/source
  sync: {kind: temporal}
  ingestion: {plugin: tests.test_climate_normals.DailyTemperaturePlugin}
- id: temperature_monthly
  name: Monthly temperature
  description: A test source of monthly temperature.
  variable: tas
  units: degC
  period_type: monthly
  license: CC-BY-4.0
  source_url: https://example.org/source
  sync: {kind: temporal}
  ingestion: {plugin: tests.test_climate_normals.MonthlyTemperaturePlugin}
"""


@pytest.fixture
def ingested(client: TestClient, monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    (tmp_path / "rasters").mkdir()
    (tmp_path / "rasters" / "temperature.yaml").write_text(_TEMPLATES, encoding="utf-8")
    config = api_config.get_config()
    monkeypatch.setattr(api_config, "get_config", lambda: {**config, "plugins_dir": str(tmp_path)})
    monkeypatch.setattr(
        extent_services, "get_extent_or_404", lambda: {"bbox": [-11.75, 8.25, -11.25, 8.75], "country_code": "SLE"}
    )
    for dataset_id, start, end in (
        ("temperature_daily", "2020-12-30", "2021-01-02"),
        ("temperature_monthly", "2019-12", "2020-12"),
    ):
        response = client.post("/ingestions", json={"dataset_id": dataset_id, "start": start, "end": end})
        assert response.status_code < 300, response.text


def _normal(client: TestClient, output: str, **arguments: Any) -> xr.DataArray:
    """Run `climate_normal` as a batch job, and load the normal it published."""
    graph = {
        "normal": {
            "process_id": "climate_normal",
            "arguments": {"output_dataset_id": output, "variable": "tas", **arguments},
            "result": True,
        }
    }
    job_id = client.post("/jobs", json={"process": {"process_graph": graph}}).json()["id"]
    assert client.post(f"/jobs/{job_id}/results").status_code == 202
    deadline = time.monotonic() + 120
    while (status := client.get(f"/jobs/{job_id}").json()["status"]) not in ("finished", "error"):
        assert time.monotonic() < deadline, "the workflow did not end within 120 s"
        time.sleep(0.1)
    assert status == "finished", client.get(f"/jobs/{job_id}/logs", params={"level": "error"}).json()["logs"]
    normal = execution._load_collection_impl(id=output)  # pyright: ignore[reportPrivateUsage]
    assert isinstance(normal, xr.DataArray)
    return normal


def test_a_daily_and_a_monthly_normal_from_ingested_data(client: TestClient, ingested: None) -> None:
    daily = _normal(
        client,
        "temperature_daily_normal",
        dataset_id="temperature_daily",
        temporal_extent=["2020-12-30", "2021-01-02"],
        frequency="dayofyear",
        smoothing_window=0,
    )
    assert daily["dayofyear"].values.tolist() == [1, 2, 365, 366]  # 2020 has a day 366
    assert float(daily.sel(dayofyear=366).isel(y=0, x=0)) == pytest.approx(366.0)

    # A monthly normal is the mean of each calendar month over the reference period.
    monthly = _normal(
        client,
        "temperature_monthly_normal",
        dataset_id="temperature_monthly",
        temporal_extent=["2019-12-01", "2020-12-31"],
        frequency="month",
    )
    assert monthly["month"].values.tolist() == list(range(1, 13))
    assert float(monthly.sel(month=12).isel(y=0, x=0)) == pytest.approx(17.0)  # (12 + 22) / 2
