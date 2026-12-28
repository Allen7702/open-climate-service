"""A forecast dataset may be ingested without a fixed date range (CLIM-868).

Historical datasets are unchanged: `start` is still required. A dataset declaring
`temporal_direction: future` may omit it, meaning "from now" — a fixed date would be stale
by the next day, and a scheduled re-ingest would silently drift out of the forecast window.
"""

from __future__ import annotations

import logging
from pathlib import Path

import pytest
from fastapi import HTTPException
from fastapi.testclient import TestClient

from open_geo_service.data_registry.services import datasets as registry
from open_geo_service.ingestions import services as ingestion_services
from open_geo_service.ingestions.schemas import CreateIngestionRequest
from open_geo_service.shared.time import utc_today


def _write_template(tmp_path: Path, body: str, name: str = "forecast.yaml") -> None:
    (tmp_path / name).write_text(body, encoding="utf-8")


# --- how a template declares direction -----------------------------------------------


def test_defaults_to_past_when_undeclared() -> None:
    assert registry.temporal_direction({"id": "x"}) == "past"
    assert registry.is_future_facing({"id": "x"}) is False


def test_reads_a_declared_direction() -> None:
    assert registry.is_future_facing({"id": "x", "temporal_direction": "future"}) is True
    assert registry.is_future_facing({"id": "x", "temporal_direction": "past"}) is False


def test_accepts_a_future_template(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    _write_template(
        tmp_path,
        """
- id: tmax_forecast_daily
  name: Max temperature forecast
  variable: tmax
  period_type: daily
  temporal_direction: future
  sync:
    kind: temporal
  source_url: https://example.org/source
  units: "1"
  ingestion:
    plugin: does.not.matter.ForTemplateValidation
""",
    )
    monkeypatch.setattr(registry, "CONFIGS_DIR", tmp_path)
    loaded = {d["id"]: d for d in registry.list_datasets()}
    assert registry.is_future_facing(loaded["tmax_forecast_daily"]) is True


def test_spanning_is_not_treated_as_future() -> None:
    """A dataset straddling now must still be given a start, or history is silently lost.

    WorldPop Global2 runs 2015–2030. Defaulting its start to "now" would ingest only the
    projected years and drop every historical one — usually the half that is wanted.
    """
    spanning = {"id": "worldpop_population_global2_100m", "temporal_direction": "spanning"}
    assert registry.temporal_direction(spanning) == "spanning"
    assert registry.is_future_facing(spanning) is False


def test_worldpop_global2_declares_itself_spanning() -> None:
    """The built-in that motivated the third value: declared extent 2015 → 2030."""
    dataset = {d["id"]: d for d in registry.list_datasets()}["worldpop_population_global2_100m"]
    assert registry.temporal_direction(dataset) == "spanning"
    assert registry.declared_temporal_end(dataset) == "2030"
    assert registry.is_future_facing(dataset) is False


def test_declared_temporal_end_is_none_when_absent() -> None:
    assert registry.declared_temporal_end({"id": "x"}) is None
    assert registry.declared_temporal_end({"id": "x", "extents": {}}) is None
    assert registry.declared_temporal_end({"id": "x", "extents": {"temporal": {"begin": "1981"}}}) is None


def test_spanning_dataset_still_requires_a_start_over_http(client: TestClient) -> None:
    """Refused before a job is queued too, rather than accepted with 202 and failed in the job."""
    for headers in ({}, {"Prefer": "respond-async"}):
        response = client.post("/ingestions", json={"dataset_id": "worldpop_population_global2_100m"}, headers=headers)
        assert response.status_code == 400, response.text
        assert "requires a start period" in response.json()["detail"]


def test_ingest_offers_the_declared_end_for_a_spanning_dataset(client: TestClient) -> None:
    """So WorldPop's ingest form prefills through 2030 rather than truncating at today."""
    ingest = client.get("/data-sources/worldpop_population_global2_100m").json()["ingest"]
    assert ingest["end"] == "2030"


def test_rejects_an_unsupported_direction(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    _write_template(
        tmp_path,
        """
- id: sideways
  name: Sideways
  variable: v
  period_type: daily
  temporal_direction: sideways
  sync:
    kind: temporal
  source_url: https://example.org/source
  units: "1"
  ingestion:
    plugin: a.b.C
""",
    )
    monkeypatch.setattr(registry, "CONFIGS_DIR", tmp_path)
    with pytest.raises(ValueError, match="unsupported temporal_direction 'sideways'"):
        registry.list_datasets()


def test_rejects_future_combined_with_static_sync(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """A static dataset has no upstream to look ahead into, so the pair is incoherent."""
    _write_template(
        tmp_path,
        """
- id: static_forecast
  name: Static forecast
  variable: v
  period_type: daily
  temporal_direction: future
  sync:
    kind: static
""",
    )
    monkeypatch.setattr(registry, "CONFIGS_DIR", tmp_path)
    with pytest.raises(ValueError, match="has no upstream to look ahead into"):
        registry.list_datasets()


# --- resolving an omitted start -------------------------------------------------------


def test_supplied_start_is_used_unchanged() -> None:
    resolved = ingestion_services._resolve_request_start(
        "2024-01-01", dataset={"id": "x", "period_type": "daily"}, period_type="daily"
    )
    assert resolved == "2024-01-01"


def test_omitted_start_on_a_forecast_resolves_to_today() -> None:
    resolved = ingestion_services._resolve_request_start(
        None,
        dataset={"id": "tmax_forecast_daily", "temporal_direction": "future"},
        period_type="daily",
    )
    assert resolved == utc_today().isoformat()


@pytest.mark.parametrize(
    ("period_type", "expected"),
    [
        ("daily", lambda: utc_today().isoformat()),
        ("monthly", lambda: f"{utc_today().year:04d}-{utc_today().month:02d}"),
        ("yearly", lambda: str(utc_today().year)),
    ],
)
def test_resolved_start_is_in_the_dataset_native_period_format(period_type: str, expected: object) -> None:
    resolved = ingestion_services._resolve_request_start(
        None, dataset={"id": "f", "temporal_direction": "future"}, period_type=period_type
    )
    assert resolved == expected()  # type: ignore[operator]


def test_omitted_start_on_a_historical_dataset_is_a_client_error() -> None:
    with pytest.raises(HTTPException) as exc:
        ingestion_services._resolve_request_start(
            None, dataset={"id": "chirps3_precipitation_daily"}, period_type="daily"
        )
    assert exc.value.status_code == 400
    # The message must name the dataset and how to opt in, not just say "required".
    assert "chirps3_precipitation_daily" in exc.value.detail
    assert "temporal_direction: future" in exc.value.detail


def test_forecast_horizon_reaches_beyond_now() -> None:
    """The bug this guards: an omitted end collapsed a 7-day forecast to a single day.

    An omitted end means "through the latest available period" for a historical dataset, so
    core substitutes now. For a forecast, now is the *start* of the window — substituting it
    there hands the plugin ``start == end == today``, one period comes back, and the whole
    point of an omittable start is cancelled out. A forecast gets a forward horizon instead.
    """
    horizon = ingestion_services._forecast_horizon({"id": "f"}, "daily")
    assert horizon > utc_today().isoformat()


def test_forecast_horizon_prefers_a_declared_end() -> None:
    dataset: dict[str, object] = {"id": "f", "extents": {"temporal": {"end": "2030"}}}
    assert ingestion_services._forecast_horizon(dataset, "yearly") == "2030"


@pytest.mark.parametrize("period_type", ["daily", "monthly", "yearly", "hourly", "weekly"])
def test_forecast_horizon_survives_a_leap_day(monkeypatch: pytest.MonkeyPatch, period_type: str) -> None:
    """29 February has no counterpart in the following year.

    An earlier version advanced the year with ``replace(year=+1)``, which raises "day is
    out of range for month" on a leap day — a crash on one day every four years, for a
    horizon that is approximate by design.
    """
    import datetime as _datetime

    monkeypatch.setattr(ingestion_services, "utc_today", lambda: _datetime.date(2028, 2, 29))
    horizon = ingestion_services._forecast_horizon({"id": "f"}, period_type)
    assert horizon  # did not raise
    assert horizon > "2028"


@pytest.mark.parametrize("period_type", ["daily", "monthly", "yearly", "hourly", "weekly"])
def test_forecast_horizon_is_period_native(period_type: str) -> None:
    """It is handed straight to the plugin, so it has to parse as that period type."""
    from open_geo_service.shared.time import normalize_period_string

    horizon = ingestion_services._forecast_horizon({"id": "f"}, period_type)
    assert normalize_period_string(horizon, period_type) == horizon


# --- the request contract -------------------------------------------------------------


def test_request_schema_allows_an_omitted_start() -> None:
    assert CreateIngestionRequest(dataset_id="x").start is None


def test_request_schema_still_accepts_a_start() -> None:
    assert CreateIngestionRequest(dataset_id="x", start="2024-01-01").start == "2024-01-01"


def test_post_ingestions_without_start_rejects_a_historical_dataset(client: TestClient) -> None:
    """End to end: the API must refuse, with the actionable message rather than a 422."""
    response = client.post("/ingestions", json={"dataset_id": "chirps3_precipitation_daily"})
    assert response.status_code == 400, response.text
    assert "temporal_direction: future" in response.json()["detail"]


# --- a climatology -------------------------------------------------------------------


class DailyNormalPlugin:
    """A source that publishes a ready-made day-of-year normal; never fetched here."""

    async def periods(self, start: str, end: str) -> list[str]:
        return [str(day) for day in range(1, 367)]

    def fetch_period(self, period_id: str, bbox: list[float], **params: object) -> object:
        raise NotImplementedError


_FETCHED_NORMAL = "rain_daily_normal_fetched"


@pytest.fixture
def fetched_climatology(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> str:
    """A fetched climatology template in the instance's plugins_dir; core ships none (CLIM-2146)."""
    from open_geo_service import config as api_config

    (tmp_path / "rasters").mkdir()
    _write_template(
        tmp_path / "rasters",
        f"""
- id: {_FETCHED_NORMAL}
  name: Fetched daily rainfall normal
  variable: precip
  period_type: climatology
  sync:
    kind: static
  source_url: https://example.org/source
  units: "1"
  license: CC-BY-4.0
  ingestion:
    plugin: tests.test_forecast_ingest_range.DailyNormalPlugin
""",
        name="normal.yaml",
    )
    config = api_config.get_config()
    monkeypatch.setattr(api_config, "get_config", lambda: {**config, "plugins_dir": str(tmp_path)})
    return _FETCHED_NORMAL


def test_a_climatology_is_offered_no_dates_and_logs_no_error(
    client: TestClient, caplog: pytest.LogCaptureFixture, fetched_climatology: str
) -> None:
    """Its ids are ordinals, so there is no date to prefill and none to demand.

    Asking `datetime_to_period_string` for a climatology raised, which was caught and logged as
    an "Unexpected error" for the ERA5-Land normal templates, while still offering a full date
    for a period type that has no dates.
    """
    with caplog.at_level(logging.ERROR):
        body = client.get(f"/data-sources/{fetched_climatology}").json()

    assert body["ingest"] == {
        "start": "",
        "end": "",
        "start_required": False,
        "direction": "ordinal",
        "format_hint": "",
    }
    assert caplog.records == [], "a period type with no calendar instants is not an error"


class _ReachedThePlugin(Exception):
    """Raised in place of the download, once every refusal on the way has let the request through."""


def _stop_at_the_plugin(monkeypatch: pytest.MonkeyPatch) -> dict[str, object]:
    seen: dict[str, object] = {}

    def capture(**kwargs: object) -> None:
        seen.update(kwargs)
        raise _ReachedThePlugin("reached the plugin")

    monkeypatch.setattr(ingestion_services, "_create_streaming_artifact", capture)
    return seen


def test_a_climatology_ingest_without_dates_reaches_the_plugin(
    monkeypatch: pytest.MonkeyPatch, fetched_climatology: str
) -> None:
    """The shared ingest path, not only the form's route, must take a climatology without dates.

    `_resolve_request_start` refused every omitted start that was not a forecast, so the form's
    route let the request through and the ingest itself then failed with "requires a start
    period". The scope is the whole reference period: the first and last ordinals.
    """
    seen = _stop_at_the_plugin(monkeypatch)
    template = registry.get_dataset(fetched_climatology)
    assert template is not None

    with pytest.raises(_ReachedThePlugin):
        ingestion_services.create_artifact(
            dataset=template,
            start=None,
            end=None,
            bbox=[10.0, 59.0, 11.0, 60.0],
            country_code=None,
            overwrite=False,
            publish=False,
        )

    assert (seen["start"], seen["end"]) == ("1", "366")


def test_a_climatology_ingest_over_http_reaches_the_plugin(
    client: TestClient, monkeypatch: pytest.MonkeyPatch, fetched_climatology: str
) -> None:
    """The ingest form offers no start, so neither the route nor the ingest behind it may require one.

    `is_future_facing` is False for a climatology: its periods are not ahead of now, they are
    not on the calendar at all. Followed to the end of the stream, so a refusal anywhere on the
    way shows up rather than only the route's own.
    """
    _stop_at_the_plugin(monkeypatch)

    with pytest.raises(_ReachedThePlugin):
        client.post("/ingestions", json={"dataset_id": fetched_climatology})
