from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import icechunk
import numpy as np
import pytest
import rioxarray  # noqa: F401  # pyright: ignore[reportUnusedImport]  # activates .rio
import xarray as xr

import open_geo_service.streaming.orchestrator as streaming_orchestrator
from open_geo_service import storage
from open_geo_service.shared.statistics import STATISTICS
from open_geo_service.streaming.orchestrator import _grid_spec_from_dataset, run_streaming_ingest_sync


def test_grid_spec_from_dataset_raises_clear_error_for_missing_spatial_dims() -> None:
    ds = xr.Dataset({"v": (("t", "lat", "lon"), np.zeros((1, 1, 1), dtype=np.float32))})
    with pytest.raises(RuntimeError, match="missing the expected spatial dimensions 'y' and 'x'"):
        _grid_spec_from_dataset(ds, time_dim="t", x_dim="x", y_dim="y", crs="EPSG:4326")


class _FakePlugin:
    max_concurrency = 2
    commit_batch_size = 2

    async def periods(self, start: str, end: str) -> list[str]:
        _ = start, end
        return ["2026-01-01", "2026-01-02", "2026-01-03"]

    async def fetch_period(self, period_id: str, bbox: list[float], **params: Any) -> xr.Dataset:
        _ = bbox, params
        value = float(period_id[-2:])
        return xr.Dataset(
            {"precip": (("t", "y", "x"), np.array([[[value]]], dtype=np.float32))},
            coords={"t": [np.datetime64(period_id, "D")], "y": [0.0], "x": [1.0]},
        )


class _ShapeMismatchPlugin(_FakePlugin):
    async def fetch_period(self, period_id: str, bbox: list[float], **params: Any) -> xr.Dataset:
        _ = bbox, params
        if period_id == "2026-01-02":
            return xr.Dataset(
                {"precip": (("t", "y", "x"), np.array([[[1.0], [2.0]]], dtype=np.float32))},
                coords={"t": [np.datetime64(period_id, "D")], "y": [0.0, 1.0], "x": [1.0]},
            )
        return await super().fetch_period(period_id, bbox, **params)


class _ShiftedGridPlugin(_FakePlugin):
    async def fetch_period(self, period_id: str, bbox: list[float], **params: Any) -> xr.Dataset:
        ds = await super().fetch_period(period_id, bbox, **params)
        return ds.assign_coords(x=[10.0]) if period_id == "2026-01-02" else ds


class _CustomTimeDimPlugin(_FakePlugin):
    # Declare a non-default time dimension via the class attribute to exercise the
    # custom-dim code path; production plugins standardise on "t" but this test must
    # verify the orchestrator honours an overridden `time_dim`.
    time_dim = "valid_time"

    async def fetch_period(self, period_id: str, bbox: list[float], **params: Any) -> xr.Dataset:
        _ = bbox, params
        value = float(period_id[-2:])
        return xr.Dataset(
            {"precip": (("valid_time", "y", "x"), np.array([[[value]]], dtype=np.float32))},
            coords={"valid_time": [np.datetime64(period_id, "D")], "y": [0.0], "x": [1.0]},
        )


class _NoProbePlugin:
    """Minimal plugin with no probe(), no concurrency attributes, and a *sync*
    fetch_period.

    Exercises the orchestrator defaults (max_concurrency/commit_batch_size = 1,
    dims t/x/y), GridSpec inference from the first fetched period, and the
    sync-fetch bridge (the orchestrator runs a blocking fetch_period in a thread).
    """

    async def periods(self, start: str, end: str) -> list[str]:
        _ = start, end
        return ["2026-01-01", "2026-01-02"]

    def fetch_period(self, period_id: str, bbox: list[float], **params: Any) -> xr.Dataset:
        _ = bbox, params
        value = float(period_id[-2:])
        return xr.Dataset(
            {"precip": (("t", "y", "x"), np.array([[[value]]], dtype=np.float32))},
            coords={"t": [np.datetime64(period_id, "D")], "y": [0.0], "x": [1.0]},
        )


class _FakeSession:
    def __init__(self, store: str) -> None:
        self.store = store
        self.messages: list[str] = []

    def commit(self, message: str) -> None:
        self.messages.append(message)

    def amend(self, message: str) -> None:
        self.messages.append(message)


class _FakeRepo:
    def __init__(self, store: str) -> None:
        self.store = store
        self.sessions: list[_FakeSession] = []

    def writable_session(self, branch: str) -> _FakeSession:
        assert branch == "ingest"
        session = _FakeSession(self.store)
        self.sessions.append(session)
        return session


def _read_committed_periods_from_zarr(store_path: Path, period_type: str, *, time_dim: str = "t") -> set[str]:
    _ = period_type
    if not store_path.exists():
        return set()
    ds = xr.open_zarr(store_path, consolidated=False)
    try:
        if time_dim not in ds.coords:
            return set()
        return {str(item)[:10] for item in ds[time_dim].values}
    finally:
        ds.close()


def test_orchestrator_uses_store_state_as_resume_truth(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    store_path = tmp_path / "streaming-store.zarr"
    repo = _FakeRepo(str(store_path))
    progress_updates: list[tuple[int | None, int | None, str | None]] = []
    cursor_saves: list[dict[str, Any]] = []

    monkeypatch.setattr(storage, "open_or_create_repository", lambda path: repo)
    monkeypatch.setattr(
        streaming_orchestrator,
        "read_committed_period_ids",
        lambda path, period_type, time_dim="t", **_: _read_committed_periods_from_zarr(
            path, period_type, time_dim=time_dim
        ),
    )
    monkeypatch.setattr(streaming_orchestrator, "is_store_empty", lambda path, **_: not path.exists())

    result = run_streaming_ingest_sync(
        plugin=_FakePlugin(),
        params={},
        bbox=[0.0, 0.0, 1.0, 1.0],
        start="2026-01-01",
        end="2026-01-03",
        store_path=store_path,
        period_type="daily",
        on_progress=lambda done, total, message: progress_updates.append((done, total, message)),
        save_cursor=lambda cursor: cursor_saves.append(cursor),
    )

    assert result.periods_written == 3
    assert store_path.exists()
    first = xr.open_zarr(store_path, consolidated=False)
    try:
        assert first["precip"].values[:, 0, 0].tolist() == [1.0, 2.0, 3.0]
    finally:
        first.close()
    import zarr

    root = zarr.open_group(store_path, mode="r")
    assert root.attrs["proj:code"] == "EPSG:4326"
    # Array order, (y, x) — see tests/test_geozarr_grid_metadata.py for why.
    assert root.attrs["spatial:dimensions"] == ["y", "x"]
    assert root.attrs["spatial:shape"] == [1, 1]
    # A 1x1 grid has no derivable cell size, so no affine is claimed for it.
    assert "spatial:transform" not in root.attrs

    run_streaming_ingest_sync(
        plugin=_FakePlugin(),
        params={},
        bbox=[0.0, 0.0, 1.0, 1.0],
        start="2026-01-01",
        end="2026-01-03",
        store_path=store_path,
        period_type="daily",
        on_progress=lambda done, total, message: progress_updates.append((done, total, message)),
        save_cursor=lambda cursor: cursor_saves.append(cursor),
    )

    second = xr.open_zarr(store_path, consolidated=False)
    try:
        assert second["precip"].values[:, 0, 0].tolist() == [1.0, 2.0, 3.0]
    finally:
        second.close()

    assert any(update[2] == "Wrote 2026-01-03" for update in progress_updates)
    assert cursor_saves[-1] == {"last_committed": "2026-01-03"}


class _TaggedPlugin(_FakePlugin):
    """Tags each fetched dataset so the test can count when the orchestrator closes it."""

    async def fetch_period(self, period_id: str, bbox: list[float], **params: Any) -> xr.Dataset:
        ds = await super().fetch_period(period_id, bbox, **params)
        ds["precip"].attrs["_test_tag"] = "plugin"  # the dataset's own attrs are not kept
        return ds


def test_orchestrator_closes_each_fetched_dataset(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Each period's dataset must be closed after it is written, so long backfills
    don't leak the open_rasterio / open_dataset handles backing it."""
    store_path = tmp_path / "close-store.zarr"
    repo = _FakeRepo(str(store_path))
    monkeypatch.setattr(storage, "open_or_create_repository", lambda path: repo)
    monkeypatch.setattr(
        streaming_orchestrator,
        "read_committed_period_ids",
        lambda path, period_type, time_dim="t", **_: _read_committed_periods_from_zarr(
            path, period_type, time_dim=time_dim
        ),
    )
    monkeypatch.setattr(streaming_orchestrator, "is_store_empty", lambda path, **_: not path.exists())

    real_close = xr.Dataset.close
    plugin_closes = {"n": 0}

    def counting_close(self: xr.Dataset) -> None:
        if "precip" in self and self["precip"].attrs.get("_test_tag") == "plugin":
            plugin_closes["n"] += 1
        real_close(self)

    monkeypatch.setattr(xr.Dataset, "close", counting_close)

    result = run_streaming_ingest_sync(
        plugin=_TaggedPlugin(),
        params={},
        bbox=[0.0, 0.0, 1.0, 1.0],
        start="2026-01-01",
        end="2026-01-03",
        store_path=store_path,
        period_type="daily",
    )

    assert result.periods_written == 3
    assert plugin_closes["n"] == 3  # exactly one close per written period


def test_orchestrator_infers_grid_when_plugin_has_no_probe(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """A plugin with no probe() and no concurrency attrs still ingests: the grid,
    CRS, and dtype are inferred from the first fetched period and the defaults apply."""
    store_path = tmp_path / "noprobe-store.zarr"
    repo = _FakeRepo(str(store_path))
    monkeypatch.setattr(storage, "open_or_create_repository", lambda path: repo)
    monkeypatch.setattr(
        streaming_orchestrator,
        "read_committed_period_ids",
        lambda path, period_type, time_dim="t", **_: _read_committed_periods_from_zarr(
            path, period_type, time_dim=time_dim
        ),
    )
    monkeypatch.setattr(streaming_orchestrator, "is_store_empty", lambda path, **_: not path.exists())

    result = run_streaming_ingest_sync(
        plugin=_NoProbePlugin(),
        params={},
        bbox=[0.0, 0.0, 1.0, 1.0],
        start="2026-01-01",
        end="2026-01-02",
        store_path=store_path,
        period_type="daily",
    )

    assert result.periods_written == 2
    ds = xr.open_zarr(store_path, consolidated=False)
    try:
        assert ds["precip"].values[:, 0, 0].tolist() == [1.0, 2.0]
    finally:
        ds.close()
    import zarr

    root = zarr.open_group(store_path, mode="r")
    assert root.attrs["proj:code"] == "EPSG:4326"


class _ProjectedNoProbePlugin(_NoProbePlugin):
    """No probe(), but declares a projected CRS via the `crs` class attribute.

    Emits UTM33 metres rather than the base fixture's toy (1, 0). A declared projected CRS is
    checked against the coordinates it claims to describe, so a store one metre from its own
    origin would — correctly — be treated as degrees mislabelled as UTM.
    """

    crs = 32633

    def fetch_period(self, period_id: str, bbox: list[float], **params: Any) -> xr.Dataset:
        _ = bbox, params
        value = float(period_id[-2:])
        return xr.Dataset(
            {"precip": (("t", "y", "x"), np.array([[[value]]], dtype=np.float32))},
            coords={"t": [np.datetime64(period_id, "D")], "y": [6_650_000.0], "x": [500_000.0]},
        )


def test_orchestrator_uses_plugin_crs_attr_as_inference_fallback(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A plugin can declare its CRS via the `crs` attribute instead of writing a
    probe() purely to set the projection: inference uses it as the fallback when the
    fetched data carries no CRS of its own."""
    store_path = tmp_path / "projected-store.zarr"
    repo = _FakeRepo(str(store_path))
    monkeypatch.setattr(storage, "open_or_create_repository", lambda path: repo)
    monkeypatch.setattr(
        streaming_orchestrator,
        "read_committed_period_ids",
        lambda path, period_type, time_dim="t", **_: _read_committed_periods_from_zarr(
            path, period_type, time_dim=time_dim
        ),
    )
    monkeypatch.setattr(streaming_orchestrator, "is_store_empty", lambda path, **_: not path.exists())

    run_streaming_ingest_sync(
        plugin=_ProjectedNoProbePlugin(),
        params={},
        bbox=[0.0, 0.0, 1.0, 1.0],
        start="2026-01-01",
        end="2026-01-02",
        store_path=store_path,
        period_type="daily",
    )

    import zarr

    root = zarr.open_group(store_path, mode="r")
    assert root.attrs["proj:code"] == "EPSG:32633"


class _PlaceholderAttrsPlugin(_FakePlugin):
    """Emits a placeholder standard name, as GRIB leaves behind, and another spelling of the template's units."""

    async def fetch_period(self, period_id: str, bbox: list[float], **params: Any) -> xr.Dataset:
        ds = await super().fetch_period(period_id, bbox, **params)
        ds["precip"].attrs.update({"units": "mm/day", "standard_name": "unknown"})
        return ds


def test_orchestrator_stamps_cf_attrs_from_template(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """The template is authoritative: its CF fields overwrite placeholder source attrs (#280).

    The source variable arrives with ``units='mm/day'`` and a placeholder
    ``standard_name='unknown'``; the template declares ``mm/d`` and the real standard name,
    which must win on disk so xclim-style unit checks pass.
    """
    store_path = tmp_path / "streaming-store.zarr"
    repo = _FakeRepo(str(store_path))

    monkeypatch.setattr(storage, "open_or_create_repository", lambda path: repo)
    monkeypatch.setattr(
        streaming_orchestrator,
        "read_committed_period_ids",
        lambda path, period_type, time_dim="t", **_: _read_committed_periods_from_zarr(
            path, period_type, time_dim=time_dim
        ),
    )
    monkeypatch.setattr(streaming_orchestrator, "is_store_empty", lambda path, **_: not path.exists())

    run_streaming_ingest_sync(
        plugin=_PlaceholderAttrsPlugin(),
        params={},
        dataset={
            "units": "mm/d",
            "standard_name": "lwe_precipitation_rate",
            "cell_methods": "time: mean",
        },
        bbox=[0.0, 0.0, 1.0, 1.0],
        start="2026-01-01",
        end="2026-01-03",
        store_path=store_path,
        period_type="daily",
    )

    written = xr.open_zarr(store_path, consolidated=False)
    try:
        attrs = written["precip"].attrs
        assert attrs.get("units") == "mm/d"  # the template's spelling
        assert attrs.get("standard_name") == "lwe_precipitation_rate"  # overrides 'unknown'
        assert attrs.get("cell_methods") == "time: mean"
    finally:
        written.close()


class _WithQualityPlugin(_FakePlugin):
    """Emits the data variable and a quality flag that carries its own CF labels."""

    async def fetch_period(self, period_id: str, bbox: list[float], **params: Any) -> xr.Dataset:
        ds = await super().fetch_period(period_id, bbox, **params)
        ds["precip"].attrs["units"] = "mm/d"
        ds["quality"] = ds["precip"].copy(deep=True)
        ds["quality"].attrs = {"long_name": "Retrieval quality", "standard_name": "status_flag"}
        return ds


def test_orchestrator_stamps_the_template_on_its_variable_only(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """The template describes its `variable`; another variable in the store keeps its labels."""
    store_path = tmp_path / "streaming-store.zarr"
    repo = _FakeRepo(str(store_path))

    monkeypatch.setattr(storage, "open_or_create_repository", lambda path: repo)
    monkeypatch.setattr(
        streaming_orchestrator,
        "read_committed_period_ids",
        lambda path, period_type, time_dim="t", **_: _read_committed_periods_from_zarr(
            path, period_type, time_dim=time_dim
        ),
    )
    monkeypatch.setattr(streaming_orchestrator, "is_store_empty", lambda path, **_: not path.exists())

    run_streaming_ingest_sync(
        plugin=_WithQualityPlugin(),
        params={},
        dataset={
            "variable": "precip",
            "name": "Precipitation rate",
            "description": "Daily precipitation.",
            "units": "mm/d",
            "standard_name": None,
        },
        bbox=[0.0, 0.0, 1.0, 1.0],
        start="2026-01-01",
        end="2026-01-03",
        store_path=store_path,
        period_type="daily",
    )

    written = xr.open_zarr(store_path, consolidated=False)
    try:
        assert written["precip"].attrs.get("long_name") == "Precipitation rate"
        quality = written["quality"].attrs
        assert quality.get("long_name") == "Retrieval quality"
        assert quality.get("standard_name") == "status_flag"
        assert "units" not in quality
    finally:
        written.close()


def test_orchestrator_refuses_destructive_first_write_when_existing_store_is_not_empty(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    store_path = tmp_path / "streaming-store.zarr"
    store_path.mkdir()
    repo = _FakeRepo(str(store_path))

    monkeypatch.setattr(storage, "open_or_create_repository", lambda path: repo)
    monkeypatch.setattr(
        streaming_orchestrator, "read_committed_period_ids", lambda path, period_type, time_dim="t", **_: set()
    )
    monkeypatch.setattr(streaming_orchestrator, "is_store_empty", lambda path, **_: False)

    with pytest.raises(RuntimeError, match="committed periods could not be read"):
        run_streaming_ingest_sync(
            plugin=_FakePlugin(),
            params={},
            bbox=[0.0, 0.0, 1.0, 1.0],
            start="2026-01-01",
            end="2026-01-03",
            store_path=store_path,
            period_type="daily",
        )


def test_orchestrator_normalizes_invalid_plugin_batching_and_concurrency(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    class _InvalidPlugin(_FakePlugin):
        max_concurrency = 0
        commit_batch_size = 0

    store_path = tmp_path / "streaming-store.zarr"
    repo = _FakeRepo(str(store_path))
    cursor_saves: list[dict[str, Any]] = []

    monkeypatch.setattr(storage, "open_or_create_repository", lambda path: repo)
    monkeypatch.setattr(
        streaming_orchestrator,
        "read_committed_period_ids",
        lambda path, period_type, time_dim="t", **_: _read_committed_periods_from_zarr(
            path, period_type, time_dim=time_dim
        ),
    )
    monkeypatch.setattr(streaming_orchestrator, "is_store_empty", lambda path, **_: not path.exists())

    result = run_streaming_ingest_sync(
        plugin=_InvalidPlugin(),
        params={},
        bbox=[0.0, 0.0, 1.0, 1.0],
        start="2026-01-01",
        end="2026-01-03",
        store_path=store_path,
        period_type="daily",
        save_cursor=lambda cursor: cursor_saves.append(cursor),
    )

    assert result.periods_written == 3
    assert cursor_saves[-1] == {"last_committed": "2026-01-03"}


def test_orchestrator_does_not_skip_uncommitted_gaps_before_cursor(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    store_path = tmp_path / "streaming-store.zarr"
    repo = _FakeRepo(str(store_path))

    existing = xr.Dataset(
        {"precip": (("t", "y", "x"), np.array([[[2.0]]], dtype=np.float32))},
        coords={"t": [np.datetime64("2026-01-02", "D")], "y": [0.0], "x": [1.0]},
    )
    existing.to_zarr(store_path, mode="w", zarr_format=3)

    monkeypatch.setattr(storage, "open_or_create_repository", lambda path: repo)
    monkeypatch.setattr(
        streaming_orchestrator,
        "read_committed_period_ids",
        lambda path, period_type, time_dim="t", **_: {"2026-01-02"},
    )
    monkeypatch.setattr(streaming_orchestrator, "is_store_empty", lambda path, **_: False)

    result = run_streaming_ingest_sync(
        plugin=_FakePlugin(),
        params={},
        bbox=[0.0, 0.0, 1.0, 1.0],
        start="2026-01-01",
        end="2026-01-03",
        store_path=store_path,
        period_type="daily",
    )

    assert result.periods_written == 2
    ds = xr.open_zarr(store_path, consolidated=False)
    try:
        assert {str(item)[:10] for item in ds["t"].values} == {"2026-01-01", "2026-01-02", "2026-01-03"}
    finally:
        ds.close()


def test_orchestrator_rejects_spatial_shape_changes_across_appends(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.setattr(storage, "open_or_create_repository", lambda path: _FakeRepo(str(path)))
    monkeypatch.setattr(
        streaming_orchestrator, "read_committed_period_ids", lambda path, period_type, time_dim="t", **_: set()
    )
    monkeypatch.setattr(streaming_orchestrator, "is_store_empty", lambda path, **_: not path.exists())

    # A grid of the same size moved along x would be stored under the first period's x.
    for plugin, message in ((_ShapeMismatchPlugin(), "has spatial shape"), (_ShiftedGridPlugin(), "'x' coordinates")):
        store_path = tmp_path / f"{type(plugin).__name__}.zarr"
        with pytest.raises(RuntimeError, match=message):
            run_streaming_ingest_sync(
                plugin=plugin,
                params={},
                bbox=[0.0, 0.0, 1.0, 1.0],
                start="2026-01-01",
                end="2026-01-03",
                store_path=store_path,
                period_type="daily",
            )


def test_orchestrator_writes_and_reads_through_real_icechunk_repo(tmp_path: Path) -> None:
    store_path = tmp_path / "streaming-store.icechunk"

    result = run_streaming_ingest_sync(
        plugin=_FakePlugin(),
        params={},
        bbox=[0.0, 0.0, 1.0, 1.0],
        start="2026-01-01",
        end="2026-01-03",
        store_path=store_path,
        period_type="daily",
    )

    assert result.periods_written == 3
    assert store_path.exists()

    storage = icechunk.local_filesystem_storage(str(store_path))
    repo = icechunk.Repository.open(storage)
    session = repo.readonly_session("ingest")
    ds = xr.open_zarr(session.store)
    try:
        assert ds["precip"].values[:, 0, 0].tolist() == [1.0, 2.0, 3.0]
        assert {str(item)[:10] for item in ds["t"].values} == {"2026-01-01", "2026-01-02", "2026-01-03"}
    finally:
        ds.close()

    rerun = run_streaming_ingest_sync(
        plugin=_FakePlugin(),
        params={},
        bbox=[0.0, 0.0, 1.0, 1.0],
        start="2026-01-01",
        end="2026-01-03",
        store_path=store_path,
        period_type="daily",
    )

    assert rerun.periods_written == 0


@pytest.mark.parametrize(
    ("fault", "diagnostic"),
    [
        ("wrong-period", "has 't' period '2026-01-01', expected 2026-01-02"),
        ("multiple-times", "has more than one 't' value: ['2026-01-01', '2026-01-02']"),
        ("object-times", "has more than one 't' value: (could not format sample values)"),
        ("missing-time", "has no 't' coordinate; got coordinates "),
        ("wrong-dimensions", "has 't' along dimensions ('t', 'band'), expected ('t',)"),
        ("empty-time", "has no values in its 't' coordinate, expected one"),
    ],
)
def test_orchestrator_keeps_committed_icechunk_prefix_when_plugin_returns_wrong_time(
    tmp_path: Path, fault: str, diagnostic: str
) -> None:
    class FaultyPlugin(_FakePlugin):
        async def fetch_period(self, period_id: str, bbox: list[float], **params: Any) -> xr.Dataset:
            ds = await super().fetch_period(period_id, bbox, **params)
            if period_id != "2026-01-02":
                return ds
            if fault == "missing-time":
                return ds.drop_vars("t")
            if fault == "wrong-dimensions":
                result = ds.drop_vars("t").assign_coords(t=(("t", "band"), ds.coords["t"].to_numpy()[:, None]))
                assert result.coords["t"].dims == ("t", "band") and result.coords["t"].size == 1
                return result
            if fault == "empty-time":
                return ds.isel(t=slice(0, 0))
            wrong = ds.assign_coords(t=[np.datetime64("2026-01-01", "D")])
            if fault in {"multiple-times", "object-times"}:
                result = xr.concat([wrong, ds], dim="t")
                if fault == "object-times":
                    result = result.assign_coords(t=("t", np.array(["first", "second"], dtype=object)))
                    assert result.coords["t"].dtype.kind == "O"
                return result
            return wrong

    store_path = tmp_path / "streaming-store.icechunk"

    def run(plugin: _FakePlugin, periods: list[str] | None = None) -> int:
        return run_streaming_ingest_sync(
            plugin=plugin,
            params={},
            bbox=[0.0, 0.0, 1.0, 1.0],
            start="2026-01-01",
            end="2026-01-03",
            periods=periods,
            store_path=store_path,
            period_type="daily",
        ).periods_written

    assert run(_FakePlugin(), ["2026-01-01"]) == 1
    storage = icechunk.local_filesystem_storage(str(store_path))
    before = icechunk.Repository.open(storage).lookup_branch("ingest")
    with pytest.raises(RuntimeError, match=re.escape(f"Fetched dataset for 2026-01-02 {diagnostic}")):
        run(FaultyPlugin())
    repo = icechunk.Repository.open(storage)
    assert repo.lookup_branch("ingest") == before
    with xr.open_zarr(repo.readonly_session("ingest").store) as ds:
        assert [str(item)[:10] for item in ds["t"].values] == ["2026-01-01"]
        assert ds["precip"].values[:, 0, 0].tolist() == [1.0]

    assert run(_FakePlugin()) == 2
    repo = icechunk.Repository.open(storage)
    with xr.open_zarr(repo.readonly_session("ingest").store) as ds:
        assert [str(item)[:10] for item in ds["t"].values] == ["2026-01-01", "2026-01-02", "2026-01-03"]
        assert ds["precip"].values[:, 0, 0].tolist() == [1.0, 2.0, 3.0]
    assert run(_FakePlugin()) == 0


def test_orchestrator_requires_an_explicit_ordinal_coordinate(tmp_path: Path) -> None:
    class OrdinalPlugin:
        time_dim = "ordinal"

        def __init__(self, explicit_coordinate: bool) -> None:
            self.explicit_coordinate = explicit_coordinate

        async def periods(self, start: str, end: str) -> list[str]:
            return ["0"]

        async def fetch_period(self, period_id: str, bbox: list[float], **params: Any) -> xr.Dataset:
            dataset = xr.Dataset(
                {"precip": (("ordinal", "y", "x"), np.ones((1, 1, 1), dtype=np.float32))},
                coords={"y": [0.0], "x": [1.0]},
            )
            return dataset.assign_coords(ordinal=[0]) if self.explicit_coordinate else dataset

    store_path = tmp_path / "ordinal-store.icechunk"

    def run(explicit_coordinate: bool) -> int:
        return run_streaming_ingest_sync(
            plugin=OrdinalPlugin(explicit_coordinate),
            params={},
            bbox=[0.0, 0.0, 1.0, 1.0],
            start="0",
            end="0",
            store_path=store_path,
            period_type="climatology",
        ).periods_written

    # Xarray can synthesize [0] for an unlabeled dimension on lookup, but a
    # later resume needs the explicitly stored axis to recover the period ID.
    with pytest.raises(RuntimeError, match="has no 'ordinal' coordinate"):
        run(False)
    assert run(True) == 1
    assert run(True) == 0


class _UnpublishedTailPlugin(_FakePlugin):
    """2026-01-02 and 03 are a real gap; the newest two days are listed empty until ``published``."""

    def __init__(self, dtype: str, missing: float) -> None:
        self.dtype = dtype
        self.missing = missing
        self.published = False
        self.fails_on: str | None = None
        self.commit_batch_size = 1

    async def periods(self, start: str, end: str) -> list[str]:
        return [f"2026-01-0{day}" for day in range(1, 7)]

    async def fetch_period(self, period_id: str, bbox: list[float], **params: Any) -> xr.Dataset:
        if period_id == self.fails_on:
            raise OSError(f"connection lost fetching {period_id}")
        ds = await super().fetch_period(period_id, bbox, **params)
        ds["precip"] = ds["precip"].astype(self.dtype)
        ds["precip"].encoding["_FillValue"] = self.missing
        if period_id in ("2026-01-02", "2026-01-03") or (period_id >= "2026-01-05" and not self.published):
            ds["precip"][:] = self.missing
        return ds


@pytest.mark.parametrize(("dtype", "missing"), [("float32", np.nan), ("uint8", 255)])
def test_orchestrator_refuses_empty_periods_at_the_end_of_a_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, dtype: str, missing: float
) -> None:
    """Empty periods at the end are fetched again by the next sync; a gap before data is written (CLIM-1878).
    The statistics, written every three periods here and with the last, cover every period kept."""
    monkeypatch.setattr(streaming_orchestrator, "_SUMMARY_WRITE_PERIODS", 3)
    store_path = tmp_path / "streaming-store.icechunk"
    plugin = _UnpublishedTailPlugin(dtype, missing)

    def sync() -> list[str]:
        return run_streaming_ingest_sync(
            plugin=plugin,
            params={},
            bbox=[0.0, 0.0, 1.0, 1.0],
            start="2026-01-01",
            end="2026-01-06",
            store_path=store_path,
            period_type="daily",
        ).held_back

    def committed() -> tuple[list[str], list[float]]:
        repo = icechunk.Repository.open(icechunk.local_filesystem_storage(str(store_path)))
        store = repo.readonly_session("ingest").store
        with xr.open_zarr(store) as ds, xr.open_zarr(store, group=STATISTICS) as statistics:
            dates = [str(t)[:10] for t in ds["t"].values]
            assert [str(t)[:10] for t in statistics["t"].values] == dates
            assert not np.isnan(statistics["count"].values).any()
            return dates, ds["precip"].values[:, 0, 0].tolist()

    # Committed in batches of two, the gap 2026-01-02 and 03 is committed before 2026-01-04, the
    # period with data after it. A run that fails before 2026-01-04 is committed resets to before
    # the gap, rather than ending on it.
    plugin.commit_batch_size = 2
    plugin.fails_on = "2026-01-05"
    with pytest.raises(OSError, match="connection lost"):
        sync()
    assert committed()[0] == ["2026-01-01"]

    # A run that fails after committing the empty 2026-01-05 does not keep it either.
    plugin.fails_on = "2026-01-06"
    with pytest.raises(OSError, match="connection lost"):
        sync()
    assert committed()[0] == ["2026-01-01", "2026-01-02", "2026-01-03", "2026-01-04"]

    plugin.fails_on = None
    assert sync() == ["2026-01-05", "2026-01-06"]
    assert committed()[0] == ["2026-01-01", "2026-01-02", "2026-01-03", "2026-01-04"]

    plugin.published = True
    assert sync() == []
    np.testing.assert_array_equal(committed()[1], [1, missing, missing, 4, 5, 6])


def test_orchestrator_resume_supports_custom_time_dimension(tmp_path: Path) -> None:
    store_path = tmp_path / "streaming-store-custom-time.icechunk"

    first = run_streaming_ingest_sync(
        plugin=_CustomTimeDimPlugin(),
        params={},
        bbox=[0.0, 0.0, 1.0, 1.0],
        start="2026-01-01",
        end="2026-01-03",
        store_path=store_path,
        period_type="daily",
    )
    assert first.periods_written == 3

    rerun = run_streaming_ingest_sync(
        plugin=_CustomTimeDimPlugin(),
        params={},
        bbox=[0.0, 0.0, 1.0, 1.0],
        start="2026-01-01",
        end="2026-01-03",
        store_path=store_path,
        period_type="daily",
    )
    assert rerun.periods_written == 0


class _DailyGridPlugin(_FakePlugin):
    """One 2x2 grid per day, with its CRS in `spatial_ref` as the built-in plugins return it."""

    async def periods(self, start: str, end: str) -> list[str]:
        days = np.arange(np.datetime64(start, "D"), np.datetime64(end, "D") + 1)
        return [str(day) for day in days]

    async def fetch_period(self, period_id: str, bbox: list[float], **params: Any) -> xr.Dataset:
        _ = bbox, params
        value = float(period_id[-2:])
        return xr.Dataset(
            {"t2m": (("t", "y", "x"), np.full((1, 2, 2), value, dtype=np.float32))},
            coords={"t": [np.datetime64(period_id, "D")], "y": [1.5, 0.5], "x": [0.5, 1.5]},
        ).rio.write_crs("EPSG:4326")


def test_sync_append_keeps_spatial_ref_a_coordinate(tmp_path: Path) -> None:
    """An append to a normalised flat store keeps `spatial_ref` a coordinate.

    _maybe_build_pyramid normalises the store as a sync does; a 2x2 grid is far below the
    pyramid threshold, so the store stays flat.
    """
    import zarr

    from open_geo_service.ingestions import services

    store_path = tmp_path / "flat-store.icechunk"

    def ingest(start: str, end: str) -> None:
        run_streaming_ingest_sync(
            plugin=_DailyGridPlugin(),
            params={},
            bbox=[0.0, 0.0, 2.0, 2.0],
            start=start,
            end=end,
            store_path=store_path,
            period_type="daily",
        )
        assert services._maybe_build_pyramid(store_path, {}).completed

    ingest("2026-01-01", "2026-01-02")
    ingest("2026-01-03", "2026-01-03")

    store = (
        icechunk.Repository.open(icechunk.local_filesystem_storage(str(store_path))).readonly_session("ingest").store
    )
    root = zarr.open_group(store, mode="r")
    assert root.attrs.get("coordinates") == "spatial_ref"
    # GDAL's raster view finds a flat store's CRS only through its data array (CLIM-2127), and
    # opens it directly only while it is the one array of two or more dimensions (CLIM-2087).
    assert root["t2m"].attrs.get("grid_mapping") == "spatial_ref"
    assert [name for name, array in root.arrays() if array.ndim >= 2] == ["t2m"]
    ds = xr.open_zarr(store, zarr_format=3)
    try:
        assert list(ds.data_vars) == ["t2m"]
        assert "spatial_ref" in ds.coords
        assert ds["t2m"].values[:, 0, 0].tolist() == [1.0, 2.0, 3.0]
    finally:
        ds.close()
