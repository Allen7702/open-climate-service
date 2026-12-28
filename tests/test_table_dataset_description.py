"""A table dataset's licence and providers from its sources, its STAC collection, README and page (CLIM-1555)."""

from __future__ import annotations

import hashlib
import io
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import jsonschema
import pyarrow.parquet as pq
import pytest
from fastapi.testclient import TestClient

from open_geo_service import storage
from open_geo_service.data_registry.services import datasets as registry_datasets
from open_geo_service.features import templates as feature_templates
from open_geo_service.ingestions import access
from open_geo_service.ingestions.schemas import ArtifactProvenance
from open_geo_service.tables import schemas, store
from tests.test_table_datasets import _row, stores  # noqa: F401  # pyright: ignore[reportUnusedImport]  (autouse)

PRECIP = {
    "id": "precip",
    "name": "Precipitation",
    "source": "CHIRPS3",
    "source_url": "https://www.chc.ucsb.edu/data/chirps3",
    "license": "CC-BY-4.0",
    "providers": [{"name": "UCSB Climate Hazards Center", "url": "https://www.chc.ucsb.edu/data/chirps"}],
}
COPERNICUS_LICENCE = "https://apps.ecmwf.int/datasets/licences/copernicus/"
TEMPERATURE = {
    "id": "temperature",
    "name": "Temperature",
    "license": {"name": "Licence to Use Copernicus Products", "url": COPERNICUS_LICENCE},
    "providers": [{"name": "ECMWF", "url": "https://www.ecmwf.int"}],
}
DISTRICTS = {
    "id": "districts",
    "name": "Districts",
    "license": "ODbL-1.0",
    "providers": [{"name": "Overture Maps", "url": "https://overturemaps.org", "roles": ["producer", "licensor"]}],
}


@pytest.fixture(autouse=True)
def templates(monkeypatch: pytest.MonkeyPatch) -> None:
    rasters = {template["id"]: template for template in (PRECIP, TEMPERATURE)}
    monkeypatch.setattr(registry_datasets, "get_dataset", lambda dataset_id: rasters.get(dataset_id))
    monkeypatch.setattr(
        feature_templates, "get_feature_template", lambda dataset_id: DISTRICTS if dataset_id == "districts" else None
    )


def _computed(*inputs: str, dataset_id: str = "precip_districts", publish: bool = True) -> Any:
    """A table written by a job that read *inputs*, two months of values for both districts."""
    provenance = ArtifactProvenance(
        producer_job_id="job-1",
        execution={"process_sha256": "f" * 64, "sources": [{"collection_id": input_id} for input_id in inputs]},
    )
    rows = [
        _row(feature, value, period_start=period, unit="mm", coverage=1.0, feature_name=f"District {feature}")
        for feature, period, value in (
            ("D1", "2026-01-01", 10.0),
            ("D1", "2026-02-01", 12.0),
            ("D2", "2026-01-01", 20.0),
            ("D2", "2026-02-01", 22.0),
        )
    ]
    return store.write_rows(
        dataset_id=dataset_id,
        collection_id="districts",
        rows=rows,
        dataset_name="Precipitation by district",
        period_type="monthly",
        written_at=datetime(2026, 3, 1, tzinfo=UTC),
        provenance=provenance,
        publish=publish,
    )


def _listed(client: TestClient, dataset_id: str = "precip_districts") -> dict[str, Any]:
    return next(item for item in client.get("/datasets").json()["items"] if item["dataset_id"] == dataset_id)


def test_a_computed_table_takes_the_licences_and_providers_of_its_sources(client: TestClient) -> None:
    """The boundaries count: each row names a feature, so their licence binds the table too."""
    _computed("precip", "districts")

    listed = _listed(client)
    assert listed["license"] == "CC-BY-4.0 AND ODbL-1.0"
    assert listed["license_url"] is None
    assert listed["source"] == "CHIRPS3, Overture Maps"
    assert [provider["name"] for provider in listed["providers"]] == ["UCSB Climate Hazards Center", "Overture Maps"]
    assert listed["providers"][1]["roles"] == ["producer", "licensor"]


def test_one_source_licence_is_the_tables_licence(client: TestClient) -> None:
    _computed("precip")
    listed = _listed(client)
    assert listed["license"] == "CC-BY-4.0"
    assert [provider["name"] for provider in listed["providers"]] == ["UCSB Climate Hazards Center"]


def test_a_source_licence_without_an_spdx_identifier_makes_the_table_other_and_links_it(client: TestClient) -> None:
    _computed("temperature", "districts")

    assert _listed(client)["license"] == "other"
    collection = client.get("/stac/tables/precip_districts/collection.json").json()
    assert collection["license"] == "other"
    assert [link["href"] for link in collection["links"] if link["rel"] == "license"] == [
        COPERNICUS_LICENCE,
        "https://spdx.org/licenses/ODbL-1.0.html",
    ]


def test_a_source_that_declares_no_licence_leaves_the_table_undeclared(client: TestClient) -> None:
    _computed("unknown_raster", "districts")
    assert _listed(client)["license"] == "other"


def test_a_derived_source_without_a_licence_is_followed_to_the_datasets_it_was_computed_from(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """As `via` links are: a workflow output whose template declares no licence takes its inputs'."""
    from open_geo_service.ingestions import services as ingestion_services

    normal = _computed("precip", dataset_id="precip_normal")
    real = ingestion_services.recorded_inputs
    monkeypatch.setattr(
        ingestion_services,
        "recorded_inputs",
        lambda record: [{"collection_id": "precip"}] if record.artifact_id == normal.artifact_id else real(record),
    )
    _computed("precip_normal", "districts")

    assert _listed(client)["license"] == "CC-BY-4.0 AND ODbL-1.0"


def test_the_stac_collection_describes_the_table_and_meets_the_portolan_schema(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A public instance: Portolan asks for the host's address, which only configuration knows.
    monkeypatch.setenv("GEOSERVICE_BASE_URL", "http://testserver")
    record = _computed("precip", "districts")

    catalog = client.get("/stac/tables/catalog.json").json()
    assert "./precip_districts/collection.json" in [link["href"] for link in catalog["links"] if link["rel"] == "child"]
    assert {
        "rel": "stac",
        "href": "/stac/tables/precip_districts/collection.json",
        "title": "STAC collection",
    } in _listed(client)["links"]

    collection = client.get("/stac/tables/precip_districts/collection.json").json()
    # STAC and Portolan take an SPDX identifier or `other`, not an expression: `other`, and a link to each.
    assert collection["license"] == "other"
    assert [(link["href"], link["title"]) for link in collection["links"] if link["rel"] == "license"] == [
        ("https://spdx.org/licenses/CC-BY-4.0.html", "CC-BY-4.0"),
        ("https://spdx.org/licenses/ODbL-1.0.html", "ODbL-1.0"),
    ]
    assert collection["extent"]["spatial"]["bbox"] == [[30.0, -2.0, 32.0, 0.0]]
    assert collection["extent"]["temporal"]["interval"] == [["2026-01-01T00:00:00Z", "2026-02-01T00:00:00Z"]]
    assert collection["table:row_count"] == 4
    columns = {column["name"]: column for column in collection["table:columns"]}
    assert list(columns) == store.schema_of(record).names
    assert all(column["description"] and column["type"] for column in columns.values())
    assert columns["value"]["unit"] == "mm"
    assert columns["period_start"]["type"] == "date32[day]"
    # What each column is, in standard fields alone, so a client needs no column names: the key,
    # the period column, and the columns as a datacube's dimensions and variables.
    assert collection["table:primary_key"] == list(store.schema_of(record).key)
    assert collection["table:primary_datetime"] == "period_start"
    dimensions = collection["cube:dimensions"]
    assert {name: dimension["type"] for name, dimension in dimensions.items()} == {
        "feature_id": "geometry",
        "period_start": "temporal",
        "collection_id": "other",
        "reducer": "other",
    }
    assert dimensions["feature_id"]["bbox"] == [30.0, -2.0, 32.0, 0.0]
    # The step names the periods: `P1M`, so `2026-01`, as the rows route names them.
    assert (dimensions["period_start"]["extent"], dimensions["period_start"]["step"]) == (
        ["2026-01-01T00:00:00Z", "2026-02-01T00:00:00Z"],
        "P1M",
    )
    assert (dimensions["collection_id"]["values"], dimensions["reducer"]["values"]) == (["districts"], ["mean"])
    variables = collection["cube:variables"]
    assert {name for name, variable in variables.items() if variable["type"] == "data"} == {"value"}
    assert variables["value"]["unit"] == "mm" and variables["value"]["dimensions"] == list(dimensions)
    assert variables["feature_name"] == {**variables["feature_name"], "type": "auxiliary", "dimensions": ["feature_id"]}
    assert set(variables) == set(columns) - set(dimensions)
    assert "ogs:" not in json.dumps(collection)

    # Drawn over its features: no source raster is published, so the default colours, and the
    # thumbnail the write drew.
    assert (
        collection["renders"]["default"]["assets"] == ["data"]
        and "colormap_name" not in collection["renders"]["default"]
    )
    assert collection["assets"]["thumbnail"]["roles"] == ["thumbnail"]

    data = collection["assets"]["data"]
    assert data["href"] == f"./{Path(record.asset_paths[0]).name}", "the file beside the collection"
    assert data["roles"] == ["data"]
    assert data["description"]
    # The checksum recorded as the file was written, of the bytes served.
    served = storage.read(record.asset_paths[0])
    assert data["file:size"] == len(served)
    assert data["file:checksum"] == record.data_checksum == "1220" + hashlib.sha256(served).hexdigest()

    links = collection["links"]
    # Only the published input: `precip` has a template but no collection, so a link would not resolve.
    assert [link["href"] for link in links if link["rel"] == "derived_from"] == [
        "../../vectors/districts/collection.json",
    ]
    # The feature collection the rows report on is `related`, whether or not they were computed from
    # it; rows not computed from their features, as a template's, name no input.
    assert [link["href"] for link in links if link["rel"] == "related"] == ["../../vectors/districts/collection.json"]
    _computed("precip", dataset_id="precip_rows")
    reported = client.get("/stac/tables/precip_rows/collection.json").json()["links"]
    assert [
        (link["rel"], link["href"], link["title"]) for link in reported if link["rel"] in {"related", "derived_from"}
    ] == [
        ("related", "../../vectors/districts/collection.json", "districts"),
    ]
    assert [link["href"] for link in links if link["rel"] == "via"] == [PRECIP["source_url"]]
    assert {link["rel"] for link in links} >= {"root", "parent", "describedby", "agents"}
    assert [(provider["name"], provider.get("roles")) for provider in collection["providers"]] == [
        ("UCSB Climate Hazards Center", ["producer"]),
        ("Overture Maps", ["producer", "licensor"]),
        ("Open Geo Service", ["processor", "host"]),
    ]

    # Over https, as an instance is served: Portolan refuses an http asset href without an https alternate.
    served = (
        TestClient(client.app, base_url="https://testserver")
        .get("/stac/tables/precip_districts/collection.json")
        .json()
    )
    schemas = Path(__file__).parent / "data"
    jsonschema.validate(served, json.loads((schemas / "portolan_v0.3.0.json").read_text()))
    jsonschema.validate(served, json.loads((schemas / "stac_processing_v1.3.0.json").read_text()))
    jsonschema.validate(served, json.loads((schemas / "stac_table_v1.4.0.json").read_text()))
    jsonschema.validate(served, json.loads((schemas / "stac_datacube_v2.3.0.json").read_text()))


def test_the_data_asset_serves_the_tables_file(client: TestClient) -> None:
    _computed("precip")
    response = client.get("/tables/precip_districts/data.parquet")
    assert response.status_code == 200
    assert pq.read_table(io.BytesIO(response.content)).num_rows == 4
    assert client.head("/tables/precip_districts/data.parquet").status_code == 200
    assert client.get("/tables/nothing/data.parquet").status_code == 404


def test_the_readme_documents_the_columns_and_joins_the_table_to_its_features(client: TestClient) -> None:
    _computed("precip", "districts")

    readme = client.get("/stac/tables/precip_districts/README.md").text
    assert "- CC-BY-4.0\n- ODbL-1.0" in readme
    assert "Monthly periods from 2026-01 to 2026-02." in readme
    assert "| `value` | double |" in readme
    # The features' file in the catalog, relative to the table's folder.
    assert "JOIN '../../vectors/districts/districts." in readme
    assert """ON t."collection_id" = 'districts'""" in readme
    assert 'CAST(f."orgUnitCode" AS VARCHAR) = t."feature_id"' in readme

    agents = client.get("/stac/tables/precip_districts/AGENTS.md").text
    assert "The data is one Parquet file: ./" in agents and "/tables/precip_districts/rows" in agents
    assert "## [Tables](./tables/catalog.json)" in client.get("/stac/README.md").text


def test_a_computed_tables_collection_and_links_say_how_to_read_it(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Over a restricted feature collection, no thumbnail draws geometry the table's readers may not read.
    with monkeypatch.context() as patch:
        patch.setattr(access, "restricted_datasets", lambda: {"districts": access.DatasetAccess(mode="restricted")})
        _computed("precip", dataset_id="precip_hidden")
    assert client.get("/datasets/precip_hidden/thumbnail.png").status_code == 404
    _computed("precip", "districts")

    # The page reads its size, and that the map draws it, from STAC; it links its rows under Access.
    collection = client.get("/stac/tables/precip_districts/collection.json").json()
    assert collection["table:row_count"] == 4 and "default" in collection["renders"]
    assert client.get("/datasets/precip_districts/thumbnail.png").headers["content-type"] == "image/png"
    links = {link["title"]: link["href"] for link in client.get("/datasets/precip_districts").json()["links"]}
    assert links["Rows (CSV)"] == "/tables/precip_districts/rows?format=csv"
    assert links["Rows (JSON)"] == "/tables/precip_districts/rows"
    # No template to take prose from: what it holds and what it was computed from, as in STAC.
    description = (
        "Precipitation by district: values per feature and monthly period, computed from Precipitation and Districts."
    )
    assert collection["description"] == description

    rows = client.get("/tables/precip_districts/rows", params={"feature": "D2"}).json()["items"]
    assert [(row["feature_id"], row["period"], row["value"]) for row in rows] == [
        ("D2", "2026-01", 20.0),
        ("D2", "2026-02", 22.0),
    ]


def test_rows_computed_from_other_datasets_are_refused() -> None:
    """The record keeps the latest write's sources only, so the stored rows would lose theirs."""
    _computed("precip", "districts")
    with pytest.raises(ValueError, match=r"was computed from \['districts', 'precip'\]"):
        _computed("temperature", "districts")
    _computed("precip", "districts")


def test_a_dry_run_refuses_rows_computed_from_other_datasets() -> None:
    """The dry run gives the delivery's verdict, so it refuses the source change the write would."""
    from open_geo_service.exports.delivery import JobDeliveryContext
    from open_geo_service.exports.table import plugin
    from tests.test_table_datasets import _MAPPING, _cube

    _computed("precip", "districts")
    rendered = plugin.render(_cube([1.0, 2.0]), plugin.validate_mapping(dict(_MAPPING)))
    context = JobDeliveryContext(
        source_job_id="job-2",
        source_provenance={"sources": [{"collection_id": "temperature"}, {"collection_id": "districts"}]},
    )
    report = plugin.send(rendered.content, "tables", dry_run=True, context=context)
    assert report.outcome == "rejected" and report.ignored == 2
    assert report.message is not None and "was computed from ['districts', 'precip']" in report.message


STATION_SCHEMA = """
- id: station_daily
  name: Daily station observations
  columns:
    - {name: station, type: string, required: true, nullable: false, description: Id of the station.}
    - {name: day, type: date, required: true, nullable: false, represents: period_start, description: Day observed.}
    - {name: rainfall, type: double, unit: mm, represents: value, description: Rainfall over the day.}
    - {name: gauges, type: int32, description: Gauges read.}
    - {name: reading, type: double, represents: value, description: Reading of the station's other gauge.}
    - {name: unit, type: string, description: Unit of the reading.}
  key: [station, day]
"""


def test_a_table_follows_the_schema_it_declares_and_skips_what_its_roles_do_not_provide(
    client: TestClient, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A schema in the instance's plugins_dir: a period and a value, but no feature, so no collection to join."""
    from open_geo_service import config as api_config

    folder = tmp_path / "plugins" / "tables" / "schemas"
    folder.mkdir(parents=True)
    (folder / "stations.yaml").write_text(STATION_SCHEMA, encoding="utf-8")
    config = api_config.get_config()
    monkeypatch.setattr(api_config, "get_config", lambda: {**config, "plugins_dir": str(tmp_path / "plugins")})

    def write(rows: list[dict[str, Any]], **arguments: Any) -> Any:
        return store.write_rows(dataset_id="stations", rows=rows, dataset_name="Station rainfall", **arguments)

    record = write(
        [
            {"station": "S1", "day": "2026-01-02", "rainfall": 4.0, "reading": 0.2, "unit": "in"},
            {"station": "S1", "day": "2026-01-01"},
        ],
        schema="station_daily",
        period_type="daily",
    )
    assert record.table_schema is not None and record.table_schema["id"] == "station_daily"
    with pytest.raises(ValueError, match=r"unknown columns \['feature_id', 'period_start', 'reducer', 'value'\]"):
        write([_row("D1", 1.0)])
    with pytest.raises(ValueError, match="has schema 'station_daily'; it cannot take rows of schema 'aggregation'"):
        write([{"station": "S1", "day": "2026-01-03"}], schema="aggregation")
    with pytest.raises(ValueError, match="has no feature column"):
        write([{"station": "S1", "day": "2026-01-03"}], collection_id="districts")
    with pytest.raises(ValueError, match="row 0: gauges 2147483648 is outside the int32 range"):
        write([{"station": "S1", "day": "2026-01-03", "gauges": 2**31}])

    rows = client.get("/tables/stations/rows").json()["items"]
    assert [(row["station"], row["period"], row["day"], row["period_end"], row["rainfall"]) for row in rows] == [
        ("S1", "2026-01-01", "2026-01-01", "2026-01-01", None),
        ("S1", "2026-01-02", "2026-01-02", "2026-01-02", 4.0),
    ]
    header = client.get("/tables/stations/rows", params={"format": "csv"}).text.splitlines()[0]
    assert header == "station,period,day,period_end,rainfall,gauges,reading,unit,written_at,computed_at"
    assert client.get("/tables/stations/rows", params={"feature": "S1"}).status_code == 400
    assert client.get("/tables/stations/rows", params={"reducer": "mean"}).status_code == 400

    collection = client.get("/stac/tables/stations/collection.json").json()
    assert collection["description"] == "Station rainfall: values per daily period."
    columns = ["station", "day", "rainfall", "gauges", "reading", "unit", "written_at", "computed_at"]
    assert [column["name"] for column in collection["table:columns"]] == columns
    # A unit the schema declares for a column stands; the unit column gives the other values theirs.
    units = {column["name"]: column.get("unit") for column in collection["table:columns"]}
    assert (units["rainfall"], units["reading"]) == ("mm", "in")
    # Its station column is a key column of its own, not a feature of a collection: an axis that lists its values.
    assert collection["table:primary_datetime"] == "day"
    assert {name: dimension["type"] for name, dimension in collection["cube:dimensions"].items()} == {
        "day": "temporal",
        "station": "other",
    }
    data = {name for name, variable in collection["cube:variables"].items() if variable["type"] == "data"}
    assert data == {"rainfall", "reading"}
    assert collection["extent"]["temporal"]["interval"] == [["2026-01-01T00:00:00Z", "2026-01-02T00:00:00Z"]]
    assert collection["extent"]["spatial"]["bbox"] == [[-180.0, -90.0, 180.0, 90.0]]

    readme = client.get("/stac/tables/stations/README.md").text
    assert "Daily periods from 2026-01-01 to 2026-01-02." in readme and "Joining" not in readme
    assert "| `rainfall` | double | mm | Rainfall over the day. |" in readme
    agents = client.get("/stac/tables/stations/AGENTS.md").text
    assert "one per key: `station`, `day`" in agents and "GeoParquet" not in agents
    # No feature column, so nothing to draw on a map.
    assert "renders" not in collection

    # The dataset reads its rows by the schema it was written with. A changed schema file may
    # rename or redescribe it; changing how it reads rows needs a new id.
    schema_file = folder / "stations.yaml"
    schema_file.write_text(STATION_SCHEMA.replace("Rainfall over", "Rain over"), encoding="utf-8")
    schemas.reset_schema_caches()
    write([{"station": "S1", "day": "2026-01-03", "rainfall": 1.0}])
    assert "| `rainfall` | double | mm | Rain over the day. |" in client.get("/stac/tables/stations/README.md").text
    schema_file.write_text(STATION_SCHEMA.replace("name: rainfall", "name: precipitation"), encoding="utf-8")
    schemas.reset_schema_caches()
    with pytest.raises(ValueError, match="'station_daily' has changed its columns or key since table dataset"):
        write([{"station": "S1", "day": "2026-01-04", "precipitation": 1.0}])
    rows = client.get("/tables/stations/rows").json()["items"]
    assert [row["rainfall"] for row in rows] == [None, 4.0, 1.0]


def test_a_table_is_coloured_like_the_raster_its_values_come_from(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The one published source raster in the table's unit gives its colours, to STAC and the thumbnail (CLIM-2126)."""
    import numpy as np
    from PIL import Image

    from open_geo_service.ingestions import services as ingestion_services
    from open_geo_service.ingestions.schemas import ArtifactFormat

    monkeypatch.setitem(PRECIP, "units", "mm")
    monkeypatch.setitem(PRECIP, "display", {"colormap": "blues"})
    monkeypatch.setitem(TEMPERATURE, "units", "K")
    monkeypatch.setitem(TEMPERATURE, "display", {"colormap": "reds"})
    published = ingestion_services.stac_eligible_artifacts_by_dataset

    def with_rasters() -> dict[str, Any]:
        records = published()
        districts = records["districts"]
        rasters = {
            raster: districts.model_copy(
                update={"dataset_id": raster, "source_dataset_id": raster, "format": ArtifactFormat.ICECHUNK}
            )
            for raster in ("precip", "temperature")
        }
        return {**records, **rasters}

    monkeypatch.setattr(ingestion_services, "stac_eligible_artifacts_by_dataset", with_rasters)
    monkeypatch.setattr(ingestion_services, "stac_eligible_artifact", lambda dataset_id: with_rasters().get(dataset_id))
    _computed("precip", "temperature", "districts")

    render = client.get("/stac/tables/precip_districts/collection.json").json()["renders"]["default"]
    assert render["colormap_name"] == "blues", "temperature is in another unit"
    thumbnail = client.get("/datasets/precip_districts/thumbnail.png")
    assert thumbnail.headers["content-type"] == "image/png"
    rgba = np.asarray(Image.open(io.BytesIO(thumbnail.content)).convert("RGBA"))
    filled = rgba[rgba[..., 3] == 255]
    assert len(filled) and bool((filled[:, 2] >= filled[:, 0]).all()), "blues, with green outlines"

    # Two candidates in the table's unit: no telling which gave the values.
    monkeypatch.setitem(TEMPERATURE, "units", "mm")
    assert (
        "colormap_name" not in client.get("/stac/tables/precip_districts/collection.json").json()["renders"]["default"]
    )


def test_the_thumbnail_shows_the_period_the_map_viewer_opens_on_even_without_values() -> None:
    """A latest period with only missing values is drawn in outline, not replaced by the period before."""
    from open_geo_service.tables.display import _drawn_values  # pyright: ignore[reportPrivateUsage]

    rows = [
        _row(feature, value, period_start=period, unit="mm", coverage=1.0)
        for feature, period, value in (
            ("D1", "2026-01-01", 10.0),
            ("D2", "2026-01-01", 20.0),
            ("D1", "2026-02-01", None),
            ("D2", "2026-02-01", None),
        )
    ]
    record = store.write_rows(
        dataset_id="precip_gaps",
        collection_id="districts",
        rows=rows,
        dataset_name="Precipitation with gaps",
        period_type="monthly",
        written_at=datetime(2026, 3, 1, tzinfo=UTC),
    )

    assert _drawn_values(record) == ("districts", {}, (10.0, 20.0))


def test_restricting_a_collection_takes_down_the_thumbnails_of_tables_over_it(
    client: TestClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A thumbnail drawn while every reader of the table may read the collection goes when one may not, and returns."""
    from open_geo_service.tables import display
    from tests.test_authentication import OPERATOR_SECRET, _bearer, _turn_on  # pyright: ignore[reportPrivateUsage]

    _computed("precip", "districts")
    # A draft's thumbnail is served too, so it goes and returns with the published table's.
    _computed("precip", "districts", dataset_id="precip_draft", publish=False)
    _turn_on(monkeypatch)
    operator = _bearer(OPERATOR_SECRET)

    def thumbnail(dataset_id: str = "precip_districts") -> int:
        return client.get(f"/datasets/{dataset_id}/thumbnail.png", headers=operator).status_code

    def policy(dataset_id: str, *readers: str, mode: str = "restricted") -> int:
        body = {"mode": mode, "readers": list(readers)} if mode == "restricted" else {"mode": mode}
        assert client.put(f"/datasets/{dataset_id}/access", json=body, headers=operator).status_code == 200
        return thumbnail()

    assert (thumbnail(), thumbnail("precip_draft")) == (200, 200)
    assert (policy("districts"), thumbnail("precip_draft")) == (404, 404)
    assert (policy("districts", mode="unrestricted"), thumbnail("precip_draft")) == (200, 200)
    # The table's readers among the collection's: every one of them may see its features.
    assert policy("districts", "token:staff", "token:programme") == 404
    assert policy("precip_districts", "token:programme") == 200
    assert policy("precip_districts", "token:programme", "token:other") == 404
    # Another dataset's access draws no table's thumbnail again.
    drawn: list[str] = []
    with monkeypatch.context() as patch:
        patch.setattr(display, "write_table_thumbnail", lambda record, **_: drawn.append(record.dataset_id))
        policy("precip", "token:programme")
    assert drawn == []
    # One that cannot be drawn when the collection is restricted goes too, rather than stay as it was.
    assert policy("precip_districts", "token:programme") == 200

    def broken(record: Any) -> Any:
        raise RuntimeError("cannot read the rows")

    with monkeypatch.context() as patch:
        patch.setattr(display, "_drawn_values", broken)
        assert policy("districts") == 404
    # Nor does a table whose rows cannot be read to tell, and the access change still completes.
    assert policy("districts", mode="unrestricted") == 200
    with monkeypatch.context() as patch:
        patch.setattr(store, "summarize", broken)
        assert policy("districts") == 404


def test_the_thumbnail_shows_the_rows_a_reader_gets(client: TestClient, monkeypatch: pytest.MonkeyPatch) -> None:
    """A write whose record is not stored keeps the old thumbnail; one with no values left removes it."""
    from open_geo_service.ingestions import services as ingestion_services

    _computed("precip", "districts")
    thumbnail = "/datasets/precip_districts/thumbnail.png"
    drawn = client.get(thumbnail).content

    def write(value: float | None, period: str = "2026-02-01") -> None:
        rows = [
            _row(feature, value, period_start=period, unit="mm", coverage=1.0, feature_name=f"District {feature}")
            for feature in ("D1", "D2")
        ]
        store.write_rows(dataset_id="precip_districts", collection_id="districts", rows=rows)

    def refused(*args: Any, **kwargs: Any) -> Any:
        raise RuntimeError("the record could not be stored")

    with monkeypatch.context() as patch:
        patch.setattr(ingestion_services, "replace_artifact_record", refused)
        with pytest.raises(RuntimeError, match="could not be stored"):
            write(99.0)
    assert client.get(thumbnail).content == drawn

    # Every value missing, in every period: nothing to draw, so no thumbnail of values the table no longer holds.
    write(None)
    write(None, period="2026-01-01")
    assert client.get(thumbnail).status_code == 404
