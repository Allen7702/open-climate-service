# Open Geo Service Managed Data Guide

This guide describes the current native FastAPI surface for Open Geo Service and how datasets are published as STAC collections.

The current public story is:

- run and inspect ingestion operations with `/ingestions`
- discover the configured extent with `/extent`
- discover managed datasets with `/datasets`
- discover vector feature collections with `/features`
- read the rows of table datasets with `/tables/{dataset_id}/rows`
- discover published datasets, rasters, vector datasets and tables, with `/stac/catalog.json`
- access raw Zarr data with `/zarr/{dataset_id}` (vanilla zarr clients, web maps)
- access the native Icechunk store with `/icechunk/{dataset_id}` (Icechunk SDK)
- preview a dataset with `/datasets/{dataset_id}/thumbnail.png` (also a STAC collection asset)

Internal artifacts still exist as a storage and provenance model, but they are not part of the public API contract.

Operational note:

- `/ingestions` is the execution and admin-facing surface for ingestion runs
- `/datasets` is the canonical managed-data surface for consumers

## Main Public Endpoints

- `POST /ingestions`
- `GET /ingestions`
- `GET /ingestions/{ingestion_id}`
- `GET /extent`
- `GET /datasets`
- `GET /datasets/{dataset_id}`
- `GET /datasets/{dataset_id}/thumbnail.png`
- `GET /features`
- `GET /features/{collection_id}`
- `GET /features/{collection_id}/data.parquet`
- `GET /features/{collection_id}/data.pmtiles`
- `GET /features/{collection_id}/styles/default.json`
- `GET /tables/{dataset_id}/rows`
- `GET /tables/{dataset_id}/data.parquet`
- `GET /stac/catalog.json`
- `GET /stac/{kind}/catalog.json`
- `GET /stac/{kind}/{dataset_id}/collection.json`
- `GET /stac/README.md`, `GET /stac/AGENTS.md`, and the same beside each sub-catalog and collection
- `GET /zarr/{dataset_id}`
- `GET /zarr/{dataset_id}/{relative_path}`
- `GET /icechunk/{dataset_id}/{path}`
- `GET /sync/{dataset_id}/plan`
- `POST /sync/{dataset_id}`

## 1. Discover the configured extent

The configured extent is setup-time Open Geo Service configuration. It is read-only at runtime.

Example:

```bash
curl -s http://127.0.0.1:9000/extent | jq
```

Example response:

```json
{
  "name": "Sierra Leone",
  "description": null,
  "bbox": [-13.5, 6.9, -10.1, 10.0]
}
```

What this means:

- `bbox` is the resolved spatial extent exposed publicly
- provider-specific hints may exist internally in extent config, but they are not part of the public extent response

## 2. Ingest a dataset

The public ingestion contract takes:

- `dataset_id`
- `start`
- optional `end`
- `overwrite`
- `publish`

Raw `bbox` and `country_code` are not part of the public ingestion payload — the API resolves them from the configured extent. All datasets are stored as Icechunk stores; there is no format selection parameter.

### Example: CHIRPS3

```bash
curl -s -X POST http://127.0.0.1:9000/ingestions \
  -H "Content-Type: application/json" \
  -d '{
    "dataset_id": "chirps3_precipitation_daily",
    "start": "2024-01-01",
    "end": "2024-01-31",
    "overwrite": false,
    "publish": true
  }' | jq
```

### Example: WorldPop

```bash
curl -s -X POST http://127.0.0.1:9000/ingestions \
  -H "Content-Type: application/json" \
  -d '{
    "dataset_id": "worldpop_population_global2_100m",
    "start": "2020",
    "end": "2020",
    "overwrite": false,
    "publish": true
  }' | jq
```

Example response:

```json
{
  "ingestion_id": "a7e06c93-ba78-4c74-b772-160927fdb463",
  "status": "completed",
  "dataset": {
    "dataset_id": "chirps3_precipitation_daily",
    "source_dataset_id": "chirps3_precipitation_daily",
    "dataset_name": "Total precipitation (CHIRPS3)",
    "short_name": "Total precipitation",
    "description": "CHIRPS v3 daily precipitation in mm.",
    "itemType": "coverage",
    "variable": "precip",
    "period_type": "daily",
    "units": "mm",
    "resolution": "5 km x 5 km",
    "source": "CHIRPS v3",
    "source_url": "https://www.chc.ucsb.edu/data/chirps3",
    "extent": {
      "spatial": {
        "xmin": -13.52499751932919,
        "ymin": 6.92499920912087,
        "xmax": -10.124997468665242,
        "ymax": 10.02499925531447
      },
      "temporal": {
        "start": "2024-01-01",
        "end": "2024-01-31"
      }
    },
    "last_updated": "2026-04-01T09:03:28.691120Z",
    "links": [
      {
        "href": "/datasets/chirps3_precipitation_daily",
        "rel": "self",
        "title": "Dataset detail"
      },
      {
        "href": "/zarr/chirps3_precipitation_daily",
        "rel": "zarr",
        "title": "Zarr store"
      },
      {
        "href": "/stac/chirps3_precipitation_daily/collection.json",
        "rel": "stac",
        "title": "STAC collection"
      }
    ],
    "publication": {
      "status": "published",
      "published_at": "2026-04-01T09:03:28.692230Z"
    }
  }
}
```

What this means:

- `ingestion_id` is the handle for the ingestion event lookup route
- `status = "completed"` means this branch still treats ingestion synchronously
- `/ingestions` is an operational/admin surface, not the main managed-data catalog
- `dataset` is a public managed dataset summary, not an internal artifact record
- `extent` is realized data coverage, not just the configured bbox
- `links` point to the native dataset metadata, native Zarr access, and STAC collection metadata

## 3. List ingestion runs

`GET /ingestions` returns ingestion run records for operational and admin use.

Example:

```bash
curl -s http://127.0.0.1:9000/ingestions | jq
```

What this means:

- this route is for execution lookup and operational visibility
- it is not intended to replace `/datasets` as the primary data discovery surface
- items are ordered from most recent ingestion to oldest
## 4. Ingestion failure behavior

Ingestion should fail gracefully with a structured API error, not a raw 500 stack trace.

Current behavior:

- invalid or missing spatial/config inputs return `400`
- dataset/provider execution failures return `502`

Example cases:

- a provider requires a country code and the resolved extent config does not provide one
- a dataset requires a bbox and no bbox can be resolved
- the upstream provider fails at download time

Example error response:

```json
{
  "detail": "Upstream dataset download failed: provider timeout"
}
```

## 5. Discover managed datasets

`GET /datasets` is the native managed-data catalog and the main consumer-facing data surface.

Example:

```bash
curl -s http://127.0.0.1:9000/datasets | jq
```

Example response:

```json
{
  "kind": "DatasetList",
  "items": [
    {
      "dataset_id": "chirps3_precipitation_daily",
      "source_dataset_id": "chirps3_precipitation_daily",
      "dataset_name": "Total precipitation (CHIRPS3)",
      "short_name": "Total precipitation",
      "description": "CHIRPS v3 daily precipitation in mm.",
      "itemType": "coverage",
      "variable": "precip",
      "period_type": "daily",
      "units": "mm",
      "resolution": "5 km x 5 km",
      "source": "CHIRPS v3",
      "source_url": "https://www.chc.ucsb.edu/data/chirps3",
      "extent": {
        "spatial": {
          "xmin": -13.52499751932919,
          "ymin": 6.92499920912087,
          "xmax": -10.124997468665242,
          "ymax": 10.02499925531447
        },
        "temporal": {
          "start": "2024-01-01",
          "end": "2024-01-31"
        }
      },
      "last_updated": "2026-04-01T09:03:28.691120Z",
      "links": [
        {
          "href": "/datasets/chirps3_precipitation_daily",
          "rel": "self",
          "title": "Dataset detail"
        },
        {
          "href": "/zarr/chirps3_precipitation_daily",
          "rel": "zarr",
          "title": "Zarr store"
        }
      ],
      "publication": {
        "status": "published",
        "published_at": "2026-04-01T09:03:28.692230Z"
      }
    }
  ]
}
```

What this means:

- `/datasets` is the public native catalog of managed datasets
- `itemType` says what the dataset holds: `coverage` for a raster, `feature` for a feature
  collection such as a boundary set, `table` for a table of rows, such as values per feature and period. It is the field to filter a listing on, because `format`
  sits on the nested version record and only `GET /datasets/{dataset_id}` returns those. The
  name and the `feature` value come from OGC API - Features Part 1, which defines `itemType` on
  the collection object; `coverage` is convention rather than conformance, since OGC API -
  Coverages is a candidate draft and silent on the field. `/datasets` is Open Geo Service's
  own API, so do not infer the rest of an OGC collection object from the borrowed name.
- `variable` and `period_type` are both nullable, and are `null` together for a feature
  collection: a boundary set measures nothing and has no temporal axis. Read `itemType` rather
  than testing these two for absence.
- `license` is an SPDX identifier, or `other` for a licence that has none — the Copernicus
  licence, for instance. It is never absent: a dataset whose template declares no licence
  reports `other` rather than something that reads as permissive. `license_url` points at the
  licence text where one is known, and the STAC collection carries the same information as a
  `rel: license` link plus `providers` for attribution.

- `description` carries the dataset template's own prose, and is `null` when the template
  declares none. It is where a dataset states what its values actually mean, so it is worth
  reading before using one: `chirps3_precipitation_monthly` says it holds monthly totals. The
  same text is published as the STAC collection `description`.
- `items` is wrapped in a `kind` envelope for consistency and self-description
- dataset items contain public metadata and access links only
- internal artifact ids, filesystem paths, and downloader implementation details are intentionally omitted

## 6. Get dataset detail

`GET /datasets/{dataset_id}` returns the full managed dataset detail view.

Example:

```bash
curl -s http://127.0.0.1:9000/datasets/chirps3_precipitation_daily | jq
```

What this adds beyond the list response:

- full dataset metadata
- publication summary
- slim `versions` history derived from internal records

The detailed dataset response is where version history belongs. The ingestion response stays as a summary.

## 7. Access raw Zarr data

`/zarr/{dataset_id}` bridges the Icechunk store into standard zarr HTTP semantics. It works with any vanilla zarr client including xarray.

Examples:

```bash
curl -s http://127.0.0.1:9000/zarr/chirps3_precipitation_daily/zarr.json | jq
```

`/zarr/{dataset_id}` is the store prefix; the root metadata is at `/zarr/{dataset_id}/zarr.json`.

With xarray:

```python
import xarray as xr

url = "http://127.0.0.1:9000/zarr/chirps3_precipitation_daily"
ds = xr.open_zarr(url, zarr_format=3, consolidated=True)
```

A dataset whose grid exceeds 1024 x 1024 cells is stored as a pyramid, and its root has no data
variables: opening it as above returns only the time coordinate. Its data is in level `0`, at
full resolution, which opens either way:

```python
ds = xr.open_zarr(url, group="0", zarr_format=3, consolidated=True)
ds = xr.open_zarr(f"{url}/0", zarr_format=3, consolidated=True)
```

The STAC collection's `zarr` asset says which applies: a pyramided store's `xarray:open_kwargs`
include `"group": "0"`, so `xr.open_zarr(asset["href"], **asset["xarray:open_kwargs"])` works
for both.

## 8. Access the Icechunk store natively

`/icechunk/{dataset_id}/{path}` serves raw Icechunk store files for native SDK access. Use this when you need versioning or want to avoid the zarr proxy layer.

```python
import icechunk, xarray as xr

repo = icechunk.Repository.open(icechunk.http_storage("http://127.0.0.1:9000/icechunk/chirps3_precipitation_daily"))
ds = xr.open_zarr(repo.readonly_session("main").store, zarr_format=3, consolidated=False)
```

`main` holds the published version, which is what GeoService serves; the `ingest` branch can hold a sync in progress.

GDAL opens it through its `repo` file: `gdalinfo "ICECHUNK:/vsicurl/http://127.0.0.1:9000/icechunk/chirps3_precipitation_daily/repo"`.

Both endpoints are advertised as `assets` in the STAC collection:

```json
"assets": {
  "zarr": {
    "href": "https://host/zarr/chirps3_precipitation_daily",
    "type": "application/vnd.zarr; version=3",
    "xarray:open_kwargs": { "consolidated": true }
  },
  "icechunk": {
    "href": "https://host/icechunk/chirps3_precipitation_daily/",
    "type": "application/vnd.zarr+icechunk",
    "xarray:open_kwargs": { "zarr_format": 3, "consolidated": false }
  },
  "thumbnail": {
    "href": "https://host/datasets/chirps3_precipitation_daily/thumbnail.png",
    "type": "image/png",
    "title": "Thumbnail",
    "roles": ["thumbnail"]
  }
}
```

The `thumbnail` asset is present only when the image exists — see section 9.

A **pyramided** store advertises one extra media type parameter, and both data assets name the
full-resolution level in `xarray:open_kwargs`:

```json
"type": "application/vnd.zarr; version=3; profile=multiscales",
"xarray:open_kwargs": { "consolidated": true, "group": "0" }
```

This is how a client learns the store has resolution levels — the plain Zarr media type cannot
express it, and clients that only render pyramided stores (STAC Browser, via
`ol/source/GeoZarr`) will not offer to display a store without it. The parameter is only added
when the store genuinely has a non-empty `multiscales.layout`; claiming it for a flat store
would send a renderer looking for levels that do not exist.

It is matched as a literal, not parsed, so the string is byte-for-byte fixed: same parameter
order, one space after each `;`. Reformatting it silently disables rendering.

## 9. Fetch a dataset thumbnail

`GET /datasets/{dataset_id}/thumbnail.png` serves a PNG preview of the dataset: one
representative 2-D slice, styled with the template's `display.colormap`, longest side 1024 px,
missing values transparent.

```bash
curl -s -o thumb.png "http://127.0.0.1:9000/datasets/chirps3_precipitation_daily/thumbnail.png"
```

A thumbnail is written at the end of each ingest and sync run, so a published dataset normally
has one. The endpoint 404s only when none has ever been produced — a dataset not yet ingested,
or a first render that failed or found nothing to draw. A later run that fails, or whose chosen
slice is entirely missing, leaves the previous image in place rather than deleting it, so a
served thumbnail can be a run or more stale. The STAC collection advertises the `thumbnail`
asset only when the image exists.

A feature collection gets a thumbnail at the same path, written each time the collection is refreshed.

## 10. Access published STAC collections

Published Zarr-backed datasets are exposed through `/stac` for discovery.

STAC examples:

```bash
curl -s "http://127.0.0.1:9000/stac/catalog.json" | jq
curl -s "http://127.0.0.1:9000/stac/rasters/catalog.json" | jq
curl -s "http://127.0.0.1:9000/stac/rasters/chirps3_precipitation_daily/collection.json" | jq
```

The root catalog links one sub-catalog per kind of dataset, `rasters`, `vectors` and `tables`, and
each sub-catalog links its collections. A collection's id is its path in the catalog,
`{kind}/{dataset_id}` (`rasters/chirps3_precipitation_daily`); in openEO `/collections` it is the
dataset id alone.

`/stac` serves the catalog the instance writes into its data folder (see
[Data folder layout](data_folder_layout.md#the-catalog)), so its links are relative and resolve
against the document's own URL: a collection's `data` asset is the file beside its
`collection.json`, served under `/stac` too. The `zarr` and `style` assets are there only when
`GEOSERVICE_BASE_URL` is set; without it, take the Zarr URL from `/datasets/{dataset_id}` or
openEO's `/collections/{dataset_id}`, as the Python client does, and the style from the route below.

What this means:

- `/stac` is the public STAC discovery surface for published datasets, raster and vector alike
- `/collections` is the openEO collection listing, not a second STAC catalogue
- dataset responses include `/stac/{kind}/{dataset_id}/collection.json`

### Raster and feature collections are described differently

One catalogue, two representations, and a table dataset described like a feature collection
without geometry (see [Read table datasets](#12-read-table-datasets)). STAC has no `itemType` — a Collection's `type` is always
`"Collection"` — so a client tells them apart by the extensions and asset media types they
declare:

| | Raster | Feature collection |
| --- | --- | --- |
| Extensions | `datacube`, `zarr`, `projection` | `table`, `projection` |
| Describes the data with | `cube:dimensions`, `cube:variables` | `table:row_count`, `table:primary_geometry`, `table:columns` |
| Data asset | `zarr` (plus `icechunk`) | `data`, `application/vnd.apache.parquet` |

A feature collection emits no `cube:` fields and no Zarr asset, and a raster emits no `table:`
fields. Both carry the same envelope: licence, `rel: license` link when the licence is a URL
rather than an SPDX identifier, `providers` for attribution, and the self/root/parent links.

Two things worth knowing about a feature collection's document:

- **`table:primary_geometry` names a column, not a geometry type.** One column can hold points
  and polygons together, which is what an org unit hierarchy looks like: polygons at the upper
  levels, facility points at the lower ones.
- **It declares no temporal extent** (`[[null, null]]`). Static geometry has no time axis, and a
  release identifier such as `2026-08-19.0` is not an instant — turning one into a temporal
  extent would publish a range no feature was observed in.
- **Its last provider is this instance**, with the `host` role and the instance URL. The
  template's providers come first; a `producer` role there says who made the data. This
  instance is also listed as `processor`, since it clipped the source to its extent.
- **A mirrored source is linked.** A template's `source_url` becomes a `via` link and its
  `source_stac` a `canonical` link to the source's own STAC collection, with `{version}` filled by
  the release the collection was read from. `updated` is when the collection was last refreshed.
- **It links a README and an AGENTS guide** (`describedby` and `agents`, `text/markdown`): its
  title, description, licence and provenance, and how to read the GeoParquet. The catalog links
  its own pair, listing every collection.

## 11. Discover feature collections

`GET /features` is the inventory of the vector collections this instance holds — org unit
boundaries and facility points, stored as GeoParquet. They also appear under `/datasets` with
`itemType: "feature"`; `/features` is where the vector-specific facts live.

```bash
curl -s http://127.0.0.1:9000/features | jq
curl -s http://127.0.0.1:9000/features/districts | jq
```

Example response:

```json
{
  "kind": "FeatureCollectionList",
  "items": [
    {
      "id": "districts",
      "name": "District boundaries",
      "description": "District boundaries from the national hierarchy.",
      "license": "CC-BY-4.0",
      "license_url": "https://creativecommons.org/licenses/by/4.0/",
      "attribution": "Ministry of Health",
      "id_property": "orgUnitCode",
      "feature_count": 202,
      "geometry_types": ["Polygon"],
      "primary_geometry": "geometry",
      "crs": "EPSG:4326",
      "version": null,
      "extent": {
        "spatial": {
          "xmin": -13.5,
          "ymin": 6.9,
          "xmax": -10.1,
          "ymax": 10.0
        },
        "temporal": { "start": null, "end": null }
      },
      "last_updated": "2026-09-21T10:14:02.118330Z"
    }
  ]
}
```

What this means:

- **A record is what makes a collection exist.** The listing reads records, never the
  filesystem, so a GeoParquet file placed in the store directory by hand does not appear. The
  store directory is not an inbox, and there is no reconciliation step in which disk and index
  can disagree.
- `id_property` names the property each feature is identified by. That value becomes the
  location column of a DHIS2 or CHAP export, so it must identify exactly one feature — a
  duplicate is not a dropped feature, it is two features pushing values against one org unit.
- `crs` is the CRS the geometry is actually stored in, and is never assumed. A collection in a
  projected CRS reports its own extent under `extent.spatial` and the WGS 84 one under
  `extent.spatial_wgs84`, the same convention a raster in a projected CRS uses.
- `geometry_types` is read from the stored file's own metadata. An empty list means the file
  declares none, which is "not stated" rather than "no geometry".
- `description`, `license` and `attribution` come from the collection's template. `license` is
  never absent: a template that declares no licence reports `other` rather than something that
  reads as permissive.
- Unpublished collections are listed. `/features` reports what this instance *holds*;
  publication decides what the catalogues *advertise*, which is a different question.

Reads of the geometry itself are windowed by a bounding box, and an unwindowed read of a large
collection is refused rather than served by accident — a national hierarchy runs to the
thousands of features, and pulling all of it should be deliberate.

`GET /features/{collection_id}/data.parquet` serves the stored GeoParquet for a **published**
collection, as `application/vnd.apache.parquet`. It is the href the collection's STAC `data` asset
advertises, and it resolves through the registered record — an unregistered file in the store
directory is not reachable through it.

`GET /features/{collection_id}/data.pmtiles` serves the collection's vector tiles, a PMTiles
archive the map viewer draws from, with range requests. Every refresh builds it from the stored
GeoParquet, simplified per zoom, so it is for display only: aggregation reads the GeoParquet.
Zoomed out, polygons keep every feature large enough to draw, so boundaries show no gaps, while
dense points and lines are thinned to keep tiles small. A
failed build is logged and does not fail the refresh; the route then answers 404 and the STAC
collection has no `tiles` asset.

`GET /features/{collection_id}/styles/default.json` serves the MapLibre style the map viewer
draws a collection with: its tiles as filled areas, lines and points, with the collection's
attribution on the source. Whenever the collection has tiles, openEO's collection lists this
route as its `style` asset, and the written STAC collection the same style as a file in its
`styles/` folder (with `GEOSERVICE_BASE_URL` set); both name the archive and its layer in a
`pmtiles` link (web-map-links extension).

## 12. Read table datasets

A table dataset holds rows in one Parquet file, with the columns its schema declares (see
[Table schemas](#table-schemas)). A computed table has the built-in aggregation schema: values per
feature and period, such as monthly precipitation per district, which the rest of this section
describes. It is listed under `/datasets` with `itemType: "table"`, and its rows are served by
`GET /tables/{dataset_id}/rows`, as JSON or with `format=csv`:

```bash
curl -s "http://127.0.0.1:9000/tables/precip_districts/rows?collection=districts&start=2026-01-01&reducer=mean" | jq
curl -s "http://127.0.0.1:9000/tables/precip_districts/rows?format=csv"
```

Each row names its `collection_id`, `feature_id`, its period, `value`, `unit`, and, for computed
rows, the `reducer`, the `weights` dataset and `coverage`, the share of the unit with valid cells. A
value per class (people per hazard class, say) has a `class`; other rows have none. A missing value
is `null`, or an empty cell in CSV, never 0.

A period is given three ways: `period` names it as raster datasets name theirs (`2026-01`,
`2026-W01`, `2026-Q2`, `2026`; a day or a dekad by its date), and `period_start` and `period_end`
are its first and last day (`2026-01-01` and `2026-01-31` for January 2026, a Monday and a Sunday
for an ISO week). Only `period_start` is stored; the other two follow from it and the dataset's
period type, shown as `period_type` on `/datasets`. The dataset's extent there uses the `period`
names.

A table dataset has one period type, or none, set by its first write. Rows with another period type are refused, and each stored
Parquet file carries it in its metadata as `ogs:period_type`, for readers of the files themselves. A
row dated other than on its period's first day, such as a month labelled by its last day the way
`aggregate_temporal_period` labels it, is stored at its period's start. It has one unit too, the
first one written: rows in another unit are refused. `publish` applies to its first write; a later
write keeps the dataset published or not.

A table dataset holds current values only, one row per feature, period, class, reducer and weights,
in one Parquet file. A revised value replaces the previous one, and its `written_at` says when it
last changed; the same value written again keeps its row. Rows written for a new version of a
feature collection replace that collection's rows of other versions. No history is kept.

`computed_at` says when the job that last wrote a value started, and orders the writes: a value
a later job wrote is never replaced by an earlier job's, so a run delivered late, such as one held
while its pipeline was paused or sent again after a failure, leaves newer values in place. The
same value written by a later job keeps its `written_at` and takes the later `computed_at`. A value
from a table template's data source has no `computed_at`. Nor has one from a job saved before
`computed_at` existed, whose result does not record when it started: delivered now, it replaces
the stored values, as every delivery did before. Run its pipeline again rather than delivering it.

Filters: `collection`, `feature`, `start` and `end` (inclusive bounds on `period_start`), `reducer` and
`weights`. A filter on a column the table does not have is refused with 400. Only published table datasets are served. `GET /tables/{dataset_id}/data.parquet` serves the
dataset's Parquet file as it is stored.

A pipeline with the `table` destination keeps its workflow's value per feature and period as a
table dataset, created on its first delivery. With `policy: on_update`, a revised source period
is computed again and its values replace the previous ones:

```yaml
workflow:
  id: aggregate_by_features
  arguments: { dataset_id: chirps3_precipitation_monthly, geometries: { from_features: districts }, method: mean }
destination:
  plugin: table
  settings: { dataset_id: chirps3_precipitation_monthly_districts, name: Monthly precipitation by district }
delivery: { policy: on_update }
```

The rows take the period type of the workflow's result, so a workflow that aggregates daily data
to months writes a monthly dataset, and a month the source does not fully cover is refused: narrow
the temporal extent to complete periods. A result that carries no period type is read from the
spacing of its time axis, and a single period without one is refused. They
take the source dataset's units, the feature names of the collection, and the `reducer` the
aggregation used. A per-class result, from `aggregate_spatial_classes`, gives one row per class,
with the class code in `class`. A dry run shows the first rows and checks them against the store
without writing.

Pipeline rows do not record `weights` yet: a weighted aggregation is stored with `weights` empty,
so keep results computed with different weights datasets in separate table datasets.

A table dataset has one writer: the pipeline that first delivered to it, or the table template of
the same id. A pipeline whose destination names a table dataset another pipeline or a template
writes fails its check, and the store refuses a write from any other writer.

`/datasets/{dataset_id}` shows the table's `units` and, under `provenance`, the job that computed
its latest rows, that job's process graph digest and the datasets it read, as for any dataset a
workflow produced.

A computed table has no template, so its `source`, `license` and `providers` come from the datasets
it was computed from, the feature collection among them: each row names a feature, so the
boundaries' licence binds the table as much as the raster's. One licence shared by every source is
the table's; several with SPDX identifiers make an SPDX expression, such as `CC-BY-4.0 AND
ODbL-1.0`; any source whose licence has no SPDX identifier, or none declared, makes it `other`.
Its STAC collection, whose `license` takes an SPDX identifier or `other` only, says `other` for
several licences and links each one: its own page, or its SPDX page. A
source that declares no licence and was itself computed is followed back to its own sources.

A published table dataset is a STAC collection too, with `table:columns` naming, typing and
describing every column (the `value` column with its `unit`), `table:row_count`, a temporal extent
from the first to the last `period_start`, and the Parquet file as its `data` asset with
`file:size` and `file:checksum`. It links each dataset it was computed from as `derived_from`, and
their source pages as `via`. Its `README.md` lists the columns and gives a DuckDB query joining the
table to its feature collection's GeoParquet on `collection_id` and `feature_id`. The dataset page
shows the latest value of each feature, up to 10.

### Table schemas

A table has no fixed schema. A schema file declares one: its columns, the key columns that say
which stored row a write replaces, and, where it matters, what a column represents. Schema files are YAML lists in a
`tables/schemas/` folder, read from core, then installed plugin packages, then the instance
`plugins_dir`; a later schema with the same id replaces an earlier one. The built-in
`aggregation` schema, in `open_geo_service/plugins/tables/schemas/aggregation.yaml`, is the one
described above. The `table` pipeline destination writes it, and a table dataset that names no
schema gets it. A dataset keeps the schema of its first write: its record and its Parquet file's
metadata (`ogs:table_schema`) hold the schema's declaration, and its rows are read by that, so an
edited schema file does not change how stored rows read. A later write takes up a new name or
description, but is refused when the schema has changed its columns or key; give a changed
schema a new id, or delete the dataset to write it again.

```yaml
- id: station_daily
  name: Daily station observations
  columns:
    - {name: station, type: string, required: true, nullable: false, description: Id of the station.}
    - {name: day, type: date, required: true, nullable: false, represents: period_start, description: Day of the observation.}
    - {name: rainfall, type: double, unit: mm, represents: value, description: Rainfall over the day.}
  key: [station, day]
```

A column has a `type` (`string`, `double`, `int32`, `int64`, `bool`, `date`, `timestamp`), a
`description`, and optionally a `unit`. There is no duration type, as Apache Iceberg has none:
store a time span as `int64` with a `unit`, as the aggregation schema's `lead_time` does in `s`.
A row must name each `required` column, and a column with `nullable: false` must hold a value.
The store adds `written_at` and `computed_at` to every table.

A column's `represents` tells the store and its readers what it holds, which adds what they do
with it. The names are the aggregation schema's columns, and a column with one of those names
represents it without saying so; mark only a column named otherwise, and rename a column that
holds something else under one of those names. At most one column represents each, except
`value`, and a column representing `collection_id`, `collection_version`, `feature_id` or
`period_start` must be in the key:

| `represents` | Column type | What it adds |
| --- | --- | --- |
| `dataset_id` | string | Filled with the dataset id; a row naming another is refused |
| `collection_id` | string | Filled with the feature collection a write reports on; goes with `feature_id` |
| `feature_id` | string | Checked against the collection's features; `feature` filter; join example in the README; latest values on the page |
| `feature_name` | string | Shown and sorted by on the page |
| `period_start` | date | Must be `required` and not `nullable`; stored as its period's first day; one period type per dataset; `start` and `end` filters; `period` and `period_end` in the rows API, so no column may take those names; temporal extent |
| `value` | number | A measured value: its unit in STAC; the first is shown on the page |
| `unit` | string | One unit per dataset, given to the value columns in STAC |
| `coverage` | double | From 0 to 1; a value with coverage 0 is refused |
| `collection_version` | string | Filled with the collection's current version; a write removes the collection's rows of other versions, and rows computed for an earlier version are refused |

A table without one of these skips what it adds: without a `feature_id` column, no collection is
checked and the README has no join example; without a `period_start` column, there is no temporal
extent and no latest values. A table without a `collection_id` column reports the whole world as
its spatial extent.

### Table templates

Data that arrives already aggregated, such as station series per district, DHIS2 data values or
model outputs, comes in through a table template, as rasters and vectors do through theirs. Table
templates are YAML lists in a `tables/` folder, read from core, then installed plugin packages,
then the instance `plugins_dir`; a later template with the same id replaces an earlier one. They
are listed at `GET /data-sources` with `itemType: "table"`, beside raster and vector data sources.

```yaml
- id: district_rainfall
  name: Rainfall by district
  description: Monthly rainfall per district, from the met office's stations.
  source: Met Office
  source_url: https://met.example.org/rainfall
  license: CC-BY-4.0
  providers:
    - {name: Met Office, url: https://met.example.org, roles: [producer, licensor]}
  period_type: monthly        # daily, weekly, dekadal, monthly or yearly
  schema: aggregation         # the default; a schema from a tables/schemas/ file
  collection: districts       # the feature collection the rows report on
  ingestion:
    plugin: open_geo_service.plugins.tables.csv_file.CsvTablePlugin
    params:
      path: data/rainfall.csv   # relative to the config file, or an http(s) URL
      columns: {feature_id: district, period_start: month, value: rainfall_mm}
      constants: {unit: mm}
```

A template names its schema by id; it cannot declare one inline, so a schema is written once
and shared. The schema must have a column representing `period_start`, since rows are fetched and
synced per period, and `collection` is required when it has one representing `collection_id`.
The template's description, source, licence and providers are the table's, on `/datasets`, its
STAC collection, README and page, and its `source_url` is the collection's `via` link.

`POST /ingestions` with the template's id fetches the periods from `start` to `end` and writes
their rows to the table dataset of the same id. Either may be left out: from the first, or to the
last, period the source has. Rows are checked against the schema and written once per ingestion,
so a refused row leaves the table as it was. A fetched period's rows replace the stored ones, so a
value the source has revised or withdrawn is revised or removed. `POST /sync/{dataset_id}` fetches
the periods after the table's last one; a table a pipeline computes has no template and refuses
sync with 409.

Plugins built on `FieldsTablePlugin`, such as the built-in one, read columns the same way: each
schema column from the source field of the same name, or of the name `columns` maps it to, while
`constants` gives a column one value for every row (`period_start: 2020` gives a source without a
period field its year). Values are read as their column's type, an empty one is missing, and a
period may be a date or a period id (`2026-01`, `2026-W01`, `2026`).

- `open_geo_service.plugins.tables.csv_file.CsvTablePlugin` reads one CSV file, once per ingestion
  or sync, from `path`: a file path relative to the config file, or an http(s) URL. Most files on
  the Humanitarian Data Exchange (data.humdata.org) can be read this way. The file is read whole
  into memory.

A template, with its `ingestion.params`, is public at `GET /data-sources`, so it holds no secrets:
a plugin reads a key or token from an environment variable, as raster plugins do (see
[Credentials](adding_custom_datasets.md#helpers-grid-inference-and-tuning)).

Rows name their features by id, and the store refuses an id the collection lacks. Use boundaries
of the same edition as the table: HDX's 2020 Sierra Leone population counts code Kambia and Port
Loko as they were before Karene and Falaba were created, and the current COD-AB boundaries
renumber both.

A plugin for another source subclasses `open_geo_service.tables.plugin.BaseTablePlugin` and
implements `periods(start, end)`, the period ids the source has, and `fetch_period(period_id)`,
that period's rows; one returning records of named fields subclasses `FieldsTablePlugin` and
implements only `records(start, end)`. The constructor gets the template's `ingestion.params`,
its `schema` and its `period_type`.

## 13. `/sync`

`/sync` advances an existing managed dataset from its latest local coverage toward a requested upstream period.

Available operations:

- `GET /sync/{dataset_id}/plan?end={period}` returns the planned sync action without downloading or writing data
- `POST /sync/{dataset_id}` executes the plan when a new version is needed

Implemented behavior:

- `temporal` datasets compare the next missing period with the requested or metadata-clamped latest period
- `release` datasets compare the current materialized release with the requested or metadata-clamped latest release
- `static` datasets return `not_syncable`
- preserve stable managed dataset identity
- use template-level `sync_execution`
- `append` execution reuses the sync planner's source-available delta and writes only periods missing from the committed store
- `rematerialize` execution downloads the complete planned contiguous union onto a temporary branch of the store and moves `main` to it only after validation
- return the updated dataset view plus structured `sync_detail`
- validate realized temporal coverage against the planned contiguous artifact scope; retain the caller's request scope separately as provenance

Current sync constraints:

- append execution is a delta-download plus canonical rebuild, not in-place Zarr mutation
- upstream availability is determined by each plugin's `periods()` method

### Release identity

A `release` dataset's template may declare a release identity, independent of `period_type`
and of temporal coverage. It has two halves:

```yaml
sync:
  kind: release
  version:
    value: R2025A # the identifier, verbatim as the source publishes it
    authority: worldpop # whose versioning scheme gives that identifier meaning
```

The pair is the identity — a bare `R2025A` or `1.0` says nothing on its own, so both halves
are required and neither is inferred. `value` is opaque: Open Geo Service never parses, orders or
normalises it, because its syntax belongs to the authority. Because it is stored exactly as
declared, a blank or whitespace-padded value is rejected rather than trimmed — otherwise
`" R2025A "` would be a different release from `R2025A`. `authority` is a stable machine
identifier (`worldpop`, `overture`, `geoservice`), never a display label — display names live on
`source` and `providers` — and it is compared exactly, so changing it renames every release
under it. Both are capped at 64 characters, and the same rules apply wherever an identity is
built: a template at registration, an artifact at materialization, a record on load.

That identity is stored on the materialized artifact and reported on every release plan:

```json
{
  "current_version": { "value": "R2025A", "authority": "worldpop" },
  "target_version": { "value": "R2025B", "authority": "worldpop" }
}
```

- `sync_detail.current_version` — the release the local artifact holds
- `sync_detail.target_version` — the release the template currently declares

It exists because a source can republish *the same periods* under a new revision, which no
period comparison can detect. When the two differ, sync rematerializes even though temporal
coverage is unchanged — and they are compared as a whole, so the same `value` under a
different `authority` is a different release. An artifact materialized before its template
declared a version has `current_version: null`; its release is unknown rather than
known-equal, so it rematerializes once to establish identity and then settles.

A version is a *logical release*, distinct from the other two identities on a record:
`artifact_id` is the exact materialization, and provenance is how it was produced. A derived
dataset does not inherit a version from its inputs — an openEO result carries no version
unless Open Geo Service deliberately releases it, as `{"value": "1.0", "authority": "geoservice"}`, with its
inputs recorded as provenance.

A template that declares no version keeps the period-based behaviour described above, and a
`temporal` dataset never carries a release identity however many periods it appends.

Rematerializing for a new release never shortens a managed dataset. If the declared release
cannot cover what is already held — the source reports nothing, stops short of the current
end, or no longer reaches back to the start — the plan reports:

- `action` is `no_op`
- `reason` is `release_version_unavailable`
- `message` names which end of the span the source falls short of

Executing that sync returns top-level `status: waiting_for_source` (**not** `up_to_date`,
which would claim the dataset is current when a newer release is declared).

Clients should treat `waiting_for_source` as "retry later": nothing was written, the existing
artifact and its version are untouched, and the same request succeeds once the source
publishes the declared release. Where the source *can* preserve existing coverage but reaches
only partway to the requested end, sync proceeds and clamps `target_end` to what is available,
reporting `target_end_source` as `plugin_availability`.

This guard is only as good as each plugin's `periods()` reporting. A plugin that enumerates
periods without regard to the revision it was configured with — WorldPop's returns a fixed
2015–2030 year list — reports every period as available even for a revision the upstream hub
has not published, so advancing such a template to an unpublished revision fails at fetch time
rather than returning `waiting_for_source`.

Configured availability policies:

- CHIRPS3 daily uses `open_geo_service.providers.availability.chirps3_daily_latest_available`; this clamps sync targets to the latest complete released source month
- ERA5-Land hourly uses `open_geo_service.providers.availability.lagged_latest_available` with a YAML-declared `lag_hours`
- WorldPop yearly uses `open_geo_service.providers.availability.worldpop_release_latest_available`; this can allow configured future projection years

Example dry-run plan:

```bash
curl -s "http://127.0.0.1:9000/sync/chirps3_precipitation_daily/plan?end=2024-02-10" | jq
```

Example execution:

```bash
curl -s -X POST "http://127.0.0.1:9000/sync/chirps3_precipitation_daily" \
  -H "Content-Type: application/json" \
  -d '{"end":"2024-02-10","publish":true}' | jq
```

## Manual Test Sequence

These commands assume the API is running on `http://127.0.0.1:9000` and that
`jq` is available.

### 1. Confirm configured extent

```bash
curl -s "http://127.0.0.1:9000/extent" | jq
```

### 2. Create an initial CHIRPS3 managed dataset

```bash
curl -s -X POST "http://127.0.0.1:9000/ingestions" \
  -H "Content-Type: application/json" \
  -d '{
    "dataset_id": "chirps3_precipitation_daily",
    "start": "2024-01-01",
    "end": "2024-01-31",
    "publish": true
  }' | jq
```

Expected:

- `status` is `completed`
- `dataset.dataset_id` is `chirps3_precipitation_daily`
- `dataset.extent.temporal.end` is `2024-01-31`

### 3. Inspect the managed dataset and publication

```bash
curl -s "http://127.0.0.1:9000/datasets/chirps3_precipitation_daily" | jq
curl -s "http://127.0.0.1:9000/stac/chirps3_precipitation_daily/collection.json" | jq
curl -s "http://127.0.0.1:9000/zarr/chirps3_precipitation_daily" | jq
```

### 4. Dry-run a CHIRPS3 append sync

```bash
curl -s "http://127.0.0.1:9000/sync/chirps3_precipitation_daily/plan?end=2024-02-10" | jq
```

Expected planning response:

- `sync_kind` is `temporal`
- `action` is `append`
- `reason` is `new_periods_available_for_append`
- `message` explains that existing data is present and which missing period range will be downloaded
- `current_start` is `2024-01-01`
- `current_end` is `2024-01-31`
- `target_end` is `2024-02-10`
- `target_end_source` is `request`
- `delta_start` is `2024-02-01`
- `delta_end` is `2024-02-10`

`append` here means Open Geo Service reuses the planner's source-available delta and
writes only missing periods to the existing Icechunk store. A rollback branch keeps the
version before the append until normalization and artifact registration succeed, and a
failure after that point resets the `ingest` branch to it.
Progress counts the new periods in this append, excluding already committed history.

If a complete store has lost its artifact record, repeating `/ingest` reconstructs the
record from the store without querying or fetching historical source data. Recovery
validates and normalizes the store and honors the request's publication setting.

Writers commit to the `ingest` branch; readers open `main`, which publishing moves. Every reader
opens it: `/zarr`, `/icechunk`, openEO, STAC, and tools outside GeoService. `main` is the branch
Icechunk readers open by default, so GDAL (`ICECHUNK:<path>`), the Icechunk libraries and QGIS
get the published version without being told a branch. Until a dataset is first published, `main`
is the repository's initial, empty snapshot, and GeoService's own pages read `ingest` for it.

- **An ingest or sync** commits each period to `ingest` as it is fetched, as one snapshot per run:
  later periods amend the run's first commit. When the update is complete and recorded,
  `main` moves to it, so readers never see a sync half done. A sync that fails part way
  keeps the periods it committed on `ingest` for the next attempt to resume from, and readers
  keep the version they had.
- **A rematerialization or an overwrite** is built on a temporary branch, from `ingest`, and
  `ingest` moves to it in one step once it is fetched, validated and normalized. A pyramid rebuild
  is one commit. A killed ingest leaves only its temporary branches, which the next ingest of
  that store removes. If rollback itself fails, the job reports it and names the rollback branch,
  which still points at the version before the ingest.
- **Publication decides, the record follows.** Publishing moves `main` first and then marks
  the record published, and a sync of a published dataset moves the branch with it. The record
  notes the snapshot it describes. A writer started after a crash between the two marks the
  record published, or describes the branch's version on it when the snapshots differ. Whatever
  `main` moves to is marked complete, so a rollback may return to any version readers were served.
- **A store written when writers committed to `main`** and readers opened a `published` branch is
  moved to this layout when the writer starts: `ingest` takes what `main` held, and `main` what
  `published` held, or the initial snapshot for a dataset never published.

**Versions and rollback.** Each sync leaves one snapshot in the history of `ingest`: its periods,
pyramid levels and other normalization in one commit, marked complete once the sync has finished.
The snapshots of the last `snapshot_retention_days` (default 30, see the
[instance guide](instance_guide.md)) are kept, also across an overwrite, and older ones are
expired at the next update of the store. A sync that fails part way leaves its periods on `ingest`
for the retry, unmarked.

A dataset can be rolled back to any kept, complete version by publishing it again. It writes to
the store, so it runs in the writer: stop the server first, and pause the dataset's schedule if
the rollback has to outlast the next sync. Then, on the host:

```python
from open_geo_service.ingestions.services import get_latest_artifact_for_dataset_or_404, publish_artifact_record

record = get_latest_artifact_for_dataset_or_404("chirps3_precipitation_daily")
publish_artifact_record(record.artifact_id, snapshot_id="<snapshot id>")
```

The record then describes that version, its coverage and statistics, while `ingest` keeps the
newer ones. The next sync publishes `ingest` again, also when nothing new is due, and the record
describes it again; so does publishing without a snapshot id. The
thumbnail and the size still describe the store as a whole, and no update event is sent. A
snapshot that is not a complete, kept version of the store is refused.

**Size.** A raster's recorded size is what Icechunk reports for the chunks any branch reaches,
so it includes the versions kept for the retention period: a daily dataset grows by about a
retention period's worth of syncs compared with keeping only the latest version.

**Collection.** A rolled-back append, an abandoned replacement and an expired snapshot leave data that no branch
reaches, and Icechunk keeps it until collected. Only data that no branch or tag reaches is
removed. Data committed in the last hour is kept as well, so a client that opened a version just
before it became unreachable can finish; one still reading it after that can fail with "object
not found" and has to reopen the dataset.

Collection runs right after a rollback or a replacement, and when the next ingest finds the
branches of a killed one. What the hour kept is marked in `<data_dir>/gc-pending/<id>` and collected once
the hour has passed: at the next ingest of that store, at startup, and every 15 minutes on a
writable instance.

Where these timestamps come from:

- `current_start` and `current_end` come from the latest stored artifact coverage
- `target_end` comes from the explicit `end` query parameter, or defaults to today in the dataset-native period format when omitted
- `target_end_source` tells you whether `target_end` came from `request`, `default_today`, `current_coverage`, or was clamped by source availability
- `delta_start` is the first period after `current_end`
- `delta_end` is the resolved target period after any availability clamping

If `end` is omitted, the planner defaults to the current date. For example, calling
`/sync/chirps3_precipitation_daily/plan` on `2026-04-20` after ingesting
through `2024-01-31` first resolves the target from today's date, then applies
CHIRPS3 availability. Because CHIRPS3 daily sync is configured to use complete
released source months, the target may be clamped below today's date and
`target_end_source` will be `default_today_clamped_by_availability`.

For controlled tests, always pass an explicit `end`. If the explicit `end`
extends beyond the configured provider availability, `target_end_source` will be
`request_clamped_by_availability`.

### Availability clamping example

If CHIRPS3 currently has complete released data through `2026-03-31` and you ask
for:

```bash
curl -s "http://127.0.0.1:9000/sync/chirps3_precipitation_daily/plan?end=2026-04-21" | jq
```

Expected:

- `target_end` is `2026-03-31`
- `target_end_source` is `request_clamped_by_availability`
- the sync does not ask the upstream downloader for unavailable April daily data

### 5. Execute the CHIRPS3 sync

```bash
curl -s -X POST "http://127.0.0.1:9000/sync/chirps3_precipitation_daily" \
  -H "Content-Type: application/json" \
  -d '{
    "end": "2024-02-10",
    "publish": true
  }' | jq
```

Expected:

- `status` is `completed`
- `sync_detail.action` is `append`
- `sync_detail.current_end` was `2024-01-31`
- `sync_detail.delta_start` is `2024-02-01`
- `sync_detail.delta_end` is `2024-02-10`
- `sync_detail.target_end` is `2024-02-10`
- the returned `dataset.dataset_id` is still `chirps3_precipitation_daily`
- the returned dataset has a newer version in `versions`
- the returned dataset coverage ends at `2024-02-10`, even if the upstream downloader cached the full February source month

You can then extend the same managed dataset again:

```bash
curl -s -X POST "http://127.0.0.1:9000/sync/chirps3_precipitation_daily" \
  -H "Content-Type: application/json" \
  -d '{
    "end": "2024-02-20",
    "publish": true
  }' | jq
```

Expected:

- `sync_detail.current_end` was `2024-02-10`
- `sync_detail.delta_start` is `2024-02-11`
- `sync_detail.delta_end` is `2024-02-20`
- returned dataset coverage ends at `2024-02-20`
- execution may be fast when the provider cache already contains the needed source files

### 6. Confirm no-op behavior

Run the same plan again with the current end:

```bash
curl -s "http://127.0.0.1:9000/sync/chirps3_precipitation_daily/plan?end=2024-02-20" | jq
```

Expected:

- `action` is `no_op`
- `reason` is `no_new_period`
- `message` explains that the requested target is already covered locally

### 7. Test release-style sync with WorldPop

Create an initial WorldPop managed dataset:

```bash
curl -s -X POST "http://127.0.0.1:9000/ingestions" \
  -H "Content-Type: application/json" \
  -d '{
    "dataset_id": "worldpop_population_global2_100m",
    "start": "2020",
    "end": "2020",
    "publish": true
  }' | jq
```

Plan a later release:

```bash
curl -s "http://127.0.0.1:9000/sync/worldpop_population_global2_100m/plan?end=2021" | jq
```

Expected:

- `sync_kind` is `release`
- `action` is `rematerialize`
- `reason` is `new_release_available`
- `target_end` is `2021`

Execute the release sync:

```bash
curl -s -X POST "http://127.0.0.1:9000/sync/worldpop_population_global2_100m" \
  -H "Content-Type: application/json" \
  -d '{
    "end": "2021",
    "publish": true
  }' | jq
```

Expected:

- `status` is `completed`
- `sync_detail.action` is `rematerialize`
- `dataset.dataset_id` is `worldpop_population_global2_100m`

### 8. Observe release identity

Plan again with the end you just materialized:

```bash
curl -s "http://127.0.0.1:9000/sync/worldpop_population_global2_100m/plan?end=2021" | jq \
  '{action: .action, reason: .reason, current_version, target_version}'
```

Expected:

- `current_version` and `target_version` are both `{"value": "R2025A", "authority": "worldpop"}`
- `action` is `no_op` and `reason` is `no_new_release` — matching releases fall through to the
  period comparison

To see a release change drive a sync, edit the template's `sync.version.value` (and the
plugin's matching `ingestion.params.revision`) to a published revision and plan again.
Expected:

- `action` is `rematerialize`
- `reason` is `release_version_changed`
- `target_end` is unchanged from the current coverage end — a version change rewrites the
  existing span rather than truncating it to today

If the declared revision is not yet published by the source, the same plan returns `no_op`
with `reason: release_version_unavailable`; executing the sync returns
`status: waiting_for_source`, provided the plugin's `periods()` reports availability for that
revision — see **Release identity** above.

## Summary

The current branch is no longer an artifact-first API.

The public contract is now:

- ingest with `/ingestions`
- discover the configured extent with `/extent`
- discover managed datasets with `/datasets`
- discover published Zarr-backed datasets with `/stac/catalog.json`
- access raw native data with `/zarr/{dataset_id}`

Artifacts remain internal because Open Geo Service still needs storage and provenance records behind ingestion and publication, but those internals are no longer exposed as first-class public resources.
