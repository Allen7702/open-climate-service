# API reference

This page is for developers who call the Open Geo Service API from a script, a notebook or
another system. It lists every endpoint, then describes the main resources: what a request
takes, what it answers, and the status codes worth handling.

- **Base URL.** The instance's address, `http://127.0.0.1:9000` on a local instance (`make run`).
  Paths below are relative to it.
- **Authentication.** Send a token as `Authorization: Bearer <secret>` where the instance requires
  one; see [Authentication](../security/authentication.md).
- **Interactive documentation.** Every instance serves its OpenAPI description at `/docs`, where
  each request and response schema can be read and tried.

To follow a first ingest, sync and read step by step, see [Try the API](try-the-api.md).

## Endpoints

Generated from the API's OpenAPI description when this site is built.

<!-- openapi:endpoints -->

openEO, pipelines, schedules and exports have their own guides: [openEO](../analysis/openeo.md),
[Pipelines](../automation/pipelines.md), [Scheduled sync](../automation/scheduled-sync.md) and
[Export plugins](../plugins/exports.md#deliver-a-saved-export). Workflows stored at
`/process_graphs` are described in [Workflow plugins](../plugins/workflows.md).

## Data sources

`GET /data-sources` lists the data sources this instance can fetch from: raster data sources
first, then feature collection and table data sources. Each is its dataset template plus:

- `itemType`: `coverage`, `feature` or `table`, as on `/datasets`;
- `ingestable`: whether the instance can fetch it now, with `ingestion_error` saying why not when
  a raster or table template's plugin cannot be loaded;
- `license`: the template's licence as a label, link and obligations;
- `classes`, for a categorical raster, each with the colour it is drawn in.

`GET /data-sources/{dataset_id}` adds, for a raster or table data source, `ingest`: the start
and end an ingest form offers, whether a start is required, and the period format. A feature
collection or table data source reports `has_data`, whether it has been fetched. An unknown id
is `404`.

A raster or table data source is fetched with `POST /ingestions`, a feature collection with
`POST /features/{collection_id}/refresh`.

## Extent

`GET /extent` returns the extent configured for the instance, read-only at runtime:

```json
{
  "name": "Sierra Leone",
  "description": null,
  "bbox": [-13.5, 6.9, -10.1, 10.0]
}
```

`404` when no extent is configured. Every ingestion is clipped to it, so no request takes a
bounding box.

## Ingestions and jobs

`POST /ingestions` creates or extends a managed dataset from a data source:

| Field | Default | Meaning |
| --- | --- | --- |
| `dataset_id` | required | The data source, as listed at `GET /data-sources` |
| `start` | none | First period to ingest. Required for a historical dataset; may be left out for a forecast (`temporal_direction: future`, from now), a climatology (its whole reference period) or a table (its source's first period) |
| `end` | latest | Last period to ingest. Left out, the latest period the source has, or the end of a climatology's reference period |
| `overwrite` | `false` | Rebuild the store rather than add to it. A published dataset is rebuilt over at least the range it holds, never a shorter one; to keep a shorter range, delete the dataset and ingest it again |
| `publish` | `true` | Publish the resulting version |

Periods are written in the data source's period format (`2024-01-01`, `2024-01`, `2024`). Every
dataset is stored as an Icechunk repository, a GeoParquet file or a Parquet file according to its
kind; there is no format to choose.

Without a `Prefer` header the request runs to the end and answers `200` with `status:
"completed"` and the dataset's summary, as on `/datasets`. Its `ingestion_id` is the id of the
version it wrote:

```json
{
  "ingestion_id": "a7e06c93-ba78-4c74-b772-160927fdb463",
  "status": "completed",
  "dataset": {
    "dataset_id": "chirps3_precipitation_daily",
    "source_dataset_id": "chirps3_precipitation_daily",
    "dataset_name": "Precipitation (CHIRPS3)",
    "short_name": "Precipitation",
    "description": "Daily rainfall total over land at 5 km, from satellite estimates calibrated against station observations. Covers 60 degrees south to 60 degrees north from 1981 onwards.",
    "itemType": "coverage",
    "variable": "precip",
    "period_type": "daily",
    "units": "mm",
    "resolution": "5 km x 5 km",
    "source": "CHIRPS v3, via dynamical.org",
    "source_url": "https://dynamical.org/catalog/ucsb-chc-chirps-analysis-final/",
    "license": "CC-BY-4.0",
    "license_url": null,
    "providers": [
      {
        "name": "UCSB Climate Hazards Center",
        "description": null,
        "roles": ["producer", "licensor"],
        "url": "https://www.chc.ucsb.edu/data/chirps"
      },
      {
        "name": "dynamical.org",
        "description": "Mirror host: republishes CHIRPS3 final daily as an Icechunk Zarr store on AWS Open Data.",
        "roles": ["processor", "host"],
        "url": "https://dynamical.org/catalog/ucsb-chc-chirps-analysis-final/"
      }
    ],
    "extent": {
      "spatial": {
        "xmin": -13.52499751932919,
        "ymin": 6.92499920912087,
        "xmax": -10.124997468665242,
        "ymax": 10.02499925531447
      },
      "temporal": { "start": "2024-01-01", "end": "2024-01-31" }
    },
    "provisional_periods": [],
    "last_updated": "2026-04-01T09:03:28.691120Z",
    "links": [
      { "href": "/datasets/chirps3_precipitation_daily", "rel": "self", "title": "Dataset detail" },
      {
        "href": "/stac/rasters/chirps3_precipitation_daily/collection.json",
        "rel": "stac",
        "title": "STAC collection"
      }
    ],
    "publication": { "status": "published", "published_at": "2026-04-01T09:03:28.692230Z" }
  }
}
```

With `Prefer: respond-async` the ingestion runs as a background job. The answer is `202` with
`Location: /ingestions/jobs/{job_id}`, `ingestion_id` set to the job id and `dataset` null.
`GET /ingestions/jobs/{job_id}` reports the job's `status` (`accepted`, `running`, `retrying`,
`successful`, `failed` or `cancelled`), its progress, and its result or `error`.
`DELETE /ingestions/jobs/{job_id}` asks it to stop, and answers `202`: a job stops at its next
checkpoint. Syncs and feature collection
refreshes sent with the same header are jobs at the same path.

A [derived data source](../datasets/derived-datasets.md#keep-a-derived-dataset-current-with-a-recipe), such as an anomaly an instance defines in its `plugins_dir`,
with a recipe is created the same way, after its inputs have been ingested and published:

```bash
curl -s -i -X POST http://127.0.0.1:9000/ingestions \
  -H "Content-Type: application/json" \
  -d '{"dataset_id": "rain_monthly_anomaly"}'
```

It runs the recipe as an openEO batch job and answers `202` with `Location: /jobs/{job_id}` and
the job's id as `ingestion_id`; follow the job at `GET /jobs/{job_id}`. That is an openEO job, not
an ingestion job, so a client following both kinds of data source reads the `Location` header
rather than building the URL from `ingestion_id`. Like every `Location` from `/ingestions` and
`/sync`, the path includes any prefix the instance is mounted under. The dataset is computed over
its input's whole coverage, or the range a recipe such as a normal's fixes, and replaces what it
held; `start`, `end`, `overwrite` and `publish: false` are refused. Once created, the dataset is
computed again for each update of its input.

`GET /ingestions` lists the versions ingested, newest first, each as above;
`GET /ingestions/{ingestion_id}` returns one.

### Ingestion failures

A request that cannot run answers with a message that says why:

| Status | When |
| --- | --- |
| `400` | The request or the data source cannot work: a required `start` left out, a data source with no plugin that loads, a missing spatial or configuration input |
| `404` | No data source with that id, or no extent configured |
| `409` | The source cannot serve the requested range (no data, periods out of order or with gaps), an `overwrite` would shorten a published dataset, another write of the same store is running, or a raster or vector data source shares its id with a table |
| `502` | The data provider failed, could not be reached, or the instance lacks access to it |
| `504` | The HTTP client reports that the provider did not answer in time. A remote Zarr read that runs past its overall five-minute limit is still a `500`: that limit raises the same error as Open Geo Service's own locks, so it is not taken for the provider's |
| `503` | The server is a reader (`role: reader`), which refuses every write |

A `502` covers these cases:

- **The instance lacks access.** The plugin says what is missing: an API key, a licence to accept
  or an application to approve. Its message is the detail.
- **The provider refused or failed the request.** The detail names the provider's host and its HTTP
  status, with the provider's own explanation when it gives one, or the plugin's own message when
  it found the refusal itself (a release the provider no longer publishes, say). It never includes
  the request URL, which may carry credentials. The full error stays in the server log.
- **The provider could not be reached.** The detail names its host: "The data provider
  thredds.met.no could not be reached".

```json
{
  "detail": "The data provider ewds.climate.copernicus.eu answered 403 Forbidden: required licences not accepted"
}
```

A feature collection refresh (`POST /features/{id}/refresh`) answers its provider's failures the
same way. An async ingestion or refresh, a sync job and a scheduled sync record the same message in the job's
`error.message`, as the request has already been answered with `202`. Any other failure is a
`500`, with the traceback in the server log.

## Datasets

A dataset id names one dataset: a raster, a feature collection or a table. An ingest, refresh,
openEO publication or table write under an id a dataset of another kind holds is refused.

`GET /datasets` lists the managed datasets: rasters, feature collections and tables. A dataset
the caller may not read is not among `items`; it is named, by id and title only, in
`restricted`:

```json
{
  "kind": "DatasetList",
  "items": [ { "dataset_id": "chirps3_precipitation_daily", "...": "as in the ingestion response" } ],
  "restricted": []
}
```

Worth knowing about a dataset record:

- `itemType` says what the dataset holds: `coverage` for a raster, `feature` for a feature
  collection, `table` for a table of rows. Filter a listing on it. The name and the `feature` value
  come from OGC API - Features; `/datasets` is Open Geo Service's own API, and borrows no more of an
  OGC collection than that.
- `variable` and `period_type` are `null` together for a feature collection, which measures
  nothing and has no time axis.
- `license` is an SPDX identifier, an SPDX expression for a table computed from several sources
  (`CC-BY-4.0 AND ODbL-1.0`), or `other` for a licence without one. It is never absent: a template
  that declares none reports `other`. `license_url` links the licence text where one is known, and
  `providers` names the organisations that made the data.
- `description` is the template's own prose, and says what the values mean
  (`chirps3_precipitation_monthly` says it holds monthly totals).
- `extent` is the data actually held, not the configured extent.
- `provisional_periods` lists the periods fetched from a source's preliminary product, to be
  replaced once their final version is expected (see
  [Preliminary periods](architecture.md#preliminary-periods)).
- `links` has `self`; `stac`, the dataset's STAC collection, once it is published; `features` for a
  published feature collection; and two `rows` links, CSV and JSON, for a published table.
  A raster's Icechunk repository is named by its STAC collection's `icechunk` asset rather than
  linked here.

`GET /datasets/{dataset_id}` adds `versions`, the versions held, each with its `format`
(`icechunk`, `geoparquet` or `parquet`), coverage and request; and `provenance` for a dataset a
workflow produced: the job, its process graph digest and the datasets it read. A record describes
the newest version, published or not; the published routes (`/stac`, `/features`, `/tables`)
serve the newest published one, as does `main` in a raster's repository.

`GET` and `PUT /datasets/{dataset_id}/access` read and set who may read a dataset, for operators
only; see [Private data](../security/restricting-data-access.md#private-data). `PUT` is `409` while authentication is
off, and works on an id nothing has been ingested to yet, so data can be restricted before its
first version exists.

### Thumbnails

`GET /datasets/{dataset_id}/thumbnail.png` serves a PNG preview: one representative slice of a
raster, styled with the template's `display.colormap`, longest side 1024 px, missing values
transparent; for a feature collection or a table, its features. It is written after each
ingest, sync, refresh or table write. The route answers `404` only when none has been produced yet. A later run
that fails to draw leaves the previous image, so a thumbnail can be a run or more out of date. The
STAC collection names it as its `thumbnail` asset only while the image exists.

### Delete a dataset

`DELETE /datasets/{dataset_id}` removes a raster, feature collection or table dataset: every
version of it, its folder `catalog/<kind>/<dataset_id>/` and its sync schedule. It leaves
`/datasets`, the STAC catalog and openEO at once. Operators only; it answers 204.

```bash
curl -s -X DELETE -H "Authorization: Bearer $TOKEN" http://127.0.0.1:9000/datasets/mosquito_hotspots
```

- **409** while the dataset is in use: an ingest, sync, feature refresh, derived-dataset
  refresh, or openEO job saving to it is queued or running, a pipeline reads or writes it, or a
  derived dataset whose recipe reads it exists (the normal as well as the input of an anomaly).
  The detail names each: wait for the job, change or delete the pipeline, or delete the derived
  dataset first, then delete again. A recipe whose derived dataset was never made does not hold
  its input. A derived dataset itself can be deleted, and its recipe computes it again on its
  next run.
- **404** for an id with no dataset.
- **503** when the dataset is deleted but some of its files could not be removed, as when the
  bucket is unreachable. Deleting it again, or restarting Open Geo Service, removes them; until then
  nothing can be ingested under the id.

What stays: the dataset's access restriction, so data ingested again under the same id is as
restricted as before (lift it with `PUT /datasets/{dataset_id}/access`), and its dataset
template, unless Open Geo Service generated it for an openEO job's result.

## Rasters: Icechunk repositories

`/stac/rasters/{dataset_id}/data.icechunk/{path}` serves the files of a raster's Icechunk
repository, beside its collection, which the Icechunk libraries in Python and JavaScript read:

```python
import icechunk, xarray as xr

repo = icechunk.Repository.open(
    icechunk.http_storage("http://127.0.0.1:9000/stac/rasters/chirps3_precipitation_daily/data.icechunk/")
)
ds = xr.open_zarr(repo.readonly_session("main").store, zarr_format=3, consolidated=False)
```

`GeoService("http://127.0.0.1:9000").open_dataset("chirps3_precipitation_daily")` in the Python
client does the same (see [Accessing data](../interfaces/accessing-data.md)). From GDAL 3.14, GDAL opens a repository
through its `repo` file:
`gdalinfo "ICECHUNK:/vsicurl/http://127.0.0.1:9000/stac/rasters/chirps3_precipitation_daily/data.icechunk/repo"`.

The repository is the `icechunk` asset of the STAC collection, always of type
`application/vnd.zarr+icechunk`, with a link relative to the written `collection.json` (abridged):

```json
"icechunk": {
  "href": "./data.icechunk/",
  "type": "application/vnd.zarr+icechunk",
  "roles": ["data"],
  "zarr:node_type": "group",
  "zarr:zarr_format": 3,
  "xarray:open_kwargs": { "zarr_format": 3, "consolidated": false }
}
```

A raster whose grid exceeds 1024 x 1024 cells is stored as a pyramid, whose root has no data
variables. Its data at full resolution is level `0`, so its `xarray:open_kwargs` add
`"group": "0"`; pass `group="0"` to `xr.open_zarr` as well. The Python client opens it for you.

### Versions, branches and rollback

Writers commit to the `ingest` branch; readers open `main`, which publishing moves. Every reader
opens it: STAC, openEO, and tools outside Open Geo Service. `main` is the branch Icechunk
readers open by default, so GDAL, the Icechunk libraries and QGIS get the published version
without being told a branch. Until a dataset is first published, `main` is the repository's
initial, empty snapshot, and Open Geo Service's own pages read `ingest` for it.

- **An ingest or sync** commits the periods it fetches to `ingest` in batches of the plugin's
  `commit_batch_size`, as one snapshot per run: later batches amend the run's first commit. When
  the update is complete and recorded, `main` moves to it, so readers never see a sync half done.
  A sync that fails part way keeps the batches it committed on `ingest` for the next attempt to resume from, and readers keep the version they
  had.
- **A rematerialization or an overwrite** is built on a temporary branch, from `ingest`, and
  `ingest` moves to it in one step once it is fetched, validated and normalized; publishing then
  moves `main`. A pyramid rebuild is one commit. A killed ingest leaves only its temporary
  branches, which the next ingest of that store removes. If rollback itself fails, the job reports
  it and names the rollback branch, which still points at the version before the ingest.
- **Publication decides, the record follows.** Publishing moves `main` first and then marks the
  record published, and a sync of a published dataset moves the branch with it. The record notes
  the snapshot it describes. A writer started after a crash between the two marks the record
  published, or describes the branch's version on it when the snapshots differ. Whatever `main`
  moves to is marked complete, so a rollback may return to any version readers were served.

Each sync leaves one snapshot in the history of `ingest`: its periods, pyramid levels and other
normalization in one commit, marked complete once the sync has finished. The snapshots of the last
`snapshot_retention_days` (default 30, see the [instance guide](../setup/instance-guide.md)) are kept, also
across an overwrite, and older ones are expired at the next update of the store.

A dataset can be rolled back to any kept, complete version by publishing it again. It writes to
the store, so it runs in the writer: stop the server first, and pause the dataset's schedule if the
rollback has to outlast the next sync. Then, on the host:

```python
from open_geo_service.ingestions.services import get_latest_artifact_for_dataset_or_404, publish_artifact_record

record = get_latest_artifact_for_dataset_or_404("chirps3_precipitation_daily")
publish_artifact_record(record.artifact_id, snapshot_id="<snapshot id>")
```

The record then describes that version, its coverage and statistics, while `ingest` keeps the
newer ones. The next sync publishes `ingest` again, also when nothing new is due, and the record
describes it again; so does publishing without a snapshot id. The thumbnail and the size still
describe the store as a whole, and no update event is sent. A snapshot that is not a complete,
kept version of the store is refused.

**Size.** A raster's recorded size is what Icechunk reports for the chunks any branch reaches, so
it includes the versions kept for the retention period. Measuring it reads every kept version, so
a sync that only appended adds the chunks it wrote to the previous size instead, and the size is
measured in full after each collection. In between it can differ slightly from the store.

**Collection.** A rolled-back append, an abandoned replacement and an expired snapshot leave data
that no branch reaches, and Icechunk keeps it until collected. Only data that no branch or tag
reaches is removed. Data committed in the last hour is kept as well, so a client that opened a
version just before it became unreachable can finish; one still reading it after that can fail
with "object not found" and has to reopen the dataset. Collection runs right after a rollback, a
replacement or a pyramid rebuild, and when the next ingest finds the branches of a killed one.
Expiry alone is collected at most once a week per store, as collecting reads every kept version
and lists every file of the store. What the hour kept is marked in the state database and
collected once the hour has passed: at the next ingest of that store, at startup, and every 15
minutes on a writable instance.

## Sync

`/sync` advances a managed dataset from the coverage it holds toward a later period:

- `GET /sync/{dataset_id}/plan?end={period}` returns the plan, without fetching or writing.
- `POST /sync/{dataset_id}` with `{"end": ..., "publish": true}` carries it out. Both fields are
  optional: `end` defaults to today in the dataset's period format, `publish` to `true`. With
  `Prefer: respond-async` it is a job, as for an ingestion.

The template's `sync.kind` decides the plan:

- `temporal` datasets compare the next missing period with the target end;
- `release` datasets compare the release held with the one the template declares, then the
  periods;
- `static` datasets answer `action: not_syncable`.

The template's `sync.execution` decides how new periods are written: `append` writes only the
periods missing from the store, and `rematerialize` builds the whole span again on a temporary
branch, which replaces `ingest` once it is validated (see
[Versions, branches and rollback](#versions-branches-and-rollback)).

The plan, and `sync_detail` in the answer to `POST`, carry:

| Field | Meaning |
| --- | --- |
| `sync_kind`, `action`, `reason`, `message` | The plan: `append`, `rematerialize`, `no_op` or `not_syncable`, with a stable reason and an explanation |
| `current_start`, `current_end` | The coverage held before the sync |
| `target_end` | The period the sync runs to |
| `target_end_source` | Where `target_end` came from: `request` (the `end` given), `default_today` (no `end`), `plugin_availability` (lowered to the last period the source has) or `current_coverage` (the end held, for a release that must not shrink the dataset, or a static dataset) |
| `delta_start`, `delta_end` | The new periods to fetch |
| `refresh_start`, `refresh_end` | Stored preliminary periods to fetch again (see [Preliminary periods](architecture.md#preliminary-periods)) |
| `current_version`, `target_version` | For a release dataset, the release held and the one declared |

The answer to `POST` has `status`: `completed` when a version was written, `up_to_date` when
nothing was due, or `waiting_for_source` (below); `dataset`, the dataset's detail; and
`sync_detail`.

Upstream availability is what each plugin's `periods()` reports: the planner asks it before
deciding, and lowers `target_end` to the last period it lists, so a sync never asks for periods
the source does not have. When it lists none, the plan is `no_op`.

### Release identity

A `release` dataset's template may declare a release identity, independent of `period_type` and
of temporal coverage:

```yaml
sync:
  kind: release
  version:
    value: R2025A # the identifier, verbatim as the source publishes it
    authority: worldpop # whose versioning scheme gives that identifier meaning
```

The pair is the identity, so both halves are required and neither is inferred. `value` is opaque:
Open Geo Service never parses, orders or normalises it, and a blank or whitespace-padded value is
refused rather than trimmed. `authority` is a stable machine identifier (`worldpop`, `overture`,
`geoservice`), never a display label, and is compared exactly, so changing it renames every
release under it. Both are capped at 64 characters.

The identity is stored on each version and reported on every release plan as `current_version`
(the release held) and `target_version` (the release the template declares):

```json
{
  "current_version": { "value": "R2025A", "authority": "worldpop" },
  "target_version": { "value": "R2025B", "authority": "worldpop" }
}
```

A source can republish the same periods under a new revision, which no period comparison can
detect. When the two identities differ, compared as a whole, sync rematerializes even though the
coverage is unchanged (`reason: release_version_changed`). A version held without an identity has
`current_version: null`; it rematerializes once (`release_version_unknown`) and then settles. A
derived dataset does not inherit a version from its inputs; they are recorded as its provenance.
A template that declares no version keeps the period-based behaviour, and a `temporal` dataset
never carries a release identity.

Rematerializing for a new release never shortens a managed dataset. If the declared release
cannot cover what is already held (the source reports nothing, stops short of the current end, or
no longer reaches back to the start) the plan is `no_op` with `reason:
release_version_unavailable`, and its `message` names which end falls short. Carrying it out
returns `status: waiting_for_source`: nothing was written, and the same request succeeds once the
source publishes the release. Where the source covers the existing span but reaches only partway
to the requested end, sync proceeds and lowers `target_end`, with `target_end_source:
plugin_availability`.

This guard is only as good as each plugin's `periods()`. A plugin that lists periods without
regard to the revision it was configured with (WorldPop's returns the years 2015 to 2030) reports
every period as available even for a revision the source has not published, so such a sync fails
when it fetches rather than returning `waiting_for_source`.

## Feature collections

`GET /features` lists the feature collections this instance holds, such as boundaries and health
facilities, stored as GeoParquet. They are also listed under `/datasets` with `itemType: "feature"`;
`/features` is where the vector facts are. As on `/datasets`, a collection the caller may not read
is named in `restricted`:

```json
{
  "kind": "FeatureCollectionList",
  "items": [
    {
      "id": "districts",
      "name": "District boundaries",
      "description": "District boundaries from the national hierarchy.",
      "license": "CC-BY-4.0",
      "license_url": null,
      "attribution": "Ministry of Health",
      "id_property": "orgUnitCode",
      "feature_count": 202,
      "geometry_types": ["Polygon"],
      "primary_geometry": "geometry",
      "crs": "EPSG:4326",
      "version": null,
      "extent": {
        "spatial": { "xmin": -13.5, "ymin": 6.9, "xmax": -10.1, "ymax": 10.0 },
        "temporal": { "start": null, "end": null }
      },
      "last_updated": "2026-09-21T10:14:02.118330Z",
      "refresh_blocked": null
    }
  ],
  "restricted": []
}
```

Worth knowing:

- **A record is what makes a collection exist.** The listing reads records, never the filesystem,
  so a GeoParquet file placed in the store directory by hand does not appear. Unpublished
  collections are listed too: `/features` reports what the instance holds, and publication decides
  what the catalogs advertise.
- `id_property` names the property each feature is identified by. Its value becomes the location
  column of an export, so it must identify exactly one feature.
- `crs` is the CRS the geometry is stored in. A collection in a projected CRS reports its own
  extent under `extent.spatial` and the WGS 84 one under `extent.spatial_wgs84`, as a raster does.
- `geometry_types` is read from the stored file's metadata. An empty list means the file declares
  none, not that it has no geometry.

`POST /features/{collection_id}/refresh?publish=true` fetches a collection from its template's
provider, creating or replacing it. It is `404` for an unknown template and `400` for one naming a
provider this instance does not have, both before anything runs. With `Prefer: respond-async` it
answers `202` with `Location: /ingestions/jobs/{job_id}`.

A published collection is served as files:

- `GET /features/{collection_id}/data.parquet` is the stored GeoParquet, the collection's STAC
  `data` asset.
- `GET /features/{collection_id}/data.pmtiles` is a PMTiles archive of vector tiles, read with
  range requests, built from the GeoParquet at each refresh and simplified per zoom: for display
  only, as aggregation reads the GeoParquet. If its build fails, the refresh still succeeds, the
  route answers `404` and the STAC collection has no `tiles` asset.
- `GET /features/{collection_id}/names` returns each feature's display name by its id
  (`displayName`, or else `name`), the names a pipeline gives the values it keeps or sends. A
  client that shows values per feature, which carry only its id, reads them here.
- `GET /features/{collection_id}/styles/default.json` is the MapLibre style the map viewer draws
  the collection with. It is the `style` asset of the collection in openEO, and of the written STAC
  collection when `GEOSERVICE_BASE_URL` is set.

## Table datasets

A table dataset holds rows in one Parquet file, with the columns its schema declares (see
[Table schemas](../plugins/tables.md#table-schemas)). Most hold the built-in aggregation schema:
values per feature and period, such as monthly precipitation per district, which this section
describes. A table is listed under `/datasets` with `itemType: "table"`, and its rows are served
as JSON or, with `format=csv`, as CSV:

```bash
curl -s "http://127.0.0.1:9000/tables/precip_districts/rows?collection=districts&start=2026-01-01&reducer=mean" | jq
curl -s "http://127.0.0.1:9000/tables/precip_districts/rows?format=csv"
```

Filters: `collection`, `feature`, `start` and `end` (inclusive bounds on the period's first day),
`reducer` and `weights`. A filter on a column the table does not have is `400`. Only published
tables are served; another id is `404`. `GET /tables/{dataset_id}/data.parquet` serves the
Parquet file as stored.

Each row names its `collection_id`, `feature_id`, its period, `value` and `unit`, and, for computed
rows, the `reducer` and `coverage`, the share of the feature with valid cells. `weights` is empty, as
weighted aggregation is not yet recorded. A value per class (people per hazard class, say) has a
`class`. A missing value is `null`, or an empty cell in CSV, never 0.

A period is given three ways: `period` names it as raster datasets name theirs (`2026-01`,
`2026-W01`, `2026-Q2`, `2026`; a day or a dekad by its date), and `period_start` and `period_end`
are its first and last day. Only `period_start` is stored. A table has one period type, or none,
and one unit, both set by its first write; rows with another are refused. A row dated other than
on its period's first day is stored at its period's start. `publish` applies to a table's first
write; later writes keep it published or not.

A table holds current values only, one row per feature, period, class, reducer and weights. A
revised value replaces the previous one, and its `written_at` says when it last changed; the same
value written again keeps its row. Rows written for a new version of a feature collection replace
that collection's rows of other versions. No history is kept.

`computed_at` says when the job that last wrote a value started, and orders the writes: a value a
later job wrote is never replaced by an earlier job's, so a run delivered late leaves newer values
in place. A value from a table template's data source has no `computed_at`.

A workflow's values can also be saved once, with no pipeline: `POST /tables` runs the workflow
and writes its result to a table dataset, created on the first save. This suits values that are
computed rarely, such as elevation per health facility:

```bash
curl -s -X POST http://127.0.0.1:9000/tables -H 'Content-Type: application/json' -d '{
  "dataset_id": "facility_elevation",
  "name": "Elevation per facility",
  "workflow": {
    "id": "aggregate_by_features",
    "arguments": {"dataset_id": "copernicus_dem", "geometries": {"from_features": "facilities"}, "method": "mean"}
  }
}'
```

A dataset with no time axis gives one row per feature, in the `static_aggregation` schema; only
`POST /tables` writes it, since a pipeline follows periods and refuses a result with no time axis.
For a dataset with periods, `start` and `end` (period names, such as `2026-01`, dates or
timestamps) give the interval the workflow's temporal-interval parameter receives, and the rows
have the `aggregation` schema. An interval bound in the workflow's arguments, such as
`"temporal_extent": ["2026-03-01", "2026-03-31"]`, is the save's interval in the same way, and
so, when neither is given, is the default the workflow declares for it; a request that gives both
is refused with 400, and so is a workflow that needs an interval and is given none. A timestamp
with an offset is read as its UTC time.

Saved again, the result replaces what it covers: a save without an interval replaces the whole
table, and one with an interval replaces the rows of the periods wholly inside it and keeps the
others, so a later interval adds its periods. A period the interval covers in part, as
`2026-01-15` to `2026-02-15` covers January and February, or `2026-01-01T12:00:00` to
`2026-02-28` covers January, keeps its rows: the save updates those it has values for. A date as
the end includes only its own day, so to replace whole dekads of a dekadal source the interval
ends on the last day of its last dekad (`2026-01-31`, not `2026-01-21`). A table without periods
is replaced whole by any save. A period the save replaces but has no values for is left empty. A
save is refused with 409, and nothing is written, when a run that started after its own last
wrote a period it replaces, or left it empty.

The run is in-process, so `Prefer: respond-async` returns 202 with a job under
`/ingestions/jobs/` for a long one, after the same checks of the request, so one that cannot be
saved is refused at once; cancelling that job before it writes leaves the table as it was. A run
that read a restricted dataset is refused with 409, as `POST /result` is, and nothing is written.
A save without a `name` keeps the table's name. The request requires the operator role.

A table has one writer: the pipeline that first delivered to it, `POST /tables`, or the table
template of the same id. A pipeline whose destination names a table dataset another pipeline, a
save or a template writes fails its check, a save to a table a pipeline or a template writes is
refused with 409, and the store refuses a write from any other writer. A pipeline with the `table` destination creates its table on its first delivery (see
[Pipelines](../automation/pipelines.md)); the rows take the period type of the workflow's result, the source
dataset's units, and the `reducer` the aggregation used. A feature without a value in a period,
such as one with no land in an elevation band, has no row there: a delivery leaves it out and
removes the value it held, unless a later job wrote that value, and a late delivery does not
bring back a value a later job left out, even where that job left a whole period without values.

A computed table has no template, so its `source`, `license` and `providers` come from the
datasets it was computed from, the feature collection among them. One licence shared by every
source is the table's; several with SPDX identifiers make an SPDX expression; any without one
makes it `other`. `/datasets/{dataset_id}` shows, under `provenance`, the job that computed its
latest rows, or `producer_kind: "workflow_run"` for a save. A feature collection it read is marked
`changed` once a newer version of the collection is registered: a facility added or moved is not
in the table until it is saved again, or the pipeline runs again.

A published table is a STAC collection with `table:columns` (each column's name, type,
description and, for a value, unit), `table:row_count`, a temporal extent from the first to the
last `period_start`, and the Parquet file as its `data` asset. What each column is, standard fields
say, so a client needs no column names:

- `table:primary_key` lists the key columns, and `table:primary_datetime` names the period column.
- `cube:dimensions` has the key columns as the axes of a datacube: the feature column a `geometry`
  dimension with the bounding box of its features, the period column a `temporal` one, and each
  other key column that holds a value (the feature collection, the reducer, a class) a dimension
  listing its values. The temporal dimension's `step` names the periods: `P1M` is monthly
  (`2026-01`), `P7D` weekly, `P3M` quarterly and `P1Y` yearly; dekads, which have no duration,
  list their first days as `values`.
- `cube:variables` has the value columns as `data` variables, with their unit, and every other
  column as an `auxiliary` one. Each variable's `dimensions` are all the key columns, except the
  feature's name, which depends on the feature column alone.

The table's feature column joins to the `table:primary_key` of the feature collection it links as
`related`, the one whose id its collection dimension lists, whether or not it was computed from
it. Only the datasets it was computed from are linked as `derived_from`, and each of them links
back to the table as `source_for`. A table of
one value per feature, in one period where it has periods, also has `renders.default`, its colours,
and a `thumbnail` of its latest period (a table with no period, such as elevation per station, is
drawn as one period), drawn only while every reader of the table may read the feature collection it
draws.

Table schemas and table templates, for data that arrives already aggregated, are described in
[Table plugins](../plugins/tables.md).

## STAC

`/stac` serves the STAC catalog the instance writes into its data folder (see
[Data folder layout](data-folder-layout.md#the-catalog) and [STAC catalog](../interfaces/stac-catalog.md)):

```bash
curl -s "http://127.0.0.1:9000/stac/catalog.json" | jq
curl -s "http://127.0.0.1:9000/stac/rasters/catalog.json" | jq
curl -s "http://127.0.0.1:9000/stac/rasters/chirps3_precipitation_daily/collection.json" | jq
```

The root catalog links one sub-catalog per kind, `rasters`, `vectors` and `tables`, and each links
its collections. A collection's id is its path in the catalog, `{kind}/{dataset_id}`
(`rasters/chirps3_precipitation_daily`); in openEO `/collections` it is the dataset id alone. Only
published datasets are in the catalog. Its links are relative and resolve against the document's
own URL: a collection's `data` asset is the file beside its `collection.json`, served under `/stac`
too, and a raster's `icechunk` asset its repository. The `style` asset of a feature collection is
there only when `GEOSERVICE_BASE_URL` is set. Each catalog and collection also has a `README.md`
and an `AGENTS.md` beside it, linked as `describedby` and `agents`.

STAC has no `itemType`, so a client tells a raster from a feature collection or a table by the
extensions and assets it declares:

| | Raster | Feature collection or table |
| --- | --- | --- |
| Extensions | `datacube`, `zarr`, `projection` | `table`, and `datacube` for a table or `projection` for a feature collection |
| Describes the data with | `cube:dimensions`, `cube:variables` | `table:row_count`, `table:columns`, `table:primary_key`, and `table:primary_geometry` for a feature collection or `cube:dimensions` and `cube:variables` for a table |
| Data asset | `icechunk`, `application/vnd.zarr+icechunk` | `data`, `application/vnd.apache.parquet` |

All carry the same envelope: the licence, a `license` link when it is a URL rather than an SPDX
identifier, `providers`, and self, root and parent links.

Worth knowing about a feature collection's document:

- **`table:primary_geometry` names a column, not a geometry type.** One column can hold points and
  polygons together, as an organisation unit hierarchy does.
- **Its identifier column is its `table:primary_key`**, so a table's feature column joins to it
  without knowing its name.
- **Each column has the description its provider gives**, with coded values explained. The
  built-in Overture and DHIS2 providers describe the properties they write.
- **It declares no temporal extent** (`[[null, null]]`): static geometry has no time axis.
- **Its last provider is this instance**, with the `processor` and `host` roles: it clipped the
  source to its extent and serves the copy. The template's providers come first.
- **A mirrored source is linked.** A template's `source_url` becomes a `via` link and its
  `source_stac` a `canonical` link to the source's own STAC collection. `updated` is when the
  collection was last refreshed.
