# Zarr and GeoZarr

This document explains why the Open Geo Service uses Zarr as its primary storage format, how Zarr stores are structured and served, and how GeoZarr root attributes enable map rendering.

---

## What is Zarr?

[Zarr](https://zarr.dev) is an open storage format for chunked, compressed N-dimensional arrays. A Zarr store is a directory tree: array metadata lives in `zarr.json` files, and the data itself is split into independent chunk files. Each chunk is compressed independently and can be read in a single HTTP request.

Zarr is designed to work natively in cloud object stores as well as on local disk — the directory layout is the same in both cases. The [Zarr v3 specification](https://zarr-specs.readthedocs.io/en/latest/v3/core/v3.0.html) is the current standard.

---

## What is GeoZarr?

[GeoZarr](https://github.com/zarr-developers/geozarr-spec) is a draft convention that adds spatial context to Zarr stores. A plain Zarr array has no concept of geography — it is just numbers in a grid. GeoZarr defines a small set of root attributes (`spatial:bbox`, `proj:code`, `zarr_conventions`) that tell a client where the grid is located on Earth and in which coordinate reference system.

---

## Why Zarr

Climate datasets are large, multi-dimensional arrays: a daily precipitation dataset covering a country at 5 km resolution for 10 years has roughly 3 600 time steps and hundreds of thousands of spatial pixels. Serving this efficiently from a REST API requires a format that supports:

- **Chunk-level random access** — a client requesting one time step should not have to read the entire file. Zarr stores data in independent, addressable chunks; a request for a single date reads only the relevant chunk.
- **HTTP-native serving** — a store is a folder of files. Open Geo Service serves an Icechunk repository's files as they are, and a client finds the chunks it needs from the repository's manifests. No specialised server software is needed.
- **Cloud compatibility** — the same directory layout works on local disk and cloud storage without code changes.
- **Multiscale pyramids** — GeoZarr defines a multiscales convention that allows a store to contain multiple resolution levels. Map clients request only the level that matches their current zoom, avoiding full-resolution downloads.

---

## ARCO: Analysis-Ready, Cloud-Optimized

The stores produced by the Open Geo Service are an instance of the **ARCO** pattern — a term from the climate science community describing datasets that are simultaneously ready for analysis and optimised for cloud access.

The two halves of the term map directly onto the choices described in this document:

**Analysis-ready** means a consumer can open the data and start computing without preprocessing:

- Dimensions are normalised regardless of the source convention: time is named `t`, and the spatial dimensions come last as `(y, x)`.
- Every store records its coordinate reference system in GeoZarr metadata (see [CRS handling](#crs-handling)).
- Units are converted at ingest to the units the dataset template declares (e.g. Kelvin → Celsius), with [xclim](https://xclim.readthedocs.io)'s unit conversion.

**Cloud-optimized** means the data can be accessed efficiently over HTTP without downloading the whole file. The Zarr and GeoZarr formats provide all the necessary properties — chunk-level access, HTTP-native serving, multiscale pyramids, and cloud compatibility.

The Open Geo Service targets the same access pattern at country scale for arbitrary source datasets.

---

## Store layout on disk

Each managed dataset has exactly one store on disk, `{data_dir}/catalog/rasters/{dataset_id}/data.icechunk` (see [Data folder layout](data-folder-layout.md)). All stores use the [Icechunk](https://icechunk.io) versioned Zarr v3 format.

Inside the store, the layout is either:

- **Flat** — a single-resolution Zarr group
- **Pyramid** — a multi-resolution Zarr group with levels `0/`, `1/`, `2/`, … where `0/` is full resolution

The flat vs. pyramid decision is made at build time based on spatial size (see [Multiscale pyramids](#multiscale-pyramids) below).

---

## Chunk sizing

**Time:** a store holds one time step per chunk. An ingestion or sync fetches and appends periods one at a time, and a store published from an openEO job without a pyramid is rechunked to one step per chunk (and one value per chunk on any other non-spatial axis, such as a normal's `dayofyear`) before it is written. So drawing one date on a map reads only that date's chunks, and a long time series for one place reads one chunk per step. The `t` coordinate array is chunked in blocks of up to 4096 values, so a client reads the whole axis in a few requests.

**Space** depends on the layout:

| Layout  | Spatial chunk                                                                          | Example (from a real store)                  |
| ------- | -------------------------------------------------------------------------------------- | -------------------------------------------- |
| Flat    | the chunks the data arrived in: the whole grid when the source is read in one piece    | 202 × 206 grid → chunk `(1, 202, 206)`       |
| Pyramid | planned per level by topozarr for ~500 KB uncompressed, with chunks grouped into shards | 1550 × 1195 grid → chunk `(1, 388, 299)`     |

Dimensions are normalised before writing, regardless of the source naming convention (`lat`/`lon`, `latitude`/`longitude`, `time`/`valid_time`, etc.): time is named `t`, and the spatial dimensions come last as `(y, x)`. Most rasters are `(t, y, x)`; some have extra dimensions in between, such as WorldPop's `(t, sex, age_group, y, x)`.

---

## `fetched_at`: when each period was fetched

Every period an ingestion or sync writes carries a `fetched_at` coordinate along `t`: the UTC instant it was fetched. The sync uses it to fetch preliminary periods again once their final values are expected; see [Preliminary periods](architecture.md#preliminary-periods).

It is stored as float64 seconds since 1970, so a period with no known fetch time is NaN (NaT when decoded). A pyramid holds it on every level, not at the root. It is chunked as `t` is beside it: in blocks of up to 4096 values on a flat store, rechunked at the end of each sync, and in blocks of 4096 on every level of a pyramid, set when the pyramid is built, so the planner reads it in a few requests. A pyramid built before then keeps one value per chunk until it is rebuilt. It is bookkeeping, so the accessor drops it unless a caller asks for it: it does not reach aggregation, openEO, exports, STAC or the map. Stores written before it existed get it at their next sync, NaT for the periods they already hold.

---

## `statistics`: each period's statistics

Every period an ingestion, sync or openEO publication writes is summarised in the same commit, in a `statistics` group inside the group holding the full-resolution data (the root of a flat store, level `0` of a pyramid; the coarser levels have none). The group holds one float32 array per statistic along the time axis, and a copy of the time coordinate, so it opens on its own as a table of the periods:

```python
stats = xr.open_zarr(store, group="statistics")  # group="0/statistics" for a pyramid
stats[["count", "sum", "p2", "p98"]].to_dataframe()
```

`count` and `sum` are of the primary variable's finite values in that period; `p0` to `p100` are 23 of its percentiles, dense from 0 to 5 and from 95 to 100 and sparse between (`p0` is the minimum, `p100` the maximum). The group's `variable` attribute names the variable summarised. A period of a multi-band result covers every band; a store without time axis has one value per statistic. A period not yet summarised is missing (NaN).

The statistics recorded on the dataset, and the band `statistics` in STAC, are merged from these, so a sync reads them rather than the data: the minimum and maximum exactly, the mean to float32 precision, and each percentile where the periods' distributions, weighted by their counts, reach it. A replaced period replaces its values, and a rollback takes them back with the data.

A subgroup, so `xr.open_zarr(store)` and GDAL see the data alone. Each statistic is its own array of one dimension because GDAL lists an array of two or more dimensions as a subdataset of the store, in a subgroup too, instead of opening the raster. Each array is one chunk for the whole series, and each write rewrites the group: about 1 MB for 30 years of daily periods, and 26 objects plus their manifests. A run of many periods, such as a first ingest, writes it every 365 periods and with its last, not with each period, as Icechunk keeps every rewrite until garbage collection.

A store written before the group existed gets it when the service next starts: summarised once from the stored data, in a commit of its own that readers move to if they were served the version before it, as it changes no value. Until then, and on an older version a rollback publishes, the dataset keeps the statistics it has, and a sync reads none of the earlier periods. A group of other statistics, from an earlier release, is summarised again the same way. The name `statistics` is kept for the group: a write refuses a variable so named, and a store already holding one is not summarised.

---

## Multiscale pyramids

For large spatial extents, a flat zarr would require a map viewer to download the entire spatial extent at full resolution on every tile request. The platform builds a multiscale pyramid when the grid has more than **1024 × 1024 pixels** (`nx * ny > 1,048,576`). A pyramid adds about a third to the store's size.

Pyramid levels are computed as:

```
levels = ceil(log2(max_dim / 512))   # clamped to [2, 8]
```

Where 512 is the target tile size in pixels. Each level halves the resolution in both spatial dimensions. Level `0/` is always the full resolution. Levels are averaged by default. A dataset template can choose another method with `ingestion.resampling`: `max`, `min`, `sum` or `nearest`, or `mode` for categorical data such as land cover. Each level is reduced from the one above, so from the second coarsened level on, a `mode` level is the most common class of the level above rather than of the full-resolution cells.

Both flat and pyramid stores are written in **Zarr v3** format with zstd compression. Pyramid levels are also sharded.

---

## GeoZarr root attributes

A plain Zarr store has no concept of spatial coordinates. A map viewer opening it has no way to know where to position tiles on a map. GeoZarr addresses this by writing a small set of attributes into `zarr.json` at the store root:

| Attribute            | Example value                              | Purpose                                          |
| -------------------- | ------------------------------------------ | ------------------------------------------------ |
| `spatial:transform`  | `[0.05, 0, 2.95, 0, -0.05, 60.0]`          | Affine placing the grid: cell size and origin     |
| `spatial:dimensions` | `["y", "x"]`                               | Names of the row and column axes, in array order |
| `spatial:shape`      | `[60, 581]`                                | Grid size as `[height, width]`                    |
| `spatial:bbox`       | `[2.95, 57.0, 32.0, 60.0]`                 | Bounding box in the stored CRS                    |
| `proj:code`          | `EPSG:4326`                                | CRS of the stored coordinates                     |
| `zarr_conventions`   | `[{...}]`                                  | Convention declarations                           |

Two details matter to any client that reads the store directly:

- **Axis order is array order, `(y, x)`.** `spatial:dimensions` and `spatial:shape` are read
  positionally — the second-to-last entry is the row axis, the last is the column axis. Naming
  them x-first, or writing the shape as `[width, height]`, transposes the grid.
- **`spatial:transform` is what actually places the raster.** It is `[stepX, rotX, originX,
  rotY, stepY, originY]`, with the origin on the outer *edge* of the first cell (pixel
  registration) and `stepY` negative for a north-up grid. Clients that find no affine fall
  back to inferring one from the coordinate arrays, and typically assume EPSG:4326 while doing
  so — which silently mislocates a store held in projected metres.

The same affine is also written to the `spatial_ref` grid-mapping variable as a GDAL
`GeoTransform`, in GDAL's own coefficient order (`originX stepX rotX originY rotY stepY`).
That is what makes the store self-describing to GDAL/QGIS, and it is how a viewer recognises
a projected grid rather than degrees. Each data array names that variable as its CF
`grid_mapping`: GDAL's raster view reads the CRS from the array, not from the group's `proj:`
attributes, and without it `gdalinfo` shows no coordinate system.

These attributes are computed from the **stored coordinate arrays** — not from the requested
bbox. A source may return less than was asked for (CHIRPS ends at 60°N, so a request reaching
72.5°N yields a store that stops at 60°N), and describing the request would stretch the raster
over ground the store does not cover. They are always written by the framework after any
transforms have run, so they reflect the final stored data.

`zarr_conventions` for a flat store contains the base GeoZarr convention declaration. For pyramid stores it also includes a `multiscales` entry that declares the level structure.

The pyramid metadata follows the **GeoZarr `multiscales.layout` format** (not OME-NGFF). Each level is described as a `layout` entry with an `asset` key pointing to the level path, its `transform.scale` and `transform.translation` relative to the level it is derived from, and its own `spatial:transform` and `spatial:shape`. Each level group also carries `proj:code`, `proj:wkt2` and the `spatial:` attributes, a `spatial_ref` coordinate with the GDAL `GeoTransform`, and a CF `grid_mapping` on its data arrays, so GDAL and QGIS can open any level with its own georeferencing.

Every level of an ingested pyramid holds one time step per shard. A sync appends one period at a time, and appending into a shard several periods wide would rewrite that shard on every append. A pyramid published from an openEO job keeps the time chunks of the job's result, which can hold several steps each; it is not appended to.

---

## CRS handling

The Open Geo Service **does not reproject** data during ingestion — each dataset is
stored as its source delivers it, so the stored coordinates keep the source's native CRS.
The framework records that CRS in the GeoZarr metadata (the `proj:code` root attribute and
the per-variable `spatial_ref` coordinate) so clients and the map viewer can position the
data; it does not transform the grid.

The recorded CRS is decided in this order:

1. The data's own CRS: its `proj:code` attribute, or what rioxarray detects from the CF grid
   mapping.
2. The CRS the dataset plugin declares with its `crs` class attribute, for a source whose data
   carries none (see [Projected-grid sources](../plugins/rasters.md#projected-grid-non-wgs84-sources)).
3. `EPSG:4326`.

A CRS in linear units over coordinates that can only be degrees is replaced by `EPSG:4326`, and
the mismatch is logged. The instance's `crs` setting is never used for a store.

The stored `spatial:bbox` is in that stored CRS — degrees for a geographic dataset,
eastings and northings for a projected one. STAC metadata also stores the WGS84 bounding box
alongside it, so catalogue clients that expect geographic coordinates always get one.

---

## How a client is told whether a store is pyramided

A pyramided store's root holds only the time coordinate and `spatial_ref`; the data is in its
level groups. The collection's `icechunk` asset names the full-resolution level in its
`xarray:open_kwargs` (`"group": "0"`) when, and only when, the store really has levels, so a
client following the catalogue opens the data rather than an empty dataset.

Detection requires **both** the multiscales convention in the root `zarr_conventions` *and* a
non-empty `multiscales.layout`, the same two conditions a pyramid-aware renderer checks
(`stac/media_types.py`). A store whose root cannot be read gets no collection until it can
(a 503), rather than one that calls a pyramid flat.

## CF metadata in the catalog

Variables carry their CF semantics into `cube:variables`, named per the
[STAC CF extension](https://github.com/stac-extensions/cf):

```json
"cube:variables": {
  "tg": {
    "type": "data",
    "dimensions": ["t", "y", "x"],
    "unit": "degree_Celsius",
    "cf:standard_name": "air_temperature",
    "cf:cell_methods": "time: mean",
    "attrs": { "long_name": "...", "units": "degree_Celsius", "standard_name": "air_temperature" }
  }
}
```

The `cf:` prefix matters: the extension explicitly lists `cube:variables` among the places its
fields may be used, so a prefixed field is one a client is defined to understand, while a bare
`standard_name` at that level is not. The unprefixed spellings remain inside `attrs`, which
passes through the store's own CF attribute names verbatim. The extension is declared in
`stac_extensions` only when a `cf:` field was actually emitted.

## How rasters are served

Open Geo Service serves each published raster as its Icechunk repository, in the dataset's folder of
the STAC catalog: `/stac/rasters/{dataset_id}/data.icechunk/`, the `icechunk` asset of its
collection. The files are served as they are, with HTTP range requests, so a client fetches only
the byte ranges it needs from manifests and chunks:

```
GET /stac/rasters/{id}/data.icechunk/repo              → the repository's branches and tags
GET /stac/rasters/{id}/data.icechunk/snapshots/...     → snapshot metadata
GET /stac/rasters/{id}/data.icechunk/manifests/...     → chunk manifests (HTTP range requests)
GET /stac/rasters/{id}/data.icechunk/chunks/...        → chunk data (HTTP range requests)
```

SDK usage:

```python
import icechunk, xarray as xr

repo = icechunk.Repository.open(
    icechunk.http_storage("https://host/stac/rasters/era5land_precipitation_daily/data.icechunk/")
)
ds = xr.open_zarr(repo.readonly_session("main").store, zarr_format=3, consolidated=False)
```

`main` holds the published version: writers commit to the `ingest` branch, and a dataset's readers see a version only
once it is published (see the [API reference](api.md#versions-branches-and-rollback)).

From GDAL 3.14, GDAL's Icechunk driver opens the repository through its `repo` file, since over HTTP it cannot tell that a URL is a directory without a listing, and opens `main`:

```bash
gdalinfo "ICECHUNK:/vsicurl/https://host/stac/rasters/era5land_precipitation_daily/data.icechunk/repo"
```

The STAC collection advertises the repository as its `icechunk` asset; `GeoService.open_dataset` in the Python client opens it as above. In the browser, [icechunk-js](https://github.com/EarthyScience/icechunk-js) reads it, as the map viewer does.

---

## Fill values and NaN handling

When writing float data to Zarr, missing data is stored as IEEE `NaN`. The map viewer uses the zarr `fill_value` attribute (which defaults to `NaN` for float arrays) to render missing pixels as transparent.

xarray does not read a Zarr v3 array's `fill_value`; it reads the CF `_FillValue` attribute. Every data array declares it, at every pyramid level, and the STAC collection publishes it as the band's `nodata`. An integer array whose source declares no fill value is stored with a `fill_value` of 0 but declares no `_FillValue`, since 0 can be a class.
