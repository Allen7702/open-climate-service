# JavaScript library

`open-geo-service` reads what an instance publishes into a web app: its catalog of datasets, the rows of its tables and feature collections, and what it takes to draw its tables and rasters on a map. Open Geo Service's own map and table viewers are built on it. The [Python client](python.md) reads the same way, with the same method names.

It computes nothing: it reads only the published catalog and the files the catalog names, so it works the same against an instance, a copy of its catalog in a bucket, or a restricted dataset the signed-in reader may open. It holds no UI components and draws nothing: it gives GeoJSON, colours, legends and where a raster's data is, for any map library to draw. What MapLibre GL takes in its own shapes is in a separate entry, `open-geo-service/maplibre`.

It is published to npm from Open Geo Service 0.3.0:

```bash
npm install open-geo-service
```

It has the same version as Open Geo Service, released with it, so version 0.3.0 reads what an Open Geo Service 0.3.0 instance publishes. Until 1.0, a minor version (0.4.0) may change its functions as well as the server.

## Reading data

```ts
--8<-- "read.ts:example"
```

A `GeoService` is made from an address: the instance's (`https://example.org/geoservice`) or a catalog's, such as a copy in a bucket or another Portolan catalog; in a browser it may be relative to the page. It reads only the published catalog and the files the catalog names, and sends the headers it is given with every request to its address's origin, never to another host the catalog names ([Restricted datasets](#restricted-datasets)). A document or file the server refuses throws `ReadError`, whose `status` is the HTTP status: 401 or 403 for a restricted dataset the reader may not open.

| Method | What it gives |
| --- | --- |
| `datasets()` | Every dataset in the catalog and the catalogs under it: its id, title, collection address and kind (`raster`, `vector` or `table`). A collection's kind is the one its catalog names, as an instance's catalogs do, else told from its files: an Icechunk repository is a raster; a Parquet file whose collection lists its columns but no geometry is a table, even though a table describes its key columns as a data cube's dimensions; any other data cube is a raster, even with a Parquet file beside it; and any other Parquet file is features. |
| `dataset(id)` | One dataset's STAC collection, found by its id. |
| `collection(href)` | A STAC collection by its address, such as a dataset's `href`, with its files' addresses made absolute. |
| `tables(collection)` | The tables computed from a dataset, such as a raster's values per org unit, by its `source_for` links. A table the reader may not open is left out. |
| `rows(collection)` | A table's or feature collection's rows: dates as ISO days, a geometry as GeoJSON, and each period's name as `period` (`2026-01`, `2026-W01`), as Open Geo Service names it. The Parquet reader loads on the first call, so an app that reads no rows never downloads it. |
| `features(collection)` | A feature collection's features as GeoJSON, each with its bounding box as `bbox`. |
| `valueAt(collection, [lon, lat], dimensions)` | A raster's value at a point, at the steps chosen on its other axes (by default the latest time); null outside the raster and where it has no value ([Rasters](#rasters)). |
| `valuesAt(collection, points, dimensions)` | A raster's values at many `[lon, lat]` points, in their order, as `valueAt` gives each, such as one period's value at every health facility. Each chunk holding a point is read once ([Rasters](#rasters)). |
| `tableStyle(collection, rows)` | How to draw a table over its features: the choices its rows hold as `dimensions`, and through `values(dimensions)` each feature's value and colour and a legend ([Tables on a map](#tables-on-a-map)). |
| `setHeaders(headers)` | Replaces the headers sent to the address's origin, such as when a token is renewed. |
| `headersFor(url)` | The headers to send with a request to `url`: those given when it is on the address's origin, else none. For the requests an app makes itself, such as a map library's for tiles. |

## Functions

These read nothing: they work out from a collection what an app needs to draw it.

| Function | What it gives |
| --- | --- |
| `featureCollection(rows)` | Rows, such as `rows` gives them, as GeoJSON: each row's geometry, its bounding box as `bbox` and its other columns as properties. For rows an app has filtered or sorted itself; `features` reads them straight from a collection. |
| `featureIdProperty(collection)` | The property a feature collection's features are identified by, in its GeoParquet file and its vector tiles: a table names its features by it. |
| `featureTiles(collection)` | The address of a feature collection's vector tiles, a PMTiles archive, which MapLibre GL, deck.gl and OpenLayers can read. |
| `isMappableTable(collection)` | Whether a table can be drawn over the features it reports on: its rows name a feature and a value. |
| `parquetAsset(collection)` | A table's or feature collection's Parquet file, found by its media type and role. |
| `rasterSource(collection)` | Where a raster's data is: its Icechunk repository and the branch to read. |
| `rasterStyle(collection)` | How a raster is drawn: its variable, its colours over its value range or one colour per class, its units (none for a dimensionless quantity), nodata value and CRS, and the axes a reader steps through as `dimensions`, such as time. |
| `unitLabel(unit)`, `isDimensionless(unit)` | A unit as shown after a value or in a heading, and whether it is `1`, the CF unit of a dimensionless quantity such as NDVI, which `unitLabel` shows as none. |
| `stepIndices(dimensions)` | The step chosen on each axis, by index, which picks the 2-D slice of a raster to draw. |
| `stepLabel(dimension, index)` | How a step reads on a slider or in a dropdown: `2026-03`, a date, a class. |
| `styleAsset(collection)` | A feature collection's map style, found by its role. |

### open-geo-service/maplibre

What MapLibre GL takes in its own shapes ([With MapLibre GL](#with-maplibre-gl)).

| Function | What it gives |
| --- | --- |
| `colorExpression(idProperty, values, color, fallback)` | A MapLibre expression giving each feature the colour of its value. |
| `readFeatureStyle(service, collection)` | A feature collection's published MapLibre style, read with the headers the service sends to it, with the attribution its licence requires, its tiles pointed at the collection's PMTiles archive. |
| `selectorOf(dimensions)` | `@carbonplan/zarr-layer`'s selector for the steps chosen. |
| `zarrLayerOptions(collection, dimensions)` | `@carbonplan/zarr-layer`'s options for a raster at the steps chosen. |

## Restricted datasets

Give the `GeoService` the token the reader signed in with, to read the datasets they may open:

```ts
--8<-- "token.ts:example"
```

The token goes only to the address's origin: a public file the catalog names on a bucket is read without it.

Open Geo Service takes the same tokens on its catalog's files as on its openEO API, so an app signed in with the openEO JavaScript client can pass that client's token. An app on another origin has to send a token this way: Open Geo Service does not accept cookies across origins. On Open Geo Service's own pages, the browser's session is enough. A raster's repository is opened by the app, so it passes the token to its Zarr reader itself, as the example under [With MapLibre GL](#with-maplibre-gl) shows for icechunk-js.

## Tables on a map

A table has no fixed schema: its collection says what each column is in standard STAC fields (its datacube dimensions and variables, and `table:primary_datetime`), and `tableStyle` finds the columns by those, never by name. A table is drawn over the feature collection its rows report on, which it links as `related`, each feature coloured by its value. With any map library:

```ts
--8<-- "table-features.ts:example"
```

`dimensions` holds a period slider opening on the latest period (none for a table with no period) and a dropdown for each other choice the rows hold, such as the value column or a class, named as the raster the table was computed from names it. Set each one's `index` to the step chosen and pass them to `values`, which gives each feature's colour (`colourOf`), its value (`byFeature`), the range of values over every period, so a colour means the same in each, and a legend.

## Rasters

A raster's value at a point is one call:

```ts
--8<-- "raster-value.ts:example"
```

It reads the full-resolution cell holding the point from the raster's Icechunk repository: the first value opens the repository, in a few small requests, and each value after reads one chunk, so a value under the reader's pointer comes back at once. A step added since, such as the month a sync wrote, opens the repository again. It reads rasters stored in longitude and latitude (EPSG:4326), as every built-in data source writes them.

`valuesAt` reads a value at many points at once, in their order: one period's value at every facility in a country, say. Points in the same chunk share one read of it, and a store holds one step per chunk, so a country's points at one step take one read in a flat store and a few in a pyramid.

To draw a raster, an app opens its repository itself: `rasterSource` gives its address and the branch to read, which an Icechunk reader opens, such as icechunk-js, whose store zarrita and other Zarr libraries read. `rasterStyle` gives how the instance colours it and its `dimensions`, and `stepIndices` the step chosen on each, which picks the 2-D slice to draw.

## With MapLibre GL

`open-geo-service/maplibre` gives what MapLibre GL takes in its own shapes: an expression to colour features by, a feature collection's published style, and the options of `@carbonplan/zarr-layer`, a MapLibre custom layer that draws a raster on the GPU. Open Geo Service's map viewer draws with these.

A table over its features:

```ts
--8<-- "table-map.ts:example"
```

A raster, with icechunk-js and zarr-layer:

```ts
--8<-- "raster.ts:example"
```

## Dependencies

It depends on [hyparquet](https://github.com/hyparam/hyparquet) for Parquet, [icechunk-js](https://github.com/EarthyScience/icechunk-js) and [zarrita](https://zarrita.dev) for raster values, and [chroma-js](https://gka.github.io/chroma.js/) for colour scales. The Parquet and raster readers load on the first `rows`, `valueAt` or `valuesAt` call. MapLibre GL is an optional peer dependency, for the types of `open-geo-service/maplibre`; the rest of the package does not use it.
