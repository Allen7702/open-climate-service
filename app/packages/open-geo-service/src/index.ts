// Reading Open Geo Service's published data in the browser (CLIM-2344). Only what an app outside
// Open Geo Service needs is exported; the modules behind it are free to change.
export { GeoService } from './client.js'
export { ReadError } from './catalog.js'
export type { CatalogEntry, ClassEntry, Collection, Kind } from './stac.js'
export { parquetAsset, styleAsset } from './assets.js'
export { featureIdProperty, featureTiles } from './features.js'
export { rasterSource, stepIndices } from './rasters/source.js'
export { rasterStyle, type LegendStyle, type RasterStyle } from './rasters/style.js'
export { stepLabel, type DimensionState, type Steps } from './rasters/dimensions.js'
export {
    columnMeanings,
    isMappableTable,
    type Cell,
    type Meanings,
    type Row,
    type TableColumn,
} from './tables/columns.js'
export { isDimensionless, unitLabel } from './units.js'
export { featureCollection, type Feature, type FeatureCollection } from './tables/export.js'
export { type Geometry } from './tables/geometry.js'
export { type TableStyle, type TableValues } from './tables/style.js'
