import { collectionIdFromHref } from '../catalog.js'
import type { Dimension, StacLink } from '../stac.js'

// A table has no fixed schema, so nothing here reads a column by name: what each column is comes
// from the standard fields of the table's STAC collection, as docs/reference/api.md (Table
// datasets) describes. The feature collection its rows report on is the one it links as `related`
// whose id one of its dimensions lists: that dimension is the rows' collection column.

/** One column of a table or feature collection, as its STAC collection's `table:columns` lists it. */
export type TableColumn = {
    name: string
    type?: string
    description?: string
    unit?: string
}

/** Anything that describes its columns as a STAC collection does, such as a table's collection. */
export type WithColumns = {
    'table:columns'?: TableColumn[]
    'table:primary_key'?: string[]
    'table:primary_datetime'?: string
    'cube:dimensions'?: Record<string, Dimension>
    'cube:variables'?: Record<string, { type?: string; unit?: string; dimensions?: string[] }>
    links?: StacLink[]
}

/** One row, by column name. */
export type Row = Record<string, Cell | undefined>

/**
 * One value of a row: a number, text, a boolean or null; a GeoJSON geometry for a geometry column;
 * or a struct or list, such as a GeoParquet bounding box, as an object or array.
 */
export type Cell = string | number | boolean | null | object

/** The columns a table's rows are read by: those that place a row, its values and its choices. */
export type Meanings = {
    feature_id?: string
    /** The feature's name: an auxiliary column that depends on the feature alone. */
    feature_name?: string
    collection_id?: string
    period_start?: string
    /** The period type its temporal dimension's step names, such as `monthly`, to name the periods by. */
    period_type?: string
    /** The value columns. */
    values: string[]
    /** The key columns a reader picks one value of, such as a class. */
    choices: string[]
}

// The period types a temporal step names, as Open Geo Service writes them (`P7D`, not `P1W`).
const PERIOD_TYPES: Record<string, string> = {
    P1D: 'daily',
    P7D: 'weekly',
    P1M: 'monthly',
    P3M: 'quarterly',
    P1Y: 'yearly',
}

/** What a table's columns are, from its STAC collection. */
export function columnMeanings(collection: WithColumns): Meanings {
    const linked = new Set(
        (collection.links ?? [])
            .filter((link) => link.rel === 'related' && link.href)
            .map((link) => collectionIdFromHref(link.href ?? '')),
    )
    const meanings: Meanings = { values: [], choices: [] }
    for (const [name, dimension] of Object.entries(collection['cube:dimensions'] ?? {})) {
        if (dimension.type === 'geometry') {
            meanings.feature_id ??= name
        } else if (dimension.type === 'temporal') {
            meanings.period_start ??= collection['table:primary_datetime'] ?? name
            meanings.period_type = PERIOD_TYPES[String(dimension.step)]
        } else if (!meanings.collection_id && dimension.values?.some((value) => linked.has(String(value)))) {
            meanings.collection_id = name
        } else {
            meanings.choices.push(name)
        }
    }
    for (const [name, variable] of Object.entries(collection['cube:variables'] ?? {})) {
        if (variable.type === 'data') {
            meanings.values.push(name)
        } else if (
            meanings.feature_id &&
            variable.dimensions?.length === 1 &&
            variable.dimensions[0] === meanings.feature_id
        ) {
            meanings.feature_name ??= name
        }
    }
    return meanings
}

/**
 * Whether a table can be drawn over the features it reports on: its rows name a feature of a
 * collection and a value, in a period where it has a period column, else as one period
 * (elevation per station, say).
 */
export function isMappableTable(collection: WithColumns): boolean {
    const meanings = columnMeanings(collection)
    return Boolean(meanings.feature_id && meanings.collection_id && meanings.values.length)
}
