import {
    columnMeanings,
    featureCollection,
    unitLabel,
    type Collection,
    type Row,
    type TableColumn,
} from 'open-geo-service'

// What the table viewer shows of a dataset's rows: which columns, in what order, the reader's
// filter, and the rows as a file. Columns are found by what the collection says they are, in
// standard STAC fields, never by name, since schemas come from plugins too.

type Columns = TableColumn[] | undefined

/** The name of the column that represents *meaning*, such as `feature_id`; undefined where none does. */
function represented(
    collection: Collection,
    meaning: 'feature_id' | 'collection_id' | 'period_start',
): string | undefined {
    return columnMeanings(collection)[meaning]
}

/**
 * The columns of `rows` hidden by default, in the columns' order, decided by what the collection
 * says of each column and by the rows, never by column names, since schemas come from plugins too.
 * A column that describes a value rather than telling rows apart, an `auxiliary` variable in
 * `cube:variables` such as a unit or when a row was written, is hidden. So is a column holding one
 * value in every row, or none, which tells no row from another, unless there is a single row; and
 * a period's first day, which is named in `period`. The feature, the period's name and the values
 * are always shown, even when every row holds the same one: a table of one feature still says which.
 */
export function hiddenColumns(rows: Row[], collection: Collection): string[] {
    const variables = collection['cube:variables'] ?? {}
    const meanings = columnMeanings(collection)
    const start = 'period' in (rows[0] ?? {}) ? meanings.period_start : undefined
    const kept = new Set([meanings.feature_id, meanings.feature_name, 'period', ...meanings.values])
    return columnOrder(rows[0] ?? {}, collection).filter((name) => {
        const first = rows[0]?.[name] ?? null
        return (
            (variables[name]?.type === 'auxiliary' && name !== meanings.feature_name) ||
            name === start ||
            (!kept.has(name) && rows.length > 1 && rows.every((row) => (row[name] ?? null) === first))
        )
    })
}

/**
 * The columns in the file's order, with the period's name (`2026-01`, added by `rows`)
 * beside the stored first day it is named from.
 */
export function columnOrder(row: Row, collection: Collection): string[] {
    const names = Object.keys(row).filter((name) => name !== 'period')
    if (!('period' in row)) {
        return names
    }
    const start = represented(collection, 'period_start')
    const at = start ? names.indexOf(start) : -1
    names.splice(at + 1, 0, 'period')
    return names
}

/** A column's heading: its name, and its unit where the collection declares one. */
export function heading(name: string, columns: Columns): string {
    const unit = unitLabel(columns?.find((column) => column.name === name)?.unit)
    return unit ? `${name} (${unit})` : name
}

/** The feature id and period name a reader narrows the rows to; empty for all. */
export type Filter = { feature: string; period: string }

/** What a reader can narrow the rows to: feature ids in the rows' order, period names oldest first. */
export type FilterChoices = { collection: string | null; features: string[]; periods: string[] }

/**
 * The features and periods the rows hold. A feature collection lists one feature per row, so
 * only a table (`byFeature`) is narrowed by feature; a table without a period column has no periods.
 */
export function filterChoices(rows: Row[], from: Collection, byFeature: boolean): FilterChoices {
    const feature = byFeature ? represented(from, 'feature_id') : undefined
    const collection = represented(from, 'collection_id')
    const start = represented(from, 'period_start')
    const features = feature ? [...new Set(rows.map((row) => String(row[feature] ?? '')))].filter(Boolean) : []
    const periods = new Map<string, string>()
    if (start) {
        for (const row of rows) {
            if (row.period != null && row[start] != null) {
                periods.set(String(row.period), String(row[start]))
            }
        }
    }
    return {
        collection: collection && rows[0]?.[collection] != null ? String(rows[0][collection]) : null,
        features,
        periods: [...periods].sort(([, a], [, b]) => (a < b ? -1 : a > b ? 1 : 0)).map(([label]) => label),
    }
}

/** The rows of the feature and period chosen; every row where none is. */
export function applyFilter(rows: Row[], collection: Collection, filter: Filter): Row[] {
    const feature = represented(collection, 'feature_id')
    if (!filter.feature && !filter.period) {
        return rows
    }
    return rows.filter(
        (row) =>
            (!filter.feature || (feature !== undefined && String(row[feature]) === filter.feature)) &&
            (!filter.period || String(row.period) === filter.period),
    )
}

/** How a value reads in the table and a CSV file: a geometry by its type, a struct or list as JSON. */
export function cellText(value: unknown): string {
    if (value === null || value === undefined) {
        return ''
    }
    if (typeof value !== 'object') {
        return String(value)
    }
    const type = (value as { type?: unknown }).type
    return 'coordinates' in value || 'geometries' in value ? String(type) : JSON.stringify(value)
}

/** The rows as CSV, one column per name headed by its `label`, each value as the table shows it. */
export function toCsv(rows: Row[], names: string[], label: (name: string) => string): string {
    const lines = [names.map((name) => field(label(name)))]
    for (const row of rows) {
        lines.push(names.map((name) => field(cellText(row[name]))))
    }
    return lines.map((line) => line.join(',')).join('\r\n') + '\r\n'
}

function field(text: string): string {
    return /[",\r\n]/.test(text) ? `"${text.replaceAll('"', '""')}"` : text
}

/** The rows as a GeoJSON file's text, with the columns `names` as properties. */
export function toGeoJson(rows: Row[], names: string[]): string {
    return JSON.stringify(featureCollection(rows, names))
}
