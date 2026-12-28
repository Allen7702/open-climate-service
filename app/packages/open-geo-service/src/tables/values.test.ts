import { afterEach, expect, test, vi } from 'vitest'
import { GeoService, isMappableTable, type Collection } from '..'
import { colorExpression } from '../maplibre'
import { columnMeanings } from './columns'
import { choicesOf, periodsOf, valuesByFeature } from './values'

afterEach(() => {
    vi.unstubAllGlobals()
})

// A per-class table with its own column names, as a table template's schema may declare, described
// in standard fields: its key columns as datacube dimensions, its value column a `data` variable.
const collection: Collection = {
    'table:columns': ['weights', 'area', 'district', 'month', 'landcover', 'method', 'share', 'written_at'].map(
        (name) => ({
            name,
        }),
    ),
    'table:primary_key': ['weights', 'area', 'district', 'month', 'landcover', 'method'],
    'table:primary_datetime': 'month',
    'cube:dimensions': {
        // The dataset the values were weighted by: an input, but not the features they report on.
        weights: { type: 'other', values: ['population'] },
        district: { type: 'geometry', bbox: [30, -2, 32, 0] },
        month: { type: 'temporal', extent: ['2026-01-01T00:00:00Z', '2026-02-01T00:00:00Z'], step: 'P1M' },
        area: { type: 'other', values: ['districts', 'regions'] },
        landcover: { type: 'other', values: [10, 20, 30] },
        method: { type: 'other', values: ['share'] },
    },
    'cube:variables': {
        share: { type: 'data' },
        written_at: { type: 'auxiliary', dimensions: ['weights', 'district', 'month', 'area', 'landcover', 'method'] },
        name: { type: 'auxiliary', dimensions: ['district'] },
    },
    links: [
        { rel: 'derived_from', href: 'https://geoservice.example/stac/rasters/landcover/collection.json' },
        { rel: 'derived_from', href: 'https://geoservice.example/stac/rasters/population/collection.json' },
        { rel: 'derived_from', href: 'https://geoservice.example/stac/vectors/districts/collection.json' },
        { rel: 'related', href: '../../vectors/districts/collection.json' },
    ],
}
const row = (district: string, month: string, landcover: number, share: number | null) => ({
    area: 'districts',
    district,
    month,
    landcover,
    method: 'share',
    share,
})
const rows = [
    row('D1', '2026-02-01', 10, 0.6),
    row('D1', '2026-01-01', 10, 0.5),
    row('D1', '2026-01-01', 20, 0.2),
    row('D1', '2026-01-01', 30, 0.1),
    row('D2', '2026-01-01', 10, null),
    { ...row('D3', '2026-01-01', 10, 0.9), area: 'regions' },
]

test('finds the columns by what they represent, and the choices among the other key columns', () => {
    const meanings = columnMeanings(collection)
    // The collection column is the axis that lists the feature collection the table links as
    // `related`, not one listing another of its inputs.
    expect(meanings).toEqual({
        collection_id: 'area',
        feature_id: 'district',
        feature_name: 'name',
        period_start: 'month',
        period_type: 'monthly',
        values: ['share'],
        choices: ['weights', 'landcover', 'method'],
    })
    expect(isMappableTable(collection)).toBe(true)
    // A choice is offered only when the rows hold more than one value of it.
    expect(choicesOf(rows, meanings)).toEqual([{ column: 'landcover', values: [10, 20, 30] }])
    expect(periodsOf(rows, meanings).map((p) => p.start)).toEqual(['2026-01-01', '2026-02-01'])
    // A table without a feature column cannot be drawn.
    const national: Collection = {
        'cube:dimensions': { month: { type: 'temporal', extent: ['2026-01-01T00:00:00Z', null], step: 'P1M' } },
        'cube:variables': { total: { type: 'data' } },
    }
    expect(isMappableTable(national)).toBe(false)
    // One without a period, such as elevation per station, is drawn as one period: every row's value.
    const heights: Collection = {
        'cube:dimensions': {
            feature_id: { type: 'geometry', bbox: [30, -2, 32, 0] },
            collection_id: { type: 'other', values: ['stations'] },
        },
        'cube:variables': { value: { type: 'data' } },
        links: [{ rel: 'related', href: '../../vectors/stations/collection.json' }],
    }
    const static_ = columnMeanings(heights)
    expect(isMappableTable(heights)).toBe(true)
    const stations = [
        { collection_id: 'stations', feature_id: 'S1', value: 1224 },
        { collection_id: 'stations', feature_id: 'S2', value: 4.7 },
    ]
    expect(periodsOf(stations, static_)).toEqual([])
    expect([...valuesByFeature(stations, static_, { value: 'value', choices: {} })]).toEqual([
        ['S1', 1224],
        ['S2', 4.7],
    ])
})

test('colours the features of one period and class of the first collection, on a scale over every period', async () => {
    // The categorical raster the table was computed from names its classes, by title or name; a
    // code it does not name reads as the code.
    const landcover: Collection = {
        'cube:dimensions': {},
        'cube:variables': {},
        assets: {
            icechunk: {
                href: 'repo',
                'classification:classes': [
                    { value: 10, title: 'Forest' },
                    { value: 30, name: 'cropland' },
                ],
            },
        },
    }
    const fetched = vi.fn((_url: string, _init?: RequestInit) =>
        Promise.resolve(new Response(JSON.stringify(landcover))),
    )
    vi.stubGlobal('fetch', fetched)
    // A row of another collection, left from before the template named this one, is not drawn.
    const service = new GeoService('https://geoservice.example', { headers: { Authorization: 'Bearer t' } })
    const table = await service.tableStyle(collection, rows)
    expect(new Headers(fetched.mock.calls[0]?.[1]?.headers).get('Authorization')).toBe('Bearer t')
    expect(table?.collection).toBe('districts')
    // A slider over the periods, opening on the latest, and a dropdown for the class; one value
    // column and one method offer no choice.
    expect(table?.dimensions.map(({ key, steps, index }) => [key, steps, index])).toEqual([
        ['period', ['2026-01-01', '2026-02-01'], 1],
        ['choice:landcover', ['Forest', 20, 'cropland'], 0],
    ])
    const january = table!.dimensions.map((state) => ({ ...state, index: 0 }))
    const { byFeature, colourOf, range, legend } = table!.values(january)
    expect([...byFeature]).toEqual([['D1', 0.5]])
    expect(range).toEqual([0.5, 0.6])
    // D2's row has no value, so it gets no colour.
    expect([colourOf('D1')?.startsWith('#'), colourOf('D2')]).toEqual([true, null])
    expect(legend.colormap).toHaveLength(32)
    expect(colorExpression('code', byFeature, (v) => `c${v}`, 'none')).toEqual([
        'match',
        ['to-string', ['get', 'code']],
        'D1',
        'c0.5',
        'none',
    ])
    expect(colorExpression('code', new Map(), String, 'none')).toBe('none')
    expect(await service.tableStyle(collection, [])).toBeNull()

    // A dekadal table, described as the server writes one: no ISO step names a dekad, so the
    // temporal dimension lists the first days, and each period is named by its first day.
    const dekadal: Collection = {
        'table:primary_datetime': 'period_start',
        'cube:dimensions': {
            feature_id: { type: 'geometry', bbox: [30, -2, 32, 0] },
            period_start: {
                type: 'temporal',
                extent: ['2026-01-01T00:00:00Z', '2026-01-11T00:00:00Z'],
                step: null,
                values: ['2026-01-01T00:00:00Z', '2026-01-11T00:00:00Z'],
            },
            collection_id: { type: 'other', values: ['districts'] },
        },
        'cube:variables': { value: { type: 'data' } },
        links: [{ rel: 'related', href: '../../vectors/districts/collection.json' }],
    }
    expect(columnMeanings(dekadal).period_type).toBeUndefined()
    const dekad = (feature_id: string, period_start: string, value: number) => ({
        collection_id: 'districts',
        feature_id,
        period_start,
        period: period_start,
        value,
    })
    const dekads = await service.tableStyle(dekadal, [
        dekad('D1', '2026-01-11', 12),
        dekad('D1', '2026-01-01', 30),
        dekad('D2', '2026-01-01', 4),
    ])
    expect(dekads?.dimensions.map(({ key, steps }) => [key, steps])).toEqual([['period', ['2026-01-01', '2026-01-11']]])
    const first = dekads!.dimensions.map((state) => ({ ...state, index: 0 }))
    expect([...dekads!.values(first).byFeature]).toEqual([
        ['D1', 30],
        ['D2', 4],
    ])
})
