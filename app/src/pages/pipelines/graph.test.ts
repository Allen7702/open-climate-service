import { expect, test } from 'vitest'
import { columnTitle, laneOf, layout, pipelineFocus, type Graph } from './graph'
import { graph } from './fixtures'

test('a pipeline reading a derived dataset includes the workflow that publishes it, left to right', () => {
    // The pipeline reads the anomaly instead of the rain: no data source starts its chain.
    const reads = graph.edges.map((edge) =>
        edge.target === 'workflow:pipeline:rain-to-dhis2' && edge.source === 'dataset:rain_monthly'
            ? { ...edge, source: 'dataset:chirps_anomaly' }
            : edge,
    )
    const chain = pipelineFocus({ ...graph, edges: reads } as Graph, 'rain-to-dhis2')
    expect(chain.nodes.map((node) => node.id).sort()).toEqual([
        'dataset:chirps_anomaly',
        'dataset:chirps_monthly',
        'destination:pipeline:rain-to-dhis2',
        'features:districts',
        'workflow:pipeline:rain-to-dhis2',
        'workflow:recipe:chirps_anomaly',
    ])

    const column = (id: string) => layout(chain).get(id)!.column
    // The empty data source column is closed up.
    expect(column('dataset:chirps_monthly')).toBe(0)
    expect(column('workflow:recipe:chirps_anomaly')).toBe(1)
    expect(column('dataset:chirps_anomaly')).toBe(2)
    expect(column('workflow:pipeline:rain-to-dhis2')).toBe(3)
    // Destinations get a column of their own, past everything else.
    expect(column('destination:pipeline:rain-to-dhis2')).toBe(4)
    expect(columnTitle(['dataset'], 2)).toBe('Derived dataset')

    expect(pipelineFocus(graph as Graph, 'nope')).toEqual({ nodes: [], edges: [] })
})

test('an arrow that skips columns runs along a row free in every column it passes', () => {
    const places = new Map([
        ['stations', { column: 0, row: 0 }],
        ['rain', { column: 0, row: 1 }],
        ['pipeline', { column: 1, row: 1 }],
        ['table', { column: 2, row: 1 }],
        ['reader', { column: 3, row: 1 }],
    ])
    // The table sits in its reader's row, so the arrow from the stations keeps to their row.
    expect(laneOf(places, 'stations', 'reader')).toBe(0)
    expect(laneOf(places, 'rain', 'reader')).toBe(0)
    // An arrow to the next column needs no lane.
    expect(laneOf(places, 'table', 'reader')).toBeNull()
    // With a box in every row between, the arrow runs below them all.
    places.delete('stations')
    places.set('other', { column: 1, row: 0 })
    expect(laneOf(places, 'rain', 'reader')).toBe(2)
})
