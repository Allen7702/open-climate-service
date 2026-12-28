import { fireEvent, screen, waitFor } from '@testing-library/react'
import { expect, test } from 'vitest'
import { FRAME, renderApp } from '../../test/render'
import { graph, pipeline } from './fixtures'

const unfed = {
    ...pipeline,
    spec: { ...pipeline.spec, id: 'manual-only', name: null, delivery: { mode: 'paused', policy: 'manual' } },
    inputs: [],
    validation: { ...pipeline.validation, valid: false },
    dry_run: null,
    latest_run: null,
}

// Skips the middle column, where every row holds a box.
const past = { source: 'source:rain_monthly', target: 'workflow:pipeline:rain-to-dhis2', kind: 'input' }

test('draws each pipeline as its diagram, lights up a chain, and lists them as a table', async () => {
    const requests = renderApp('/pipelines', {
        ...FRAME,
        'GET /pipelines': { kind: 'PipelineList', items: [pipeline, unfed] },
        'GET /automation/graph': { ...graph, edges: [...graph.edges, past] },
    })
    expect((await screen.findByText('Rain to DHIS2')).closest('a')?.getAttribute('href')).toBe(
        '/pipelines/rain-to-dhis2',
    )
    expect(screen.getByText('2 configured')).toBeTruthy()
    expect(screen.getByText('manual-only')).toBeTruthy()
    expect(
        screen.getByText('Nothing feeds this pipeline yet: its workflow reads no dataset or feature collection.'),
    ).toBeTruthy()
    expect(screen.getByText('runs on update')).toBeTruthy()

    // One diagram, drawn from the graph: a pipeline missing from it has none.
    await waitFor(() => expect(document.querySelectorAll('.automation-graph').length).toBe(1))
    expect(requests.filter((r) => r.call === 'GET /automation/graph').length).toBe(1)
    const drawing = document.querySelector('.automation-graph')!
    // Only this pipeline's chain, with a heading over each column.
    const boxes = [...drawing.querySelectorAll<SVGElement>('.ag-node')].map((node) => node.dataset.id)
    expect(boxes).toEqual([
        'source:rain_monthly',
        'dataset:rain_monthly',
        'features:districts',
        'workflow:pipeline:rain-to-dhis2',
        'destination:pipeline:rain-to-dhis2',
    ])
    const headings = [...drawing.querySelectorAll('.ag-column')].map((text) => text.textContent)
    expect(headings).toEqual(['DATA SOURCE', 'DATASETS AND INPUTS', 'WORKFLOW', 'DESTINATION'])
    // Not role="img", which would hide the links inside from assistive technology.
    expect(drawing.getAttribute('role')).toBe('group')
    expect(drawing.querySelector(`#${drawing.getAttribute('aria-labelledby')}`)?.textContent).toBe(
        'How data moves through this pipeline',
    )
    // Each box opens its page in the app; the pipeline's own box opens the workflow it runs.
    const link = (id: string) => drawing.querySelector(`[data-id="${id}"]`)?.closest('a')?.getAttribute('href')
    expect(link('dataset:rain_monthly')).toBe('/datasets/rain_monthly')
    expect(link('workflow:pipeline:rain-to-dhis2')).toBe('/workflows/aggregate_by_features')
    expect(link('destination:pipeline:rain-to-dhis2')).toBeUndefined()
    expect(drawing.querySelector('.ag-current')?.getAttribute('data-id')).toBe('workflow:pipeline:rain-to-dhis2')
    // A dataset box says what it holds, as the datasets page does.
    const kind = (id: string) => drawing.querySelector(`[data-id="${id}"] .ag-type`)?.textContent
    expect([kind('dataset:rain_monthly'), kind('features:districts'), kind('workflow:pipeline:rain-to-dhis2')]).toEqual(
        ['raster', 'vector', undefined],
    )
    // Beside a status, the chip stays inside its box: the status is shortened to leave it room.
    for (const node of drawing.querySelectorAll('.ag-node')) {
        const chip = node.querySelector('.ag-type rect')
        if (chip) {
            const box = node.querySelector(':scope > rect')!
            const right = Number(chip.getAttribute('x')) + Number(chip.getAttribute('width'))
            expect(right).toBeLessThanOrEqual(Number(box.getAttribute('x')) + Number(box.getAttribute('width')) - 10)
        }
    }
    // The arrow past the middle column runs below its boxes, inside the drawing.
    const lane = Number(
        /,([\d.]+) H/.exec(
            drawing.querySelector(`[data-source="${past.source}"][data-target="${past.target}"]`)!.getAttribute('d')!,
        )?.[1],
    )
    const bottoms = [...drawing.querySelectorAll('.ag-node > rect')].map(
        (rect) => Number(rect.getAttribute('y')) + Number(rect.getAttribute('height')),
    )
    expect(lane).toBeGreaterThan(Math.max(...bottoms))
    expect(lane).toBeLessThan(Number(drawing.getAttribute('height')))
    // Arrows that start a step carry its symbol and label.
    const titles = [...drawing.querySelectorAll('.ag-icon title')].map((title) => title.textContent)
    expect(titles).toEqual(['Runs on its sync schedule', 'Runs when the dataset updates'])
    expect(drawing.textContent).toContain('daily 06:00 UTC')
    expect(drawing.textContent).toContain('Aggregate a GeoZarr dataset …')

    // Hovering a box lights up what it comes from and feeds, not what sits beside it.
    fireEvent.pointerEnter(drawing.querySelector('[data-id="features:districts"]')!.closest('a')!)
    expect(drawing.classList.contains('ag-focus')).toBe(true)
    const lit = [...drawing.querySelectorAll<SVGElement>('.ag-node.ag-lit')].map((node) => node.dataset.id)
    expect(lit).toEqual(['features:districts', 'workflow:pipeline:rain-to-dhis2', 'destination:pipeline:rain-to-dhis2'])
    const litEdge = drawing.querySelector('.ag-edge-updates.ag-lit')
    expect(litEdge).toBeNull()
    expect(drawing.querySelector('.ag-edge-input')?.getAttribute('marker-end')).toMatch(/^url\(#ag-arrow-lit-/)
    fireEvent.pointerLeave(drawing.querySelector('[data-id="features:districts"]')!.closest('a')!)
    expect(drawing.classList.contains('ag-focus')).toBe(false)

    fireEvent.click(screen.getByText('List'))
    const table = screen.getByRole('table')
    expect(table.textContent).toContain('aggregate_by_features')
    expect(table.textContent).toContain('dry run')
    expect(table.textContent).toContain('on update')
    expect(table.textContent).toContain('valid')
    expect(table.textContent).toContain('invalid')
    expect(table.textContent).toContain('2025-01-01 to 2025-01-31')
    expect(table.textContent).toContain('not yet')
})

test('says when there are no pipelines yet and leads to the create form', async () => {
    const requests = renderApp('/pipelines', { ...FRAME, 'GET /pipelines': { kind: 'PipelineList', items: [] } })
    expect(await screen.findByText('No pipelines yet')).toBeTruthy()
    expect(screen.getAllByText('Create pipeline').length).toBeGreaterThan(0)
    // Schedules is a tab beside Pipelines, as on the Schedules page.
    fireEvent.click(screen.getByText('Schedules'))
    await waitFor(() => expect(requests.map((r) => r.call)).toContain('GET /schedules'))
})
