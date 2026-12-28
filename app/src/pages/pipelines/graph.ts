import type { Schemas } from '../../api/client'

// A pipeline's diagram, from the automation graph (GET /automation/graph): which part of the
// graph it shows and where each box goes. Diagram.tsx draws it.

export type Graph = Schemas['AutomationGraph']
export type GraphNode = Schemas['GraphNode']
export type GraphEdge = Schemas['GraphEdge']
type Kind = GraphNode['kind']

/** The id of a pipeline's own box, the workflow it runs, in the graph. */
export const pipelineNode = (pipelineId: string) => `workflow:pipeline:${pipelineId}`

/** Everything each box links to, one way: what it comes from (`up`) or what it feeds (`down`). */
function links(edges: GraphEdge[]) {
    const up = new Map<string, string[]>()
    const down = new Map<string, string[]>()
    for (const { source, target } of edges) {
        down.set(source, [...(down.get(source) ?? []), target])
        up.set(target, [...(up.get(target) ?? []), source])
    }
    return { up, down }
}

function reach(start: string, next: Map<string, string[]>): Set<string> {
    const seen = new Set([start])
    const queue = [start]
    while (queue.length) {
        for (const id of next.get(queue.shift()!) ?? []) {
            if (!seen.has(id)) {
                seen.add(id)
                queue.push(id)
            }
        }
    }
    return seen
}

/**
 * The end-to-end lineage that feeds one pipeline's destination: everything upstream of its box
 * and everything downstream. The enclosing diagram is the pipeline; each executable box inside
 * it is a workflow, including an upstream workflow a dataset update runs.
 */
export function pipelineFocus(graph: Graph, pipelineId: string): Required<Graph> {
    const id = pipelineNode(pipelineId)
    const nodes = graph.nodes ?? []
    const edges = graph.edges ?? []
    if (nodes.find((node) => node.id === id)?.kind !== 'workflow') {
        return { nodes: [], edges: [] }
    }
    const { up, down } = links(edges)
    const keep = new Set([...reach(id, up), ...reach(id, down)])
    return {
        nodes: nodes.filter((node) => keep.has(node.id)),
        edges: edges.filter((edge) => keep.has(edge.source) && keep.has(edge.target)),
    }
}

/** What lights up while a box is hovered: what it comes from and what it feeds, boxes and arrows. */
export function chainOf(graph: Required<Graph>, id: string): { nodes: Set<string>; edges: Set<GraphEdge> } {
    const { up, down } = links(graph.edges)
    const before = reach(id, up)
    const after = reach(id, down)
    const edges = graph.edges.filter(
        ({ source, target }) => (before.has(source) && before.has(target)) || (after.has(source) && after.has(target)),
    )
    return { nodes: new Set([...before, ...after]), edges: new Set(edges) }
}

const BASE_LAYER: Record<Kind, number> = { source: 0, dataset: 1, features: 1, workflow: 2, destination: 2 }

/**
 * Each box's column and row. A box's column is one past its furthest predecessor, so a chain
 * through a derived dataset reads left to right; destinations share the last column. Rows follow
 * the mean row of the steps that drive each box (its inputs when nothing drives it), which keeps
 * most arrows short and uncrossed.
 */
export function layout(graph: Required<Graph>): Map<string, { column: number; row: number }> {
    const preds = new Map<string, string[]>()
    const drivers = new Map<string, string[]>()
    for (const edge of graph.edges) {
        preds.set(edge.target, [...(preds.get(edge.target) ?? []), edge.source])
        if (edge.kind !== 'input') {
            drivers.set(edge.target, [...(drivers.get(edge.target) ?? []), edge.source])
        }
    }
    const layer = new Map(graph.nodes.map((node) => [node.id, BASE_LAYER[node.kind]]))
    // Longest path, bounded in case of a cycle.
    for (let pass = 0; pass < graph.nodes.length; pass++) {
        let changed = false
        for (const node of graph.nodes) {
            const before = (preds.get(node.id) ?? []).filter((p) => layer.has(p)).map((p) => layer.get(p)! + 1)
            const wanted = Math.max(BASE_LAYER[node.kind], ...before)
            if (wanted !== layer.get(node.id)) {
                layer.set(node.id, wanted)
                changed = true
            }
        }
        if (!changed) {
            break
        }
    }
    // Destinations share one column, past every other step, so each delivery reads as an end.
    const steps = graph.nodes.filter((node) => node.kind !== 'destination').map((node) => layer.get(node.id)!)
    const last = (steps.length ? Math.max(...steps) : 0) + 1
    for (const node of graph.nodes) {
        if (node.kind === 'destination') {
            layer.set(node.id, last)
        }
    }
    // A pipeline can begin with an unscheduled or derived dataset, with no data source in the
    // first column: close empty columns rather than leave unexplained space.
    const occupied = [...new Set(layer.values())].sort((a, b) => a - b)
    for (const [id, index] of layer) {
        layer.set(id, occupied.indexOf(index))
    }

    const columns = new Map<number, string[]>()
    for (const node of graph.nodes) {
        const index = layer.get(node.id)!
        columns.set(index, [...(columns.get(index) ?? []), node.id])
    }
    const row = new Map<string, number>()
    for (const index of [...columns.keys()].sort((a, b) => a - b)) {
        const ids = columns.get(index)!
        const firstSeen = new Map(ids.map((id, position) => [id, position]))
        ids.forEach((id, position) => {
            // Order by what drives a step, not by what it reads: a recipe sits beside the
            // dataset whose update runs it, not halfway towards a normal it also reads.
            const driving = drivers.get(id) ?? []
            const parents = (driving.length ? driving : (preds.get(id) ?? []))
                .filter((p) => row.has(p))
                .map((p) => row.get(p)!)
            row.set(id, parents.length ? parents.reduce((a, b) => a + b, 0) / parents.length : position)
        })
        ids.sort((a, b) => row.get(a)! - row.get(b)! || firstSeen.get(a)! - firstSeen.get(b)!)
        // Keep each box level with what drives it where the column allows, leaving a gap
        // rather than packing the column to the top and bending every arrow.
        let nextFree = 0
        for (const id of ids) {
            const placed = Math.max(nextFree, Math.round(row.get(id)!))
            row.set(id, placed)
            nextFree = placed + 1
        }
    }
    return new Map(graph.nodes.map((node) => [node.id, { column: layer.get(node.id)!, row: row.get(node.id)! }]))
}

/**
 * The row an arrow that skips columns runs along, so no box it passes hides it: its source's
 * row, else its target's, else any row free in every column between, else a spare row below the
 * lowest box. Null for an arrow to the next column.
 */
export function laneOf(
    places: Map<string, { column: number; row: number }>,
    source: string,
    target: string,
): number | null {
    const from = places.get(source)!
    const to = places.get(target)!
    if (to.column - from.column < 2) {
        return null
    }
    const taken = new Set([...places.values()].map(({ column, row }) => `${column}:${row}`))
    const rows = Math.max(...[...places.values()].map((place) => place.row)) + 1
    const candidates = [from.row, to.row, ...Array.from({ length: rows }, (_, row) => row)]
    const free = (row: number) => {
        for (let column = from.column + 1; column < to.column; column++) {
            if (taken.has(`${column}:${row}`)) {
                return false
            }
        }
        return true
    }
    return candidates.find(free) ?? rows
}

/** The heading over a column, singular when the column holds one box. */
export function columnTitle(kinds: Kind[], index: number): string {
    const one = kinds.length === 1
    const all = (...wanted: Kind[]) => kinds.every((kind) => wanted.includes(kind))
    if (all('source')) {
        return one ? 'Data source' : 'Data sources'
    }
    if (all('destination')) {
        return one ? 'Destination' : 'Destinations'
    }
    if (all('workflow')) {
        return one ? 'Workflow' : 'Workflows'
    }
    if (all('dataset', 'features')) {
        if (index <= 1) {
            return one ? (kinds[0] === 'dataset' ? 'Dataset' : 'Input') : 'Datasets and inputs'
        }
        return one ? 'Derived dataset' : 'Derived datasets'
    }
    return ''
}

export const KIND_LABELS: Record<Kind, string> = {
    source: 'Data source',
    dataset: 'Dataset',
    features: 'Feature collection',
    workflow: 'Workflow',
    destination: 'Destination',
}

export const clip = (text: string, limit: number) => (text.length <= limit ? text : `${text.slice(0, limit - 1)}…`)
