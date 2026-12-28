import { useId, useMemo, useState, type ReactNode } from 'react'
import { Link } from 'react-router-dom'
import { basename, mount } from '../../app/config'
import { datasetKind } from '../../format'
import { useAutomationGraph } from './api'
import {
    chainOf,
    clip,
    columnTitle,
    KIND_LABELS,
    laneOf,
    layout,
    pipelineFocus,
    pipelineNode,
    type GraphEdge,
    type GraphNode,
} from './graph'
import styles from './Diagram.module.css'

const NODE_W = 224
const NODE_H = 70
const COL_GAP = 96
const ROW_GAP = 16
const HEAD = 30
const ICON = 14

// What starts a step: its symbol, drawn 10 units square, on the arrow and in the legend.
const FIRES: Record<NonNullable<GraphEdge['fires']>, { title: string; key: string; icon: ReactNode }> = {
    schedule: {
        title: 'Runs on its sync schedule',
        key: 'sync schedule',
        icon: (
            <>
                <circle cx="5" cy="5" r="4.2" />
                <path d="M5 2.6 V5 L6.8 6.2" />
            </>
        ),
    },
    update: {
        title: 'Runs when the dataset updates',
        key: 'runs on update',
        icon: <path className="ag-icon-solid" d="M6.2 0.4 L1.6 5.6 H4.6 L3.6 9.6 L8.4 4.2 H5.4 Z" />,
    },
    manual: {
        title: 'Runs when someone starts it',
        key: 'runs by hand',
        icon: (
            <path d="M3.4 9.4 V3.2 a1 1 0 0 1 2 0 V6 M5.4 5.4 a1 1 0 0 1 2 0 V6.6 M7.4 6 a1 1 0 0 1 2 0 V7.6 C9.4 9 8.4 9.8 7 9.8 H5.2 L2 7.2 a0.9 0.9 0 0 1 1.4 -1" />
        ),
    },
}

const LINES: [GraphEdge['kind'], string][] = [
    ['origin', 'comes from'],
    ['updates', 'updates'],
    ['input', 'read as an input'],
    ['delivers', 'delivers'],
]

/**
 * A pipeline's automation diagram: its part of the automation graph, from its data sources to
 * its destination, in columns. Each box links to its page; the pipeline's own box opens the
 * workflow it runs. Hovering or focusing a box lights up everything it comes from and feeds.
 */
export function PipelineDiagram({ pipelineId, workflowId }: { pipelineId: string; workflowId: string }) {
    const { data } = useAutomationGraph()
    const chain = useMemo(() => pipelineFocus(data ?? {}, pipelineId), [data, pipelineId])
    const places = useMemo(() => layout(chain), [chain])
    const [hovered, setHovered] = useState<string | null>(null)
    const lit = useMemo(() => (hovered ? chainOf(chain, hovered) : null), [chain, hovered])
    // Marker ids are global to the page, which can hold several diagrams.
    const key = useId().replace(/[^\w-]/g, '')
    if (chain.nodes.length === 0) {
        return null
    }

    const columns = Math.max(...[...places.values()].map((p) => p.column)) + 1
    const lanes = new Map(chain.edges.map((edge) => [edge, laneOf(places, edge.source, edge.target)]))
    // An arrow can run along a spare row below the lowest box.
    const rows =
        Math.max(...[...places.values()].map((p) => p.row), ...[...lanes.values()].map((lane) => lane ?? 0)) + 1
    const width = columns * NODE_W + (columns - 1) * COL_GAP
    const height = HEAD + rows * NODE_H + (rows - 1) * ROW_GAP
    const box = (id: string) => {
        const { column, row } = places.get(id)!
        return { x: column * (NODE_W + COL_GAP), y: HEAD + row * (NODE_H + ROW_GAP) }
    }
    const current = pipelineNode(pipelineId)
    const kindsIn = (column: number) =>
        chain.nodes.filter((node) => places.get(node.id)!.column === column).map((node) => node.kind)

    return (
        <div className={styles.canvas}>
            <svg
                className={`automation-graph${lit ? ' ag-focus' : ''}`}
                viewBox={`0 0 ${width} ${height}`}
                width={width}
                height={height}
                // Not role="img", which would hide the links inside from assistive technology.
                role="group"
                aria-labelledby={`ag-title-${key}`}
            >
                <title id={`ag-title-${key}`}>How data moves through this pipeline</title>
                <defs>
                    {[...LINES.map(([kind]) => kind), 'lit'].map((kind) => (
                        <marker
                            key={kind}
                            id={`ag-arrow-${kind}-${key}`}
                            viewBox="0 0 10 10"
                            refX="9"
                            refY="5"
                            markerWidth="7"
                            markerHeight="7"
                            orient="auto-start-reverse"
                        >
                            <path className={`ag-arrow ag-arrow-${kind}`} d="M0,0 L10,5 L0,10 z" />
                        </marker>
                    ))}
                </defs>
                {Array.from({ length: columns }, (_, column) => {
                    const title = columnTitle(kindsIn(column), column)
                    return (
                        title && (
                            <text key={column} className="ag-column" x={column * (NODE_W + COL_GAP)} y={14}>
                                {title.toUpperCase()}
                            </text>
                        )
                    )
                })}
                {chain.edges.map((edge) => {
                    const from = box(edge.source)
                    const to = box(edge.target)
                    const [x1, y1, x2, y2] = [from.x + NODE_W, from.y + NODE_H / 2, to.x - 2, to.y + NODE_H / 2]
                    const { d, labelX, labelY } = route(x1, y1, x2, y2, lanes.get(edge) ?? null)
                    const on = lit?.edges.has(edge) ? ' ag-lit' : ''
                    // A lit arrow gets the lit head, except a delivery, which keeps its own colour.
                    const marker = on && edge.kind !== 'delivers' ? 'lit' : edge.kind
                    return (
                        <g key={`${edge.source} ${edge.target}`}>
                            <path
                                className={`ag-edge ag-edge-${edge.kind}${on}`}
                                data-source={edge.source}
                                data-target={edge.target}
                                markerEnd={`url(#ag-arrow-${marker}-${key})`}
                                d={d}
                            />
                            {edge.label && <EdgeLabel edge={edge} x={labelX} y={labelY} lit={on} />}
                        </g>
                    )
                })}
                {chain.nodes.map((node) => {
                    const { x, y } = box(node.id)
                    const marks = `${node.id === current ? ' ag-current' : ''}${lit?.nodes.has(node.id) ? ' ag-lit' : ''}`
                    const shape = <Box node={node} x={x} y={y} marks={marks} />
                    const events = {
                        onPointerEnter: () => setHovered(node.id),
                        onPointerLeave: () => setHovered(null),
                        onFocus: () => setHovered(node.id),
                        onBlur: () => setHovered(null),
                    }
                    // The pipeline's own box opens the workflow it runs, not this pipeline again.
                    const to = node.id === current ? `/workflows/${encodeURIComponent(workflowId)}` : appPath(node.href)
                    if (to) {
                        return (
                            <Link key={node.id} to={to} {...events}>
                                {shape}
                            </Link>
                        )
                    }
                    if (node.href) {
                        return (
                            <a key={node.id} href={`${mount}${node.href}`} {...events}>
                                {shape}
                            </a>
                        )
                    }
                    return (
                        <g key={node.id} {...events}>
                            {shape}
                        </g>
                    )
                })}
            </svg>
        </div>
    )
}

/**
 * An arrow's path and the place of its label. An arrow to the next column is one curve; one
 * that skips columns runs along its free *lane* row, curving only in the gaps after its source
 * and before its target, so no box between hides it.
 */
function route(x1: number, y1: number, x2: number, y2: number, lane: number | null) {
    if (lane === null) {
        const dx = Math.max(24, (x2 - x1) / 2)
        return {
            d: `M${x1},${y1} C${x1 + dx},${y1} ${x2 - dx},${y2} ${x2},${y2}`,
            labelX: (x1 + x2) / 2,
            labelY: (y1 + y2) / 2 - 5,
        }
    }
    const y = HEAD + lane * (NODE_H + ROW_GAP) + NODE_H / 2
    const [xa, xb] = [x1 + COL_GAP, x2 - COL_GAP + 2]
    const half = COL_GAP / 2
    return {
        d: `M${x1},${y1} C${x1 + half},${y1} ${xa - half},${y} ${xa},${y} H${xb} C${xb + half},${y} ${x2 - half},${y2} ${x2},${y2}`,
        labelX: (xa + xb) / 2,
        labelY: y - 5,
    }
}

/** The app's own route for a box's page (hrefs in the graph are relative to the mount), else null. */
function appPath(href: string | null | undefined): string | null {
    const address = href ? `${mount}${href}` : ''
    return address.startsWith(`${basename}/`) ? address.slice(basename.length) : null
}

function Box({ node, x, y, marks }: { node: GraphNode; x: number; y: number; marks: string }) {
    const meta = node.meta ?? []
    const detail = meta[0] ?? (node.ref && node.ref !== node.label ? node.ref : '')
    // What a dataset holds, worded as on the datasets page, beside its status, which is
    // shortened to leave it room inside the box; the tooltip keeps the whole status.
    const kind = node.item_type ? datasetKind(node.item_type) : null
    const kindWidth = kind ? Math.round(18 + 6.2 * kind.length) : 0
    const room = NODE_W - 20 - (kind ? kindWidth + 6 : 0)
    const status = node.status ? clip(node.status.label, Math.min(30, Math.floor((room - 18) / 6.2))) : ''
    const statusWidth = node.status ? Math.round(18 + 6.2 * status.length) : 0
    const kindX = x + 10 + (statusWidth ? statusWidth + 6 : 0)
    const tooltip = [`${KIND_LABELS[node.kind]}: ${node.label}`, ...meta, ...(node.status ? [node.status.label] : [])]
    return (
        <g className={`ag-node ag-node-${node.kind}${marks}`} data-id={node.id}>
            <title>{tooltip.join(' · ')}</title>
            <rect x={x} y={y} width={NODE_W} height={NODE_H} rx={4} />
            <text className="ag-label" x={x + 10} y={y + 21}>
                {clip(node.label, 29)}
            </text>
            {detail && (
                <text className="ag-meta" x={x + 10} y={y + 39}>
                    {clip(detail, 36)}
                </text>
            )}
            {node.status && (
                <g className={`ag-status ag-${node.status.state}`}>
                    <rect x={x + 10} y={y + 47} rx={9} width={statusWidth} height={17} />
                    <text x={x + 19} y={y + 59}>
                        {status}
                    </text>
                </g>
            )}
            {kind && (
                <g className="ag-type">
                    <rect x={kindX} y={y + 47} rx={9} width={kindWidth} height={17} />
                    <text x={kindX + 9} y={y + 59}>
                        {kind}
                    </text>
                </g>
            )}
        </g>
    )
}

/** An arrow's label, centred on the arrow, under the symbol for what starts the step. */
function EdgeLabel({ edge, x, y, lit }: { edge: GraphEdge; x: number; y: number; lit: string }) {
    const fires = edge.fires ? FIRES[edge.fires] : null
    return (
        <g className={`ag-edge-text${lit}`} data-source={edge.source} data-target={edge.target}>
            {fires && (
                <g className="ag-icon" transform={`translate(${x - ICON / 2},${y - 11 - ICON}) scale(${ICON / 10})`}>
                    <title>{fires.title}</title>
                    {fires.icon}
                </g>
            )}
            <text x={x} y={y} textAnchor="middle">
                {edge.label}
            </text>
        </g>
    )
}

/** The diagram's key: the kinds of arrow, and the symbols for what starts a step. */
export function DiagramLegend() {
    return (
        <div className={styles.legend} aria-label="Legend">
            {LINES.map(([kind, text]) => (
                <span key={kind}>
                    <i className={`${styles.key} ${styles[`key-${kind}`] ?? ''}`} />
                    {text}
                </span>
            ))}
            {Object.values(FIRES).map(({ key, icon }) => (
                <span key={key}>
                    <svg className={styles.keyIcon} width="14" height="14" viewBox="-0.5 -0.5 11 11" aria-hidden="true">
                        <g className="ag-icon">{icon}</g>
                    </svg>
                    {key}
                </span>
            ))}
        </div>
    )
}
