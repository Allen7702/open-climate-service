import {
    Button,
    Card,
    DataTable,
    DataTableBody,
    DataTableCell,
    DataTableColumnHeader,
    DataTableHead,
    DataTableRow,
    Input,
    SingleSelect,
    SingleSelectOption,
    Tab,
    TabBar,
    Tag,
} from '@dhis2/ui'
import { useState } from 'react'
import { unitLabel } from 'open-geo-service'
import { Link, useSearchParams } from 'react-router-dom'
import { useDatasets, useDataSources } from '../../api/queries'
import { Loaded, PageHeader } from '../../components/Page'
import { showing, ViewSwitch } from '../../components/ViewSwitch'
import { datasetKind, type DatasetKind } from '../../format'
import {
    featureLevel,
    ingestedFrom,
    isDerived,
    isOffered,
    producingWorkflow,
    providerName,
    type DataSource,
} from './dataSource'
import styles from './DataSourcesPage.module.css'
import { SourceStatus } from './SourceStatus'

const PAGE_SIZE = 12

type Item = {
    id: string
    name: string
    provider: string
    description: string
    kind: DatasetKind
    chips: string[]
    period: string
    derived: boolean
    status: DataSource['status']
    ingested: boolean
    search: string
}

/**
 * The data sources this instance can fetch or derive, from GET /data-sources, in two tabs: fetched,
 * and derived from them. The filters apply to both and, with the tab, are kept in the address.
 */
export function DataSourcesPage() {
    const query = useDataSources()
    // Only to mark what is already ingested; the list does not wait for it.
    const datasets = useDatasets()
    return (
        <>
            <PageHeader
                title="Data sources"
                lead="Data this instance can fetch from outside providers, raster, vector and table data, and the datasets it derives from them."
            />
            <Loaded query={query} what="the data sources">
                {(data) => (
                    <Browser
                        sources={(data as unknown as DataSource[]).filter(isOffered)}
                        ingested={(id) => ingestedFrom(datasets.data?.items, id) !== undefined}
                    />
                )}
            </Loaded>
        </>
    )
}

function Browser({ sources, ingested }: { sources: DataSource[]; ingested: (id: string) => boolean }) {
    const [params, setParams] = useSearchParams()
    const text = params.get('q') ?? ''
    const kind = params.get('type') ?? 'all'
    const period = params.get('period') ?? 'all'
    const [view, setView] = useState<'tiles' | 'list'>('tiles')
    const set = (key: string, value: string, empty: string) => {
        setParams(
            (current) => {
                if (value === empty) current.delete(key)
                else current.set(key, value)
                return current
            },
            { replace: true },
        )
    }

    const cards = sources.map((s) => describe(s, ingested(s.id)))
    const kinds = new Set(cards.map((c) => c.kind))
    const periods = [...new Set(cards.map((c) => c.period).filter(Boolean))].sort()
    const shown = cards.filter(
        (c) =>
            (!text || c.search.includes(text.toLowerCase())) &&
            (kind === 'all' || c.kind === kind) &&
            (period === 'all' || c.period === period),
    )
    const fetched = shown.filter((c) => !c.derived)
    const derived = shown.filter((c) => c.derived)
    const tab = params.get('tab') === 'derived' ? 'derived' : 'fetched'

    if (cards.length === 0) {
        return <p>No data sources are configured.</p>
    }
    return (
        <>
            <div className={styles.toolbar}>
                <div className={styles.search} role="search" aria-label="Search data sources">
                    <Input
                        dense
                        type="search"
                        placeholder="Name, provider or variable"
                        value={text}
                        onChange={({ value }) => set('q', value ?? '', '')}
                    />
                </div>
                {kinds.size > 1 && (
                    <div className={styles.select} role="group" aria-label="Type">
                        <SingleSelect dense selected={kind} onChange={({ selected }) => set('type', selected, 'all')}>
                            <SingleSelectOption value="all" label="All types" />
                            <SingleSelectOption value="raster" label="Raster" />
                            <SingleSelectOption value="vector" label="Vector" />
                            <SingleSelectOption value="table" label="Table" />
                        </SingleSelect>
                    </div>
                )}
                {periods.length > 1 && (
                    <div className={styles.select} role="group" aria-label="Period">
                        <SingleSelect
                            dense
                            selected={period}
                            onChange={({ selected }) => set('period', selected, 'all')}
                        >
                            {[
                                <SingleSelectOption key="all" value="all" label="All periods" />,
                                ...periods.map((p) => <SingleSelectOption key={p} value={p} label={p} />),
                            ]}
                        </SingleSelect>
                    </div>
                )}
                <ViewSwitch
                    selected={view}
                    onChange={setView}
                    options={[
                        { label: 'Tiles', value: 'tiles' },
                        { label: 'List', value: 'list' },
                    ]}
                />
            </div>
            <div className={styles.tabs}>
                <TabBar>
                    <Tab selected={tab === 'fetched'} onClick={() => set('tab', 'fetched', 'fetched')}>
                        Fetched ({fetched.length})
                    </Tab>
                    <Tab selected={tab === 'derived'} onClick={() => set('tab', 'derived', 'fetched')}>
                        Derived ({derived.length})
                    </Tab>
                </TabBar>
            </div>
            {/* Paging starts over when the tab or a filter changes. */}
            {tab === 'fetched' ? (
                <Results
                    key={`fetched|${text}|${kind}|${period}`}
                    lead="Downloaded from outside providers for this instance's extent."
                    cards={fetched}
                    empty={cards.some((c) => !c.derived) ? 'No fetched data sources match.' : 'None.'}
                    view={view}
                />
            ) : (
                <Results
                    key={`derived|${text}|${kind}|${period}`}
                    lead="Computed by a workflow from other datasets, either from a data source template or saved by an openEO job."
                    cards={derived}
                    empty={cards.some((c) => c.derived) ? 'No derived data sources match.' : 'None.'}
                    view={view}
                />
            )}
        </>
    )
}
function describe(source: DataSource, ingested: boolean): Item {
    const kind = datasetKind(source.itemType)
    const level = kind === 'vector' ? featureLevel(source) : ''
    const period = source.period_type ?? ''
    const derived = isDerived(source)
    const workflow = producingWorkflow(source)
    // A derived data source has no provider of its own: it says what produced it.
    const provider = !derived
        ? providerName(source)
        : workflow
          ? `Produced by the ${workflow} workflow`
          : 'Saved by an openEO job'
    return {
        id: source.id,
        name: source.name || source.id,
        provider,
        description: (source.description ?? '').split(/\s+/).join(' ').trim(),
        kind,
        chips: [
            kind,
            level,
            period,
            unitLabel(source.units),
            source.resolution ?? '',
            source.license?.label ?? '',
        ].filter(Boolean),
        period,
        derived,
        status: source.status,
        ingested,
        search: [source.name, source.id, provider, source.variable].join(' ').toLowerCase(),
    }
}

/** One tab of the list, fetched or derived, with its own count and paging. */
function Results({ lead, cards, empty, view }: { lead: string; cards: Item[]; empty: string; view: 'tiles' | 'list' }) {
    const [page, setPage] = useState(0)
    const pages = Math.max(1, Math.ceil(cards.length / PAGE_SIZE))
    const current = Math.min(page, pages - 1)
    const onPage = cards.slice(current * PAGE_SIZE, (current + 1) * PAGE_SIZE)
    const Shown = view === 'tiles' ? Tiles : List
    return (
        <div role="tabpanel">
            <div className={styles.groupHead}>
                <p className={styles.groupLead}>{lead}</p>
                {cards.length > 0 && (
                    <span className={styles.count} aria-live="polite">
                        {showing(current * PAGE_SIZE, onPage.length, cards.length)}
                    </span>
                )}
            </div>
            {cards.length === 0 ? <p className={styles.count}>{empty}</p> : <Shown cards={onPage} />}
            {pages > 1 && (
                <div className={styles.pager}>
                    <Button small disabled={current === 0} onClick={() => setPage(current - 1)}>
                        Previous
                    </Button>
                    <span className={styles.count}>
                        Page {current + 1} of {pages}
                    </span>
                    <Button small disabled={current >= pages - 1} onClick={() => setPage(current + 1)}>
                        Next
                    </Button>
                </div>
            )}
        </div>
    )
}
const href = (item: Item) => `/data-sources/${encodeURIComponent(item.id)}`

function Tiles({ cards }: { cards: Item[] }) {
    return (
        <div className={styles.tiles}>
            {cards.map((c) => (
                <Card key={c.id}>
                    <Link className={styles.tile} to={href(c)}>
                        <SourceStatus
                            derived={c.derived}
                            status={c.status}
                            held={c.ingested}
                            className={styles.state}
                        />
                        <h3 className={styles.name}>{c.name}</h3>
                        <span className={styles.provider} title={c.provider}>
                            {c.provider || 'Unknown provider'}
                        </span>
                        {c.description && <p className={styles.description}>{c.description}</p>}
                        <Chips card={c} />
                    </Link>
                </Card>
            ))}
        </div>
    )
}

function List({ cards }: { cards: Item[] }) {
    return (
        <DataTable>
            <DataTableHead>
                <DataTableRow>
                    <DataTableColumnHeader>Name</DataTableColumnHeader>
                    <DataTableColumnHeader>Provider or source</DataTableColumnHeader>
                    <DataTableColumnHeader>Type</DataTableColumnHeader>
                    <DataTableColumnHeader>Period</DataTableColumnHeader>
                </DataTableRow>
            </DataTableHead>
            <DataTableBody>
                {cards.map((c) => (
                    <DataTableRow key={c.id}>
                        <DataTableCell>
                            <Link to={href(c)}>{c.name}</Link>{' '}
                            <SourceStatus derived={c.derived} status={c.status} held={c.ingested} />
                        </DataTableCell>
                        <DataTableCell>{c.provider}</DataTableCell>
                        <DataTableCell>{c.kind}</DataTableCell>
                        <DataTableCell>{c.period}</DataTableCell>
                    </DataTableRow>
                ))}
            </DataTableBody>
        </DataTable>
    )
}

function Chips({ card }: { card: Item }) {
    return (
        <span className={styles.chips}>
            {card.chips.map((chip, index) => (
                <Tag key={index}>{chip}</Tag>
            ))}
        </span>
    )
}
