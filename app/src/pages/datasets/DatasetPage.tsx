import { NoticeBox, Tag } from '@dhis2/ui'
import { useQuery } from '@tanstack/react-query'
import { isDimensionless } from 'open-geo-service'
import type { ReactNode } from 'react'
import { Link, useParams } from 'react-router-dom'
import { api, unwrap } from '../../api/client'
import { useDatasets } from '../../api/queries'
import { stacKey, useSourceFor, useStacCollection, useStacProcessing, useStacThumbnail } from '../../api/stac'
import { instanceUrl } from '../../app/config'
import { Actions, useMayOperate } from '../../components/Actions'
import { ColourRamp, colormapLabel } from '../../components/ColourRamp'
import { Code, Columns, Facts, LinkButtons, Loaded, PageHeader, primaryLink, Section } from '../../components/Page'
import { capitalise, datasetKind, dateTime, paragraphs, periodRange } from '../../format'
import { producingWorkflow, releaseLabel } from '../dataSources/dataSource'
import { datasetPath, licenceLabel, stacPath, useDataset, useTemplate, type Dataset, type Template } from './dataset'
import { ClassLegend, RangeLabel, UPDATES } from '../../components/Display'
import { SyncPanel } from './SyncPanel'
import styles from './DatasetPage.module.css'

/**
 * One dataset, from GET /datasets/{id}, with what its template (GET /data-sources/{id}) adds:
 * what it holds, where it came from, how it is kept current, and where to read it.
 */
export function DatasetPage() {
    const { id = '' } = useParams()
    const query = useDataset(id)
    return (
        <Loaded query={query} what="the dataset">
            {(dataset) => <WithTemplate dataset={dataset} />}
        </Loaded>
    )
}

function WithTemplate({ dataset }: { dataset: Dataset }) {
    const template = useTemplate(dataset)
    if (template.isPending) {
        return null
    }
    // The page still describes the dataset when its template cannot be read.
    return <Detail dataset={dataset} template={template.data ?? null} />
}

/** A fact as a link: an app page for a path, the address itself for a URL. */
function linked(value: string, href: string | null | undefined): ReactNode {
    if (!value || !href) {
        return value
    }
    return href.startsWith('http') ? <a href={href}>{value}</a> : <Link to={href}>{value}</Link>
}

function Detail({ dataset, template }: { dataset: Dataset; template: Template | null }) {
    const kind = datasetKind(dataset.itemType)
    const published = dataset.publication.status === 'published'
    const coverage = periodRange(dataset.extent)
    const collection = useStacCollection(stacPath(dataset)).data
    // Rasters and feature collections are drawn on the map; a table only when its collection has a
    // render, which it has when it reports on features.
    const onMap = kind !== 'table' || Boolean(collection?.renders)
    const rows = kind === 'table' ? collection?.['table:row_count'] : undefined
    return (
        <>
            <PageHeader
                title={dataset.dataset_name || dataset.dataset_id}
                crumbs={[{ to: '/datasets', label: 'Datasets' }]}
                current={dataset.dataset_id}
                tags={
                    <Tag positive={published} neutral={!published}>
                        {published ? 'published' : 'unpublished'}
                    </Tag>
                }
                lead={
                    coverage && (
                        <>
                            {dataset.period_type && (
                                <span className={styles.period}>{capitalise(dataset.period_type)}</span>
                            )}
                            {coverage}
                        </>
                    )
                }
            />
            <Columns
                side={
                    <>
                        <Section title={kind === 'vector' ? 'Refresh' : kind === 'table' ? 'Updates' : 'Sync'}>
                            <Updates dataset={dataset} template={template} />
                        </Section>
                        <Access dataset={dataset} onMap={onMap} />
                        <Status dataset={dataset} template={template} />
                    </>
                }
            >
                {onMap && <Thumbnail dataset={dataset} />}
                <Section title="Description">
                    {dataset.description ? (
                        paragraphs(dataset.description).map((text, index) => <p key={index}>{text}</p>)
                    ) : (
                        <p className={styles.note}>No description has been provided for this dataset.</p>
                    )}
                </Section>
                <Section title="About">
                    <Facts rows={about(dataset, template, coverage !== null, rows)} />
                </Section>
                <Provenance dataset={dataset} />
                <Derived dataset={dataset} />
            </Columns>
        </>
    )
}

/**
 * A published dataset's thumbnail is its STAC collection's thumbnail asset; an unpublished one is
 * not in the catalog, so it comes from the dataset's own thumbnail route.
 */
function Thumbnail({ dataset }: { dataset: Dataset }) {
    const collection = stacPath(dataset)
    const stac = useStacThumbnail(collection)
    if (collection && stac.isPending) {
        return <div className={styles.thumb} />
    }
    const src = stac.data ?? instanceUrl(`/datasets/${encodeURIComponent(dataset.dataset_id)}/thumbnail.png`)
    return (
        <div className={styles.thumb}>
            <img
                src={src}
                alt={`Preview of ${dataset.dataset_name}`}
                onError={(event) => {
                    event.currentTarget.hidden = true
                    event.currentTarget.nextElementSibling?.removeAttribute('hidden')
                }}
            />
            <span hidden>No preview yet</span>
        </div>
    )
}

/** What the dataset measures, then where it came from; a fact without a value is left out. */
function about(
    dataset: Dataset,
    template: Template | null,
    hasCoverage: boolean,
    rows: number | undefined,
): [string, ReactNode][] {
    const kind = datasetKind(dataset.itemType)
    const { xmin, ymin, xmax, ymax } = dataset.extent.spatial
    return [
        // First, because it is what a reader copies into a process graph or an export.
        ['Identifier', dataset.dataset_id],
        ['Variable', dataset.variable],
        ['Standard name', template?.standard_name],
        ['Units', isDimensionless(dataset.units) ? 'none (dimensionless)' : dataset.units],
        // A table's size; its rows are under Access, as CSV and JSON.
        ['Rows', rows === undefined ? '' : rows.toLocaleString('en')],
        ['Cell methods', template?.cell_methods],
        // Under the title when there is a coverage; a climatology has none, so its period type
        // stays here rather than disappearing from the page.
        ['Period type', hasCoverage ? '' : dataset.period_type],
        ['Direction', template?.temporal_direction],
        ['Resolution', dataset.resolution],
        ['Bounding box', [xmin, ymin, xmax, ymax].map((value) => value.toFixed(4)).join(', ')],
        ['Short name', dataset.short_name],
        ['Source', linked(dataset.source ?? '', dataset.source_url)],
        origin(kind, template),
        ['Licence', linked(licenceLabel(dataset, template), dataset.license_url)],
        // From the record, which also holds the providers a computed table takes from its sources.
        ['Providers', (dataset.providers ?? []).map((provider) => provider.name).join(', ')],
    ]
}

function origin(kind: string, template: Template | null): [string, ReactNode] {
    if (!template) {
        return ['Origin', '']
    }
    const page = `/data-sources/${encodeURIComponent(template.id)}`
    if (kind === 'vector') {
        // Linked, not described: a template without a provider declares a hand-registered
        // collection, so a matching template does not show the collection was fetched.
        return ['Data source', linked(template.name || template.id, page)]
    }
    const workflow = producingWorkflow(template)
    if (!template.ingestable && workflow) {
        return ['Produced by', linked(`${workflow} workflow`, `/workflows/${encodeURIComponent(workflow)}`)]
    }
    if (template.ingestable) {
        return ['Origin', linked('Fetched from the data source', page)]
    }
    return ['Origin', '']
}

/** The Sync, Refresh or Updates card: how this kind of dataset is kept current. */
function Updates({ dataset, template }: { dataset: Dataset; template: Template | null }) {
    const kind = datasetKind(dataset.itemType)
    const id = dataset.dataset_id
    if (kind === 'table') {
        return template ? (
            <p className={styles.note}>
                Rows come from <Link to={`/data-sources/${encodeURIComponent(template.id)}`}>its data source</Link>;
                ingest a range there again, or sync with <Code>POST /sync/{id}</Code> to add the periods after the
                latest. A value fetched again replaces the one before, so the table holds current values only.
            </p>
        ) : dataset.provenance?.producer_kind === 'workflow_run' ? (
            <p className={styles.note}>
                Saved once from a workflow run, so nothing updates it on its own: run and save it to this table again
                from the workflow&apos;s page. A save with dates replaces the periods wholly inside them and updates
                those it covers in part; a save without dates, or to a table with no period, replaces the whole table.
            </p>
        ) : (
            <p className={styles.note}>
                The pipeline that computes this table writes its rows. A value written again replaces the one before, so
                the table holds current values only.
            </p>
        )
    }
    if (kind === 'vector') {
        return <Refresh dataset={dataset} template={template} />
    }
    const syncKind = template?.sync?.kind ?? ''
    // Static datasets and workflow outputs have no upstream to sync from.
    if (!template || !['temporal', 'release'].includes(syncKind)) {
        return (
            <p className={styles.note}>
                {syncKind === 'static'
                    ? 'This dataset does not update from a source, so there is nothing to sync.'
                    : 'This dataset has no source to sync from.'}
            </p>
        )
    }
    return (
        <Actions action="sync this dataset or schedule its sync">
            <SyncPanel dataset={dataset} template={template} />
        </Actions>
    )
}

function Refresh({ dataset, template }: { dataset: Dataset; template: Template | null }) {
    const id = dataset.dataset_id
    const collection = useQuery({
        queryKey: ['feature-collection', id],
        queryFn: () => unwrap(api.GET('/features/{collection_id}', { params: { path: { collection_id: id } } })),
    })
    if (collection.isPending) {
        return null
    }
    const blocked = template ? collection.data?.refresh_blocked : 'no provider on this instance fetches it'
    // Only where the data source page offers a fetch: a provider this instance has.
    if (template && !blocked && !collection.isError) {
        return (
            <p className={styles.note}>
                This collection is refreshed from{' '}
                <Link to={`/data-sources/${encodeURIComponent(template.id)}`}>its data source</Link>, which fetches it
                again from the provider.
            </p>
        )
    }
    return (
        <p className={styles.note}>
            This collection cannot be refreshed here: {blocked || 'no provider on this instance fetches it'}.
        </p>
    )
}

const KINDS = { raster: 'Raster', vector: 'Vector', table: 'Table' }

/** The published datasets computed from this one, by the `source_for` links in its STAC collection. */
function Derived({ dataset }: { dataset: Dataset }) {
    const derived = new Set(useSourceFor(stacPath(dataset)).data ?? [])
    const items = useDatasets().data?.items ?? []
    const rows = items
        .filter((item) => {
            const path = stacPath(item)
            return path !== undefined && derived.has(stacKey(path))
        })
        .map((item): [string, ReactNode] => [
            KINDS[datasetKind(item.itemType)],
            <Link to={datasetPath(item.dataset_id)}>{item.dataset_name || item.dataset_id}</Link>,
        ])
    if (rows.length === 0) {
        return null
    }
    return (
        <Section title="Derived datasets">
            <p className={styles.note}>Computed from this dataset, as their provenance records it.</p>
            <Facts rows={rows} />
        </Section>
    )
}

/**
 * The feature collection a table was computed over: the one its provenance names among its
 * inputs. A table from a template has no provenance, and the form then asks for it.
 */
function reportsOn(dataset: Dataset, datasets: Pick<Dataset, 'dataset_id' | 'itemType'>[]): string | null {
    const collections = new Set(datasets.filter((d) => datasetKind(d.itemType) === 'vector').map((d) => d.dataset_id))
    const inputs = (dataset.provenance?.inputs ?? []).filter((input) => collections.has(input.dataset_id))
    return inputs.length === 1 ? inputs[0]!.dataset_id : null
}

function Access({ dataset, onMap }: { dataset: Dataset; onMap: boolean }) {
    const mayOperate = useMayOperate()
    const collection = reportsOn(dataset, useDatasets().data?.items ?? [])
    const id = dataset.dataset_id
    const kind = datasetKind(dataset.itemType)
    const published = dataset.publication.status === 'published'
    const query = `?dataset=${encodeURIComponent(id)}`
    // DHIS2 takes a value per period, so a table with no period has nothing it can send.
    const sendsToDhis2 = published && mayOperate && kind === 'table' && Boolean(dataset.period_type)
    // The other maps the dataset opens in, such as Portolan Browser, go under the map viewer.
    const elsewhere = (dataset.links ?? []).filter((link) => link.rel === 'alternate')
    return (
        <Section title="Access">
            <LinkButtons>
                {published && onMap && (
                    <Link className={primaryLink} to={`/map${query}`}>
                        View as map
                    </Link>
                )}
                {elsewhere.map((link) => (
                    <a key={link.href} href={link.href}>
                        {link.title}
                    </a>
                ))}
                {/* A table's or feature collection's stored rows; a raster has none. */}
                {published && kind !== 'raster' && <Link to={`/table${query}`}>View as table</Link>}
                {/* A pipeline's dataset input takes a raster; a feature collection is its geometries. */}
                {published && mayOperate && kind === 'raster' && (
                    <Link to={`/new-pipeline${query}`}>Create pipeline</Link>
                )}
                {/* values_from_table sends the stored values as they are, so DHIS2 gets what the table holds. */}
                {sendsToDhis2 && (
                    <Link
                        to={`/new-pipeline${query}&workflow=values_from_table&destination=dhis2${collection ? `&features=${encodeURIComponent(collection)}` : ''}`}
                    >
                        Send to DHIS2
                    </Link>
                )}
                {(dataset.links ?? [])
                    .filter((link) => link.rel !== 'self' && link.rel !== 'alternate')
                    .map((link) => (
                        <a key={link.href} href={instanceUrl(link.href)}>
                            {link.title}
                        </a>
                    ))}
                <a href={instanceUrl(`/datasets/${encodeURIComponent(id)}`)}>Metadata (JSON)</a>
            </LinkButtons>
            {/* load_table refuses another key column (a class, a second reducer), at the dry run. */}
            {sendsToDhis2 && (
                <p className={styles.note}>Send to DHIS2 takes a table with one value per feature and period.</p>
            )}
            {!published && (
                <p className={styles.note}>
                    This dataset is not published, so it is not in the map viewer or the STAC catalog.
                </p>
            )}
        </Section>
    )
}

function Status({ dataset, template }: { dataset: Dataset; template: Template | null }) {
    const raster = datasetKind(dataset.itemType) === 'raster'
    const classes = template?.classes ?? []
    const syncKind = template?.sync?.kind ?? ''
    const colormap = template?.display?.colormap
    const scaled = raster && classes.length === 0
    return (
        <Section title={raster ? 'Status and display' : 'Status'}>
            <Facts
                rows={[
                    ['Publication', dataset.publication.status === 'published' ? 'published' : 'unpublished'],
                    ['Published', dateTime(dataset.publication.published_at)],
                    ['Last updated', dateTime(dataset.last_updated)],
                    ['Updates', UPDATES[syncKind] ?? syncKind],
                    ['Release', releaseLabel(template)],
                    // Above the scale it describes: the range is what makes the colours mean anything.
                    ['Display range', scaled ? <RangeLabel display={template?.display} /> : ''],
                    ['Colour scale', scaled ? colormapLabel(colormap) : ''],
                ]}
            />
            {classes.length > 0 ? <ClassLegend classes={classes} /> : scaled && <ColourRamp colormap={colormap} />}
        </Section>
    )
}

function Provenance({ dataset }: { dataset: Dataset }) {
    const provenance = dataset.provenance
    // A published dataset's collection says how it was computed, after its job is deleted too.
    const processing = useStacProcessing(provenance ? stacPath(dataset) : undefined).data
    if (!provenance) {
        return null
    }
    const inputs = provenance.inputs ?? []
    const changed = inputs.filter((input) => input.changed).map((input) => input.dataset_id)
    const rows: [string, ReactNode][] = [
        ...inputs.map((input): [string, ReactNode] => [
            'Input',
            <Link to={datasetPath(input.dataset_id)}>
                {input.changed ? `${input.dataset_id} (updated since)` : input.dataset_id}
            </Link>,
        ]),
        processing?.process
            ? [
                  'Process',
                  <details>
                      <summary>openEO process graph</summary>
                      <pre className={styles.graph}>{JSON.stringify(processing.process, null, 2)}</pre>
                  </details>,
              ]
            : ['Process graph digest', provenance.process_sha256 && <Code>{provenance.process_sha256}</Code>],
        ['Open Geo Service version', provenance.ogs_version && <Code>{provenance.ogs_version}</Code>],
    ]
    return (
        <Section title="Provenance">
            {changed.length > 0 && (
                <NoticeBox warning>
                    {changed.join(', ')} {changed.length === 1 ? 'has' : 'have'} been updated since this dataset was
                    produced. Run its workflow again to bring it up to date.
                </NoticeBox>
            )}
            {processing?.lineage && <p className={styles.note}>{processing.lineage}</p>}
            <ProvenanceFacts rows={rows} />
        </Section>
    )
}

// Several inputs share the label "Input", which Facts would key alike; each gets its own row.
function ProvenanceFacts({ rows }: { rows: [string, ReactNode][] }) {
    return (
        <dl className={styles.facts}>
            {rows
                .filter(([, value]) => value)
                .map(([label, value], index) => (
                    <div key={index}>
                        <dt>{label}</dt>
                        <dd>{value}</dd>
                    </div>
                ))}
        </dl>
    )
}
