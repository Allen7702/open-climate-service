import { Tag } from '@dhis2/ui'
import { isDimensionless } from 'open-geo-service'
import type { ReactNode } from 'react'
import { Link, useParams } from 'react-router-dom'
import type { Schemas } from '../../api/client'
import { useDatasets, useExtent } from '../../api/queries'
import { instanceUrl } from '../../app/config'
import { Actions } from '../../components/Actions'
import { ColourRamp, colormapLabel } from '../../components/ColourRamp'
import { ClassLegend, RangeLabel, UPDATES } from '../../components/Display'
import { Code, Columns, Facts, LinkButtons, Loaded, Muted, PageHeader, Section } from '../../components/Page'
import { paragraphs, periodRange } from '../../format'
import { datasetPath } from '../datasets/dataset'
import { ingestedFrom, isDerived, releaseLabel, useDataSource, type DataSource } from './dataSource'
import { FetchForm } from './FetchForm'
import { IngestForm } from './IngestForm'
import { RecipeSection } from './RecipeSection'
import { SourceStatus } from './SourceStatus'
import styles from './DataSourcePage.module.css'

/**
 * One data source, from GET /data-sources/{id}: what it holds, where it comes from, and the
 * form that ingests it (a raster or table template), fetches it (a feature template) or
 * computes it from its recipe (a derived template).
 */
export function DataSourcePage() {
    const { id = '' } = useParams()
    const query = useDataSource(id)
    return (
        <Loaded query={query} what="the data source">
            {(source) => <Detail source={source} />}
        </Loaded>
    )
}

function Detail({ source }: { source: DataSource }) {
    const datasets = useDatasets()
    const feature = source.itemType === 'feature'
    const dataset = ingestedFrom(datasets.data?.items, source.id)
    const derived = isDerived(source)
    return (
        <>
            <PageHeader
                title={source.name || source.id}
                crumbs={[{ to: '/data-sources', label: 'Data sources' }]}
                current={source.id}
                tags={
                    <>
                        {feature && <Tag>vector</Tag>}
                        <SourceStatus derived={derived} status={source.status} held={Boolean(dataset)} />
                    </>
                }
            />
            <Columns
                side={
                    <>
                        {!feature && <Display source={source} />}
                        <LicenceSection source={source} />
                        <Section title="Links">
                            <LinkButtons>
                                {dataset && (
                                    <Link to={datasetPath(dataset.dataset_id)}>
                                        {feature ? 'Fetched collection' : derived ? 'Dataset' : 'Ingested dataset'}
                                    </Link>
                                )}
                                <a href={instanceUrl(`/data-sources/${encodeURIComponent(source.id)}`)}>
                                    Metadata (JSON)
                                </a>
                            </LinkButtons>
                        </Section>
                    </>
                }
            >
                <Section title="Description">
                    <Description text={source.description} />
                </Section>
                {source.recipe ? (
                    <Section title="Recipe">
                        <RecipeSection source={source} recipe={source.recipe} datasets={datasets.data?.items} />
                    </Section>
                ) : feature ? (
                    <Section title="Fetch">
                        <FetchSection source={source} dataset={dataset} />
                    </Section>
                ) : (
                    <Section title="Ingest">
                        <IngestSection source={source} dataset={dataset} />
                    </Section>
                )}
                <Section title="About">
                    <Facts rows={feature ? featureFacts(source) : facts(source)} />
                </Section>
            </Columns>
        </>
    )
}

function Description({ text }: { text?: string }) {
    const blocks = paragraphs(text)
    if (blocks.length === 0) {
        return <Muted>No description has been provided for this data source.</Muted>
    }
    return (
        <div className={styles.prose}>
            {blocks.map((paragraph, index) => (
                <p key={index}>{paragraph}</p>
            ))}
        </div>
    )
}

type Dataset = Schemas['DatasetRecord'] | undefined

function IngestSection({ source, dataset }: { source: DataSource; dataset: Dataset }) {
    const extent = useExtent()
    const table = source.itemType === 'table'
    const coverage = dataset ? periodRange(dataset.extent) : null
    const already = dataset && (
        <p className={styles.note}>
            Already ingested{coverage && ` for ${coverage}`}.{' '}
            <Link to={datasetPath(dataset.dataset_id)}>View the dataset</Link>.
        </p>
    )
    if (source.ingestion_error) {
        return (
            <>
                {already}
                <p className={styles.note}>This data source cannot be ingested here: {source.ingestion_error}.</p>
            </>
        )
    }
    if (!source.ingestable || !source.ingest) {
        // A derived data source has its recipe instead; this one names neither a plugin nor a workflow.
        return (
            <>
                {already}
                <p className={styles.note}>This dataset is not fetched from a provider.</p>
            </>
        )
    }
    return (
        <>
            {already}
            <Actions action="ingest data here">
                {extent.isPending ? null : extent.isError ? (
                    <p className={styles.note}>
                        No extent is configured for this instance. Set <Code>extent:</Code> in{' '}
                        <Code>GEOSERVICE_CONFIG</Code> before ingesting data.
                    </p>
                ) : (
                    <>
                        {dataset && (
                            <p className={styles.note}>
                                {table ? (
                                    'Ingesting again replaces the rows of the periods it fetches and keeps the rest.'
                                ) : (
                                    <>
                                        Ingesting again adds to it, or replaces it when <em>Overwrite</em> is checked.
                                    </>
                                )}
                            </p>
                        )}
                        <IngestForm sourceId={source.id} defaults={source.ingest} />
                    </>
                )}
            </Actions>
        </>
    )
}

function FetchSection({ source, dataset }: { source: DataSource; dataset: Dataset }) {
    return (
        <>
            {dataset && (
                <p className={styles.note}>
                    Already fetched. <Link to={datasetPath(dataset.dataset_id)}>View the collection</Link>. Fetching
                    again replaces it with what the provider returns now.
                </p>
            )}
            {source.ingestable ? (
                <Actions action="fetch collections here">
                    <FetchForm sourceId={source.id} fetched={Boolean(dataset)} />
                </Actions>
            ) : (
                <p className={styles.note}>
                    This data source names no provider this instance has, so it cannot be fetched here.
                </p>
            )}
        </>
    )
}

function facts(source: DataSource): [string, ReactNode][] {
    const temporal = source.extents?.temporal
    const bbox = source.extents?.spatial?.bbox
    const providers = (source.providers ?? [])
        .map((p) => p.name)
        .filter(Boolean)
        .join(', ')
    return [
        ['Variable', source.variable],
        ['Standard name', source.standard_name],
        ['Units', isDimensionless(source.units) ? 'none (dimensionless)' : source.units],
        ['Cell methods', source.cell_methods],
        ['Period type', source.period_type],
        ['Table schema', source.schema],
        ['Feature collection', source.collection],
        ['Available', temporal?.begin || temporal?.end ? `${temporal.begin || '…'} – ${temporal.end || '…'}` : ''],
        ['Direction', source.temporal_direction],
        ['Resolution', source.resolution],
        ['Coverage', bbox?.length === 4 ? bbox.join(', ') : ''],
        ['Identifier', source.id],
        ['Short name', source.short_name],
        [
            'Provider',
            source.source && source.source_url ? <a href={source.source_url}>{source.source}</a> : source.source,
        ],
        ['Providers', providers],
        ['Licence', source.license?.label],
    ]
}

function featureFacts(source: DataSource): [string, ReactNode][] {
    const filters = Object.entries(source.params?.filters ?? {})
        .map(([key, value]) => `${key}: ${String(value)}`)
        .join(', ')
    return [
        ['Identifier', source.id],
        ['Provider', source.provider],
        ['Release', source.params?.release],
        ['Theme', source.params?.theme],
        ['Filters', filters],
        ['Identity property', source.id_property],
        ['Licence', source.license?.label],
        ['Attribution', source.attribution],
    ]
}

function Display({ source }: { source: DataSource }) {
    const kind = source.sync?.kind ?? ''
    const classes = source.classes ?? []
    const colormap = source.display?.colormap
    return (
        <Section title="Updates and display">
            <Facts
                rows={[
                    ['Updates', UPDATES[kind] ?? kind],
                    ['Release', releaseLabel(source)],
                    // Above the scale it describes: the range is what makes the colours mean anything.
                    ['Display range', classes.length ? '' : <RangeLabel display={source.display} />],
                    ['Colour scale', classes.length ? '' : colormapLabel(colormap)],
                ]}
            />
            {classes.length ? <ClassLegend classes={classes} /> : <ColourRamp colormap={colormap} />}
        </Section>
    )
}

const OBLIGATIONS: Record<string, string> = {
    attribution: 'attribution',
    'share-alike': 'share-alike',
    'non-commercial': 'non-commercial use only',
    'no-derivatives': 'no derivatives',
}

function LicenceSection({ source }: { source: DataSource }) {
    const licence = source.license
    if (!licence?.label) {
        return null
    }
    const what = source.itemType === 'feature' ? 'collection' : 'data'
    const obligations = licence.obligations?.map((o) => OBLIGATIONS[o] ?? o)
    return (
        <Section title="Licence">
            <p className={styles.licence}>{licence.url ? <a href={licence.url}>{licence.label}</a> : licence.label}</p>
            {!obligations ? (
                <p className={styles.note}>
                    What this licence requires is not recorded here: read it before serving or sharing this {what}.
                </p>
            ) : (
                obligations.length > 0 && (
                    <p className={styles.note}>
                        Serving or sharing this {what} requires {obligations.join(' and ')}.
                    </p>
                )
            )}
        </Section>
    )
}
