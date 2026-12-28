import type { Graph } from './graph'
// Responses shaped as the API's models return them (pipelines/schemas.py, pipelines/form_options.py).

const SPEC = {
    id: 'rain-to-dhis2',
    name: 'Rain to DHIS2',
    workflow: {
        id: 'aggregate_by_features',
        arguments: { dataset_id: 'rain_monthly', geometries: { from_features: 'districts' }, method: 'mean' },
    },
    destination: {
        plugin: 'dhis2',
        settings: { connection: 'local', data_set: 'N63vVmt2uY0', series: [{ data_element: 'LeePHYkZwBk' }] },
    },
    delivery: { mode: 'dry_run', policy: 'on_update' },
}

export const run = {
    run_id: 'r1',
    status: 'held',
    failure: null,
    links: { self: '/pipelines/rain-to-dhis2/runs/r1', job: '/jobs/job-0001aaaa', delivery: null },
    trigger: 'manual',
    started_by: 'operator',
    started_by_name: 'Ada',
    revision: 1,
    workflow_id: 'aggregate_by_features',
    arguments: {},
    source: {},
    mode: 'dry_run',
    start: '2025-01-01',
    end: '2025-01-31',
    submitted_at: '2026-12-01T10:00:00+00:00',
    job_id: 'job-0001aaaa',
    job_status: 'finished',
    submission: 'submitted',
    submission_attempts: 0,
    delivery: 'held',
    delivery_attempts: 0,
    delivery_round: 0,
}

export const pipeline = {
    spec: SPEC,
    revision: 3,
    created_at: '2026-11-30T08:00:00+00:00',
    approved: false,
    validation: {
        valid: true,
        checked_at: '2026-12-01T09:00:00+00:00',
        export: { id: 'rain-to-dhis2', plugin: 'dhis2' },
        labels: { data_set: { N63vVmt2uY0: 'OGS test' }, 'series.data_element': { LeePHYkZwBk: 'Rainfall total' } },
        checks: [
            { id: 'workflow', status: 'pass', message: "'aggregate_by_features' with 3 bound argument(s)" },
            { id: 'schedule', status: 'skip', message: "'rain_monthly' has no sync schedule" },
        ],
    },
    dry_run: {
        ran_at: '2026-12-01T09:30:00+00:00',
        start: '2025-01-01',
        end: '2025-01-31',
        values: 4,
        periods: ['202501'],
        sample: [{ orgUnit: { value: 'ImspTQPwCqd', label: 'Bo' }, value: '12.5' }],
        report: { outcome: 'dry_run', submitted: 4, imported: 0, updated: 4, ignored: 0, conflicts: [] },
        rendered_only: false,
        error: null,
        withheld: false,
        passed: true,
    },
    events: { skipped: [], skipped_discarded: 0 },
    trigger: { policy: 'on_update', datasets: ['rain_monthly'] },
    inputs: [
        {
            kind: 'dataset',
            id: 'rain_monthly',
            name: 'Rain, monthly',
            parameter: 'dataset_id',
            href: '/datasets/rain_monthly',
        },
        { kind: 'features', id: 'districts', name: 'Districts', parameter: 'geometries', href: '/features/districts' },
    ],
    workflow: {
        id: 'aggregate_by_features',
        title: 'Aggregate',
        arguments: SPEC.workflow.arguments,
        interval_parameter: 'temporal_extent',
        href: '/process_graphs/aggregate_by_features',
    },
    destination: {
        plugin: 'dhis2',
        title: 'DHIS2',
        settings: [
            { name: 'connection', title: 'Connection', value: 'local' },
            { name: 'data_set', title: 'Data set', value: 'N63vVmt2uY0', label: 'OGS test' },
        ],
    },
    latest_run: run,
    links: { self: '/pipelines/rain-to-dhis2', runs: '/pipelines/rain-to-dhis2/runs' },
}

export const datasets = {
    items: [
        {
            dataset_id: 'rain_monthly',
            dataset_name: 'Rain, monthly',
            itemType: 'coverage',
            period_type: 'monthly',
            extent: { temporal: { start: '2025-01', end: '2025-02' } },
            publication: { status: 'published' },
        },
    ],
}

const lookup = (name: string, title: string, lookupName: string, required: boolean) => ({
    name,
    title,
    description: '',
    required,
    kind: 'string',
    widget: 'lookup',
    lookup: lookupName,
    enum: [],
    options: [],
})

/** What a pipeline can be built from: GET /pipelines/workflows and GET /pipelines/destinations. */
export const workflows = {
    items: [
        {
            id: 'aggregate_by_features',
            summary: 'Aggregate a GeoZarr dataset by features',
            fields: [
                {
                    name: 'temporal_extent',
                    kind: 'interval',
                    value_kind: 'string',
                    item_type: null,
                    required: true,
                },
                {
                    name: 'dataset_id',
                    kind: 'dataset',
                    value_kind: 'string',
                    description: 'The dataset to aggregate',
                    item_type: 'coverage',
                    required: true,
                },
                { name: 'geometries', kind: 'features', value_kind: 'string', item_type: null, required: true },
                {
                    name: 'method',
                    kind: 'enum',
                    value_kind: 'string',
                    enum: ['mean', 'sum'],
                    default: 'mean',
                    item_type: null,
                    required: false,
                },
            ],
        },
    ],
    default: 'aggregate_by_features',
}

export const destinations = {
    items: [
        {
            id: 'dhis2',
            format: 'dhis2-json',
            form: {
                title: 'DHIS2',
                description: '',
                sections: [
                    {
                        title: 'Target',
                        fields: [
                            {
                                name: 'connection',
                                title: 'Connection',
                                required: true,
                                kind: 'string',
                                widget: 'select',
                                enum: ['local'],
                                options: [{ value: 'local', label: 'Local DHIS2' }],
                            },
                            lookup('data_set', 'Data set', 'data_sets', true),
                        ],
                    },
                    {
                        title: 'Series mapping',
                        fields: [
                            {
                                name: 'series',
                                title: 'Series',
                                required: true,
                                kind: 'rows',
                                widget: 'rows',
                                columns: [lookup('data_element', 'Data element', 'data_elements', true)],
                            },
                        ],
                    },
                ],
            },
        },
    ],
}

/** The inputs the form offers: a published dataset (GET /datasets) and a feature collection (GET /features). */
export const inputs = {
    'GET /datasets': {
        items: [
            {
                dataset_id: 'rain_monthly',
                dataset_name: 'Rain, monthly',
                period_type: 'monthly',
                extent: { temporal: { start: '2025-01', end: '2025-02' } },
                itemType: 'coverage',
                publication: { status: 'published' },
            },
        ],
    },
    'GET /features': { items: [{ id: 'districts', name: 'Districts', feature_count: 2, geometry_types: ['Polygon'] }] },
}

/**
 * The automation graph (GET /automation/graph): the pipeline's chain from a scheduled dataset to
 * DHIS2, and beside it a derived dataset's chain that is not part of the pipeline.
 */
export const graph = {
    nodes: [
        {
            id: 'source:rain_monthly',
            kind: 'source',
            label: 'CHIRPS v3',
            meta: [],
            href: '/app/data-sources/rain_monthly',
        },
        {
            id: 'dataset:rain_monthly',
            kind: 'dataset',
            label: 'Rain, monthly',
            ref: 'rain_monthly',
            item_type: 'coverage',
            meta: ['2025-01 to 2025-02'],
            status: { state: 'ok', label: 'Checked 21 Oct 06:00 UTC' },
            href: '/app/datasets/rain_monthly',
        },
        {
            id: 'features:districts',
            kind: 'features',
            label: 'Districts',
            ref: 'districts',
            item_type: 'feature',
            href: '/app/datasets/districts',
        },
        {
            id: 'workflow:pipeline:rain-to-dhis2',
            kind: 'workflow',
            label: 'Aggregate a GeoZarr dataset within each feature of a feature collection',
            ref: 'aggregate_by_features',
            meta: ['aggregate_by_features', 'On update'],
            status: { state: 'dry_run', label: 'Dry run 21 Oct 06:03 UTC' },
            href: '/app/workflows/aggregate_by_features',
        },
        { id: 'destination:pipeline:rain-to-dhis2', kind: 'destination', label: 'DHIS2', ref: 'dhis2' },
        {
            id: 'dataset:chirps_monthly',
            kind: 'dataset',
            label: 'CHIRPS3 monthly',
            href: '/app/datasets/chirps_monthly',
        },
        {
            id: 'workflow:recipe:chirps_anomaly',
            kind: 'workflow',
            label: 'Compute an anomaly',
            href: '/app/workflows/climate_anomaly',
        },
        {
            id: 'dataset:chirps_anomaly',
            kind: 'dataset',
            label: 'CHIRPS3 anomaly',
            href: '/app/datasets/chirps_anomaly',
        },
    ],
    edges: [
        {
            source: 'source:rain_monthly',
            target: 'dataset:rain_monthly',
            kind: 'updates',
            label: 'daily 06:00 UTC',
            fires: 'schedule',
        },
        {
            source: 'dataset:rain_monthly',
            target: 'workflow:pipeline:rain-to-dhis2',
            kind: 'updates',
            label: 'on update',
            fires: 'update',
        },
        { source: 'features:districts', target: 'workflow:pipeline:rain-to-dhis2', kind: 'input' },
        { source: 'workflow:pipeline:rain-to-dhis2', target: 'destination:pipeline:rain-to-dhis2', kind: 'delivers' },
        {
            source: 'dataset:chirps_monthly',
            target: 'workflow:recipe:chirps_anomaly',
            kind: 'updates',
            label: 'on update',
            fires: 'update',
        },
        { source: 'workflow:recipe:chirps_anomaly', target: 'dataset:chirps_anomaly', kind: 'updates' },
    ],
} satisfies Graph
