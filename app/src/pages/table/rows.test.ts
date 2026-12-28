import type { Collection, TableColumn } from 'open-geo-service'
import { expect, test } from 'vitest'
import { heading, hiddenColumns } from './rows'

test('keeps the feature, its name, the period and the values shown, even when every row holds the same', () => {
    // One feature, and a run where no period had valid data: every row the same feature and no value.
    const collection: Collection = {
        'table:primary_datetime': 'period_start',
        'cube:dimensions': {
            feature_id: { type: 'geometry', bbox: [-12, 7, -11, 8] },
            period_start: { type: 'temporal', extent: ['2026-01-01T00:00:00Z', null], step: 'P1M' },
        },
        'cube:variables': {
            value: { type: 'data' },
            unit: { type: 'auxiliary' },
            feature_name: { type: 'auxiliary', dimensions: ['feature_id'] },
        },
    }
    const row = (period: string) => ({
        feature_id: 'D1',
        feature_name: 'Bo',
        period_start: `${period}-01`,
        period,
        value: null,
        unit: 'mm',
        dataset_id: 'rain',
    })
    expect(hiddenColumns([row('2026-01'), row('2026-02')], collection)).toEqual(['period_start', 'unit', 'dataset_id'])
})

test('heads a value with its unit, and a dimensionless one with none', () => {
    expect(heading('value', [{ name: 'value', unit: 'mm' }] as TableColumn[])).toBe('value (mm)')
    expect(heading('ndvi', [{ name: 'ndvi', unit: '1' }] as TableColumn[])).toBe('ndvi')
})
