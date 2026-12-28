// `1` is how UDUNITS and CF write the unit of a dimensionless quantity, such as NDVI. Written
// after a value or in a heading it reads as a number, so a reader is shown no unit instead.

/** Whether `unit` is that of a dimensionless quantity. */
export function isDimensionless(unit: string | null | undefined): boolean {
    return unit?.trim() === '1'
}

/** A unit as it is shown after a value or in a heading: none for a dimensionless quantity. */
export function unitLabel(unit: string | null | undefined): string {
    return !unit || isDimensionless(unit) ? '' : unit
}
