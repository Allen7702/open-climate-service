"""The range an ingestion asks for: whether it needs a start, and what a form offers by default.

Decided here once for `POST /ingestions`, the data source page's form and the data source JSON
(`GET /data-sources/{id}`, its `ingest` object), so the form never offers a blank start that
the route then refuses, or demands one the route would accept without.
"""

from __future__ import annotations

import logging
from datetime import date, datetime
from typing import Any, Literal, TypedDict

from fastapi import HTTPException

from open_geo_service.data_registry.services import datasets as registry_datasets
from open_geo_service.shared.time import (
    datetime_to_period_string,
    has_calendar_periods,
    normalize_period_string,
    parse_period_string_to_datetime,
)
from open_geo_service.tables.templates import is_table_template

_log = logging.getLogger(__name__)

PERIOD_FORMAT_HINTS = {
    "hourly": "YYYY-MM-DDTHH",
    "daily": "YYYY-MM-DD",
    "dekadal": "YYYY-MM-DD",
    "weekly": "YYYY-Www",
    "monthly": "YYYY-MM",
    "yearly": "YYYY",
}


class IngestDefaults(TypedDict):
    """Prefilled start and end for an ingest form, and how the source runs in time.

    `direction` is the template's `temporal_direction` (`past`, `future`, `spanning`), or
    `table`, `static` (no time axis) or `ordinal` (a climatology), which take no dates.
    """

    start: str
    end: str
    start_required: bool
    direction: str


def start_required(template: dict[str, Any]) -> bool:
    """Whether ingesting *template* needs a start period.

    Only a forecast may leave it blank, meaning "from now". A climatology has none to give: its
    ids are ordinals and its reference period is fixed by the template. A dataset without a time
    axis (CLIM-1448) has no periods at all, and a table is read from the first period it has.
    """
    return (
        not is_table_template(template)
        and not registry_datasets.is_timeless(template)
        and has_calendar_periods(template.get("period_type"))
        and not registry_datasets.is_future_facing(template)
    )


def ensure_start_given(template: dict[str, Any], start: str | None) -> None:
    """Raise 400 when *template* needs a start period and *start* is blank.

    Checked before an ingestion is queued, so the refusal reaches the caller rather than a job
    record after a 202.
    """
    if not (start or "").strip() and start_required(template):
        raise HTTPException(
            status_code=400,
            detail=(
                f"Data source '{template['id']}' requires a start period: its periods are not all in the future. "
                "Only data sources declaring 'temporal_direction: future' (e.g. forecasts) may omit it."
            ),
        )


def ensure_not_shortened(template: dict[str, Any], start: str | None, end: str | None, *, overwrite: bool) -> None:
    """Raise 409 when an overwrite would start after the published dataset's first period or end before its last.

    A published dataset is never shortened, by a sync or an openEO publication either, so what
    is computed or delivered from it never keeps periods it no longer has (CLIM-2071).
    The same range or a wider one is allowed, so an overwrite can still fetch the held periods
    again. ``start`` and ``end`` are compared as the periods the ingest will use, so a date
    inside the first period held does not count as starting later. Checked before an
    ingestion is queued, as `ensure_start_given` is.
    """
    period_type = str(template.get("period_type") or "")
    # A climatology's ingest fetches every ordinal of its reference period whatever the bounds,
    # so an overwrite cannot shorten it, and its date bounds do not compare with its ordinals.
    if not overwrite or period_type == "climatology":
        return
    from open_geo_service.ingestions.services import latest_published_raster_artifact

    dataset_id = str(template["id"])
    published = latest_published_raster_artifact(dataset_id)
    if published is None:
        return
    held = published.coverage.temporal
    first, last = _as_period(start, period_type), _as_period(end, period_type)
    if shortened_side(held.start, held.end, first, last) is None:
        return
    raise HTTPException(
        status_code=409,
        detail=(
            f"Overwriting '{dataset_id}' from {first or 'its first period'} to {last or 'the latest'} would shorten "
            f"it: it is published with {held.start} to {held.end}. Overwrite at least that range, or, to keep a "
            "shorter one, delete the dataset and ingest it again."
        ),
    )


def _as_period(value: str | None, period_type: str) -> str | None:
    """``value`` as the period of ``period_type`` the ingest reads it as; None when blank.

    A value that does not parse is returned as given: the ingest refuses it with its own message.
    """
    text = (value or "").strip()
    if not text:
        return None
    try:
        return normalize_period_string(text, period_type)
    except ValueError:
        return text


def shortened_side(
    held_start: str | None, held_end: str | None, start: str | None, end: str | None
) -> Literal["starts", "ends"] | None:
    """Where ``start`` to ``end`` would leave out part of ``held_start`` to ``held_end``.

    "starts" when it starts later, "ends" when it ends earlier, None when it covers all of it. A
    boundary missing on either side is not compared. Periods compare by when they start, so a
    range held as dates (``2025-12-29``) and one given as weeks (``2026-W01``) compare correctly;
    labels that name no date (a climatology's ordinal days) compare as text.
    """
    sides: tuple[tuple[Literal["starts", "ends"], str | None, str | None], ...] = (
        ("starts", held_start, start),
        ("ends", held_end, end),
    )
    for side, held, new in sides:
        if held is None or new is None:
            continue
        held_at, new_at = _period_start(held), _period_start(new)
        if held_at is not None and new_at is not None:
            shorter = new_at > held_at if side == "starts" else new_at < held_at
        else:
            shorter = new > held if side == "starts" else new < held
        if shorter:
            return side
    return None


def _period_start(label: str) -> datetime | None:
    try:
        return parse_period_string_to_datetime(label)
    except (ValueError, TypeError):
        return None


def period_value(value: str, period: str) -> str:
    """A date as the source's own period identifier.

    The field asks for a period, not a date: a monthly source takes `2025-09`, a yearly one
    `2025`, a weekly one `2025-W38`. Through the shared converter rather than by trimming the
    string, because a week's identifier is not a prefix of the date it falls in — truncating
    left `2026-09-17` unchanged and the form then asked for something the source cannot read.
    """
    if not value or not period or not has_calendar_periods(period):
        # A climatology's ids are ordinals, so there is no date to offer. `ingest_defaults`
        # leaves the field empty for one; this guard keeps a direct caller from logging a
        # stack trace for a question that has no answer.
        return value
    try:
        moment = datetime.fromisoformat(value)
    except ValueError:
        return value
    try:
        return datetime_to_period_string(moment, period)
    except Exception:
        _log.exception("Unexpected error formatting %r as a %s period", value, period)
        return value


def ingest_defaults(template: dict[str, Any], today: date) -> IngestDefaults:
    """Prefilled start and end for the ingest form, following the source's direction.

    History defaults to the past year; a forecast leaves both blank, meaning "from now, as far
    ahead as the source offers"; a span that crosses now runs to the declared end, so the
    projected years are not cut off at today.
    """
    direction = str(template.get("temporal_direction") or "past")
    period = str(template.get("period_type") or "")
    if is_table_template(template):
        # A table template: blank bounds read every period its source has.
        return {"start": "", "end": "", "start_required": False, "direction": "table"}
    if registry_datasets.is_timeless(template):
        # No time axis (CLIM-1448): the dataset is fetched whole, so there is no range to choose.
        return {"start": "", "end": "", "start_required": False, "direction": "static"}
    if period and not has_calendar_periods(period):
        # A climatology covers a reference period fixed by the template — ERA5-Land's normals
        # carry `period: [1991, 2020]` in their ingestion params — so there is nothing for an
        # operator to choose, and no date that would mean anything in these fields.
        return {"start": "", "end": "", "start_required": False, "direction": "ordinal"}
    if direction == "future":
        return {"start": "", "end": "", "start_required": False, "direction": direction}
    # Keep the day, and only give it up where it does not exist: clamping every date to the
    # 28th moved the default start back by up to three days for most of each month, which a
    # daily or dekadal source ingests as real extra periods.
    try:
        year_ago = today.replace(year=today.year - 1).isoformat()
    except ValueError:
        # 29 February, where the previous year has none: the 28th is the nearest real date.
        year_ago = today.replace(year=today.year - 1, month=2, day=28).isoformat()
    declared_end = registry_datasets.declared_temporal_end(template)
    end = str(declared_end) if direction == "spanning" and declared_end else today.isoformat()
    return {
        "start": period_value(year_ago, period),
        "end": period_value(end, period),
        "start_required": start_required(template),
        "direction": direction,
    }
