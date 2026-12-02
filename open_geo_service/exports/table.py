"""Table datasets as a pipeline destination: a workflow's value per feature and period, kept in OGS (CLIM-1554).

The `table` destination renders a workflow's vector cube to the rows of a table dataset, in the
built-in aggregation schema (`tables.schemas`), and delivers them through the one writer,
`tables.store.write_rows`. The payload is those rows as a Parquet file, checked against the store
when rendered, so a dry run reports what the writer would accept and a delivery merges exactly
what was rendered into the table's current-value file.
"""

from __future__ import annotations

import io
from collections.abc import Mapping
from datetime import UTC, date, datetime
from pathlib import Path
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, ValidationError

from open_geo_service.exports.base import (
    BaseExportPlugin,
    DeliveryContext,
    DestinationCheck,
    DestinationContext,
    PipelineSettingsForm,
    RenderedExport,
    SettingsFormField,
)
from open_geo_service.exports.report import ExportOutcome, ExportReport
from open_geo_service.ingestions.schemas import ArtifactProvenance, ArtifactRecord
from open_geo_service.jobs.models import JobEventDraft
from open_geo_service.shared.geoparquet import PARQUET_COMPRESSION, PARQUET_MEDIA_TYPE
from open_geo_service.shared.urls import ID_RULE, SEGMENT_SAFE_ID_PATTERN, require_segment_safe_id
from open_geo_service.shared.vectors import GEOMETRY_FIELD, SPATIAL_REDUCER_ATTR

_PERIOD_FIELD = "t"
# The class dimension of a per-class result, as aggregate_spatial_classes names it, and its labels.
_CLASS_FIELD = "class"
_CLASS_LABEL_FIELD = "class_label"
_MAPPING_FIELDS = ("dataset_id", "collection_id", "name", "period_type", "unit")
# Dataset-level facts travel in the Parquet footer, so `send` needs nothing but the payload.
_NAME_KEY = b"ogs:dataset_name"
SCHEMA = "aggregation"
"""The table schema the destination writes: values aggregated per feature and period (`tables.schemas`)."""


class TableDestinationSettings(BaseModel):
    """The table dataset a pipeline writes its rows to."""

    model_config = ConfigDict(extra="forbid")

    dataset_id: str = Field(
        pattern=SEGMENT_SAFE_ID_PATTERN.pattern,
        description="Id of the table dataset the rows are written to, created on the first delivery.",
    )
    name: str | None = Field(default=None, description="Display name of the table dataset. Defaults to its id.")


class TableExportPlugin(BaseExportPlugin):
    """Write a workflow's per-feature result into a table dataset."""

    id = "table"
    format = "TABLEPARQUET"
    extension = ".parquet"
    media_type = PARQUET_MEDIA_TYPE
    version = "1"
    supports_delivery = True
    supports_dry_run = True
    period_from_result = True
    drops_incomplete_periods = False
    # A payload sent again repeats the same values, which the store keeps as they were, with
    # their first `written_at`.
    redelivery_safe = True

    # --- delivery target: the instance's own table store -------------------------------------

    def target_binding(self, references: dict[str, str]) -> dict[str, str] | None:
        return {"store": "tables"}

    def delivery_target(self, binding: dict[str, str]) -> Any:
        return binding["store"]

    # --- pipeline destination hooks ----------------------------------------------------------

    def destination_settings_schema(self) -> dict[str, Any] | None:
        return TableDestinationSettings.model_json_schema()

    def pipeline_settings_form(self) -> PipelineSettingsForm | None:
        return PipelineSettingsForm(
            title="Table dataset",
            description=(
                "Keep the workflow's value per feature and period in this instance, as a table dataset "
                "served at /tables/{id}/rows. A revised value replaces the previous one."
            ),
            fields=(
                SettingsFormField(name="dataset_id", label="Dataset id", help_text=f"Must {ID_RULE}."),
                SettingsFormField(name="name", label="Name", help_text="Optional display name."),
            ),
        )

    def export_definition(self, settings: dict[str, Any], context: DestinationContext) -> dict[str, Any]:
        parsed = _parse_settings(settings)
        if len(context.feature_collections) != 1:
            raise ValueError(
                "a table destination needs exactly one feature collection, the workflow binds "
                f"{len(context.feature_collections)}"
            )
        source = context.datasets[0] if len(context.datasets) == 1 else None
        # No period_type: the period is the result's own cadence, which a temporal aggregation
        # makes coarser than the source's, so the source's cadence would be wrong to declare.
        definition = {
            "dataset_id": parsed.dataset_id,
            "collection_id": context.feature_collections[0],
            "name": parsed.name,
            "unit": source.units if source else None,
        }
        return {key: value for key, value in definition.items() if value is not None}

    def check_destination(self, settings: dict[str, Any], context: DestinationContext) -> list[DestinationCheck]:
        from open_geo_service.features.services import registered_collections
        from open_geo_service.tables import store

        try:
            parsed = _parse_settings(settings)
        except ValueError as exc:
            return [DestinationCheck(id="table_settings", status="fail", message=str(exc))]
        checks: list[DestinationCheck] = []
        try:
            store.require_table_id(parsed.dataset_id)
            _require_no_other_pipeline(parsed.dataset_id, context.export_id)
            store.require_writer(parsed.dataset_id, context.export_id)
            checks.append(
                DestinationCheck(id="table_dataset", status="pass", message=f"rows go to '{parsed.dataset_id}'")
            )
        except ValueError as exc:
            checks.append(DestinationCheck(id="table_dataset", status="fail", message=str(exc)))
        collections = context.feature_collections
        if len(collections) != 1:
            checks.append(
                DestinationCheck(
                    id="feature_collection",
                    status="fail",
                    message=(
                        "a table destination needs exactly one feature collection, the workflow binds "
                        f"{len(collections)}"
                    ),
                )
            )
        elif collections[0] not in registered_collections():
            checks.append(
                DestinationCheck(
                    id="feature_collection",
                    status="fail",
                    message=f"'{collections[0]}' is not a registered feature collection; fetch it first",
                )
            )
        else:
            checks.append(
                DestinationCheck(
                    id="feature_collection", status="pass", message=f"one row per feature of '{collections[0]}'"
                )
            )
        return checks

    def preview(
        self,
        content: bytes,
        settings: dict[str, Any],
        context: DestinationContext,
        labels: Mapping[str, Mapping[str, str]] | None = None,
        limit: int = 5,
    ) -> list[dict[str, Any]]:
        """The first rows by period, then feature, each feature shown by name when it has one."""
        from open_geo_service.tables.store import period_label

        try:
            table, _name, period_type = _read_payload(content)
        except Exception:
            return []
        rows = table.to_pylist()
        rows.sort(key=lambda row: (row["period_start"], row["feature_id"]))
        sample: list[dict[str, Any]] = []
        for row in rows[:limit]:
            name = row.get("feature_name")
            sample.append(
                {
                    "feature": {"value": row["feature_id"], "label": name} if name else row["feature_id"],
                    "period": period_label(row["period_start"], period_type),
                    "value": row["value"],
                    "reducer": row["reducer"],
                }
            )
        return sample

    # --- render and send ---------------------------------------------------------------------

    def validate_mapping(self, mapping: dict[str, Any]) -> dict[str, Any]:
        unknown = sorted(set(mapping) - set(_MAPPING_FIELDS))
        if unknown:
            raise ValueError(f"Unsupported table mapping fields {unknown}")
        for field in ("dataset_id", "collection_id"):
            value = mapping.get(field)
            if not isinstance(value, str):
                raise ValueError(f"table mapping requires {field}")
            require_segment_safe_id(value, f"table mapping {field}")
        for field in ("name", "period_type", "unit"):
            if field in mapping and not isinstance(mapping[field], str):
                raise ValueError(f"table mapping {field} must be a string")
        return dict(mapping)

    def render(self, data: Any, mapping: dict[str, Any]) -> RenderedExport:
        """The result's rows, checked by the table store's writer, as a Parquet file."""
        import pyarrow as pa
        import pyarrow.parquet as pq

        from open_geo_service.features.services import feature_names
        from open_geo_service.plugins.processes.aggregate_spatial_classes import REDUCERS as CLASS_REDUCERS
        from open_geo_service.shared.time import cadence_of
        from open_geo_service.tables import store

        # The result's own cadence: a graph that aggregates in time makes it coarser than its source.
        period_type = cadence_of(data) or mapping.get("period_type")
        frame, reducer = _frame(data)
        # A class statistic is not in the source's unit, which the mapping carries; the result says
        # its own unit, when it has one.
        unit = _attr(data, "units") if reducer in CLASS_REDUCERS else mapping.get("unit")
        id_field, value_field = _fields(frame)
        names = feature_names(mapping["collection_id"])
        rows = [
            {
                "feature_id": str(record[id_field]),
                "feature_name": names.get(str(record[id_field])),
                "period_start": _period(record[_PERIOD_FIELD]),
                "class": str(record[_CLASS_FIELD]) if _CLASS_FIELD in record else None,
                "value": _value(record[value_field]),
                "reducer": reducer,
                "unit": unit,
            }
            for record in frame.to_dict(orient="records")
        ]
        table = store.check_rows(
            dataset_id=mapping["dataset_id"],
            collection_id=mapping["collection_id"],
            rows=rows,
            schema=SCHEMA,
            period_type=period_type,
            written_at=datetime.now(UTC),
            # The delivery names the pipeline, and `send` checks it is the table's writer.
            check_writer=False,
        )
        # The store's metadata carries the period type; the payload adds the dataset name.
        metadata = {**(table.schema.metadata or {}), _NAME_KEY: mapping.get("name", mapping["dataset_id"]).encode()}
        sink = pa.BufferOutputStream()
        pq.write_table(table.replace_schema_metadata(metadata), sink, compression=PARQUET_COMPRESSION)
        # The period type the store settled on, which may be the dataset's own.
        resolved = metadata.get(store.PERIOD_TYPE_KEY)
        period_type = resolved.decode() if resolved else None
        return RenderedExport(
            content=sink.getvalue().to_pybytes(),
            record_count=table.num_rows,
            periods=tuple(
                store.period_label(start, period_type)
                for start in sorted(set(table.column("period_start").to_pylist()))
            ),
        )

    def send(
        self,
        payload: bytes,
        target: Any,
        *,
        dry_run: bool = False,
        context: DeliveryContext | None = None,
    ) -> ExportReport:
        """Merge the rendered rows into the table, or with *dry_run* only check them; a refused write writes nothing."""
        import hashlib

        from open_geo_service.tables import store

        created_at = datetime.now(UTC).isoformat()
        table, name, period_type = _read_payload(payload)
        collection_id = table.column("collection_id")[0].as_py()
        # The store fills in the current version, refusing rows computed for another: the one the
        # job read, else the one current when the payload was rendered.
        rendered_for = table.column("collection_version")[0].as_py()
        rows = table.drop_columns(["written_at", "computed_at", "collection_version"]).to_pylist()
        arguments: dict[str, Any] = {
            "dataset_id": table.column("dataset_id")[0].as_py(),
            "collection_id": collection_id,
            "rows": rows,
            "schema": SCHEMA,
            "written_at": table.column("written_at")[0].as_py(),
        }
        outcome = ExportOutcome.DRY_RUN if dry_run else ExportOutcome.SUCCESS
        message: str | None = None
        update = None if dry_run or context is None else _Update(context, str(arguments["dataset_id"]))
        try:
            arguments["collection_version"] = _version_read(context, collection_id) or rendered_for
            arguments["computed_at"] = _computed_at(context)
            if dry_run:
                store.check_rows(
                    **arguments,
                    period_type=period_type,
                    provenance=_provenance(context),
                    pipeline_id=context.export_id if context else None,
                )
            else:
                store.write_rows(
                    **arguments,
                    dataset_name=name,
                    period_type=period_type,
                    provenance=_provenance(context),
                    pipeline_id=context.export_id if context else None,
                    on_write_planned=update.planned if update else None,
                )
                if update:
                    update.finish()
        except ValueError as exc:
            outcome, message = ExportOutcome.REJECTED, str(exc)
        accepted = len(rows) if outcome is not ExportOutcome.REJECTED else 0
        return ExportReport(
            plugin_id=self.id,
            dry_run=dry_run,
            outcome=outcome,
            message=message,
            payload_sha256=hashlib.sha256(payload).hexdigest(),
            submitted=len(rows),
            imported=0 if dry_run else accepted,
            ignored=len(rows) - accepted,
            created_at=created_at,
            finished_at=datetime.now(UTC).isoformat(),
        )


def _provenance(context: DeliveryContext | None) -> ArtifactProvenance | None:
    """How the delivered rows were produced: the job that computed them and its execution evidence."""
    from open_geo_service import __version__

    if context is None or context.source_job_id is None:
        return None
    return ArtifactProvenance(
        producer_job_id=context.source_job_id,
        execution=context.source_provenance,
        ogs_version=__version__,
        pipeline_id=context.export_id,
    )


def _require_no_other_pipeline(dataset_id: str, pipeline_id: str) -> None:
    """Refuse a table dataset another pipeline's destination names, before either has written it."""
    from open_geo_service.pipelines import store as pipeline_store

    for record in pipeline_store.list_records():
        destination = record.spec.destination
        if (
            record.spec.id != pipeline_id
            and destination.plugin == TableExportPlugin.id
            and destination.settings.get("dataset_id") == dataset_id
        ):
            raise ValueError(
                f"pipeline '{record.spec.id}' writes table dataset '{dataset_id}'; "
                "give each pipeline its own table dataset"
            )


TABLE_WRITE_EVENT_ACTION = "merge"
"""`action` of the update event a delivery to a table dataset emits: its rows were merged in."""


_UPDATE_MARKER = "table_update_planned"
"""Checkpoint key listing each attempt's write: the file it committed and the periods it changed.

Saved with the file written and before a record names it. A recovered delivery whose earlier
attempt committed and died before its event was kept owes that attempt's periods; a record that
names the file, as its own or one it replaced, shows it committed. A file no record names was
never committed, so it owes nothing, whatever wrote the table since.

A replaced file is named only for the grace period (`versions.needed_keys`): a delivery recovered
after a later write's grace period ran out takes its committed attempt for an uncommitted one.
"""
# Closed once records live in the state database with the jobs (CLIM-1329): the record and its
# event are then written in one transaction, and nothing is left to recover.


class _Update:
    """The `dataset.updated` event one delivery owes the table, over every attempt, recorded on its context."""

    def __init__(self, context: DeliveryContext, dataset_id: str) -> None:
        from open_geo_service import storage
        from open_geo_service.shared.versions import needed_keys
        from open_geo_service.tables import store

        self.context, self.dataset_id = context, dataset_id
        earlier = context.load_checkpoint(_UPDATE_MARKER) or {}
        self.writes: list[dict[str, Any]] = list(earlier.get("writes", []))
        current = store.latest_record(dataset_id)
        committed = needed_keys(current) if current is not None else set()
        self.periods: set[str] = {
            day for write in self.writes if storage.key(write["file"]) in committed for day in write["periods"]
        }
        self.written: list[str] = []

    def planned(self, periods: list[date] | None, file: Path) -> None:
        """Note an attempt's write, with its file written and before a record names it (`tables.store.write_rows`)."""
        self.written = [day.isoformat() for day in periods or []]
        self.writes.append({"file": str(file), "periods": self.written})
        self.context.save_checkpoint(_UPDATE_MARKER, {"writes": self.writes})

    def finish(self) -> None:
        """Record the event for every committed write's changed periods, this attempt's and earlier ones'.

        Periods are one set, so the ranges never overlap.
        """
        from open_geo_service.tables import store

        periods = self.periods | set(self.written)
        current = store.latest_record(self.dataset_id)
        if periods and current is not None:
            starts = [date.fromisoformat(day) for day in periods]
            ranges = store.period_ranges(starts, current.period_type)
            self.context.record_event(_update_event(current, ranges, self.context.source_job_id))


def _update_event(record: ArtifactRecord, changes: list[tuple[str, str]], producer_job_id: str | None) -> JobEventDraft:
    """The `dataset.updated` event for a delivery that changed the rows of *changes* (docs/workflow_automation.md).

    *producer_job_id* is the job whose result the delivery wrote. The record's own producer is the
    latest write's, which, for a recovered delivery, may be a later one's.
    """
    from open_geo_service.ingestions.processes import dataset_update_event

    temporal = record.coverage.temporal
    return dataset_update_event(
        dataset_id=record.dataset_id,
        artifact_id=record.artifact_id,
        action=TABLE_WRITE_EVENT_ACTION,
        changes=changes,
        coverage_start=temporal.start,
        coverage_end=temporal.end,
        producer_job_id=producer_job_id or (record.provenance.producer_job_id if record.provenance else None),
    )


def _computed_at(context: DeliveryContext | None) -> datetime | None:
    """When the delivered job's attempt started, from its execution evidence; None when unknown."""
    started = (context.source_provenance or {}).get("started_at") if context is not None else None
    return datetime.fromisoformat(started) if isinstance(started, str) else None


def _version_read(context: DeliveryContext | None, collection_id: str) -> str | None:
    """The version of *collection_id* the delivered job read, from its execution evidence; None when unknown."""
    sources = (context.source_provenance or {}).get("sources", []) if context is not None else []
    read = {
        source.get("created_at")
        for source in sources
        if isinstance(source, dict) and source.get("collection_id") == collection_id
    }
    read.discard(None)
    if len(read) > 1:
        raise ValueError(f"the job read {len(read)} versions of feature collection '{collection_id}'")
    return next(iter(read), None)


def _parse_settings(settings: dict[str, Any]) -> TableDestinationSettings:
    try:
        return TableDestinationSettings.model_validate(settings)
    except ValidationError as exc:
        error = exc.errors()[0]
        location = ".".join(str(part) for part in error["loc"])
        raise ValueError(f"{location + ': ' if location else ''}{error['msg']}") from None


def _read_payload(payload: bytes) -> tuple[Any, str | None, str | None]:
    """The rows of a rendered payload, with the dataset name and period type from its footer."""
    import pyarrow.parquet as pq

    from open_geo_service.tables.store import PERIOD_TYPE_KEY

    table = pq.read_table(io.BytesIO(payload))
    metadata = table.schema.metadata or {}
    name, period_type = metadata.get(_NAME_KEY), metadata.get(PERIOD_TYPE_KEY)
    return (
        table.replace_schema_metadata(None),
        name.decode() if name else None,
        period_type.decode() if period_type else None,
    )


def _frame(data: Any) -> tuple[Any, str | None]:
    """The result as one long table, and the statistic it was reduced with when it says."""
    import pandas as pd
    import xarray as xr

    if isinstance(data, pd.DataFrame):
        return data.copy(), data.attrs.get(SPATIAL_REDUCER_ATTR)
    reducer = _attr(data, SPATIAL_REDUCER_ATTR)
    if isinstance(data, xr.DataArray):
        data = data.to_dataset(name=data.name or "value")
    elif not isinstance(data, xr.Dataset):
        raise ValueError("a table destination takes a vector cube or a table, one value per feature and period")
    scalars = [name for name, coordinate in data.coords.items() if not coordinate.dims]
    return data.drop_vars(scalars).to_dataframe().reset_index(), reducer


def _attr(data: Any, name: str) -> Any:
    """The result's attribute *name*: a dataset's own, else its first variable's that has it."""
    attrs = getattr(data, "attrs", {})
    if attrs.get(name) is not None or not hasattr(data, "data_vars"):
        return attrs.get(name)
    return next((var.attrs.get(name) for var in data.data_vars.values() if var.attrs.get(name) is not None), None)


def _fields(frame: Any) -> tuple[str, str]:
    """The feature id column and the one value column of *frame*."""
    from open_geo_service.exports.tabular import non_value_fields
    from open_geo_service.shared.vectors import feature_id_field

    id_field = feature_id_field(frame, GEOMETRY_FIELD)
    if id_field not in frame.columns or _PERIOD_FIELD not in frame.columns:
        raise ValueError("a table destination needs a result with feature ids and a time dimension 't'")
    excluded = non_value_fields(frame) | {id_field, _PERIOD_FIELD, _CLASS_FIELD, _CLASS_LABEL_FIELD}
    values = [str(column) for column in frame.columns if str(column) not in excluded]
    if len(values) != 1:
        raise ValueError(
            f"a table destination takes one value per feature and period; the result has {values or 'none'}"
        )
    return id_field, values[0]


def _period(value: Any) -> date:
    import pandas as pd

    return pd.Timestamp(value).date()


def _value(value: Any) -> Any:
    """A number (numpy's too) as a float; the writer reads NaN as missing and refuses anything else."""
    import numbers

    import pandas as pd

    if isinstance(value, bool):
        return value
    if isinstance(value, numbers.Real):
        return float(value)
    return None if value is pd.NA or value is pd.NaT else value


plugin = TableExportPlugin()
