"""The automation graph: how schedules, derived dataset recipes and pipelines connect.

Assembled from what OGS already records, so it needs no configuration of its own:

- a sync schedule keeps a dataset current from its data source;
- a derived dataset's recipe runs its workflow when the dataset it refreshes on updates, reads
  further datasets, and publishes the derived dataset;
- a pipeline runs when its input dataset updates (or by hand) and delivers to a destination,
  or writes a dataset on this instance, such as a table, which further steps can read.

The graph is configuration, not history: what is set up to run, with the latest run of each
step as its status. ``GET /automation/graph`` returns it as JSON; the web app draws each
pipeline's part of it (``app/src/pages/pipelines/graph.ts``).
"""

from __future__ import annotations

import logging
from collections.abc import Collection, Mapping, Sequence
from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, Field

from open_geo_service.ingestions.schemas import DatasetItemType
from open_geo_service.system.app import APP_PATH

_log = logging.getLogger(__name__)

NodeKind = Literal["source", "dataset", "features", "workflow", "destination"]
EdgeKind = Literal["origin", "updates", "input", "delivers"]
FiresOn = Literal["schedule", "update", "manual"]
StatusState = Literal["ok", "idle", "waiting", "running", "failed", "paused", "dry_run"]


class NodeStatus(BaseModel):
    """The latest run of a step, reduced to a state a page can colour and a short label."""

    state: StatusState
    label: str


class GraphNode(BaseModel):
    """One component: a data source, dataset, feature collection, workflow or destination."""

    id: str = Field(description="Unique within the graph, prefixed by kind (dataset:era5land_temperature_daily).")
    kind: NodeKind
    label: str = Field(description="Display name.")
    ref: str | None = Field(default=None, description="The id the node stands for (dataset id, workflow id).")
    item_type: DatasetItemType | None = Field(
        default=None, description="What a dataset or feature collection holds, as its dataset record's `itemType`."
    )
    meta: list[str] = Field(default_factory=list, description="Short facts: coverage, schedule, workflow.")
    status: NodeStatus | None = None
    href: str | None = Field(default=None, description="Path of the node's page in the web app, relative to the mount.")


class GraphEdge(BaseModel):
    """How one step reaches the next."""

    source: str
    target: str
    kind: EdgeKind = Field(
        description="origin: provenance; updates: drives the target; input: read by it; delivers: sent to it."
    )
    label: str | None = Field(
        default=None, description="When this edge fires: a sync schedule, 'on update' or 'by hand'."
    )
    fires: FiresOn | None = Field(
        default=None,
        description="What starts the target: its sync schedule, an update of the source, or a person.",
    )


class AutomationGraph(BaseModel):
    """Every configured path through the instance's automation, as nodes and edges."""

    nodes: list[GraphNode] = Field(default_factory=list)
    edges: list[GraphEdge] = Field(default_factory=list)


# --- assembly -----------------------------------------------------------------------------


class _Builder:
    def __init__(self) -> None:
        self.nodes: dict[str, GraphNode] = {}
        self.edges: list[GraphEdge] = []

    def node(self, node: GraphNode) -> str:
        existing = self.nodes.get(node.id)
        if existing is None:
            self.nodes[node.id] = node
        elif node.status is not None and existing.status is None:
            # A dataset first met as an input can later turn out to be scheduled.
            self.nodes[node.id] = node
        return node.id

    def edge(
        self,
        source: str,
        target: str,
        kind: EdgeKind,
        label: str | None = None,
        fires: FiresOn | None = None,
    ) -> None:
        if not any(e.source == source and e.target == target for e in self.edges):
            self.edges.append(GraphEdge(source=source, target=target, kind=kind, label=label, fires=fires))

    def graph(self) -> AutomationGraph:
        return AutomationGraph(nodes=list(self.nodes.values()), edges=self.edges)


def _when(value: datetime | str | None) -> str:
    if value is None:
        return ""
    if isinstance(value, str):
        try:
            moment = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return value
    else:
        moment = value
    return moment.strftime("%d %b %H:%M UTC")


def _coverage(record: Any) -> str | None:
    temporal = getattr(getattr(record, "extent", None), "temporal", None)
    start, end = getattr(temporal, "start", None), getattr(temporal, "end", None)
    if start and end:
        return f"{start} to {end}"
    return None


def _dataset_node(dataset_id: str, datasets: Mapping[str, Any], name: str | None = None) -> GraphNode:
    """The dataset's box; labelled *name*, else its id, until it exists."""
    record = datasets.get(dataset_id)
    coverage = _coverage(record) if record is not None else None
    return GraphNode(
        id=f"dataset:{dataset_id}",
        kind="dataset",
        label=getattr(record, "dataset_name", None) or name or dataset_id,
        ref=dataset_id,
        item_type=getattr(record, "item_type", None),
        meta=[coverage] if coverage else [],
        href=f"{APP_PATH}/datasets/{dataset_id}" if record is not None else None,
    )


def _schedule_status(schedule: Any) -> NodeStatus:
    outcome = str(getattr(schedule, "last_outcome", "") or "")
    last = getattr(schedule, "last_check", None)
    if not getattr(schedule, "enabled", True):
        return NodeStatus(state="paused", label="Schedule paused")
    if outcome == "error":
        return NodeStatus(state="failed", label=f"Check failed {_when(last)}".strip())
    if outcome == "submitted":
        return NodeStatus(state="ok", label=f"Checked {_when(last)}")
    if outcome:
        return NodeStatus(state="idle", label=f"{outcome.replace('_', ' ').capitalize()} {_when(last)}".strip())
    next_check = getattr(schedule, "next_check", None)
    return NodeStatus(state="waiting", label=f"Next check {_when(next_check)}" if next_check else "No checks yet")


_WEEKDAY_PLURALS = {
    "mon": "Mondays",
    "tue": "Tuesdays",
    "wed": "Wednesdays",
    "thu": "Thursdays",
    "fri": "Fridays",
    "sat": "Saturdays",
    "sun": "Sundays",
}


def _schedule_label(schedule: Any) -> str:
    """When a sync schedule checks, short enough to sit on an arrow: 'daily 06:00 UTC'."""
    from open_geo_service.scheduler.presets import form_values

    if not getattr(schedule, "enabled", True):
        return "sync paused"
    tz = schedule.timezone
    values = form_values(schedule.cron)
    clock = values.get("check_time")
    frequency = values.get("frequency")
    if frequency == "daily":
        return f"daily {clock} {tz}"
    if frequency == "weekly":
        day = _WEEKDAY_PLURALS.get(str(values.get("weekday")), str(values.get("weekday")))
        return f"{day} {clock} {tz}"
    if frequency == "monthly":
        return f"monthly, day {values.get('month_day')} {clock} {tz}"
    every = _interval_label(schedule.cron)
    return every if every else f"cron {schedule.cron} {tz}"


def _interval_label(cron: str) -> str | None:
    """'every 5 min' for '*/5 * * * *', 'every 6 h' for '0 */6 * * *'; None for anything else."""
    fields = cron.split()
    if len(fields) != 5 or fields[2:] != ["*", "*", "*"]:
        return None
    minute, hour = fields[0], fields[1]
    if minute.startswith("*/") and hour == "*" and minute[2:].isdigit():
        return f"every {minute[2:]} min"
    if minute.isdigit() and hour.startswith("*/") and hour[2:].isdigit():
        return f"every {hour[2:]} h"
    return None


def _schedule_text(schedule: Any) -> str:
    from open_geo_service.scheduler.presets import schedule_description

    described = schedule_description(schedule.cron, schedule.timezone)
    return f"Sync: {described}" if described else f"Sync: {schedule.cron} ({schedule.timezone})"


def _source_node(record: Any, dataset_id: str) -> GraphNode:
    label = getattr(record, "source", None) or getattr(record, "source_dataset_id", None) or dataset_id
    source_id = getattr(record, "source_dataset_id", None)
    # Keyed on the template, not its display name: six ERA5-Land templates share the name
    # "ERA5-Land Reanalysis", and one box for all of them would link to whichever came first.
    return GraphNode(
        id=f"source:{source_id or label}",
        kind="source",
        label=str(label),
        href=f"{APP_PATH}/data-sources/{source_id}" if source_id else None,
    )


def _job_status(job: Any | None) -> NodeStatus:
    if job is None:
        return NodeStatus(state="waiting", label="Waiting for an update")
    status = str(getattr(getattr(job, "status", None), "value", getattr(job, "status", "")))
    when = _when(getattr(job, "updated", None) or getattr(job, "created", None))
    if status == "finished":
        return NodeStatus(state="ok", label=f"Ran {when}")
    if status == "error":
        return NodeStatus(state="failed", label=f"Failed {when}")
    if status in ("queued", "running", "created"):
        return NodeStatus(state="running", label=status.capitalize())
    return NodeStatus(state="idle", label=f"{status.capitalize()} {when}".strip())


def _pipeline_status(record: Any) -> NodeStatus:
    if record.spec.delivery.mode == "paused":
        return NodeStatus(state="paused", label="Paused")
    if not record.runs:
        return NodeStatus(state="waiting", label="No runs yet")
    run = record.runs[0]
    if run.job_outcome is not None or run.submission == "failed" or run.delivery == "failed":
        return NodeStatus(state="failed", label=f"Failed {_when(run.submitted_at)}")
    if run.delivery_result == "delivered":
        return NodeStatus(state="ok", label=f"Delivered {_when(run.delivered_at or run.submitted_at)}")
    if run.delivery_result == "validated":
        return NodeStatus(state="dry_run", label=f"Dry run {_when(run.submitted_at)}")
    if run.delivery_result is not None:
        return NodeStatus(state="failed", label=f"Delivery {run.delivery_result}")
    return NodeStatus(state="running", label="Running")


def _recipe_inputs(recipe: Any) -> list[Any]:
    """What the recipe reads; none while its workflow cannot run it, which its page explains."""
    from open_geo_service.derivations.inputs import recipe_inputs
    from open_geo_service.derivations.service import RecipeWorkflowError, recipe_workflow

    try:
        return recipe_inputs(recipe, recipe_workflow(recipe))
    except RecipeWorkflowError:
        return []


def _features_node(collection_id: str, feature_names: Mapping[str, str]) -> GraphNode:
    return GraphNode(
        id=f"features:{collection_id}",
        kind="features",
        label=feature_names.get(collection_id, collection_id),
        ref=collection_id,
        item_type=DatasetItemType.FEATURE,
        href=f"{APP_PATH}/datasets/{collection_id}",
    )


def _pipeline_inputs(record: Any) -> tuple[list[str], list[str]]:
    """The datasets and feature collections a pipeline reads, by the rule its API resource uses."""
    from open_geo_service.pipelines.workflow import inputs

    found = inputs(record.spec.workflow)
    return (
        list(dict.fromkeys(input_id for kind, input_id, _ in found if kind == "dataset")),
        list(dict.fromkeys(input_id for kind, input_id, _ in found if kind == "features")),
    )


def assemble_graph(
    *,
    datasets: Mapping[str, Any],
    feature_names: Mapping[str, str],
    schedules: Sequence[Any],
    recipes: Sequence[Any],
    refresh_jobs: Mapping[str, Any],
    pipelines: Sequence[Any],
    destination_titles: Mapping[str, str] | None = None,
    workflow_titles: Mapping[str, str] | None = None,
    ingested: Collection[str] = (),
    written: Mapping[str, tuple[str, str | None]] | None = None,
) -> AutomationGraph:
    """Build the graph from already-read inputs.

    ``recipes`` are those of derived datasets that exist, and ``refresh_jobs`` holds each one's
    latest refresh job by its output. ``ingested`` names the datasets fetched
    from a data source, as opposed to produced by a workflow: only those get a data source box.
    ``written`` holds, by pipeline id, the dataset a pipeline's destination writes on this
    instance and the name its settings give it.
    """
    b = _Builder()
    destination_titles = destination_titles or {}
    workflow_titles = workflow_titles or {}
    written = written or {}

    # The datasets a pipeline writes, first, so a step that reads one before its first write
    # finds its name rather than a bare id.
    for dataset_id, name in written.values():
        b.node(_dataset_node(dataset_id, datasets, name))

    for schedule in schedules:
        record = datasets.get(schedule.dataset_id)
        node = _dataset_node(schedule.dataset_id, datasets)
        node.meta = [*node.meta, _schedule_text(schedule)]
        node.status = _schedule_status(schedule)
        dataset = b.node(node)
        if record is not None:
            source = b.node(_source_node(record, schedule.dataset_id))
            b.edge(source, dataset, "updates", _schedule_label(schedule), "schedule")

    for recipe in recipes:
        workflow_title = workflow_titles.get(recipe.workflow) or str(recipe.workflow)
        workflow_node = b.node(
            GraphNode(
                id=f"workflow:recipe:{recipe.output}",
                kind="workflow",
                label=workflow_title,
                ref=recipe.workflow,
                meta=[recipe.workflow],
                status=_job_status(refresh_jobs.get(recipe.output)),
                href=f"{APP_PATH}/workflows/{recipe.workflow}",
            )
        )
        b.edge(b.node(_dataset_node(recipe.input, datasets)), workflow_node, "updates", "on update", "update")
        for found in _recipe_inputs(recipe):
            if found.process == "load_features":
                b.edge(b.node(_features_node(found.dataset_id, feature_names)), workflow_node, "input")
            elif found.dataset_id != recipe.input:
                b.edge(b.node(_dataset_node(found.dataset_id, datasets)), workflow_node, "input")
        b.edge(workflow_node, b.node(_dataset_node(recipe.output, datasets)), "updates")

    for record in pipelines:
        spec = record.spec
        workflow_title = workflow_titles.get(spec.workflow.id) or str(spec.workflow.id)
        workflow_node = b.node(
            GraphNode(
                id=f"workflow:pipeline:{spec.id}",
                kind="workflow",
                label=workflow_title,
                ref=spec.workflow.id,
                meta=[spec.workflow.id, "On update" if spec.delivery.policy == "on_update" else "By hand"],
                status=_pipeline_status(record),
                href=f"{APP_PATH}/workflows/{spec.workflow.id}",
            )
        )
        dataset_ids, collection_ids = _pipeline_inputs(record)
        drive: EdgeKind = "updates" if spec.delivery.policy == "on_update" else "input"
        for dataset_id in dataset_ids:
            b.edge(
                b.node(_dataset_node(dataset_id, datasets)),
                workflow_node,
                drive,
                "on update" if drive == "updates" else "by hand",
                "update" if drive == "updates" else "manual",
            )
        for collection_id in collection_ids:
            b.edge(b.node(_features_node(collection_id, feature_names)), workflow_node, "input")
        if spec.id in written:
            # A dataset on this instance: the one box it has wherever the graph reaches it, so
            # what reads it follows.
            dataset_id, name = written[spec.id]
            b.edge(workflow_node, b.node(_dataset_node(dataset_id, datasets, name)), "delivers")
            continue
        # Destination settings are plugin-owned and opaque to the graph. A destination node is
        # scoped to its pipeline until plugins expose a generic, credential-free display binding;
        # guessing a target from a setting such as ``connection`` would make the core integration-
        # specific and could incorrectly merge two unknown destinations.
        destination_id = f"destination:pipeline:{spec.id}"
        destination_title = destination_titles.get(spec.destination.plugin) or str(spec.destination.plugin)
        destination = b.node(
            GraphNode(
                id=destination_id,
                kind="destination",
                label=destination_title,
                ref=spec.destination.plugin,
            )
        )
        b.edge(workflow_node, destination, "delivers")

    _add_provenance(b, datasets, ingested)
    return b.graph()


def _add_provenance(b: _Builder, datasets: Mapping[str, Any], ingested: Collection[str]) -> None:
    """Give every ingested dataset in the graph its data source, wherever the graph reaches it.

    Decided once, after every step is in: a dataset only a recipe reads needs its origin as much
    as one a pipeline reads. A scheduled dataset already has its source, through the edge that
    carries the schedule; any other gets a plain ``origin`` edge, so the clock stays on scheduled
    datasets only. A dataset a workflow produces has no data source of its own.
    """
    produced = {edge.target for edge in b.edges if edge.source.startswith("workflow:")}
    sourced = {edge.target for edge in b.edges if edge.source.startswith("source:")}
    for node in list(b.nodes.values()):
        if node.kind != "dataset" or node.ref is None or node.id in produced or node.id in sourced:
            continue
        record = datasets.get(node.ref)
        if record is None or node.ref not in ingested:
            continue
        b.edge(b.node(_source_node(record, node.ref)), node.id, "origin")


def build_graph() -> AutomationGraph:
    """Read the instance's schedules, recipes, pipelines and datasets, and assemble the graph."""
    datasets = _read_datasets()
    templates = _read_templates()
    pipelines = _read_pipelines()
    return assemble_graph(
        datasets=datasets,
        feature_names=_read_feature_names(),
        schedules=_read_schedules(),
        recipes=_read_recipes(datasets, templates),
        refresh_jobs=_read_refresh_jobs(),
        pipelines=pipelines,
        destination_titles=_read_destination_titles(),
        workflow_titles=_read_workflow_titles(),
        ingested=_read_ingested(datasets, templates),
        written=_read_written(pipelines),
    )


def _read_templates() -> list[dict[str, Any]] | None:
    """The dataset templates, read once for the recipes and the ingested datasets; None when unreadable."""
    try:
        from open_geo_service.data_registry.services import datasets as registry

        return registry.list_datasets()
    except Exception:
        _log.exception("Dataset templates could not be read for the automation graph")
        return None


def _read_ingested(datasets: Mapping[str, Any], templates: list[dict[str, Any]] | None) -> set[str]:
    """The datasets whose data source template fetches them, rather than a workflow producing them.

    A workflow's output gets an auto-generated template that copies ``source`` from its input's,
    so the name alone cannot tell the two apart; the registry's ``is_fetched`` rule can.
    """
    if templates is None:
        return set()
    try:
        from open_geo_service.data_registry.services import datasets as registry

        by_id = {template["id"]: template for template in templates}
        ingested: set[str] = set()
        for dataset_id, record in datasets.items():
            template = by_id.get(getattr(record, "source_dataset_id", None) or dataset_id)
            if template is not None and registry.is_fetched(template):
                ingested.add(dataset_id)
        return ingested
    except Exception:
        _log.exception("Data source templates could not be read for the automation graph")
        return set()


def _read_destination_titles() -> dict[str, str]:
    """Plugin-owned destination titles, without interpreting any destination settings."""
    try:
        from open_geo_service.pipelines.service import destination_plugins

        titles: dict[str, str] = {}
        for plugin_id, plugin in destination_plugins().items():
            presentation = plugin.pipeline_settings_form()
            titles[plugin_id] = presentation.title if presentation is not None else plugin_id
        return titles
    except Exception:
        _log.exception("Destination plugin titles could not be read for the automation graph")
        return {}


def _read_written(pipelines: Sequence[Any]) -> dict[str, tuple[str, str | None]]:
    """By pipeline id, the dataset its destination writes on this instance, as the plugin tells, and its name."""
    try:
        from open_geo_service.pipelines.service import destination_plugins

        plugins = destination_plugins()
        written: dict[str, tuple[str, str | None]] = {}
        for record in pipelines:
            destination = record.spec.destination
            plugin = plugins.get(destination.plugin)
            dataset_id = plugin.written_dataset(destination.settings) if plugin is not None else None
            if dataset_id is not None:
                name = destination.settings.get("name")
                written[record.spec.id] = (dataset_id, name if isinstance(name, str) else None)
        return written
    except Exception:
        _log.exception("Datasets written by pipelines could not be read for the automation graph")
        return {}


def _read_workflow_titles() -> dict[str, str]:
    """Human-readable workflow titles from the workflow registry."""
    try:
        from open_geo_service.openeo.workflows import list_workflows

        return {record.id: record.summary or record.id for record in list_workflows().processes}
    except Exception:
        _log.exception("Workflow titles could not be read for the automation graph")
        return {}


def _read_datasets() -> dict[str, Any]:
    try:
        from open_geo_service.ingestions.services import list_datasets

        return {item.dataset_id: item for item in list_datasets().items}
    except Exception:
        _log.exception("Datasets could not be listed for the automation graph")
        return {}


def _read_feature_names() -> dict[str, str]:
    try:
        from open_geo_service.features.services import list_feature_collections

        return {item.id: item.name for item in list_feature_collections().items}
    except Exception:
        _log.exception("Feature collections could not be listed for the automation graph")
        return {}


def _read_schedules() -> list[Any]:
    try:
        from open_geo_service.scheduler.service import get_scheduler_service

        return list(get_scheduler_service().status().schedules)
    except Exception:
        _log.exception("Schedules could not be read for the automation graph")
        return []


def _read_recipes(datasets: Mapping[str, Any], templates: list[dict[str, Any]] | None) -> list[Any]:
    """The recipes OGS keeps current: those that refresh on an input, of derived datasets that exist."""
    if templates is None:
        return []
    try:
        from open_geo_service.derivations.service import list_recipes

        return [recipe for recipe in list_recipes(templates) if recipe.input is not None and recipe.output in datasets]
    except Exception:
        _log.exception("Derived dataset recipes could not be read for the automation graph")
        return []


def _read_refresh_jobs() -> dict[str, Any]:
    """Each derived dataset's latest refresh job, by the dataset it refreshes."""
    try:
        from open_geo_service.derivations.service import TRIGGER_PREFIX
        from open_geo_service.openeo.job_store import store_list_jobs

        latest: dict[str, Any] = {}
        for job in store_list_jobs():
            if not job.trigger_id or not job.trigger_id.startswith(TRIGGER_PREFIX):
                continue
            output = job.trigger_id.removeprefix(TRIGGER_PREFIX)
            if output not in latest or job.created > latest[output].created:
                latest[output] = job
        return latest
    except Exception:
        _log.exception("Derived dataset refresh jobs could not be read for the automation graph")
        return {}


def _read_pipelines() -> list[Any]:
    try:
        from open_geo_service.pipelines.store import list_records

        return list_records()
    except Exception:
        _log.exception("Pipelines could not be read for the automation graph")
        return []
