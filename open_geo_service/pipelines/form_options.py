"""What the pipeline form offers, for the page and as JSON: workflows with their fields, and destinations.

The fields come from `forms`, the one reading of a workflow's parameters and a destination's
settings schema and presentation, so the server-rendered form and a client of
``GET /pipelines/workflows`` and ``GET /pipelines/destinations`` show the same fields.
"""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

from open_geo_service.auth.tokens import Principal
from open_geo_service.pipelines import forms, service

DEFAULT_WORKFLOW = "aggregate_by_features"


def form_selection(choices: dict[str, Any], workflow_id: str | None, plugin_id: str | None) -> dict[str, Any]:
    """The workflow and destination the form is for, with the fields each one asks for.

    An unknown or missing workflow falls back to ``aggregate_by_features``, then the first one;
    an unknown or missing destination to the first one.
    """
    workflows = {item["id"]: item for item in choices.get("workflows", [])}
    destinations = {item["id"]: item for item in choices.get("destinations", [])}
    workflow = (
        workflows.get(workflow_id or "") or workflows.get(DEFAULT_WORKFLOW) or next(iter(workflows.values()), None)
    )
    destination = destinations.get(plugin_id or "") or next(iter(destinations.values()), None)
    settings_form = (
        forms.settings_form(destination["schema"], destination.get("settings_form"), plugin_id=destination["id"])
        if destination
        else None
    )
    return {
        "workflow": workflow,
        "destination": destination,
        "parameter_fields": forms.parameter_fields(workflow["parameters"]) if workflow else [],
        "settings_fields": [
            field for section in (settings_form or {}).get("sections", []) for field in section["fields"]
        ],
        "settings_form": settings_form,
    }


class ParameterField(BaseModel):
    """A workflow parameter as the form shows it."""

    name: str
    kind: Literal["interval", "dataset", "features", "enum", "string", "integer", "number", "boolean", "json"] = Field(
        description=(
            "How it is entered: `interval` is left to each run; `dataset` picks a published dataset of `item_type`; "
            '`features` a feature collection, bound as `{"from_features": id}`; `json` is entered as JSON.'
        )
    )
    value_kind: Literal["string", "integer", "number", "boolean"] = Field(
        description="The scalar type an `enum` or scalar value is sent as."
    )
    description: str = ""
    enum: list[Any] = Field(default_factory=list)
    default: Any = None
    item_type: str | None = Field(
        description="For a `dataset` parameter, the kind of dataset it takes; null otherwise."
    )
    required: bool


class SettingOption(BaseModel):
    """One allowed value of a setting and how the destination names it."""

    value: Any
    label: str


class SettingField(BaseModel):
    """A destination setting as the form shows it."""

    name: str
    title: str
    description: str = ""
    required: bool
    kind: Literal["string", "integer", "number", "boolean", "rows", "json"]
    widget: Literal["select", "checkbox", "textarea", "json", "rows", "text", "lookup"]
    lookup: str | None = Field(
        default=None,
        description="For a `lookup` widget, the lookup to search: POST /pipelines/lookups/{plugin}/{lookup}.",
    )
    enum: list[Any] = Field(default_factory=list)
    options: list[SettingOption] = Field(default_factory=list)
    columns: list[SettingField] | None = Field(default=None, description="For a list of rows, the fields of a row.")


class SettingsSection(BaseModel):
    """A titled group of settings."""

    title: str
    description: str = ""
    fields: list[SettingField]


class SettingsForm(BaseModel):
    """A destination's settings as its plugin presents them; schema-only plugins get one untitled section."""

    title: str
    description: str = ""
    sections: list[SettingsSection]


class PipelineWorkflow(BaseModel):
    """A workflow a pipeline can run, with the fields its parameters take."""

    id: str
    summary: str
    fields: list[ParameterField]


class DestinationPlugin(BaseModel):
    """A destination a pipeline can deliver to, by its plugin, with its settings form."""

    id: str
    format: str
    form: SettingsForm


class PipelineWorkflows(BaseModel):
    """The workflows a pipeline can run."""

    items: list[PipelineWorkflow]
    default: str | None = Field(description="The workflow a new pipeline starts with.")


class PipelineDestinations(BaseModel):
    """The destinations a pipeline can deliver to."""

    items: list[DestinationPlugin]


def pipeline_workflows(viewer: Principal) -> PipelineWorkflows:
    """The pipeline-ready workflows *viewer* may see, each parameter described as a field."""
    choices = service.choices(viewer, inputs=False)
    return PipelineWorkflows(
        items=[
            PipelineWorkflow(
                id=item["id"],
                summary=item["summary"],
                fields=[ParameterField.model_validate(f) for f in forms.parameter_fields(item["parameters"])],
            )
            for item in choices["workflows"]
        ],
        default=(form_selection(choices, None, None)["workflow"] or {}).get("id"),
    )


def pipeline_destinations() -> PipelineDestinations:
    """The destinations, each with its settings form."""
    return PipelineDestinations(
        items=[
            DestinationPlugin(
                id=item["id"],
                format=item["format"],
                form=SettingsForm.model_validate(
                    forms.settings_form(item["schema"], item["settings_form"], plugin_id=item["id"])
                ),
            )
            for item in service.destination_choices()
        ],
    )


class LookupRequest(BaseModel):
    """A search of a destination for the choices of a lookup field, with the form as it stands."""

    model_config = ConfigDict(extra="forbid")

    q: str = Field(default="", description="What was typed: part of a name, or an id.")
    settings: dict[str, Any] = Field(
        default_factory=dict,
        description="The destination settings entered so far, incomplete; the plugin reads what the search needs.",
    )
    row: dict[str, Any] | None = Field(
        default=None, description="For a column of a list of rows, the values entered so far in the asking row."
    )


class LookupChoice(BaseModel):
    """One choice: the value stored and how the destination names it."""

    value: str
    label: str
    detail: str = ""


class LookupChoices(BaseModel):
    """What the search found."""

    options: list[LookupChoice]
