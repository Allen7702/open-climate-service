"""Public status schemas for scheduled dataset synchronization."""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from open_geo_service.scheduler.dispatcher import CheckOutcome
from open_geo_service.scheduler.presets import cron_from_form, form_values

Weekday = Literal["mon", "tue", "wed", "thu", "fri", "sat", "sun"]


class ScheduleTiming(BaseModel):
    """When to check, as one of the simple choices the web interface offers, in the instance's timezone.

    Turned into the stored cron expression on the server (`presets.py`). Only the field the
    frequency uses is read: `weekday` for weekly checks, `month_day` for monthly ones.
    """

    model_config = ConfigDict(extra="forbid")

    frequency: Literal["daily", "weekly", "monthly"]
    check_time: str = Field(description="Time of day to check, HH:MM.", examples=["06:00"])
    weekday: Weekday = "mon"
    month_day: int = Field(default=5, description="Day of the month, 1 to 28 so every month has one.")

    def cron(self) -> str:
        """The five-field cron expression these choices stand for; ValueError for an invalid choice."""
        return cron_from_form({**self.model_dump(), "month_day": str(self.month_day)})

    @classmethod
    def of(cls, cron: str) -> ScheduleTiming | None:
        """*cron* as the simple choices; None for a cron expression none of them can say."""
        values = form_values(cron, None)
        if values["frequency"] == "custom":
            return None
        chosen = {key: values[key] for key in ("frequency", "check_time", "weekday")}
        return cls.model_validate({**chosen, "month_day": int(values["month_day"])})


def _cron_from_timing(model: ScheduleCreate | ScheduleChange) -> None:
    """Set `cron` from `timing`; a schedule takes one or the other."""
    if model.timing is not None:
        if model.cron is not None:
            raise ValueError("Give either cron or timing, not both")
        model.cron = model.timing.cron()


class ScheduleCreate(BaseModel):
    """A new sync schedule for a managed dataset; one per dataset."""

    model_config = ConfigDict(extra="forbid")

    dataset_id: str = Field(min_length=1, description="The managed dataset to keep current.")
    cron: str | None = Field(
        default=None, min_length=1, description="Five-field cron expression, in the instance's timezone."
    )
    timing: ScheduleTiming | None = Field(
        default=None, description="In place of `cron`: when to check, as one of the simple choices."
    )
    publish: bool = Field(default=True, description="Publish each new version the sync makes.")
    max_attempts: int = Field(default=3, ge=1, description="Attempts per scheduled check, the first included.")
    enabled: bool = Field(default=True, description="False saves the schedule paused.")

    @model_validator(mode="after")
    def _when(self) -> ScheduleCreate:
        _cron_from_timing(self)
        if self.cron is None:
            raise ValueError("Give a cron expression, or timing for one of the simple choices")
        return self


def _without_null(schema: dict[str, Any]) -> None:
    """Advertise each property as its own type: a client leaves a setting out, it never sends null."""
    for prop in schema.get("properties", {}).values():
        options = prop.pop("anyOf", None)
        if options:
            prop.update(next(option for option in options if option.get("type") != "null"))
        if "default" in prop and prop["default"] is None:
            del prop["default"]


class ScheduleChange(BaseModel):
    """A change to a stored sync schedule; settings left out are kept, and none may be null.

    Only the fields a client sets are read, so the ``None`` defaults stand for "left out".
    """

    model_config = ConfigDict(extra="forbid", json_schema_extra=_without_null)

    cron: str | None = Field(default=None, min_length=1)
    timing: ScheduleTiming | None = Field(default=None, description="In place of `cron`, as on create.")
    publish: bool | None = None
    max_attempts: int | None = Field(default=None, ge=1)
    enabled: bool | None = None

    @field_validator("*", mode="before")
    @classmethod
    def _not_null(cls, value: Any) -> Any:
        if value is None:
            raise ValueError("leave the setting out to keep it; it cannot be null")
        return value

    @model_validator(mode="after")
    def _when(self) -> ScheduleChange:
        _cron_from_timing(self)
        return self


class ScheduleLinks(BaseModel):
    """Where to follow a schedule: itself, its dataset and the sync job its last check found."""

    self: str
    dataset: str
    last_job: str | None = Field(
        default=None,
        description="The sync job the last check submitted, or the one already running that it waited for.",
    )


class ScheduleStatus(BaseModel):
    """Configuration, next check and last check for one dataset schedule."""

    schedule_id: str
    kind: Literal["sync"] = Field(default="sync", description="What the schedule runs; only dataset sync so far.")
    dataset_id: str
    cron: str
    timezone: str
    publish: bool
    max_attempts: int
    source: Literal["store"] = "store"
    enabled: bool = True
    effective: bool = Field(default=True, description="Enabled: the entry the clock would run.")
    registered: bool = Field(default=False, description="Whether a clock job exists for it in this process now.")
    next_check: datetime | None = None
    last_check: datetime | None = None
    last_outcome: CheckOutcome | None = None
    last_message: str | None = None
    last_job_id: str | None = None


class ScheduleView(ScheduleStatus):
    """A schedule as clients see it: its status with links into this deployment."""

    links: ScheduleLinks
    timing: ScheduleTiming | None = Field(
        default=None, description="The cron expression as the simple choices; None for one they cannot say."
    )


class ClockStatus(BaseModel):
    """A clock that runs on this data directory, as it last reported.

    Which process and host it is stays in the shared file: OGS needs it to recognise its own
    heartbeat, a client does not, and a public instance should not publish it.
    """

    here: bool = Field(description="Whether the clock runs in the process answering.")
    beat_at: datetime = Field(description="When it last reported that it runs.")


class SchedulerState(BaseModel):
    """Status of the scheduler.

    ``enabled`` and ``running`` describe the answering process only. ``clock`` says whether a
    clock runs anywhere on the shared data directory, so a process that does not run it can
    tell "scheduling runs elsewhere" from "scheduling is off".
    """

    enabled: bool = Field(description="Whether this process's configuration turns the clock on.")
    running: bool = Field(description="Whether the clock runs in this process.")
    clock: ClockStatus | None = Field(
        default=None,
        description="The process running the clock; None when no process has reported one recently.",
    )
    timezone: str
    reload_error: str | None = Field(
        default=None,
        description="Why the last reload was refused; the previous working schedules stay in force until it is fixed.",
    )


class ScheduleListResponse(SchedulerState):
    """The scheduler's status and its schedules, as the scheduler reports them."""

    schedules: list[ScheduleStatus] = Field(default_factory=list)


class ScheduleListView(SchedulerState):
    """The scheduler's status and its schedules, each with its links."""

    schedules: list[ScheduleView] = Field(default_factory=list)
