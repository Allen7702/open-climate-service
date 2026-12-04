"""The webhook notifications' durable state (`notifications/webhook.py`): health, queue and decisions."""

from __future__ import annotations

from datetime import datetime
from typing import Any

from pydantic import BaseModel, Field


class Health(BaseModel):
    """The last transition queued for one automation."""

    failed: bool
    """Whether the last notification queued for the automation says it is failing."""
    event_id: str
    time: datetime


class Queued(BaseModel):
    """One notification waiting to be posted, with its retries and the sender that claimed it."""

    event_id: str
    source: str
    payload: dict[str, Any]
    attempts: int = 0
    next_attempt_at: datetime
    claimed_until: datetime | None = None
    claim_id: str | None = None


class State(BaseModel):
    """Every automation's health, the queue of notifications, and the transitions already decided."""

    since: datetime
    health: dict[str, Health] = Field(default_factory=dict)
    queue: list[Queued] = Field(default_factory=list)
    decided: set[str] = Field(default_factory=set)
    abandoned: dict[str, str] = Field(default_factory=dict)
    """Per automation, the failure given up on, whose ending must not be posted either."""
