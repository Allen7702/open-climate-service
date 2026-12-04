"""The webhook notifications' state in the state database, one row.

Replaces `notifications.json`, which `notifications/webhook.py` reads and rewrites under its
lock. Nothing calls this module until the switch to the state database.
"""

from __future__ import annotations

from collections.abc import Generator
from contextlib import contextmanager
from datetime import datetime

from open_geo_service.notifications.state import State
from open_geo_service.state import db


def exists() -> bool:
    """Whether any state is stored: none before the first event is decided."""
    return db.connection().execute("SELECT 1 FROM notification_state").fetchone() is not None


def read(since: datetime) -> State:
    """The stored state; a new one counting events from *since* when there is none yet."""
    row = db.connection().execute("SELECT state FROM notification_state").fetchone()
    return State(since=since) if row is None else State.model_validate_json(row[0])


@contextmanager
def editing(since: datetime) -> Generator[State]:
    """The stored state to change in place, written back in one transaction when it changed.

    A new state counting events from *since* when there is none yet, which is written even
    unchanged. The block must not wait on the network: post a claimed notification after it.
    """
    with db.store_write() as connection:
        row = connection.execute("SELECT state FROM notification_state").fetchone()
        state = State(since=since) if row is None else State.model_validate_json(row[0])
        before = None if row is None else state.model_dump_json()
        yield state
        if (after := state.model_dump_json()) != before:
            connection.execute(
                "INSERT INTO notification_state VALUES (1, ?) ON CONFLICT (id) DO UPDATE SET state = excluded.state",
                (after,),
            )
