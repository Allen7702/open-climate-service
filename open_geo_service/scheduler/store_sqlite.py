"""Sync schedules, their last results and the clock's heartbeat in the state database.

The same functions, with the same semantics, as `scheduler/store.py` (`schedules.json`) and
`SharedResultsStore` in `scheduler/results.py` (`schedule_results.json`). A schedule's last
result is deleted with it. Nothing calls this module until the switch to the state database.
"""

from __future__ import annotations

import json
import logging
import os
import socket
import sqlite3
from hashlib import blake2b

from pydantic import ValidationError

from open_geo_service.scheduler.dispatcher import CheckResult
from open_geo_service.scheduler.results import ClockBeat, SharedResults
from open_geo_service.scheduler.store import ScheduleStoreUnreadable, StoredSchedule
from open_geo_service.shared.time import utc_now
from open_geo_service.state import db

logger = logging.getLogger(__name__)


def store_stamp() -> str | None:
    """A content token for the stored schedules, or None when there are none."""
    rows = db.connection().execute("SELECT dataset_id, record FROM schedules ORDER BY dataset_id").fetchall()
    if not rows:
        return None
    return blake2b(json.dumps(rows).encode(), digest_size=16).hexdigest()


def list_schedules() -> list[StoredSchedule]:
    """Every stored schedule, by dataset id."""
    rows = db.connection().execute("SELECT dataset_id, record FROM schedules ORDER BY dataset_id")
    return [_decode(dataset_id, record) for dataset_id, record in rows]


def get_schedule(dataset_id: str) -> StoredSchedule | None:
    """One stored schedule, or None."""
    row = db.connection().execute("SELECT record FROM schedules WHERE dataset_id = ?", (dataset_id,)).fetchone()
    return None if row is None else _decode(dataset_id, row[0])


def save_schedule(schedule: StoredSchedule, *, create: bool) -> StoredSchedule:
    """Create or replace one stored schedule.

    ``create`` refuses an existing dataset id, so two operators adding the same dataset at
    once cannot both believe they created it; an update refuses a missing one.
    """
    with db.store_write() as connection:
        row = connection.execute("SELECT record FROM schedules WHERE dataset_id = ?", (schedule.dataset_id,)).fetchone()
        existing = None if row is None else _decode(schedule.dataset_id, row[0])
        if create and existing is not None:
            raise ValueError(f"A schedule for dataset '{schedule.dataset_id}' already exists")
        if not create and existing is None:
            raise ValueError(f"No stored schedule for dataset '{schedule.dataset_id}'")
        stamped = schedule.model_copy(
            update={
                "created_at": existing.created_at if existing is not None else schedule.created_at,
                "updated_at": utc_now(),
            }
        )
        _put(connection, stamped)
    return stamped


def set_enabled(dataset_id: str, enabled: bool) -> StoredSchedule:
    """Pause or resume one stored schedule."""
    with db.store_write() as connection:
        row = connection.execute("SELECT record FROM schedules WHERE dataset_id = ?", (dataset_id,)).fetchone()
        if row is None:
            raise ValueError(f"No stored schedule for dataset '{dataset_id}'")
        existing = _decode(dataset_id, row[0])
        if existing.enabled == enabled:
            return existing
        updated = existing.model_copy(update={"enabled": enabled, "updated_at": utc_now()})
        _put(connection, updated)
    return updated


def delete_schedule(dataset_id: str) -> bool:
    """Remove one stored schedule and its last result; True when something was removed."""
    with db.store_write() as connection:
        return connection.execute("DELETE FROM schedules WHERE dataset_id = ?", (dataset_id,)).rowcount > 0


def _put(connection: sqlite3.Connection, schedule: StoredSchedule) -> None:
    connection.execute(
        "INSERT INTO schedules VALUES (?, ?) ON CONFLICT (dataset_id) DO UPDATE SET record = excluded.record",
        (schedule.dataset_id, json.dumps(schedule.model_dump(mode="json"))),
    )


def _decode(dataset_id: str, text: str) -> StoredSchedule:
    try:
        return StoredSchedule.model_validate_json(text)
    except ValidationError as exc:
        raise ScheduleStoreUnreadable(f"the stored schedule for {dataset_id!r} is invalid: {exc}") from exc


class SharedResultsStore:
    """The last check of each stored schedule and the clock's heartbeat, as `results.SharedResultsStore`.

    The results are advisory: a result whose schedule has been deleted is dropped.
    """

    def read(self) -> SharedResults:
        """The stored results and heartbeat; none when they cannot be read, as the file store reports."""
        try:
            connection = db.connection()
            rows = connection.execute("SELECT record FROM schedule_results").fetchall()
            results = [CheckResult.model_validate_json(row[0]) for row in rows]
            beat = connection.execute("SELECT beat FROM schedule_clock").fetchone()
            clock = None if beat is None else ClockBeat.model_validate_json(beat[0])
        except (db.StateDatabaseUnavailable, sqlite3.Error, ValidationError) as exc:
            logger.warning("Schedule results could not be read; reporting none: %s", exc)
            return SharedResults()
        return SharedResults(results={result.schedule_id: result for result in results}, clock=clock)

    def record(self, result: CheckResult) -> None:
        """Keep one check's result as its schedule's last."""
        with db.store_write() as connection:
            connection.execute(
                "INSERT INTO schedule_results SELECT dataset_id, ? FROM schedules WHERE dataset_id = ? "
                "ON CONFLICT (dataset_id) DO UPDATE SET record = excluded.record",
                (result.model_dump_json(), result.dataset_id),
            )

    def keep_only(self, schedule_ids: set[str]) -> None:
        """Forget the results of schedules that no longer exist."""
        with db.store_write() as connection:
            for dataset_id, text in connection.execute("SELECT dataset_id, record FROM schedule_results").fetchall():
                if CheckResult.model_validate_json(text).schedule_id not in schedule_ids:
                    connection.execute("DELETE FROM schedule_results WHERE dataset_id = ?", (dataset_id,))

    def beat(self, timezone: str) -> None:
        """Record that this process runs the clock, in ``timezone``, now."""
        beat = ClockBeat(pid=os.getpid(), host=socket.gethostname(), timezone=timezone)
        with db.store_write() as connection:
            connection.execute(
                "INSERT INTO schedule_clock VALUES (1, ?) ON CONFLICT (id) DO UPDATE SET beat = excluded.beat",
                (beat.model_dump_json(),),
            )

    def stop_beating(self) -> None:
        """Clear the heartbeat if it is this process's, so others stop reporting a clock at once."""
        with db.store_write() as connection:
            row = connection.execute("SELECT beat FROM schedule_clock").fetchone()
            if row is not None and ClockBeat.model_validate_json(row[0]).is_this_process():
                connection.execute("DELETE FROM schedule_clock")
