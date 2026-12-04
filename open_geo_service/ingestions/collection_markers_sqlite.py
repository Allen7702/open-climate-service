"""Pending-collection markers in the state database, one row per raster dataset.

Replaces the files under `gc-pending/` (`shared/layout.collection_marker`) that
`ingestions/services.py` writes, reads and removes. A marker says when a rollback or replacement
left unreachable objects in a dataset's store, so a collection runs once they are old enough.
Nothing calls this module until the switch to the state database.
"""

from __future__ import annotations

from datetime import UTC, datetime

from open_geo_service.state import db


def mark(dataset_id: str, at: datetime | None = None) -> None:
    """Mark *dataset_id* pending collection from *at*, now by default; a later mark replaces an earlier one."""
    with db.store_write() as connection:
        connection.execute(
            "INSERT INTO gc_pending VALUES (?, ?) "
            "ON CONFLICT (dataset_id) DO UPDATE SET marked_at = excluded.marked_at",
            (dataset_id, db.utc_text(at or datetime.now(UTC))),
        )


def marked_at(dataset_id: str) -> datetime | None:
    """When *dataset_id* was marked, or None when no collection is pending."""
    row = db.connection().execute("SELECT marked_at FROM gc_pending WHERE dataset_id = ?", (dataset_id,)).fetchone()
    return None if row is None else datetime.fromisoformat(row[0])


def clear(dataset_id: str) -> None:
    """Remove the marker of *dataset_id*, once its collection has run or its store is gone."""
    with db.store_write() as connection:
        connection.execute("DELETE FROM gc_pending WHERE dataset_id = ?", (dataset_id,))


def pending() -> list[str]:
    """The ids of the raster datasets with a collection pending, sorted."""
    return [row[0] for row in db.connection().execute("SELECT dataset_id FROM gc_pending ORDER BY dataset_id")]
