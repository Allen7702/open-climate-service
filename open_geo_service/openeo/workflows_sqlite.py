"""Stored process graphs in the state database, one row each.

The same two functions as the store in `openeo/workflows.py`, which keeps the graphs in
`process_graphs/process_graphs.json` and rewrites the list whole. An instance stores a handful
of graphs, written rarely, so a write here rewrites the table the same way, in one transaction.
Nothing calls this module until the switch to the state database.
"""

from __future__ import annotations

import json
from collections.abc import Callable
from typing import TypeVar, cast

from open_geo_service.state import db

_T = TypeVar("_T")


def load_records() -> list[dict[str, object]]:
    """The stored graphs, in the order they were first stored."""
    rows = db.connection().execute("SELECT record FROM process_graphs ORDER BY seq")
    return [cast(dict[str, object], json.loads(row[0])) for row in rows]


def mutate_records(mutation: Callable[[list[dict[str, object]]], _T]) -> _T:
    """Apply *mutation* to the stored list and store the result, in one write transaction."""
    with db.store_write() as connection:
        rows = connection.execute("SELECT record FROM process_graphs ORDER BY seq").fetchall()
        records = [cast(dict[str, object], json.loads(row[0])) for row in rows]
        result = mutation(records)
        connection.execute("DELETE FROM process_graphs")
        connection.executemany(
            "INSERT INTO process_graphs VALUES (?, ?, ?, ?)",
            [(record["id"], seq, _owner(record), json.dumps(record)) for seq, record in enumerate(records)],
        )
    return result


def _owner(record: dict[str, object]) -> str | None:
    owner = record.get("owner")
    return owner if isinstance(owner, str) else None
