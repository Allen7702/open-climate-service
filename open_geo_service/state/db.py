"""The state database: how it is opened, written and laid out.

The writer opens it read-write and runs the schema steps; a read-only server on the same machine
opens it read-only and creates nothing but SQLite's own `-wal` and `-shm` files. A connection
belongs to one thread, and a write is one short `BEGIN IMMEDIATE` transaction with no network or
compute work inside it.
"""

from __future__ import annotations

import os
import sqlite3
import threading
from collections.abc import Generator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path

from open_geo_service import config as api_config
from open_geo_service import writer_lease

DATABASE_NAME = "state.sqlite3"
BUSY_TIMEOUT_SECONDS = 5.0
"""How long a connection waits for another's write before it gives up."""


class StateDatabaseUnavailable(RuntimeError):
    """A read-only server cannot read the database: not set up, of another schema, or without its WAL files."""


class StateDatabaseTooNew(RuntimeError):
    """The database was written by a newer release, whose schema this release would misread."""


# Each step is the statements that take the schema from the version before it to its own,
# applied by `upgrade` in the transaction that sets `PRAGMA user_version`. A table keeps the
# record as its model stores it today (`record`), and copies out the columns queries need.
# `seq` keeps the order the files listed their entries in, which some listings show.
SCHEMA_STEPS: tuple[tuple[str, ...], ...] = (
    (
        "CREATE TABLE records (artifact_id TEXT PRIMARY KEY, seq INTEGER NOT NULL UNIQUE, "
        "dataset_id TEXT NOT NULL, published INTEGER NOT NULL, created_at TEXT NOT NULL, record TEXT NOT NULL) STRICT",
        "CREATE INDEX records_by_dataset ON records (dataset_id, seq)",
        "CREATE INDEX records_by_created ON records (created_at)",
        "CREATE TABLE dataset_access (dataset_id TEXT PRIMARY KEY, policy TEXT NOT NULL) STRICT",
        "CREATE TABLE jobs (job_id TEXT PRIMARY KEY, seq INTEGER NOT NULL UNIQUE, status TEXT NOT NULL, "
        "created_at TEXT NOT NULL, record TEXT NOT NULL) STRICT",
        "CREATE INDEX jobs_by_status ON jobs (status, created_at)",
        "CREATE INDEX jobs_by_created ON jobs (created_at)",
        "CREATE TABLE openeo_jobs (job_id TEXT PRIMARY KEY, seq INTEGER NOT NULL UNIQUE, owner TEXT, "
        "status TEXT NOT NULL, created_at TEXT NOT NULL, record TEXT NOT NULL) STRICT",
        "CREATE INDEX openeo_jobs_by_owner ON openeo_jobs (owner, created_at)",
        "CREATE INDEX openeo_jobs_by_status ON openeo_jobs (status, created_at)",
        "CREATE TABLE pipelines (pipeline_id TEXT PRIMARY KEY, record TEXT NOT NULL) STRICT",
        "CREATE TABLE process_graphs (process_graph_id TEXT PRIMARY KEY, seq INTEGER NOT NULL UNIQUE, owner TEXT, "
        "record TEXT NOT NULL) STRICT",
        "CREATE INDEX process_graphs_by_owner ON process_graphs (owner)",
        "CREATE TABLE schedules (dataset_id TEXT PRIMARY KEY, record TEXT NOT NULL) STRICT",
        # A schedule's last result goes with it.
        "CREATE TABLE schedule_results (dataset_id TEXT PRIMARY KEY "
        "REFERENCES schedules (dataset_id) ON DELETE CASCADE, record TEXT NOT NULL) STRICT",
        "CREATE TABLE schedule_clock (id INTEGER PRIMARY KEY CHECK (id = 1), beat TEXT NOT NULL) STRICT",
        "CREATE TABLE notification_state (id INTEGER PRIMARY KEY CHECK (id = 1), state TEXT NOT NULL) STRICT",
        # One job per reservation; no foreign key, as the reservation is written before its job.
        "CREATE TABLE delivery_reservations (idempotency_key TEXT PRIMARY KEY, delivery_job_id TEXT NOT NULL UNIQUE, "
        "record TEXT NOT NULL) STRICT",
        "CREATE TABLE gc_pending (dataset_id TEXT PRIMARY KEY, marked_at TEXT NOT NULL) STRICT",
        "CREATE TABLE state_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL) STRICT",
    ),
)
SCHEMA_VERSION = len(SCHEMA_STEPS)


def database_path(data_root: Path) -> Path:
    """Where the state database of the instance at *data_root* lives."""
    return data_root / DATABASE_NAME


def connect(path: Path) -> sqlite3.Connection:
    """A read-write connection for this thread, creating the database file if it is missing.

    Transactions are explicit (`write_transaction`); every statement outside one commits on its own.
    """
    connection = sqlite3.connect(path, timeout=BUSY_TIMEOUT_SECONDS, isolation_level=None)
    connection.execute("PRAGMA journal_mode=WAL")
    # FULL, not NORMAL: in WAL, NORMAL can lose the last commits on a power cut after they returned,
    # and some have effects outside the database, such as a delivery posted to DHIS2.
    connection.execute("PRAGMA synchronous=FULL")
    connection.execute("PRAGMA foreign_keys=ON")  # off by default, per connection
    return connection


_local = threading.local()


def connection() -> sqlite3.Connection:
    """This thread's connection to the configured instance's database, opened on first use.

    Read-write in the writer, read-only on a read-only server (`read_only: true`). The writer sets
    the database up at its start (`migrate.prepare`); until then this raises
    :class:`StateDatabaseUnavailable` rather than create an empty one.
    """
    path = database_path(api_config.get_data_root())
    key = (path, api_config.is_read_only())
    opened: tuple[tuple[Path, bool], sqlite3.Connection] | None = getattr(_local, "opened", None)
    if opened is not None and opened[0] == key:
        return opened[1]
    if opened is not None:
        opened[1].close()  # the configured instance changed, as between tests
        _local.opened = None
    if key[1]:
        connection = connect_read_only(path)
    else:
        if not path.exists():
            raise StateDatabaseUnavailable(f"{path} is not set up yet: the writer sets it up at its start")
        connection = connect(path)
        if (version := schema_version(connection)) != SCHEMA_VERSION:
            connection.close()
            raise StateDatabaseUnavailable(f"{path} is at schema version {version}, not {SCHEMA_VERSION}")
    _local.opened = (key, connection)
    return connection


def _forget_after_fork() -> None:
    """Start a forked child with no connections: a SQLite connection must not cross a fork."""
    global _local
    _local = threading.local()


if hasattr(os, "register_at_fork"):  # not on Windows, which has no fork
    os.register_at_fork(after_in_child=_forget_after_fork)


def connect_read_only(path: Path) -> sqlite3.Connection:
    """A read-only connection for this thread, for a server that does not write.

    Raises :class:`StateDatabaseUnavailable` when the writer has not set the database up yet, when
    its schema is not the one this release reads (the writer upgrades it on its start), or when
    SQLite cannot make the `-wal` and `-shm` files it needs, as on a read-only mount while the writer
    is stopped.
    """
    if not path.exists():
        raise StateDatabaseUnavailable(f"{path} does not exist yet: the writer creates it on its first start")
    try:
        connection = sqlite3.connect(
            f"{path.resolve().as_uri()}?mode=ro", uri=True, timeout=BUSY_TIMEOUT_SECONDS, isolation_level=None
        )
        version = schema_version(connection)
    except sqlite3.OperationalError as exc:
        raise StateDatabaseUnavailable(
            f"cannot read {path}: {exc}. A read-only server needs the writer running, "
            f"or write access to {path.parent} for SQLite's -wal and -shm files"
        ) from exc
    if version != SCHEMA_VERSION:
        connection.close()
        state = "not set up yet" if version == 0 else f"at schema version {version}"
        raise StateDatabaseUnavailable(
            f"{path} is {state}, and this release reads version {SCHEMA_VERSION}: start the writer of this release"
        )
    return connection


@contextmanager
def write_transaction(connection: sqlite3.Connection) -> Generator[sqlite3.Connection]:
    """One write: `BEGIN IMMEDIATE`, then a commit, or a rollback when the block raises."""
    connection.execute("BEGIN IMMEDIATE")
    try:
        yield connection
    except BaseException:
        connection.execute("ROLLBACK")
        raise
    connection.execute("COMMIT")


@contextmanager
def store_write() -> Generator[sqlite3.Connection]:
    """One store write on this thread's connection, committed only while this process holds the writer lease.

    The lease is checked before waiting for SQLite's write lock and again just before the commit,
    as the JSON stores check it before and after their lock, so a writer that has stopped
    holding it commits nothing.
    """
    writer_lease.ensure_held()
    with write_transaction(connection()) as opened:
        yield opened
        writer_lease.ensure_held()


def schema_version(connection: sqlite3.Connection) -> int:
    """The schema version, `PRAGMA user_version`: 0 for a database the writer has not set up."""
    return int(connection.execute("PRAGMA user_version").fetchone()[0])


def upgrade(connection: sqlite3.Connection) -> None:
    """Apply the schema steps past the database's version. Call inside `write_transaction`.

    Raises :class:`StateDatabaseTooNew`, changing nothing, for a database a newer release wrote.
    """
    current = schema_version(connection)
    if current > SCHEMA_VERSION:
        raise StateDatabaseTooNew(
            f"The state database is at schema version {current}, written by a newer release, and this "
            f"release knows up to version {SCHEMA_VERSION}: run the newer release, or restore a backup taken before it"
        )
    for version in range(current, SCHEMA_VERSION):
        for statement in SCHEMA_STEPS[version]:
            connection.execute(statement)
    connection.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")


def utc_text(value: datetime) -> str:
    """*value* as UTC text of fixed precision, so timestamps in an indexed column sort as text.

    A naive value is taken as UTC, as the stores write them.
    """
    aware = value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
    return aware.replace(tzinfo=None).isoformat(timespec="microseconds") + "Z"
