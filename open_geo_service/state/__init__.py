"""Open Geo Service's operational state in one SQLite database (docs/sqlite_for_operational_storage.md).

`db` opens the database and holds its schema; `migrate` decides at the writer's start whether to
open it, create it, import the files it replaces, or refuse.
"""
