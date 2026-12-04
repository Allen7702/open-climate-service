# SQLite for operational state

**Status:** planned, in CLIM-927 (the database and the move) and CLIM-1329 (dataset records and
lookups). Until it ships, Open Geo Service keeps this state in the JSON files described in
[Data folder layout](data_folder_layout.md).

Open Geo Service will keep all its operational state in one SQLite database,
`<data_dir>/state.sqlite3`, instead of eleven separate files. A write then changes only the rows
it touches, and writes that today span two files, such as a delivery reservation and its job,
become one transaction. It ships in one release: on its first start, the new writer imports the
old files, and the API does not change.

## Why

Each store is one JSON file today. Every read parses the whole file, and every write rewrites it
under a lock file (`shared/persistence.atomic_json`). Writes are already atomic, and schedule
results already survive a restart (CLIM-1490). Four problems remain:

1. **Writes grow with history.** A job's progress report rewrites every job in `jobs/jobs.json`
   (`jobs/store.py`), and job history is never pruned.
2. **Reads parse everything.** Looking up one dataset parses every record. The chunk routes stay
   fast only through a cache (CLIM-1748).
3. **No change spans two stores.** An export delivery reserves a job id in one file and creates
   the job in another, so it needs recovery code for a crash in between
   (`exports/reservations.py`). A pipeline run and its openEO job are written the same way, with
   `recover_runs` for the gap (`pipelines/runner.py`). Deleting a schedule leaves its last result
   behind in another file.
4. **Queries are written by hand:** jobs by owner or status, and the newest published record of
   a dataset.

The files are small today, 15 to 64 KB on a development instance. The cost shows on a hosted
instance with months of history (CLIM-1932), and the first step of the plan measures it.

## Goals

- A job's progress write costs the same with 10 jobs as with 1,000.
- Looking up a dataset is an indexed query.
- A delivery reservation and its job, and a schedule and its last result, are each written in one
  transaction. A pipeline run and its job may follow (see [Plan](#plan)).
- A read-only server on the same machine keeps reading while the writer writes (CLIM-1329).
- An existing instance upgrades without downloading data, and keeps its dataset ids, URLs, jobs
  and reader policies.

Out of scope:

- a database shared across machines (CLIM-1583);
- keeping the catalog's rebuild state across a restart;
- job-to-dataset relations;
- backups beyond a snapshot of the writer's volume, or copying `data_dir` with the writer stopped.

## Design

All operational state moves into the database, whether the service writes it or people write it
through the API or the web interface. Files remain for data, configuration, locks and working
space.

### Tables

Each row keeps the record as its Pydantic model stores it today, so the same model goes in and
comes out. The columns a query needs are copied out of the record in the same write. Their
timestamps are UTC at a fixed precision, so they sort as text.

| Table | Key | Indexed | Replaces |
| --- | --- | --- | --- |
| `records` | `artifact_id` | `dataset_id`, `seq` (tie-breaker), `published`, `created_at` | `artifacts/records.json` |
| `dataset_access` | `dataset_id` | | `artifacts/access.json` |
| `jobs` | `job_id` | `seq`, `status`, `created_at` | `jobs/jobs.json` |
| `openeo_jobs` | `job_id` | `seq`, `owner`, `status`, `created_at` | `openeo_jobs/jobs.json` |
| `pipelines` | pipeline id | | `pipelines/<id>.json` |
| `process_graphs` | process graph id | `seq`, `owner` | `process_graphs/process_graphs.json` |
| `schedules` | `dataset_id` | | `schedules.json` |
| `schedule_results` | `dataset_id`, referencing `schedules` | | `schedule_results.json`, its results |
| `schedule_clock` | one row | | `schedule_results.json`, its heartbeat |
| `notification_state` | one row | | `notifications.json` |
| `delivery_reservations` | idempotency key | `delivery_job_id`, unique | `exports/delivery_reservations.json` |
| `gc_pending` | `dataset_id` | | `gc-pending/<id>` |
| `state_meta` | name | | nothing: the import's receipt (when, and the records digest) |

- Nested state stays inside its record, as today: a job's events and checkpoints, and a
  pipeline's runs, validation and checkpoint. A pipeline keeps only its newest runs.
- `dataset_access` is independent of the artifact rows, so a dataset can be restricted before its
  first ingestion and keeps its policy when its artifacts are recreated (see
  [Private data](authentication.md#private-data)).
- `seq` keeps the order the files listed their entries in, which listings show. SQLite's own row
  ids cannot carry it, as a `VACUUM` may renumber them.
- A schedule's last result is keyed by its dataset and references the schedule, so deleting the
  schedule deletes its result in the same statement (`PRAGMA foreign_keys=ON` on every
  connection). The import leaves out results whose schedule is already gone.
- A delivery reservation names one job, and no two name the same one. It has no foreign key to
  `jobs`, as the reservation is written before its job.
- `gc_pending` holds the time from which a raster store's unreachable data may be collected. It
  is written after the rollback or replacement that left the data, under the store's write lock,
  as the marker file is today.
- Pipelines, process graphs and schedules are more than definitions. The runner writes a
  pipeline's runs and automation state. Any signed-in person stores process graphs, and every
  openEO execution reads them. A schedule belongs with its results. Setting schedules up by
  preparing `schedules.json` gives way to the `/schedules/sync` API.

### What stays as files

| Kind | What | Where |
| --- | --- | --- |
| Data | Datasets and their STAC catalog | `catalog/`, on disk or in a bucket |
| Data | Job result files and export manifests | `jobs/<id>/results/`; may move to the bucket later (CLIM-1327) |
| Configuration | `geoservice.yaml`, `.env`, plugins, dataset templates | outside `data_dir` |
| Locks | The writer lease, and one lock per derived dataset and per active delivery | `writer.lock`, `writer.json`, `derivations/`, `exports/active/` |
| Working space | Files being written, and cached source downloads | `tmp/`, `cache/` |

Job results stay files because they are bulk data, from megabytes to gigabytes. In SQLite, a
large result would hold the writer's transaction for its whole write, and serving a
`result.zarr` would take a blob query per chunk.

### Writer and readers

There is one writer, as today. It opens the database read-write, creates the schema, and checks
the writer lease before each write. A write is one short `BEGIN IMMEDIATE` transaction, with no
network or compute work inside it, on connections with `synchronous=FULL` and a busy timeout.

The code uses Python's `sqlite3` and no ORM. Each store's SQL stays in its module. The
connection settings and the numbered schema steps, tracked in `PRAGMA user_version`, live in one
shared module.

The database runs in WAL mode, so readers keep reading during a commit. The writer creates the
database and its `-wal` and `-shm` files. A read-only server opens it with `mode=ro` and creates
no tables or state. It may create those two files if they are missing. If it cannot, for example
on a read-only mount while the writer is stopped, it fails readiness and says why. The database
is never opened over NFS or EFS, where SQLite's locking is unreliable.

### On a cloud instance

With `catalog/` in a bucket, the database stays in `data_dir` on the writer's persistent block
volume (EBS, or a Kubernetes persistent volume with one replica), never in the bucket. On EC2
that is an EBS volume holding all of `data_dir`, not the instance store, which is lost when the
instance stops. Read-only servers on other machines have no database to read (CLIM-1583), so the
writer serves every read itself. Reads therefore use their own connections, not the writer's, so
a request is not held behind a job's write.

The writer's volume is backed up with snapshots (see the
[instance guide](instance_guide.md)). A block snapshot is safe while the writer runs: it captures
the database and its `-wal` file at one instant, and SQLite recovers it as after a power cut. A
file copy of a live database is not, so copy `data_dir` only with the writer stopped, or use
`sqlite3 .backup`.

## What must not change

These are the behaviours a rewrite of the stores is most likely to break. Each gets a test
through the routes and services, not through the store functions.

1. A raster's Icechunk `main` moves before its record, and startup reconciles the two.
2. A vector or table file is written before its record, and a replaced file stays for a minute.
3. Every record write rewrites the catalog before it returns, outside the SQL transaction.
4. The newest published record can differ from the newest record, and ties go by `seq`.
5. openEO job fields that HTTP responses leave out are still stored: the publication intent, the
   cancellation gate, the commit marker and the retry times.
6. Create refuses a duplicate id, upsert replaces, and mutate raises for an unknown id. A
   replaced process graph keeps its owner, and a pipeline edit names the revision it read.
   Artifact paths are imported as stored.
7. A job's outcome and its events commit together and are dispatched after the commit. Event ids
   and replay order do not change.
8. Dataset access follows [Private data](authentication.md#private-data):
    - protected reads return `401` or `403`;
    - jobs and held results are checked against the current policies;
    - the instance does not start without authentication while any dataset is restricted.

## Moving an existing instance

Stop the old server, and copy `data_dir` if you want a way back.

On its first start, the new writer imports all eleven stores in one transaction, before it
serves requests or recovers jobs. A file that fails validation stops startup and names the file.
An absent file is an empty store. The same transaction sets `PRAGMA user_version` to 1, and
stores the digest of `artifacts/records.json` for the bucket lease.

The imported files are then renamed `<name>.imported`, and the writer writes `state.initialized`
beside the database, as it also does when it creates one for a new instance. That marker says the
instance has a database, so keep it.

At each start, the writer checks these rows in order:

| `state.sqlite3` | `state.initialized` | Old files | The writer |
| --- | --- | --- | --- |
| older version | any | any | upgrades it, then opens it |
| this release's version | any | any | opens it and never imports again |
| newer version | any | any | refuses to start: a newer release wrote it, and its version is left as it is |
| missing, or version 0 | present | any | refuses to start: restore the database, or roll back. Remove the marker only to start again with no state |
| missing, or version 0 | absent | present | imports them. Version 0 is an import that was interrupted and rolled back |
| missing | absent | absent | creates an empty database |

A read-only server reads only a database at this release's version, and fails readiness otherwise.

Rolling back depends on whether the new writer has written anything since the move:

- **Before its first write:** run the previous release, rename the files back, and remove
  `state.sqlite3` and `state.initialized`, so a later start of the new release imports again. With
  a bucket, also delete `writer.json` under its prefix, then start the previous release once with
  `GEOSERVICE_TAKE_OVER_WRITER_LEASE=1`: the new writer released the lease with its SQLite digest,
  which the previous release cannot match, and a catalog with no lease needs the setting.
- **After it:** with `catalog/` on disk, restore the copy of `data_dir`, which loses everything
  written since. With a bucket, the bucket has moved on, including mutable Icechunk metadata, so
  fix forward instead.

The release note says so.

## Bucket writer lease

With `catalog/` in a bucket, the writer lease hands the next writer a digest of the records
([One writer per instance](instance_guide.md)). A known mismatch refuses startup, even when
takeover is asked.

Today the digest is the SHA-256 of `artifacts/records.json`. After the move, it comes from one
SQLite snapshot, as canonical JSON: the records in `seq` order, then the access policies in
dataset id order. The policies are included because a writer with different policies would
publish the catalog without their restriction marks.

If the writer crashes between the import commit and its first lease release, the bucket still
holds the old digest. So at startup, before reconciliation or cleanup, the writer accepts either
its own digest or the import digest it stored. A database restored from just after the import is
still refused once any SQLite writer has released the lease.

On `docker stop` or a Kubernetes pod stop (SIGTERM), the writer refuses new writes, waits up to
5 s for its bucket writes in flight, then releases the lease. If they have not finished, it
leaves the lease unreleased, and the next start needs the takeover setting. It closes the
database only after the release. A writer started on an empty volume, such as a pod whose volume
was not mounted, creates an empty database; the lease refuses it, because its digest differs from
the released one, and the catalog is left alone.

This covers a clean stop only. A writer that crashed or was killed released nothing, so its
next start still needs the takeover setting until CLIM-2082.

## Plan

1. **Database layer.** The shared module and the import, tested on legacy fixtures. Measure a
   job's progress write with 1,000 jobs on JSON, as the baseline.
2. **Store adapters**, one per store, behind today's interfaces. Steps 1 and 2 can merge unused.
3. **The switch.** This step covers:
    - the startup rules, the import and the lease handoff;
    - a delivery reservation and its job, and a schedule and its last result, each in one
      transaction, keeping reserved ids;
    - optionally, a pipeline run's job and its outcome in one transaction, if that simplifies
      `recover_runs`. The job starts after the commit, so its deterministic id and the recovery
      stay for failures while it starts;
    - the data folder and scheduled sync docs, and the release note.

    Then run ingest, sync, a batch job, a pipeline run and a restart, locally and on a bucket with
    the hosted S3 tests, and repeat the measurement.
4. **Indexed dataset lookups.** Retire the CLIM-1748 cache once chunk reads match its baseline.

## Acceptance

- [ ] A write killed part way leaves the previous state readable, on Windows too.
- [ ] A job's progress write costs the same with 10 jobs as with 1,000. Listing a few hundred
  datasets is a query.
- [ ] A read-only server reads while the writer writes. On a read-only mount with the writer
  stopped, it fails readiness with a clear reason.
- [ ] An existing instance upgrades without downloading data, and keeps its datasets, ids, URLs,
  jobs and policies.
- [ ] An interrupted import is retried at the next start. After the commit, an emptied table
  brings no legacy records back. A missing database with `.imported` files present refuses to
  start.
- [ ] A policy set before ingestion survives the cutover, a sync and a republish. Readers keep
  access, and denied users stay denied.
- [ ] A crash between the import commit and the first lease release is recovered. A stale
  database with matching archived JSON is refused before S3 cleanup.
- [ ] On a bucket, a writer stopped with SIGTERM restarts on its volume without the takeover
  setting and no bucket write lands after its release, a writer on an empty volume is refused,
  and a volume snapshot taken during a write restores with the instance guide's steps.
- [ ] Chunk reads match the CLIM-1748 baseline before its cache is retired.

## Alternatives considered

| Choice | Turned down | Chosen | Why |
| --- | --- | --- | --- |
| Scope | Three stores first, the rest later | All eleven in one release | Three stores keep a delivery reservation and its job apart, and leave a second migration to come. |
| Journal | Rollback journal (`DELETE` mode), so readers need no WAL files | WAL on a local volume | In `DELETE` mode, a commit blocks readers, and a crashed writer's hot journal blocks a read-only server. |
| Migration | An offline command with a dry run, a cutover marker, a SQLite backup and S3 version inventories | Import on first start, with `user_version` as the receipt | There is no backward-compatibility promise yet, the stores are small, and a copy of `data_dir` gives the same way back. |

## Follow-ups

- Pruning job history, and after how long. It does not block this: once a progress write no
  longer grows with history, pruning is about the database's size, not write cost.
