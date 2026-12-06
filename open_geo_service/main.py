"""Open Geo Service -- Climate and earth observation data API for DHIS2."""

import asyncio
import logging
import os
import threading
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import asynccontextmanager
from typing import Any

from fastapi import Depends, FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from starlette.responses import Response
from starlette.routing import Route

import open_geo_service.startup  # noqa: F401  # pyright: ignore[reportUnusedImport]
from open_geo_service import config as api_config
from open_geo_service import read_only, storage, writer_lease
from open_geo_service.auth import account
from open_geo_service.auth import routes as auth_routes
from open_geo_service.auth.middleware import AccessMiddleware
from open_geo_service.auth.tokens import access_settings
from open_geo_service.automation import routes as automation_routes
from open_geo_service.data_registry import routes as data_source_routes
from open_geo_service.exports import routes as exports_routes
from open_geo_service.extents import routes as extent_routes
from open_geo_service.features import routes as feature_routes
from open_geo_service.ingestions import routes as ingestion_routes
from open_geo_service.jobs.service import get_job_service
from open_geo_service.mcp_server.endpoint import McpEndpoint
from open_geo_service.openeo import routes as openeo_routes
from open_geo_service.openeo.jobs import get_openeo_job_service
from open_geo_service.pipelines import routes as pipeline_routes
from open_geo_service.scheduler import routes as scheduler_routes
from open_geo_service.scheduler.service import get_scheduler_service
from open_geo_service.shared import urls
from open_geo_service.stac import routes as stac_routes
from open_geo_service.system import routes as system_routes
from open_geo_service.tables import routes as table_routes

logger = logging.getLogger(__name__)

# Hosted browser tools that read a Zarr store directly over HTTP. They are the reason a local
# instance needs any cross-origin story at all: each is a public page fetching a store that may
# be on localhost, which browsers gate behind the private/local network rules handled below.
DEFAULT_ZARR_BROWSER_ORIGINS = (
    "https://inspect.geozarr.org",
    # source-cooperative/zarr-viewer, the reference viewer for GeoZarr stores (CLIM-852).
    # Omitting it is a dead end an operator cannot diagnose: the viewer reports "your connection
    # looks slow or unstable" for what is actually a blocked cross-origin request.
    "https://source-cooperative.github.io",
)


def _zarr_browser_access_origins() -> set[str]:
    """Return allowlisted remote origins permitted to inspect local Zarr endpoints."""
    raw = os.getenv("GEOSERVICE_ZARR_BROWSER_ORIGINS", ",".join(DEFAULT_ZARR_BROWSER_ORIGINS))
    return {origin.strip() for origin in raw.split(",") if origin.strip()}


def _pna_trusted_origins() -> set[str]:
    """Return origins allowed to make Private Network Access requests.

    Defaults to the openEO editor and the Zarr inspector.  Override with the
    GEOSERVICE_PNA_ORIGINS environment variable (comma-separated).
    """
    default = "https://editor.openeo.org," + os.getenv(
        "GEOSERVICE_ZARR_BROWSER_ORIGINS", ",".join(DEFAULT_ZARR_BROWSER_ORIGINS)
    )
    raw = os.getenv("GEOSERVICE_PNA_ORIGINS", default)
    return {o.strip() for o in raw.split(",") if o.strip()}


def _append_vary_value(response: Response, value: str) -> None:
    """Append one token to the Vary header without clobbering existing values."""
    existing = response.headers.get("Vary")
    if existing is None:
        response.headers["Vary"] = value
        return

    values = [item.strip() for item in existing.split(",") if item.strip()]
    if value not in values:
        response.headers["Vary"] = ", ".join([*values, value])


# How often a writable instance runs the store collections rollbacks left pending. They come
# due an hour after the rollback, so this frees them within about 75 minutes.
_MAINTENANCE_INTERVAL_S = 15 * 60


async def _collect_pending_garbage_periodically() -> None:
    """Run due store collections in a worker thread, for as long as the app runs."""
    from open_geo_service.ingestions.services import collect_pending_garbage_everywhere

    while True:
        await asyncio.sleep(_MAINTENANCE_INTERVAL_S)
        try:
            await asyncio.to_thread(collect_pending_garbage_everywhere)
        except Exception:
            logger.exception("Pending store collections failed; retrying at the next interval")


async def _recover_pipeline_runs_periodically() -> None:
    """Retry what pipeline runs left open (bounded per run), for as long as the app runs."""
    from open_geo_service.pipelines.runner import recover_runs

    while True:
        await asyncio.sleep(_MAINTENANCE_INTERVAL_S)
        try:
            await asyncio.to_thread(recover_runs)
        except Exception:
            logger.exception("Pipeline run recovery failed; retrying at the next interval")


async def _replay_notifications_periodically() -> None:
    """Decide automation outcomes a process missed, and retry webhooks that were not accepted."""
    from open_geo_service.notifications import webhook

    while True:
        await asyncio.sleep(_MAINTENANCE_INTERVAL_S)
        try:
            await asyncio.to_thread(webhook.replay)
        except Exception:
            logger.exception("Notification replay failed; retrying at the next interval")


async def _refresh_derived_datasets_periodically() -> None:
    """Refresh derived datasets whose input updated while no process could, for as long as the app runs."""
    from open_geo_service.derivations.service import reconcile

    while True:
        await asyncio.sleep(_MAINTENANCE_INTERVAL_S)
        try:
            await asyncio.to_thread(reconcile)
        except Exception:
            logger.exception("Derived dataset reconciliation failed; retrying at the next interval")


# How often the writer retries a failed rewrite of the STAC catalog; between retries it lags the records.
_CATALOG_RETRY_INTERVAL_S = 60


async def _retry_catalog_periodically() -> None:
    """Rewrite the STAC catalog after a failed rewrite, for as long as the app runs, scheduler or not."""
    from open_geo_service.stac.catalog_files import retry_catalog_if_behind

    while True:
        await asyncio.sleep(_CATALOG_RETRY_INTERVAL_S)
        await asyncio.to_thread(retry_catalog_if_behind)  # logs its own failure


async def _warm_process_registry() -> None:
    """Load the openEO process implementations in a worker thread, once, at startup.

    Listing the processes imports xclim, openeo-processes-dask and the process plugins: about
    3 s on a laptop. Without this, whoever first opens `/processes` or runs a process graph
    waits for it. In the background it delays neither startup nor any request that does not
    need them.
    """
    from open_geo_service.openeo.processes import list_openeo_processes

    try:
        await asyncio.to_thread(list_openeo_processes)
    except Exception:
        logger.exception("Could not load the openEO processes at startup; they load on first use")


async def _measure_missing_statistics(stop: threading.Event) -> None:
    """Measure the stores that have no statistics yet, in a worker thread, once, at startup."""
    from open_geo_service.ingestions.services import measure_missing_statistics

    try:
        filled = await asyncio.to_thread(measure_missing_statistics, stop.is_set)
    except Exception:
        logger.exception("Could not measure missing dataset statistics; retrying at the next start")
        return
    if filled:
        logger.info("Measured statistics for %d dataset(s) that had none", filled)


@asynccontextmanager
async def _lifespan(_app: FastAPI) -> AsyncGenerator[None]:
    """Take the writer lease, or refuse every write if read-only, then run the services.

    Taken first, so a refused second writer starts nothing. A lease in a bucket is released once
    the services have stopped; job workers are stopped without waiting, and one still running is
    refused its next write. The lock in the data folder is kept until the process exits. A
    read-only process may run beside the writer on the same data folder, and never becomes the writer.
    """
    storage.backend_settings()  # a malformed `storage` block stops startup, not the first request
    if api_config.is_read_only():
        writer_lease.refuse_writes()
    else:
        writer_lease.ensure_held("server")
    try:
        async with _services():
            yield
    finally:
        # Here, not only at exit: on SIGTERM uvicorn ends the process by raising the signal
        # again after shutdown, so `atexit` never runs.
        writer_lease.release_buckets()


@asynccontextmanager
async def _services() -> AsyncGenerator[None]:
    """Run lightweight startup recovery hooks for the application lifecycle."""
    from open_geo_service.plugins_diagnostics import log_plugin_loading
    from open_geo_service.shared.compute import install_shared_dask_pool

    # Before anything starts, so a refused configuration leaves no pool or thread behind.
    access = access_settings()
    if access.on:
        tokens, providers = len(access.tokens), len(access.providers)
        logger.info("Authentication is on with %d named token(s) and %d OIDC provider(s)", tokens, providers)
    from open_geo_service.ingestions import access as dataset_access

    dataset_access.refuse_restrictions_without_authentication()
    log_plugin_loading()
    # Before any job is recovered, so no computation starts a dask pool of its own.
    install_shared_dask_pool()
    from open_geo_service.derivations import service as derivations
    from open_geo_service.notifications import webhook

    webhook.webhook_url()  # a malformed notifications block refuses startup
    api_config.get_snapshot_retention()  # so does a malformed retention, which would stop cleanup
    # After plugins load, so a recipe is checked against the workflows it will run.
    derivations.validate_recipes()
    # A malformed table schema or template refuses startup, naming its file, as a raster template
    # does through the recipes above; read on first use instead, it would fail every listing.
    from open_geo_service.tables.schemas import DEFAULT_SCHEMA, get_schema
    from open_geo_service.tables.templates import list_table_templates

    get_schema(DEFAULT_SCHEMA)  # reads every schema file, so a bad one is named on its own
    list_table_templates()
    maintenance: asyncio.Task[None] | None = None
    pipeline_recovery: asyncio.Task[None] | None = None
    notification_replay: asyncio.Task[None] | None = None
    derived_refresh: asyncio.Task[None] | None = None
    catalog_retry: asyncio.Task[None] | None = None
    from open_geo_service.migrate_layout import pending_migration

    if (reason := pending_migration()) is not None:
        message = (
            f"The data folder needs `python -m open_geo_service.migrate_layout`: {reason}. Records still "
            "name the old paths, while ingests and syncs write to catalog/. Stop every server on it and run it."
        )
        if not api_config.is_read_only():
            raise RuntimeError(message)
        logger.warning(message)
    if not api_config.is_read_only():
        # A read-only instance may share its data directory with a writing one, so it leaves
        # the stores alone.
        from open_geo_service.ingestions.services import (
            clean_up_interrupted_ingests,
            collect_pending_garbage_everywhere,
            reconcile_published_branches,
            remove_files_no_record_names,
        )

        try:
            clean_up_interrupted_ingests()
        except Exception:
            logger.exception("Could not clean up interrupted ingests; continuing startup")
        if os.environ.get(writer_lease.TAKE_OVER_ENV) == "1":
            # Set by a restore from a data_dir snapshot: the newest vector and table files are
            # ones no restored record names, and may be the only copy, so they stay until the
            # datasets are fetched again, for the next ordinary start to remove.
            logger.warning("Taking over the writer lease: files no record names are kept until the next start")
        else:
            try:
                remove_files_no_record_names()
            except Exception:
                logger.exception("Could not remove files left without a record; continuing startup")
        try:
            reconcile_published_branches()
        except Exception:
            logger.exception("Could not reconcile published branches; continuing startup")
        try:
            collect_pending_garbage_everywhere()
        except Exception:
            logger.exception("Could not run pending store collections; continuing startup")
        # Every document again: an upgrade, a changed template or public address changes them
        # without changing a record. Logged rather than raised, as a record write does, except
        # when the bucket may still let anyone read what it should not: the server does not start.
        from open_geo_service.stac.catalog_files import require_public_reads_closed, write_catalog_after_change

        write_catalog_after_change()
        require_public_reads_closed()
        maintenance = asyncio.create_task(_collect_pending_garbage_periodically())
        pipeline_recovery = asyncio.create_task(_recover_pipeline_runs_periodically())
        notification_replay = asyncio.create_task(_replay_notifications_periodically())
        derived_refresh = asyncio.create_task(_refresh_derived_datasets_periodically())
        catalog_retry = asyncio.create_task(_retry_catalog_periodically())
    job_service = get_job_service()
    # Recovery requeues and takes over jobs, which only the writer runs.
    if not api_config.is_read_only():
        job_service.recover_pending_jobs()
    openeo_service = get_openeo_job_service()
    from open_geo_service.jobs import dispatch
    from open_geo_service.pipelines import runner as pipeline_runner

    job_service.set_event_consumer(dispatch.consume)
    # A pipeline run persists the automation event of its final outcome on its own record.
    pipeline_runner.set_event_consumer(dispatch.consume)
    # An openEO job that publishes a managed dataset owns its update event; it reaches the
    # same consumers when the job finishes, and startup replay reads it from the job store.
    openeo_service.set_event_consumer(dispatch.consume)
    # Registered before openEO jobs are recovered, so a re-enqueued job that finishes during
    # recovery still reaches its pipeline run or derived dataset.
    from open_geo_service.openeo.schemas import OpenEOJobRecord

    def _job_finished(record: OpenEOJobRecord) -> None:
        pipeline_runner.on_job_finished(record)
        derivations.on_job_finished(record)

    openeo_service.set_finished_listener(_job_finished)
    if not api_config.is_read_only():
        openeo_service.recover_pending_jobs()
        try:
            # A job whose last attempt failed after its commit still owes that publication's event.
            openeo_service.reconcile_publications()
        except Exception:
            logger.exception("openEO publication reconciliation failed; continuing startup")
    try:
        pipeline_runner.reconcile()
    except Exception:
        logger.exception("Pipeline run reconciliation failed; continuing startup")
    try:
        derivations.reconcile()
    except Exception:
        logger.exception("Derived dataset reconciliation failed; continuing startup")
    try:
        webhook.replay()
    except Exception:
        logger.exception("Notification replay failed; continuing startup")
    scheduler_service = get_scheduler_service()
    scheduler_service.start()
    process_registry = asyncio.create_task(_warm_process_registry())
    # Writes records, so not on a read-only instance, which may share a writer's data directory.
    statistics_stop = threading.Event()
    statistics = (
        None if api_config.is_read_only() else asyncio.create_task(_measure_missing_statistics(statistics_stop))
    )
    try:
        yield
    finally:
        # Cancelling would only stop the wait: the imports carry on in their worker thread, and
        # the interpreter waits for that thread at exit anyway. Let a warm-up still in progress
        # finish here, so nothing of it runs after shutdown. It costs time only when the server
        # stops within seconds of starting.
        await process_registry
        # The same, but the backfill can take minutes, so it is told to stop and only the store
        # it is measuring is finished.
        statistics_stop.set()
        if statistics is not None:
            await statistics
        if maintenance is not None:
            maintenance.cancel()
        if pipeline_recovery is not None:
            pipeline_recovery.cancel()
        if notification_replay is not None:
            notification_replay.cancel()
        if derived_refresh is not None:
            derived_refresh.cancel()
        if catalog_retry is not None:
            catalog_retry.cancel()
        job_service.set_event_consumer(None)
        pipeline_runner.set_event_consumer(None)
        openeo_service.set_event_consumer(None)
        # A job finishing from here on is reconciled at the next start.
        openeo_service.set_finished_listener(None)
        scheduler_service.shutdown()
        job_service.shutdown()
        openeo_service.shutdown()


def create_app() -> FastAPI:
    """Create and configure the Open Geo Service FastAPI application.

    This is the public entry point for embedding the API in a larger application:

        from open_geo_service.main import create_app
        app = create_app()
    """
    # `root_path` from the environment here rather than only in `cli.py`, so a deployment
    # prefix applies under `make run` and bare uvicorn as well as the `geoservice` entry
    # point. Reading the base URL once at boot surfaces an unusable value in the startup log,
    # instead of on the first request that builds a link.
    _app = FastAPI(lifespan=_lifespan, root_path=urls.configured_root_path())
    urls.configured_base()
    _app.add_middleware(urls.RelativeSlashRedirects)

    # Registered *before* CORS so it ends up innermost: Starlette applies the most recently
    # added middleware outermost, so CORS wraps this and a 401 or 403 still carries the headers
    # a browser needs in order to read it, rather than surfacing as an opaque network error.
    _app.add_middleware(AccessMiddleware)

    _app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_credentials=False,
        allow_methods=["*"],
        allow_headers=["*"],
        # What a browser reading a file by range (a PMTiles archive, a GeoParquet footer, a Zarr
        # chunk) needs to see from another origin. Without these a cross-origin script gets the
        # body but not `Content-Range` or `ETag`, so it cannot place the bytes or tell a changed
        # file from the one it started reading.
        expose_headers=["Content-Type", "Content-Length", "Content-Range", "Accept-Ranges", "ETag"],
    )

    @_app.middleware("http")
    async def add_browser_access_headers(
        request: Request,
        call_next: Callable[[Request], Awaitable[Response]],
    ) -> Response:
        """Handle private/local network preflights and Zarr browser CORS headers.

        Browsers gate a public-origin page (editor.openeo.org, a hosted Zarr viewer) fetching a
        localhost resource, and the server has to opt in. Chrome has shipped two spellings of
        that opt-in as the spec evolved — the older Private Network Access
        (``Access-Control-Request/Allow-Private-Network``) and the newer Local Network Access
        (``...-Local-Network-Access``) — so both are answered here rather than betting on one.

        A server header is necessary but, on current Chrome, no longer sufficient: reaching the
        loopback address space also needs a user permission grant, refused by default. When that
        is what blocks a request the console says "Permission was denied for this request to
        access the `loopback` address space" — distinct from a missing-header CORS failure, and
        not something the server can fix. See docs/zarr_and_geozarr.md.
        """
        origin = request.headers.get("origin")
        is_pna_preflight = (
            request.method == "OPTIONS"
            and (
                request.headers.get("access-control-request-private-network") == "true"
                or request.headers.get("access-control-request-local-network-access") == "true"
            )
            and origin is not None
        )

        # Short-circuit PNA preflight for trusted origins (openEO editor, Zarr inspectors).
        if is_pna_preflight and origin in _pna_trusted_origins():
            response = Response(status_code=200)
            response.headers["Access-Control-Allow-Origin"] = str(origin)
            response.headers["Access-Control-Allow-Private-Network"] = "true"
            response.headers["Access-Control-Allow-Local-Network-Access"] = "true"
            response.headers["Access-Control-Allow-Methods"] = request.headers.get(
                "access-control-request-method", "GET, POST, OPTIONS"
            )
            response.headers["Access-Control-Allow-Headers"] = request.headers.get(
                "access-control-request-headers", "*"
            )
            response.headers["Vary"] = "Origin"
            return response

        response = await call_next(request)

        # Extra CORS + PNA headers for Zarr inspector origins on /zarr paths.
        allowed_zarr_origin = origin if origin in _zarr_browser_access_origins() else None
        path = urls.route_path(request)
        if allowed_zarr_origin and (path == "/zarr" or path.startswith("/zarr/")):
            response.headers["Access-Control-Allow-Origin"] = allowed_zarr_origin
            _append_vary_value(response, "Origin")
            response.headers.setdefault("Access-Control-Allow-Methods", "GET, HEAD, OPTIONS")
            response.headers.setdefault(
                "Access-Control-Allow-Headers",
                request.headers.get("access-control-request-headers", "*"),
            )
            response.headers["Access-Control-Allow-Private-Network"] = "true"
            response.headers["Access-Control-Allow-Local-Network-Access"] = "true"

        return response

    # Every route that names a dataset in its path refuses one the caller may not read (CLIM-1482).
    from open_geo_service.ingestions import access as dataset_access

    check = [Depends(dataset_access.readable_path_dataset)]
    _app.include_router(system_routes.router, tags=["System"])
    _app.include_router(auth_routes.router, tags=["System"])
    _app.include_router(account.router)
    _app.include_router(openeo_routes.capabilities_router, tags=["openEO"])
    _app.include_router(stac_routes.router, prefix="/stac", tags=["STAC"])
    _app.include_router(openeo_routes.collections_router, prefix="/collections", tags=["openEO"], dependencies=check)
    _app.include_router(openeo_routes.jobs_router, prefix="/jobs", tags=["openEO"])
    _app.include_router(openeo_routes.udp_router, prefix="/process_graphs", tags=["openEO"])
    _app.include_router(openeo_routes.result_router, prefix="/result", tags=["openEO"])
    _app.include_router(extent_routes.router, prefix="/extent", tags=["Extent"])
    _app.include_router(feature_routes.router, prefix="/features", tags=["Features"], dependencies=check)
    _app.include_router(table_routes.router, prefix="/tables", tags=["Tables"], dependencies=check)
    _app.include_router(data_source_routes.router, prefix="/data-sources", tags=["Data sources"])
    _app.include_router(ingestion_routes.datasets_router, prefix="/datasets", tags=["Datasets"], dependencies=check)
    _app.include_router(ingestion_routes.ingestions_router, prefix="/ingestions", tags=["Ingestions"])
    _app.include_router(ingestion_routes.zarr_router, prefix="/zarr", tags=["Zarr"], dependencies=check)
    _app.include_router(ingestion_routes.icechunk_router, prefix="/icechunk", tags=["Icechunk"], dependencies=check)
    _app.include_router(ingestion_routes.sync_router, prefix="/sync", tags=["Sync"])
    _app.include_router(scheduler_routes.router, prefix="/schedules", tags=["Schedules"])
    _app.include_router(openeo_routes.processes_router, prefix="/processes", tags=["openEO"])
    _app.include_router(exports_routes.router, prefix="/exports", tags=["Exports"])
    _app.include_router(pipeline_routes.router, prefix="/pipelines", tags=["Pipelines"])
    _app.include_router(automation_routes.router, prefix="/automation", tags=["Automation"])
    # MCP streamable HTTP (CLIM-851): POST carries requests, GET and DELETE are part of the
    # transport. Answers 404 unless `mcp: true` in the instance config.
    _app.router.routes.append(
        Route("/mcp", endpoint=McpEndpoint(), methods=["GET", "POST", "DELETE"], include_in_schema=False)
    )

    generate_openapi = _app.openapi

    def openapi() -> dict[str, Any]:
        """FastAPI's document, with the operations read-only mode refuses marked once."""
        if _app.openapi_schema is None:
            _app.openapi_schema = read_only.mark_closed_operations(generate_openapi())
        return _app.openapi_schema

    _app.openapi = openapi  # type: ignore[method-assign]
    return _app


app = create_app()
