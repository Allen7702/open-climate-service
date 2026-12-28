"""Routes for EO ingestion, datasets, and sync operations."""

from typing import Any

from fastapi import APIRouter, Header, HTTPException, Request
from fastapi.responses import FileResponse
from starlette.responses import Response

from open_geo_service import storage
from open_geo_service.extents.services import get_extent_or_404
from open_geo_service.ingestions import access, deletion, services
from open_geo_service.ingestions.access_policy import DatasetAccess
from open_geo_service.ingestions.ingest_range import ensure_not_shortened, ensure_start_given
from open_geo_service.ingestions.job_submission import INGESTION_JOB_HREF_BASE, prefers_async, submit_sync_job
from open_geo_service.ingestions.schemas import (
    CreateIngestionRequest,
    DatasetDetailRecord,
    DatasetListResponse,
    IngestionListResponse,
    IngestionResponse,
    SyncDatasetRequest,
    SyncDetail,
    SyncResponse,
)
from open_geo_service.jobs.models import JobLink, JobRecord
from open_geo_service.jobs.service import get_job_service
from open_geo_service.shared.api_errors import error_responses
from open_geo_service.shared.urls import mount_prefix
from open_geo_service.stac import bucket_reads
from open_geo_service.storage import bucket_policy, layout
from open_geo_service.storage.read_credentials import CredentialsNotIssued, S3ReadCredentials

ingestions_router = APIRouter()
datasets_router = APIRouter()
sync_router = APIRouter()


def _with_ingestion_job_self_link(record: JobRecord) -> JobRecord:
    self_link = JobLink(href=f"{INGESTION_JOB_HREF_BASE}/{record.job_id}", rel="self", title="Job detail")
    other_links = [link for link in record.links if link.rel != "self"]
    return record.model_copy(update={"links": [self_link, *other_links]})


@ingestions_router.get("/jobs/{job_id}", response_model=JobRecord)
def get_ingestion_job(job_id: str) -> JobRecord:
    """Return the status of an async ingestion or sync job, to whoever may read the dataset it writes."""
    from open_geo_service.jobs import store

    record = store.get_job_record(job_id)
    if record is None:
        raise HTTPException(status_code=404, detail=f"Job '{job_id}' not found")
    if isinstance(dataset_id := record.request.get("dataset_id"), str):
        access.require_readable(dataset_id)
    return _with_ingestion_job_self_link(record)


@ingestions_router.delete("/jobs/{job_id}", response_model=JobRecord, status_code=202)
def cancel_ingestion_job(job_id: str) -> JobRecord:
    """Request cooperative cancellation for an async ingestion or sync job."""
    record = get_job_service().request_cancellation(job_id)
    return _with_ingestion_job_self_link(record)


def _ingestable_template_or_404(dataset_id: str) -> dict[str, Any]:
    from open_geo_service.tables.templates import table_template_is_hidden

    template = services.get_ingestable_template(dataset_id)
    if template is None and table_template_is_hidden(dataset_id):
        raise HTTPException(
            status_code=409,
            detail=f"'{dataset_id}' is declared as a table and as a raster or vector data source; rename one of them",
        )
    if template is None:
        raise HTTPException(status_code=404, detail=f"Data source '{dataset_id}' not found")
    services.ensure_ingestable(template)
    return template


@ingestions_router.post("")
def create_ingestion(
    request: CreateIngestionRequest,
    http_request: Request,
    response: Response,
    prefer: str | None = Header(default=None),
) -> IngestionResponse:
    """Create or update a managed dataset from a data source and the configured extent.

    Pass ``Prefer: respond-async`` to queue the ingestion as a background job and
    return immediately with 202 + ``Location: /ingestions/jobs/{id}``. Each ``Location`` is a path
    under this instance, carrying any mount prefix it is served under.

    A derived data source (one whose template holds a recipe) is computed by its workflow as
    an openEO batch job, so it always answers 202 + ``Location: /jobs/{id}``, an openEO job
    rather than an ingestion job. It is computed over its whole range and replaces the dataset,
    so it takes no ``start``, ``end`` or ``overwrite``.
    """
    template = services.get_ingestable_template(request.dataset_id)
    if template is not None:
        derivation = services.start_derivation(
            template, start=request.start, end=request.end, overwrite=request.overwrite, publish=request.publish
        )
        if derivation is not None:
            response.status_code = 202
            response.headers["Location"] = f"{mount_prefix(http_request)}/jobs/{derivation.id}"
            return IngestionResponse(ingestion_id=derivation.id, status=derivation.status.value, dataset=None)
    if prefers_async(prefer):
        # Refuse here, not in the worker. Everything past `submit_callable_job` is reported
        # through the job record, so a non-ingestable template would be accepted with 202 and
        # then fail — logging a traceback for what is a client mistake, and hiding the reason
        # from the response that was supposed to carry it (CLIM-912).
        template = _ingestable_template_or_404(request.dataset_id)
        ensure_start_given(template, request.start)
        ensure_not_shortened(template, request.start, request.end, overwrite=request.overwrite)
        get_extent_or_404()

        from open_geo_service.ingestions.processes import execute_ingestion
        from open_geo_service.jobs.service import get_job_service

        job = get_job_service().submit_callable_job(
            func=execute_ingestion,
            label="ingestion",
            request=request.model_dump(),
            job_href_base=INGESTION_JOB_HREF_BASE,
        )
        response.status_code = 202
        response.headers["Location"] = f"{mount_prefix(http_request)}{INGESTION_JOB_HREF_BASE}/{job.job_id}"
        return IngestionResponse(ingestion_id=job.job_id, status=job.status, dataset=None)
    from open_geo_service.ingestions.processes import ingest_dataset, record_inline_update

    dataset = _ingestable_template_or_404(request.dataset_id)
    ensure_start_given(dataset, request.start)
    ensure_not_shortened(dataset, request.start, request.end, overwrite=request.overwrite)
    get_extent_or_404()  # refuse before any work, as the async branch does
    artifact, events = ingest_dataset(
        dataset=dataset,
        start=request.start,
        end=request.end,
        overwrite=request.overwrite,
        publish=request.publish,
    )
    result = IngestionResponse(
        ingestion_id=artifact.artifact_id,
        status="completed",
        dataset=services.get_dataset_summary_for_artifact_or_404(artifact.artifact_id),
    )
    # Inline ingestion has no job, so its update is recorded as one for automation to see.
    record_inline_update(
        label="ingestion", request=request.model_dump(), result=result.model_dump(mode="json"), events=events
    )
    return result


@ingestions_router.get("", response_model=IngestionListResponse)
def list_ingestions() -> IngestionListResponse:
    """List ingestion run records for operational and admin use."""
    return services.list_ingestions()


@ingestions_router.get("/{ingestion_id}", response_model=IngestionResponse)
def get_ingestion(ingestion_id: str) -> IngestionResponse:
    """Return the managed dataset view created for a given ingestion."""
    return services.get_ingestion_or_404(ingestion_id)


# GET and HEAD alike: a STAC collection links to these, and a link checker sends HEAD. HEAD is
# kept out of the OpenAPI schema so each operation is listed once.
@datasets_router.get("", response_model=DatasetListResponse)
@datasets_router.head("", response_model=DatasetListResponse, include_in_schema=False)
def list_datasets() -> DatasetListResponse:
    """List managed datasets."""
    return services.list_datasets()


@datasets_router.get("/{dataset_id}", response_model=DatasetDetailRecord)
@datasets_router.head("/{dataset_id}", response_model=DatasetDetailRecord, include_in_schema=False)
def get_dataset(dataset_id: str) -> DatasetDetailRecord:
    """Get managed dataset metadata and available versions."""
    return services.get_dataset_or_404(dataset_id)


@datasets_router.get("/{dataset_id}/access", response_model=DatasetAccess)
def get_dataset_access(dataset_id: str) -> DatasetAccess:
    """Who may read the dataset: everyone the instance lets read, or only its named readers. Operators only."""
    return access.policy(dataset_id)


@datasets_router.put("/{dataset_id}/access", response_model=DatasetAccess)
def set_dataset_access(dataset_id: str, body: DatasetAccess) -> DatasetAccess:
    """Restrict the dataset to operators and named readers, or lift the restriction. Operators only.

    Allowed on a dataset id nothing has been ingested or published to yet, so sensitive data is
    restricted before its first version exists. The policy holds for every later version of the
    dataset (`docs/security/restricting-data-access.md`, "Private data"). Refused with 409 while authentication is
    off, when it would admit everyone. 503 when the policy is saved but the bucket may still let
    anyone read the dataset (`storage.public_reads`); GeoService keeps trying to close it.
    """
    try:
        return access.set_policy(dataset_id, body)
    except access.AccessRefused as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except bucket_policy.PublicReadsNotClosed as exc:
        raise HTTPException(
            status_code=503, detail=f"The policy is saved, but the bucket may still let anyone read it: {exc}"
        ) from exc


@datasets_router.delete("/{dataset_id}", status_code=204, responses=error_responses(403, 404, 409, 503))
def delete_dataset(dataset_id: str) -> Response:
    """Delete every version of the dataset, its files and its sync schedule. Operators only.

    Refused with 409 while an ingest, sync, refresh or openEO job writes it, or while a pipeline
    or a derived dataset's recipe uses it; the detail names each, to change or delete first.
    Its access restriction stays, for data ingested again under the same id. 503 when the
    dataset is deleted but some files remain; deleting it again or a restart removes them.
    """
    try:
        deletion.delete_dataset(dataset_id)
    except LookupError as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except deletion.DatasetInUse as exc:
        raise HTTPException(status_code=409, detail=str(exc)) from exc
    except deletion.DeleteUnfinished as exc:
        raise HTTPException(status_code=503, detail=str(exc)) from exc
    return Response(status_code=204)


@datasets_router.get("/{dataset_id}/thumbnail.png", response_class=FileResponse)
@datasets_router.head("/{dataset_id}/thumbnail.png", response_class=FileResponse, include_in_schema=False)
def get_dataset_thumbnail(dataset_id: str) -> Response:
    """Serve a dataset's thumbnail, the image its STAC collection points at.

    404 only when no thumbnail has ever been produced: a dataset not yet ingested, or a first
    render that failed or found nothing to draw. It is a "no preview" answer rather than a
    server fault. A later run that fails to render, or whose chosen slice is entirely missing,
    leaves the previous image in place, so a 200 here can be a run or more stale — see
    `write_dataset_thumbnail`. The STAC collection only advertises the asset when the file is
    there, so a client following a published href does not meet the 404.
    """
    artifact = services.get_latest_artifact_for_dataset_or_404(dataset_id)
    path = layout.find_thumbnail(artifact.format, dataset_id)
    if path is None:
        raise HTTPException(status_code=404, detail=f"No thumbnail for dataset '{dataset_id}'")
    return storage.file_response(path, media_type="image/png")


@datasets_router.get("/{dataset_id}/credentials", response_model=S3ReadCredentials)
def get_dataset_credentials(dataset_id: str, response: Response) -> S3ReadCredentials:
    """Temporary credentials that read the dataset's folder straight from the bucket, for 30 minutes.

    For a reader the dataset's access allows, as every read of it is (`docs/security/authentication.md`,
    "Private data"); the bucket then refuses anything outside the folder, and any write. A
    restricted dataset's collection links here, and its assets name their files in the bucket.
    404 for a dataset not published, one anyone may read without signing in, or on an instance that
    issues none (`storage.read_role`): read the dataset through GeoService there. 503 when the
    provider does not issue one.
    """
    issuer = storage.read_credential_issuer()
    if issuer is None:
        raise HTTPException(404, "This instance issues no bucket credentials; read the dataset through GeoService")
    # Only a published dataset, whose collection links here and whose folder `/stac` serves.
    artifact = services.stac_eligible_artifact(dataset_id)
    if artifact is None:
        raise HTTPException(404, f"Dataset '{dataset_id}' is not published")
    if bucket_reads.readable_by_anyone(dataset_id):
        # Its collection does not link here: anyone reads it through GeoService or a public bucket.
        raise HTTPException(404, f"Dataset '{dataset_id}' needs no sign-in, so no bucket credentials")
    folder = storage.key(layout.dataset_dir(layout.kind_of(artifact.format), dataset_id))
    reader = access.current_reader()
    try:
        issued = issuer.issue(folder, reader.id if reader is not None else "instance")
    except CredentialsNotIssued as exc:
        raise HTTPException(
            503, f"The bucket issued no credentials; read the dataset through GeoService: {exc}"
        ) from exc
    response.headers["Cache-Control"] = "no-store"
    return issued


@sync_router.post("/{dataset_id}")
def sync_dataset(
    dataset_id: str,
    request: SyncDatasetRequest,
    http_request: Request,
    response: Response,
    prefer: str | None = Header(default=None),
) -> SyncResponse:
    """Sync a managed dataset forward from its latest available time step.

    Pass ``Prefer: respond-async`` to queue the sync as a background job and
    return immediately with 202 + ``Location: /ingestions/jobs/{id}``.
    """
    if prefers_async(prefer):
        services.plan_sync_dataset(dataset_id=dataset_id, end=request.end)

        job = submit_sync_job(
            dataset_id=dataset_id,
            end=request.end,
            publish=request.publish,
        )
        response.status_code = 202
        response.headers["Location"] = f"{mount_prefix(http_request)}{INGESTION_JOB_HREF_BASE}/{job.job_id}"
        return SyncResponse(sync_id=None, status=job.status, message="Sync queued", dataset=None, sync_detail=None)

    from open_geo_service.ingestions.processes import record_inline_update, sync_update_events

    result = services.sync_dataset(
        dataset_id=dataset_id,
        end=request.end,
        publish=request.publish,
    )
    record_inline_update(
        label="sync",
        request={"dataset_id": dataset_id, "end": request.end, "publish": request.publish},
        result=result.model_dump(mode="json"),
        events=sync_update_events(dataset_id, result),
    )
    return result


@sync_router.get("/{dataset_id}/plan", response_model=SyncDetail)
def plan_sync_dataset(dataset_id: str, end: str | None = None) -> SyncDetail:
    """Return the sync plan for a managed dataset without starting a download."""
    return services.plan_sync_dataset(dataset_id=dataset_id, end=end)
