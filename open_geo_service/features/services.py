"""Materializing, registering and reading feature collections.

`refresh_feature_collection` and `refresh_feature_collection_from_provider` are the two doors a
collection is written and registered through; `registered_collections` and the `GET /features`
builders below them are how it is read back.
"""

from __future__ import annotations

import hashlib
import json
import logging
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

from fastapi import HTTPException
from pydantic import ValidationError

from open_geo_service import config as api_config
from open_geo_service import storage
from open_geo_service.features import providers as feature_providers
from open_geo_service.features import store, tiles
from open_geo_service.features import templates as feature_templates
from open_geo_service.features.schemas import FeatureCollectionListResponse, FeatureCollectionRecord
from open_geo_service.ingestions import services as ingestion_services
from open_geo_service.ingestions.schemas import ArtifactFormat, ArtifactRecord, ArtifactVersion
from open_geo_service.publications.services import managed_dataset_id_for
from open_geo_service.shared import versions
from open_geo_service.shared.licences import parse_licence
from open_geo_service.shared.thumbnails import write_feature_thumbnail

logger = logging.getLogger(__name__)


def refresh_feature_collection(
    *,
    template: dict[str, Any],
    features: Mapping[str, Any],
    store_crs: str = store.WGS84,
    bbox: Sequence[float] | None = None,
    publish: bool = True,
) -> ArtifactRecord:
    """Write a collection and register it as one operation, or leave the previous one in place.

    The public door for a caller that already has a FeatureCollection in hand — a hand-made
    registration, an admin action, a test. A provider run goes through
    `refresh_feature_collection_from_provider` instead, which needs the collection lock held
    across an ownership check *and* this refresh, and a plain second call to this function
    would try to acquire that lock again on the same thread and deadlock. `_locked` below is
    the shared body both doors call into; this one is the safe, ordinary entry point that
    acquires the lock itself, for a caller with no ownership question to ask first.
    """
    dataset_id = _validated_collection_id(template)
    with store.collection_lock(dataset_id):
        return _refresh_feature_collection_locked(
            dataset_id=dataset_id,
            template=template,
            features=features,
            store_crs=store_crs,
            bbox=bbox,
            publish=publish,
        )


def _validated_collection_id(template: dict[str, Any]) -> str:
    """Return the template's collection id, checked as a URL-and-filename-safe segment."""
    raw_id = str(template.get("id", ""))
    if not raw_id.strip():
        raise ValueError("feature collection template must declare a non-empty 'id'")
    # Unstripped on purpose: `validate_collection_id` rejects surrounding whitespace, and an id
    # is compared exactly everywhere else, so silently trimming here would accept a template
    # whose declaration does not say what its author meant.
    return store.validate_collection_id(raw_id)


def _refresh_feature_collection_locked(
    *,
    dataset_id: str,
    template: dict[str, Any],
    features: Mapping[str, Any],
    store_crs: str = store.WGS84,
    bbox: Sequence[float] | None = None,
    provider: str | None = None,
    version: ArtifactVersion | None = None,
    publish: bool = True,
    on_new_version: Callable[[Path], None] | None = None,
) -> ArtifactRecord:
    """The write-then-register body of a refresh. Callable only with `dataset_id`'s lock held.

    With *on_new_version*, a refresh whose content digest matches the current record's returns
    that record and writes nothing, so the collection's version changes only with its content;
    otherwise *on_new_version* is called, under the lock, with the new version's file once it is
    written and before a record names it.

    Split out of `refresh_feature_collection` so `refresh_feature_collection_from_provider` can
    run its ownership check and this refresh under one lock acquisition (CLIM-926): writing and
    registering are two operations on one collection, and apart they fail badly, and the order
    matters more than it looks:

    * a refresh that replaced one stable file and then failed to register would leave the *old*
      record describing the *new* bytes, so `feature_count`, `extent` and `crs` all describe a
      file that no longer exists — and nothing raises, because the record is valid and a file is
      there. A crash in that window made the mismatch permanent;
    * two refreshes interleave, and whichever registers last stamps its numbers onto whichever
      file was replaced last.

    Both come from letting the bytes move while the record stands still. So the new version is
    written to its *own* path and the record is switched to it: at every instant, and from either
    record, resolving record then path yields bytes that record actually describes. Nothing has
    to be undone on failure — the new file is simply unreferenced.

    The older files are not removed here and now, even once the new record is durable. A reader
    can resolve the *old* record and only then open its file — two steps, not one — so a reader
    caught in that gap when this refresh lands must still find the old file exactly as it was,
    so the new record lists it as replaced and `prune_superseded_files` removes it on a write
    after the grace period (`shared.versions`).
    """
    id_property = template.get("id_property")
    if not isinstance(id_property, str) or not id_property:
        raise ValueError(f"feature collection template '{dataset_id}' must declare a non-empty 'id_property'")
    if id_property != id_property.strip():
        raise ValueError(
            f"feature collection template '{dataset_id}' declares id_property {id_property!r} with "
            "leading or trailing whitespace"
        )

    prior_records = [
        record
        for record in ingestion_services._load_records()
        if record.dataset_id == dataset_id and record.format == ArtifactFormat.GEOPARQUET
    ]
    # The current record, whose file `written` replaces.
    latest = max(prior_records, key=lambda record: record.created_at) if prior_records else None
    # With no record, the files already in the folder are listed as replaced as of now: one may be
    # a failed first publication's, which a reader may have resolved before its record was removed.
    replaced = [Path(str(latest.path))] if latest else store.collection_files(dataset_id)
    # Refuse before writing anything, so a doomed refresh leaves no file to clean up.
    store.validate_features_for_write(dataset_id=dataset_id, features=features, id_property=id_property)
    digest = _content_digest(
        template=template,
        features=features,
        store_crs=store_crs,
        bbox=bbox,
        provider=provider,
        version=version,
        publish=publish,
    )
    if (
        on_new_version is not None
        and latest is not None
        and latest.features is not None
        and latest.features.content_sha256 == digest
    ):
        return latest
    written, _count, geometry = store.write_feature_collection(
        dataset_id=dataset_id,
        features=features,
        id_property=id_property,
        store_crs=store_crs,
    )
    if on_new_version is not None:
        try:
            on_new_version(written)
        except BaseException:
            storage.remove(written)  # no record names it yet
            raise
    try:
        record = ingestion_services.create_feature_artifact(
            template=template,
            features=features,
            store_path=written,
            crs=store_crs,
            primary_geometry=geometry,
            bbox=bbox,
            provider=provider,
            version=version,
            publish=publish,
            replaced_files=versions.replaced_files(latest, replaced),
            content_sha256=digest,
        )
    except BaseException:
        # Records first, then the file. `create_feature_artifact` stores the record before it
        # publishes, so a publication failure leaves a *stored* record pointing at `written` —
        # and durably so: a caller can resolve that record (GET /features does not filter on
        # publication) before this handler ever runs. Restoring the record first removes that
        # exposure going forward; the file cleanup below must not reopen it going backward.
        #
        # That is why the restored record lists `written` as replaced rather than it being
        # unlinked: a caller that resolved the pre-rollback record may hold its path. With no
        # earlier record to restore, `written` stays, and the next refresh lists it as replaced.
        if latest is not None:
            restored = latest.model_copy(update={"replaced_files": versions.replaced_files(latest, [written])})
            _restore_records(dataset_id, [*(r for r in prior_records if r is not latest), restored])
            store.prune_superseded_files(restored)
        else:
            _restore_records(dataset_id, prior_records)
        raise
    # Only now, with the record durable and pointing at `written`, can the files it
    # superseded go. A failure here leaves an orphan, not a wrong answer.
    store.prune_superseded_files(record)
    # Last, and never raising: a collection that cannot be drawn is still registered.
    tiles.build_archive(written, dataset_id, store_crs)
    write_feature_thumbnail(written, dataset_id)
    # The catalog was rewritten with the record, before the tiles and thumbnail it describes.
    ingestion_services.rewrite_catalog()
    return record


def _content_digest(
    *,
    template: Mapping[str, Any],
    features: Mapping[str, Any],
    store_crs: str,
    bbox: Sequence[float] | None,
    provider: str | None,
    version: ArtifactVersion | None,
    publish: bool,
) -> str:
    """Digest of everything a refresh writes into the file and the record."""
    content = {
        "template": template,
        "features": features,
        "store_crs": store_crs,
        "bbox": list(bbox) if bbox is not None else None,
        "provider": provider,
        "version": version.model_dump(mode="json") if version is not None else None,
        "publish": publish,
    }
    # `default=str` for a template value YAML parsed into something JSON has no type for, such as a date.
    encoded = json.dumps(content, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(encoded.encode()).hexdigest()


def _first_validation_message(exc: ValidationError) -> str:
    """The first pydantic complaint, as one line fit to append to an operator-facing error."""
    errors = exc.errors()
    return str(errors[0].get("msg", exc)) if errors else str(exc)


def _unpack_provider_result(result: Any, *, provider_name: str) -> tuple[Mapping[str, Any], ArtifactVersion | None]:
    """Accept either return form a provider may use: a collection, or one with its version.

    A provider that knows which upstream release it just fetched is the only thing that knows
    it truthfully. A template can declare `sync.version`, but that is a *claim* sitting beside
    the parameter that selects the release, and the two drift the moment one is edited — so a
    reported version wins over a declared one, and a provider with nothing to report says so by
    returning the collection alone.

    `authority` is the provider's own registry name, not something read out of the return
    value: a release identity is the pair, and a provider naming its own authority could claim
    another's scheme. That mirrors why `provider_name` is the caller's selected key everywhere
    else in this module.
    """
    if isinstance(result, tuple):
        if len(result) != 2:
            raise ValueError(
                f"Feature provider {provider_name!r} returned a {len(result)}-tuple; it must return either a "
                "FeatureCollection or a (FeatureCollection, version) pair"
            )
        collection, declared = result
        if not isinstance(collection, Mapping):
            raise ValueError(
                f"Feature provider {provider_name!r} returned a pair whose first element is "
                f"{type(collection).__name__}, not a FeatureCollection"
            )
        if declared is None:
            return collection, None
        if not isinstance(declared, str):
            raise ValueError(
                f"Feature provider {provider_name!r} reported version {declared!r}; a version must be a "
                "non-empty string identifying the upstream release"
            )
        # Not stripped. `ArtifactVersion.value` rejects padding rather than trimming it, so that
        # "verbatim" stays true of the recorded identifier — trimming here would let a provider
        # register a value the same string could not be declared with in a template.
        try:
            return collection, ArtifactVersion(value=declared, authority=provider_name)
        except ValidationError as exc:
            raise ValueError(
                f"Feature provider {provider_name!r} reported version {declared!r}, which is not a usable "
                f"release identifier: {_first_validation_message(exc)}"
            ) from exc
    if not isinstance(result, Mapping):
        raise ValueError(
            f"Feature provider {provider_name!r} returned {type(result).__name__}; it must return either a "
            "FeatureCollection or a (FeatureCollection, version) pair"
        )
    return result, None


def is_refreshable(template: Mapping[str, Any], providers: Mapping[str, Any] | None = None) -> bool:
    """Whether *template* names a provider this instance has, so it can be fetched.

    Pass *providers* (from `load_feature_providers()`) when checking many templates: loading
    scans every plugin directory, deliberately uncached across requests, so a listing loads it
    once rather than once per template.
    """
    provider = template.get("provider")
    if not isinstance(provider, str):
        return False
    known = providers if providers is not None else feature_providers.load_feature_providers()
    return provider in known


def refresh_blocked(
    collection_id: str, template: Mapping[str, Any] | None, providers: Mapping[str, Any] | None = None
) -> str | None:
    """Why a refresh of *collection_id* from *template* would be refused, or None when it would run.

    The same order the refresh itself checks in: a provider this instance has, then ownership.
    A raster template with the same id takes the id, so the vector one is not refreshed.
    """
    from open_geo_service.data_registry.services import datasets as raster_templates

    if template is None or not is_refreshable(template, providers) or raster_templates.get_dataset(collection_id):
        return "no provider on this instance fetches it"
    return ownership_problem(collection_id, str(template.get("provider")))


def ownership_problem(collection_id: str, provider: str) -> str | None:
    """Why *provider* may not overwrite the stored collection, or None when it may.

    Nothing stored yet is always allowed. Once a record exists, only the provider named on it
    (`FeatureDetail.provider`) may overwrite it, and a record naming none refuses every provider:
    ownership is read from what wrote the stored record, so editing `provider:` in a template
    does not transfer it.
    """
    current = registered_collections().get(collection_id)
    if current is None:
        return None
    owner = current.features.provider if current.features is not None else None
    if owner is None:
        return "it was not fetched by a provider, so no provider may overwrite it"
    if owner != provider:
        return f"it was fetched by provider '{owner}', so provider '{provider}' may not overwrite it"
    return None


def _raster_template_ids() -> set[str]:
    from open_geo_service.data_registry.services import datasets as raster_templates

    return {str(template["id"]) for template in raster_templates.list_datasets()}


def usable_feature_templates() -> list[dict[str, Any]]:
    """Feature templates whose id no raster template also declares.

    The two registries validate ids independently, so an instance can declare one id in both.
    That is a configuration error: it is logged, naming the id, and the feature template is left
    out, so listings never carry two resources with one id. The raster template keeps the id,
    as `GET /data-sources/{id}` resolves it, and refreshing the feature one is refused.
    """
    raster_ids = _raster_template_ids()
    usable = []
    for template in feature_templates.list_feature_templates():
        if str(template["id"]) in raster_ids:
            logger.warning(
                "Feature collection template '%s' has the same id as a dataset template; "
                "it is not listed and cannot be fetched until one of them is renamed",
                template["id"],
            )
            continue
        usable.append(template)
    return usable


def refreshable_feature_template_or_error(collection_id: str) -> dict[str, Any]:
    """The template for *collection_id* if its provider can fetch it, else an HTTPException.

    Checked before a refresh is accepted, so an HTTP caller gets a 404 or 400 rather than a
    job that fails: a missing template, or one naming no provider this instance has.
    """
    template = feature_templates.get_feature_template(collection_id)
    if template is None:
        raise HTTPException(status_code=404, detail=f"Data source '{collection_id}' not found")
    if collection_id in _raster_template_ids():
        raise HTTPException(
            status_code=409,
            detail=f"'{collection_id}' is declared as both a raster and a vector data source; rename one of them",
        )
    if not is_refreshable(template):
        raise HTTPException(
            status_code=400,
            detail=f"Data source '{collection_id}' names no provider this instance has",
        )
    return template


def refresh_feature_collection_from_provider(
    collection_id: str,
    *,
    store_crs: str = store.WGS84,
    bbox: Sequence[float] | None = None,
    publish: bool = True,
    on_new_version: Callable[[Path], None] | None = None,
) -> ArtifactRecord:
    """Resolve a collection's declared provider and materialize it.

    The template and callable are resolved together from their registries so callers cannot
    associate an arbitrary callable with a trusted provider name. Ownership is still checked
    under the collection lock by the lower-level refresh operation. The same boundaries again
    keep the current version; *on_new_version* is called, under the lock, with a new version's
    file before a record names it, so of two overlapping refreshes only the one that wrote it is told.
    """
    template = feature_templates.get_feature_template(collection_id)
    if template is None:
        raise ValueError(f"Unknown data source '{collection_id}'")
    provider_name = template.get("provider")
    if not isinstance(provider_name, str):
        raise ValueError(f"Data source '{collection_id}' does not declare a provider")
    provider = feature_providers.get_feature_provider(provider_name)
    if provider is None:
        raise ValueError(f"Data source '{collection_id}' declares unknown provider '{provider_name}'")
    return _refresh_feature_collection_from_provider(
        template=template,
        provider_name=provider_name,
        provider=provider,
        store_crs=store_crs,
        bbox=bbox,
        publish=publish,
        on_new_version=on_new_version,
    )


def _refresh_feature_collection_from_provider(
    *,
    template: dict[str, Any],
    provider_name: str,
    provider: Callable[..., feature_providers.ProviderResult],
    store_crs: str = store.WGS84,
    bbox: Sequence[float] | None = None,
    publish: bool = True,
    on_new_version: Callable[[Path], None] | None = None,
) -> ArtifactRecord:
    """Materialize a collection by calling its provider, refusing to overwrite what it doesn't own.

    A separate, deliberate action from `load_features` (CLIM-926), which only ever reads what is
    already registered — a record is what makes a collection exist, and a graph author calling
    `load_features` expects a fast local read, not a mid-graph fetch of a whole hierarchy over
    the network. Something else (an operator action today; a scheduled trigger once CLIM-926's
    automation step lands) decides *when* a provider runs; this is what runs it, and the one
    place that has a question `refresh_feature_collection` does not ask: does this provider
    actually own the collection it is about to overwrite? Checked, and the provider invoked, and
    the refresh performed, all under one acquisition of the collection's lock — not
    check-then-release-then-run, which would let two different providers each pass the check
    before either has written anything.

    Refuses outright on a read-only instance, before the lock and before the provider is ever
    invoked: read-only instances serve what they already hold and never fetch or write, and a
    provider call is squarely a fetch.

    Ownership rules, read from `FeatureDetail.provider` on the *current* record:

    | current record | requested provider | result |
    | --- | --- | --- |
    | none | any registered provider | allowed — first materialization |
    | `provider=None` | any provider | refused — not provider-owned |
    | `provider="dhis2"` | `"dhis2"` | allowed — refreshes its own entry |
    | `provider="dhis2"` | `"overture"` | refused — owned by a different provider |

    `provider_name` is the caller's own selected registry name — the key it looked `provider`
    up under — never something read back out of `provider`'s return value; a provider does not
    get to declare its own identity. A changed template cannot transfer ownership either: the
    check reads what actually produced the *stored* record, not what the template currently
    says, so editing `provider:` in a template does not adopt a collection someone else (or no
    one) wrote. Adopting one is a deliberate, separate action this function does not perform.
    """
    if api_config.is_read_only():
        raise ValueError(
            f"This instance is read-only: provider '{provider_name}' cannot be run to refresh "
            f"feature collection {template.get('id')!r}. A read-only instance serves what it "
            "already holds and never fetches or writes."
        )
    dataset_id = _validated_collection_id(template)
    with store.collection_lock(dataset_id):
        if problem := ownership_problem(dataset_id, provider_name):
            raise ValueError(f"Feature collection '{dataset_id}' cannot be refreshed: {problem}.")
        raw_params = template.get("params")
        params: dict[str, Any] = raw_params if isinstance(raw_params, dict) else {}
        features, version = _unpack_provider_result(provider(**params), provider_name=provider_name)
        return _refresh_feature_collection_locked(
            dataset_id=dataset_id,
            template=template,
            features=features,
            store_crs=store_crs,
            bbox=bbox,
            provider=provider_name,
            version=version,
            publish=publish,
            # The same boundaries again are the same version: a new one would rerun pipelines for nothing.
            on_new_version=on_new_version or (lambda _written: None),
        )


def _restore_records(dataset_id: str, prior_records: list[ArtifactRecord]) -> None:
    """Undo a registration that succeeded before a later publication step failed."""

    def restore(records: list[ArtifactRecord]) -> None:
        records[:] = [
            record
            for record in records
            if record.dataset_id != dataset_id or record.format != ArtifactFormat.GEOPARQUET
        ]
        records.extend(prior_records)

    ingestion_services._mutate_records(restore)


def registered_collections() -> dict[str, ArtifactRecord]:
    """Return the latest record for each registered feature collection, by collection id.

    Reads records, never the filesystem. A GeoParquet file sitting in the store directory that
    nothing registered is not a collection and does not appear here — there is no discovery step
    and so no state in which disk and index disagree. `_materialized_records` upstream already
    drops a record whose file has gone, so what is listed here is registered *and* present.

    Publication is not a filter. `/features` is the operator-facing inventory of what this
    instance holds, and an unpublished collection is still held; publication decides what the
    catalogues advertise, which is a different question asked in `stac_eligible_artifacts_by_dataset`.
    """
    collections: dict[str, ArtifactRecord] = {}
    for record in ingestion_services.list_artifacts().items:
        if record.format != ArtifactFormat.GEOPARQUET or record.features is None:
            continue
        collection_id = managed_dataset_id_for(record)
        current = collections.get(collection_id)
        if current is None or record.created_at > current.created_at:
            collections[collection_id] = record
    return dict(sorted(collections.items()))


def list_feature_collections() -> FeatureCollectionListResponse:
    """Return every registered feature collection, and the restricted ones the reader may only name.

    Templates are loaded once for the whole listing, avoiding one registry scan per collection.
    """
    collections = registered_collections()
    templates = _templates_by_id() if collections else {}
    return FeatureCollectionListResponse(
        items=[
            _build_record(collection_id, record, templates.get(record.dataset_id, {}))
            for collection_id, record in collections.items()
        ],
        restricted=ingestion_services.unreadable_datasets({ArtifactFormat.GEOPARQUET}),
    )


def get_feature_collection_or_404(collection_id: str) -> FeatureCollectionRecord:
    """Return one registered feature collection, or raise 404."""
    record = registered_collections().get(collection_id)
    if record is None:
        raise HTTPException(status_code=404, detail=f"Feature collection '{collection_id}' not found")
    template = feature_templates.get_feature_template(record.dataset_id)
    return _build_record(collection_id, record, template or {}).model_copy(
        update={"refresh_blocked": refresh_blocked(collection_id, template)}
    )


def _templates_by_id() -> dict[str, dict[str, Any]]:
    """Return every declared template keyed by id, in one registry scan."""
    return feature_templates.feature_templates_by_id()


def get_collection_record_or_404(collection_id: str) -> ArtifactRecord:
    """Return the artifact record behind a registered collection, for callers that read it."""
    record = registered_collections().get(collection_id)
    if record is None:
        raise HTTPException(status_code=404, detail=f"Feature collection '{collection_id}' not found")
    return record


def published_collection_file_or_404(collection_id: str) -> Path:
    """Return the GeoParquet file a *published* collection is registered at, or raise 404.

    Resolved through the record, never by looking in the store directory. That is the same rule
    the listing follows, and it is what stops this route becoming a way to read any file that
    happens to be under the store root: a caller can only reach bytes some record already points
    at, and the record is the only thing that puts a file there.

    Publication is required here, unlike `/features`. The listing is the operator's inventory of
    what this instance holds; this is the asset a STAC collection advertises, and STAC only
    advertises published collections — so serving an unpublished one would hand out data the
    catalogue deliberately withholds. Resolved through the catalogue's own gate rather than a
    publication test of our own, so the two cannot disagree about which artifact that is.
    """
    # The STAC gate, not `registered_collections`. That one answers "what does this instance
    # hold" and returns the newest record; STAC advertises the newest *published* one. With an
    # older published collection and a newer unpublished one — the state `_dataset_links` and
    # the catalogue already handle — taking the newest first and then testing publication would
    # 404 the very asset the catalogue is advertising.
    record = ingestion_services.stac_eligible_artifacts_by_dataset().get(collection_id)
    if record is None or record.format != ArtifactFormat.GEOPARQUET:
        raise HTTPException(status_code=404, detail=f"Feature collection '{collection_id}' not found")
    raw = record.path or (record.asset_paths[0] if record.asset_paths else None)
    if raw is None:
        raise HTTPException(status_code=409, detail=f"Feature collection '{collection_id}' has no stored path")
    path = Path(raw)
    if not storage.exists(path):
        raise HTTPException(
            status_code=404, detail=f"Feature collection '{collection_id}' is registered but its file is missing"
        )
    return path


def published_collection_tiles_or_404(collection_id: str) -> Path:
    """Return the PMTiles archive of a published collection's current file, or raise 404.

    Resolved through the same record as its GeoParquet, so the tiles always draw the version
    the catalogue advertises. A collection with no archive (a failed build, or one stored
    before tiles existed) is a 404 until a refresh builds it.
    """
    path = tiles.archive_path(published_collection_file_or_404(collection_id))
    if not storage.exists(path):
        raise HTTPException(status_code=404, detail=f"Feature collection '{collection_id}' has no vector tiles")
    return path


def published_collection_style_or_404(collection_id: str, tiles_url: str) -> dict[str, Any]:
    """Return the MapLibre style of a published collection, or raise 404 when it has no tiles.

    `tiles_url` is the absolute URL of its archive, which the caller knows from the request.
    """
    published_collection_tiles_or_404(collection_id)
    record = ingestion_services.stac_eligible_artifacts_by_dataset()[collection_id]
    template = feature_templates.get_feature_template(record.dataset_id) or {}
    return tiles.style(record.dataset_name, tiles_url, _feature_attribution(template))


def _build_record(collection_id: str, record: ArtifactRecord, template: dict[str, Any]) -> FeatureCollectionRecord:
    """Build one response row from a record and its already-resolved template.

    The template is passed in rather than looked up, so a listing resolves feature templates
    once. Keeping this lookup type-specific prevents a same-id raster template from supplying
    metadata for a GeoParquet collection.
    """
    detail = record.features
    if detail is None:  # pragma: no cover - registered_collections filters these out
        raise HTTPException(status_code=500, detail=f"Feature collection '{collection_id}' has no feature detail")
    licence = parse_licence(template.get("license"))
    return FeatureCollectionRecord(
        id=collection_id,
        name=record.dataset_name,
        description=_as_text(template.get("description")),
        license=licence.stac_license,
        license_url=licence.url,
        attribution=_feature_attribution(template),
        id_property=detail.id_property,
        feature_count=detail.feature_count,
        geometry_types=store.stored_geometry_types(record),
        primary_geometry=detail.primary_geometry,
        crs=detail.crs,
        version=record.version,
        extent=record.coverage,
        last_updated=record.created_at,
    )


def _as_text(value: Any) -> str | None:
    """Return a non-blank prose field, normalised the way the dataset path normalises one."""
    if not isinstance(value, str):
        return None
    return value.strip() or None


def _feature_attribution(template: dict[str, Any]) -> str | None:
    """Return attribution, preferring explicit prose over derived provider names.

    STAC represents attribution as structured providers while the feature API has one prose
    field. Older templates may still declare attribution; keep that as the explicit override.
    Otherwise join valid provider names in declaration order, so the same metadata reaches both
    surfaces without flattening provider roles and URLs into prose.
    """
    explicit = _as_text(template.get("attribution"))
    if explicit is not None:
        return explicit
    declared = template.get("providers")
    if not isinstance(declared, list):
        return None
    names: list[str] = []
    for provider in declared:
        if not isinstance(provider, dict):
            continue
        name = _as_text(provider.get("name"))
        if name is not None and name not in names:
            names.append(name)
    return "; ".join(names) or None


def feature_names(collection_id: str) -> dict[str, str]:
    """Each stored feature's display name by its id; empty when the collection cannot be read.

    Reads only the id and name columns (`displayName`, as DHIS2 sends it, or `name`), never the
    geometry, which a large hierarchy makes heavy.
    """
    from open_geo_service.features import store as feature_store

    try:
        record = registered_collections().get(collection_id)
        if record is None or record.features is None:
            raise ValueError(f"'{collection_id}' is not a registered feature collection")
        id_property = record.features.id_property
        rows = feature_store.read_feature_columns(record, [id_property, "displayName", "name"])
    except Exception as exc:  # not registered, or its store unreadable: callers then show ids
        logger.warning("Could not read feature names from '%s': %s", collection_id, exc)
        return {}
    names: dict[str, str] = {}
    for row in rows:
        identifier = row.get(id_property)
        name = row.get("displayName") or row.get("name")
        if isinstance(identifier, str) and isinstance(name, str) and name:
            names[identifier] = name
    return names
